package sba

import com.hazelcast.config.Config
import com.hazelcast.core.Hazelcast
import com.hazelcast.core.HazelcastInstance
import com.hazelcast.map.EntryProcessor
import com.hazelcast.map.IMap
import com.hazelcast.nio.ObjectDataInput
import com.hazelcast.nio.ObjectDataOutput
import com.hazelcast.nio.serialization.DataSerializableFactory
import com.hazelcast.nio.serialization.IdentifiedDataSerializable
import com.zaxxer.hikari.HikariDataSource
import io.ktor.http.*
import io.ktor.server.engine.*
import io.ktor.server.netty.*
import io.ktor.server.request.*
import io.ktor.server.response.*
import io.ktor.server.routing.*
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.future.await
import kotlinx.coroutines.withContext
import org.apache.kafka.clients.producer.KafkaProducer
import org.apache.kafka.clients.producer.ProducerRecord
import org.apache.kafka.common.serialization.StringSerializer
import org.slf4j.LoggerFactory
import java.util.Properties
import java.util.UUID
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicLong

/** Owner-side atomic decrement. Runs on the partition thread of the member owning showId; the backup replays it. */
class Reserve() : EntryProcessor<Long, Long, Long>, IdentifiedDataSerializable {
    var qty: Int = 0
    constructor(q: Int) : this() { qty = q }
    override fun process(entry: MutableMap.MutableEntry<Long, Long>): Long {
        val cur = entry.value ?: return -2L
        if (cur < qty) return -1L
        val n = cur - qty
        entry.setValue(n)
        return n
    }
    override fun getFactoryId() = 1
    override fun getClassId() = 1
    override fun writeData(out: ObjectDataOutput) { out.writeInt(qty) }
    override fun readData(inp: ObjectDataInput) { qty = inp.readInt() }
}

object SbaFactory : DataSerializableFactory {
    override fun create(typeId: Int): IdentifiedDataSerializable = Reserve()
}

/** System B: processing unit = HTTP API + embedded Hazelcast member + async data pump producer. */
object Pu {
    private val log = LoggerFactory.getLogger("pu")
    val pumpSent = AtomicLong(); val pumpAcked = AtomicLong(); val pumpFailed = AtomicLong()
    private val ready = AtomicBoolean(false)
    private val pumpOff = System.getenv("PUMP_MODE") == "off"   // diagnostics only
    lateinit var hz: HazelcastInstance
    lateinit var stock: IMap<Long, Long>
    lateinit var ds: HikariDataSource

    fun run() {
        val cfg = Config()
        cfg.clusterName = "sba-ticket"
        cfg.setProperty("hazelcast.phone.home.enabled", "false")
        cfg.setProperty("hazelcast.logging.type", "slf4j")
        cfg.serializationConfig.addDataSerializableFactory(1, SbaFactory)
        cfg.getMapConfig("stock").setBackupCount(1).setAsyncBackupCount(0)
        val net = cfg.networkConfig
        net.port = 5701
        net.isPortAutoIncrement = System.getenv("HZ_MEMBERS") != null
        val join = net.join
        join.multicastConfig.isEnabled = false
        val dns = System.getenv("HZ_SERVICE_DNS")
        if (dns != null) {
            join.kubernetesConfig.setEnabled(true).setProperty("service-dns", dns)
        } else {
            join.tcpIpConfig.setEnabled(true).setMembers(Env.str("HZ_MEMBERS", "127.0.0.1").split(","))
        }
        hz = Hazelcast.newHazelcastInstance(cfg)
        stock = hz.getMap("stock")
        ds = Db.pool(Env.int("DB_POOL", 2), "reader")

        val props = Properties().apply {
            put("bootstrap.servers", Env.str("KAFKA_BOOTSTRAP"))
            put("acks", "all"); put("enable.idempotence", "true"); put("linger.ms", "5")
            put("max.block.ms", "2000"); put("delivery.timeout.ms", "600000"); put("request.timeout.ms", "10000")
            put("buffer.memory", (128L * 1024 * 1024).toString())
            put("key.serializer", StringSerializer::class.java.name)
            put("value.serializer", StringSerializer::class.java.name)
        }
        val producer = KafkaProducer<String, String>(props)
        while (true) { try { producer.partitionsFor("reservations"); break } catch (e: Exception) { log.warn("kafka not ready: {}", e.message); Thread.sleep(1000) } }

        // Data reader: preload stock from DB. putIfAbsent keeps live values when joining a running cluster.
        while (true) { try { load(overwrite = false); break } catch (e: Exception) { log.warn("db not ready: {}", e.message); Thread.sleep(1000) } }
        ready.set(true)
        log.info("PU ready, members={}, shows={}", hz.cluster.members.size, stock.size)

        embeddedServer(Netty, port = Env.int("PORT", 8080), host = "0.0.0.0") {
            routing {
                get("/health") { if (ready.get()) call.respondText("ok") else call.respondText("starting", status = HttpStatusCode.ServiceUnavailable) }
                post("/reservations") {
                    val req = parseReq(call.receiveText())
                    if (req == null) { call.respondText(JSON_BAD, ContentType.Application.Json, HttpStatusCode.BadRequest); return@post }
                    val r = try { stock.submitToKey(req.showId, Reserve(req.qty)).await() }
                        catch (e: Exception) { call.respondText(JSON_UNAVAILABLE, ContentType.Application.Json, HttpStatusCode.ServiceUnavailable); return@post }
                    when {
                        r == -2L -> call.respondText(JSON_NOT_FOUND, ContentType.Application.Json, HttpStatusCode.NotFound)
                        r < 0L -> call.respondText(JSON_SOLD_OUT, ContentType.Application.Json, HttpStatusCode.Conflict)
                        else -> {
                            val id = UUID.randomUUID()
                            val ev = """{"id":"$id","showId":${req.showId},"userId":${req.userId},"qty":${req.qty},"ts":${System.currentTimeMillis()}}"""
                            pumpSent.incrementAndGet()
                            if (pumpOff) { } else try {
                                producer.send(ProducerRecord("reservations", req.showId.toString(), ev)) { _, ex ->
                                    if (ex == null) pumpAcked.incrementAndGet() else pumpFailed.incrementAndGet()
                                }
                            } catch (e: Exception) { pumpFailed.incrementAndGet() }
                            call.respondText("""{"reservationId":"$id","remaining":$r}""", ContentType.Application.Json, HttpStatusCode.Created)
                        }
                    }
                }
                get("/shows/{id}") {
                    val id = call.parameters["id"]?.toLongOrNull() ?: 0L
                    val v = stock.getAsync(id).await()
                    if (v == null) call.respondText(JSON_NOT_FOUND, ContentType.Application.Json, HttpStatusCode.NotFound)
                    else call.respondText("""{"showId":$id,"remaining":$v}""", ContentType.Application.Json)
                }
                get("/admin/grid") {
                    val m = withContext(Dispatchers.IO) { stock.entries.associate { it.key.toString() to it.value } }
                    call.respondText(M.writeValueAsString(mapOf("members" to hz.cluster.members.size, "stock" to m)), ContentType.Application.Json)
                }
                get("/admin/stats") {
                    call.respondText(M.writeValueAsString(mapOf("members" to hz.cluster.members.size,
                        "pumpSent" to pumpSent.get(), "pumpAcked" to pumpAcked.get(), "pumpFailed" to pumpFailed.get())), ContentType.Application.Json)
                }
                post("/admin/reload") {
                    withContext(Dispatchers.IO) { stock.clear(); load(overwrite = true) }
                    call.respondText("""{"shows":${stock.size}}""", ContentType.Application.Json)
                }
                post("/admin/resetstats") { pumpSent.set(0); pumpAcked.set(0); pumpFailed.set(0); call.respondText("ok") }
            }
        }.start(wait = true)
    }

    private fun load(overwrite: Boolean) {
        val m = HashMap<Long, Long>()
        ds.connection.use { c ->
            c.createStatement().use { st ->
                st.executeQuery("SELECT s.id, s.capacity - COALESCE((SELECT SUM(qty) FROM reservations r WHERE r.show_id = s.id), 0) FROM shows s").use { rs ->
                    while (rs.next()) m[rs.getLong(1)] = rs.getLong(2)
                }
            }
        }
        if (overwrite) stock.putAll(m) else m.forEach { (k, v) -> stock.putIfAbsent(k, v) }
    }
}
