package sba

import com.hazelcast.config.Config
import com.hazelcast.config.InMemoryFormat
import com.hazelcast.config.SplitBrainProtectionConfig
import com.hazelcast.core.Hazelcast
import com.hazelcast.core.HazelcastInstance
import com.hazelcast.core.IndeterminateOperationStateException
import com.hazelcast.map.IMap
import com.hazelcast.splitbrainprotection.SplitBrainProtectionException
import com.hazelcast.splitbrainprotection.SplitBrainProtectionOn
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
import org.apache.kafka.clients.admin.AdminClient
import org.apache.kafka.clients.admin.OffsetSpec
import org.apache.kafka.clients.producer.KafkaProducer
import org.apache.kafka.clients.producer.ProducerRecord
import org.apache.kafka.common.TopicPartition
import org.apache.kafka.common.serialization.StringSerializer
import org.slf4j.LoggerFactory
import java.util.Properties
import java.util.UUID
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicLong

/** System B: processing unit = HTTP API + embedded Hazelcast member + async data pump producer. */
object Pu {
    private val log = LoggerFactory.getLogger("pu")
    val pumpSent = AtomicLong(); val pumpAcked = AtomicLong(); val pumpFailed = AtomicLong()
    val dupReplies = AtomicLong(); val indeterminate = AtomicLong(); val noQuorum = AtomicLong(); val unavailable = AtomicLong()
    private val ready = AtomicBoolean(false)
    private val pumpOff = System.getenv("PUMP_MODE") == "off"   // diagnostics only
    lateinit var hz: HazelcastInstance
    lateinit var stock: IMap<Long, Stock>
    lateinit var ds: HikariDataSource

    /** Hazelcast member config. Arguments default to the env vars so tests can build the same config. */
    fun hzConfig(minSize: Int = Env.int("HZ_MIN_CLUSTER", 0), extraProps: String? = System.getenv("HZ_PROPS"),
                 dns: String? = System.getenv("HZ_SERVICE_DNS"), members: List<String> = Env.str("HZ_MEMBERS", "127.0.0.1").split(",")): Config {
        val cfg = Config()
        cfg.clusterName = "sba-ticket"
        cfg.setProperty("hazelcast.phone.home.enabled", "false")
        cfg.setProperty("hazelcast.logging.type", "slf4j")
        // Failure detection, merge timing, shutdown and "fail instead of guessing" (defaults below; HZ_PROPS="k=v,k=v" overrides).
        val props = linkedMapOf(
            "hazelcast.heartbeat.interval.seconds" to "1",
            "hazelcast.max.no.heartbeat.seconds" to "10",
            "hazelcast.merge.first.run.delay.seconds" to "10",
            "hazelcast.merge.next.run.delay.seconds" to "10",
            "hazelcast.operation.fail.on.indeterminate.state" to "true",
            "hazelcast.shutdownhook.policy" to "GRACEFUL",
            "hazelcast.graceful.shutdown.max.wait" to "50",
        )
        extraProps?.split(",")?.filter { "=" in it }?.forEach { val (k, v) = it.split("=", limit = 2); props[k.trim()] = v.trim() }
        props.forEach { (k, v) -> cfg.setProperty(k, v) }
        cfg.serializationConfig.addDataSerializableFactory(1, SbaFactory)
        val mc = cfg.getMapConfig("stock").setBackupCount(1).setAsyncBackupCount(0)
        mc.inMemoryFormat = InMemoryFormat.OBJECT   // the processor works on the object; no (de)serialization of the id list per request
        mc.mergePolicyConfig.policy = LowerRemainingMergePolicy::class.java.name
        // Split-brain protection: writes (Reserve) only on a side that still has HZ_MIN_CLUSTER members. 0 = off.
        if (minSize > 1) {
            cfg.addSplitBrainProtectionConfig(SplitBrainProtectionConfig("stock-majority", true, minSize).setProtectOn(SplitBrainProtectionOn.WRITE))
            mc.splitBrainProtectionName = "stock-majority"
        }
        log.info("hazelcast props={} minClusterSize={}", props, minSize)
        val net = cfg.networkConfig
        net.port = 5701
        net.isPortAutoIncrement = dns == null
        val join = net.join
        join.multicastConfig.isEnabled = false
        if (dns != null) {
            join.kubernetesConfig.setEnabled(true).setProperty("service-dns", dns)
        } else {
            join.tcpIpConfig.setEnabled(true).setMembers(members)
        }
        return cfg
    }

    fun run() {
        val cfg = hzConfig()
        hz = Hazelcast.newHazelcastInstance(cfg)
        stock = hz.getMap("stock")
        ds = Db.pool(Env.int("DB_POOL", 2), "reader")

        val kprops = Properties().apply {
            put("bootstrap.servers", Env.str("KAFKA_BOOTSTRAP"))
            put("acks", "all"); put("enable.idempotence", "true"); put("linger.ms", "5")
            put("max.block.ms", "2000"); put("delivery.timeout.ms", "600000"); put("request.timeout.ms", "10000")
            put("buffer.memory", (128L * 1024 * 1024).toString())
            put("key.serializer", StringSerializer::class.java.name)
            put("value.serializer", StringSerializer::class.java.name)
        }
        val producer = KafkaProducer<String, String>(kprops)
        while (true) { try { producer.partitionsFor("reservations"); break } catch (e: Exception) { log.warn("kafka not ready: {}", e.message); Thread.sleep(1000) } }

        // Data reader: preload stock from DB. putIfAbsent keeps live values when joining a running cluster.
        // Keys that are missing (fresh cluster, or partitions lost with both copies) are filled only after the
        // writer has stored every event already in Kafka, otherwise the DB would still show those seats as free.
        while (true) { try { load(overwrite = false); break } catch (e: Exception) { log.warn("initial load failed, retrying: {}", e.message); Thread.sleep(1000) } }
        ready.set(true)
        log.info("PU ready, members={}, shows={}", hz.cluster.members.size, stock.size)

        embeddedServer(Netty, port = Env.int("PORT", 8080), host = "0.0.0.0") {
            routing {
                get("/health") { if (ready.get()) call.respondText("ok") else call.respondText("starting", status = HttpStatusCode.ServiceUnavailable) }
                post("/reservations") {
                    val req = parseReq(call.receiveText())
                    if (req == null) { call.respondText(JSON_BAD, ContentType.Application.Json, HttpStatusCode.BadRequest); return@post }
                    val id = req.requestId
                    val res = try { stock.submitToKey(req.showId, Reserve(req.qty, id, System.currentTimeMillis())).await() }
                        catch (e: Exception) {
                            val body = when {
                                hasCause<IndeterminateOperationStateException>(e) -> { indeterminate.incrementAndGet(); JSON_INDETERMINATE }
                                hasCause<SplitBrainProtectionException>(e) -> { noQuorum.incrementAndGet(); JSON_NO_QUORUM }
                                else -> { unavailable.incrementAndGet(); JSON_UNAVAILABLE }
                            }
                            call.respondText(body, ContentType.Application.Json, HttpStatusCode.ServiceUnavailable); return@post
                        }
                    val r = res[1]
                    when (res[0]) {
                        R.NOT_FOUND -> call.respondText(JSON_NOT_FOUND, ContentType.Application.Json, HttpStatusCode.NotFound)
                        R.SOLD_OUT -> call.respondText(JSON_SOLD_OUT, ContentType.Application.Json, HttpStatusCode.Conflict)
                        R.DUP -> {   // already sold to this request id: same answer, no second event
                            dupReplies.incrementAndGet()
                            call.respondText("""{"reservationId":"$id","remaining":$r,"replay":true}""", ContentType.Application.Json, HttpStatusCode.Created)
                        }
                        else -> {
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
                    val v = stock.submitToKey(id, Snapshot()).await()?.get(0)
                    if (v == null) call.respondText(JSON_NOT_FOUND, ContentType.Application.Json, HttpStatusCode.NotFound)
                    else call.respondText("""{"showId":$id,"remaining":$v}""", ContentType.Application.Json)
                }
                get("/admin/grid") {
                    val snap = withContext(Dispatchers.IO) { stock.executeOnEntries(Snapshot()) }
                    val m = snap.entries.associate { it.key.toString() to it.value[0] }
                    fun sum(i: Int) = snap.values.sumOf { it[i] }
                    call.respondText(M.writeValueAsString(mapOf("members" to hz.cluster.members.size, "stock" to m,
                        "counters" to mapOf("applied" to sum(1), "seats" to sum(2), "dedupHits" to sum(3), "evictedEarly" to sum(4), "ids" to sum(5)))),
                        ContentType.Application.Json)
                }
                get("/admin/stats") {
                    call.respondText(M.writeValueAsString(mapOf("members" to hz.cluster.members.size,
                        "pumpSent" to pumpSent.get(), "pumpAcked" to pumpAcked.get(), "pumpFailed" to pumpFailed.get(),
                        "dupReplies" to dupReplies.get(), "indeterminate" to indeterminate.get(), "noQuorum" to noQuorum.get(),
                        "unavailable" to unavailable.get())), ContentType.Application.Json)
                }
                post("/admin/reload") {
                    withContext(Dispatchers.IO) { waitWriterCaughtUp(60_000); stock.clear(); load(overwrite = true) }
                    call.respondText("""{"shows":${stock.size}}""", ContentType.Application.Json)
                }
                post("/admin/resetstats") {
                    listOf(pumpSent, pumpAcked, pumpFailed, dupReplies, indeterminate, noQuorum, unavailable).forEach { it.set(0) }
                    call.respondText("ok")
                }
            }
        }.start(wait = true)
    }

    private fun load(overwrite: Boolean) {
        if (!overwrite) {
            val have = stock.keys.toHashSet()
            val all = showIds()
            if (all.isNotEmpty() && have.containsAll(all)) return
            waitWriterCaughtUp(Env.int("LOAD_WAIT_LAG_S", 120) * 1000L)
        }
        val m = HashMap<Long, Stock>()
        ds.connection.use { c ->
            c.createStatement().use { st ->
                st.executeQuery("SELECT s.id, s.capacity - COALESCE((SELECT SUM(qty) FROM reservations r WHERE r.show_id = s.id), 0) FROM shows s").use { rs ->
                    while (rs.next()) m[rs.getLong(1)] = Stock(rs.getLong(2))
                }
            }
        }
        if (overwrite) stock.putAll(m) else m.forEach { (k, v) -> stock.putIfAbsent(k, v) }
    }

    private fun showIds(): Set<Long> = ds.connection.use { c ->
        c.createStatement().use { st -> st.executeQuery("SELECT id FROM shows").use { rs -> buildSet { while (rs.next()) add(rs.getLong(1)) } } }
    }

    /** Wait until consumer group "writer" has committed every offset of topic "reservations" (lag 0). */
    fun waitWriterCaughtUp(timeoutMs: Long) {
        val t0 = System.currentTimeMillis()
        AdminClient.create(mapOf<String, Any>("bootstrap.servers" to Env.str("KAFKA_BOOTSTRAP"), "request.timeout.ms" to 5000)).use { ac ->
            while (System.currentTimeMillis() - t0 < timeoutMs) {
                try {
                    val desc = ac.describeTopics(listOf("reservations")).allTopicNames().get(5, TimeUnit.SECONDS)["reservations"]!!
                    val parts = desc.partitions().map { TopicPartition("reservations", it.partition()) }
                    val ends = ac.listOffsets(parts.associateWith { OffsetSpec.latest() }).all().get(5, TimeUnit.SECONDS)
                    val done = ac.listConsumerGroupOffsets("writer").partitionsToOffsetAndMetadata().get(5, TimeUnit.SECONDS)
                    val lag = parts.sumOf { (ends[it]!!.offset() - (done[it]?.offset() ?: 0L)).coerceAtLeast(0L) }
                    if (lag == 0L) { log.info("writer caught up after {} ms", System.currentTimeMillis() - t0); return }
                    log.info("waiting for writer before loading stock: lag={}", lag)
                } catch (e: Exception) { log.warn("lag check failed: {}", e.message) }
                Thread.sleep(1000)
            }
        }
        log.warn("writer still behind after {} ms; loading stock anyway", timeoutMs)
    }

    private inline fun <reified T : Throwable> hasCause(e: Throwable): Boolean {
        var c: Throwable? = e
        while (c != null) { if (c is T) return true; c = c.cause }
        return false
    }
}
