package sba

import com.sun.net.httpserver.HttpServer
import org.apache.kafka.clients.admin.AdminClient
import org.apache.kafka.clients.admin.NewTopic
import org.apache.kafka.clients.consumer.KafkaConsumer
import org.apache.kafka.common.serialization.StringDeserializer
import org.slf4j.LoggerFactory
import java.net.InetSocketAddress
import java.sql.Timestamp
import java.time.Duration
import java.util.Properties
import java.util.UUID
import java.util.concurrent.atomic.AtomicLong

/** Data writer: consumes reservation events from the pump and persists them idempotently (ON CONFLICT DO NOTHING). */
object Writer {
    private val log = LoggerFactory.getLogger("writer")
    val consumed = AtomicLong(); val inserted = AtomicLong(); val duplicates = AtomicLong(); val dbErrors = AtomicLong(); val lastLagMs = AtomicLong()

    fun run() {
        val bootstrap = Env.str("KAFKA_BOOTSTRAP")
        val ap = Properties().apply { put("bootstrap.servers", bootstrap) }
        while (true) {
            try {
                AdminClient.create(ap).use { a ->
                    if ("reservations" !in a.listTopics().names().get()) a.createTopics(listOf(NewTopic("reservations", 6, 1.toShort()))).all().get()
                }
                break
            } catch (e: Exception) { log.warn("kafka not ready: {}", e.message); Thread.sleep(1000) }
        }
        val ds = Db.pool(2, "writer")
        val http = HttpServer.create(InetSocketAddress(8081), 0)
        http.createContext("/stats") { ex ->
            val b = M.writeValueAsBytes(mapOf("consumed" to consumed.get(), "inserted" to inserted.get(), "duplicates" to duplicates.get(),
                "dbErrors" to dbErrors.get(), "lastLagMs" to lastLagMs.get()))
            ex.responseHeaders.add("Content-Type", "application/json"); ex.sendResponseHeaders(200, b.size.toLong()); ex.responseBody.use { it.write(b) }
        }
        http.createContext("/health") { ex -> ex.sendResponseHeaders(200, 2); ex.responseBody.use { it.write("ok".toByteArray()) } }
        http.start()

        val cp = Properties().apply {
            put("bootstrap.servers", bootstrap); put("group.id", "writer"); put("auto.offset.reset", "earliest")
            put("enable.auto.commit", "false"); put("max.poll.records", "2000")
            put("key.deserializer", StringDeserializer::class.java.name); put("value.deserializer", StringDeserializer::class.java.name)
        }
        KafkaConsumer<String, String>(cp).use { consumer ->
            consumer.subscribe(listOf("reservations"))
            while (true) {
                val recs = consumer.poll(Duration.ofMillis(100))
                if (recs.isEmpty) continue
                consumed.addAndGet(recs.count().toLong())
                val evs = recs.map { M.readTree(it.value()) }
                for (chunk in evs.chunked(1000)) {
                    while (true) {
                        try {
                            val sql = StringBuilder("INSERT INTO reservations(id, show_id, user_id, qty, created_at) VALUES ")
                            chunk.indices.forEach { i -> if (i > 0) sql.append(','); sql.append("(?,?,?,?,?)") }
                            sql.append(" ON CONFLICT (id) DO NOTHING")
                            val n = ds.connection.use { c ->
                                c.prepareStatement(sql.toString()).use { ps ->
                                    var p = 1
                                    for (e in chunk) {
                                        ps.setObject(p++, UUID.fromString(e["id"].asText())); ps.setLong(p++, e["showId"].asLong())
                                        ps.setLong(p++, e["userId"].asLong()); ps.setInt(p++, e["qty"].asInt())
                                        ps.setTimestamp(p++, Timestamp(e["ts"].asLong()))
                                    }
                                    ps.executeUpdate()
                                }
                            }
                            inserted.addAndGet(n.toLong()); duplicates.addAndGet((chunk.size - n).toLong())
                            lastLagMs.set(System.currentTimeMillis() - chunk.last()["ts"].asLong())
                            break
                        } catch (e: Exception) {
                            dbErrors.incrementAndGet(); log.warn("db write failed, retrying: {}", e.message); Thread.sleep(500)
                        }
                    }
                }
                consumer.commitSync()
            }
        }
    }
}
