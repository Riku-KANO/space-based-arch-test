package sba.writer

import com.sun.net.httpserver.HttpExchange
import com.sun.net.httpserver.HttpServer
import org.apache.kafka.clients.admin.AdminClient
import org.apache.kafka.clients.admin.NewTopic
import org.apache.kafka.clients.consumer.KafkaConsumer
import org.apache.kafka.common.errors.WakeupException
import org.apache.kafka.common.serialization.StringDeserializer
import org.slf4j.LoggerFactory
import sba.common.Database
import sba.common.Env
import sba.common.JSON
import sba.reservation.ReservationEvent
import java.net.InetSocketAddress
import java.util.Properties
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import kotlin.system.exitProcess

/** Data writer: reads reservation events from the pump and stores them in PostgreSQL. */
object Writer {
    private val log = LoggerFactory.getLogger("writer")
    private const val STALLED_AFTER_MS = 60_000L

    fun run() {
        val bootstrap = Env.str("KAFKA_BOOTSTRAP")
        createTopic(bootstrap)
        val stats = WriterStats()
        val consumer = connect(bootstrap)
        val loop = EventConsumer(consumer, JdbcReservationStore(Database.pool(2, "writer")), stats)
        serveStatus(stats) { System.currentTimeMillis() - loop.lastPollAt < STALLED_AFTER_MS }

        val finished = CountDownLatch(1)
        Runtime.getRuntime().addShutdownHook(Thread { consumer.wakeup(); finished.await(10, TimeUnit.SECONDS) })
        try {
            consumer.use {
                it.subscribe(listOf(ReservationEvent.TOPIC))
                while (true) loop.pollOnce()
            }
        } catch (e: WakeupException) {
            log.info("writer stopped")
        } catch (e: Throwable) {
            // The HTTP server would keep the process alive without its consumer. Exit, so that it gets restarted.
            log.error("writer failed", e)
            finished.countDown()
            exitProcess(1)
        } finally {
            finished.countDown()
        }
    }

    private fun createTopic(bootstrap: String) {
        while (true) {
            try {
                AdminClient.create(Properties().apply { put("bootstrap.servers", bootstrap) }).use { a ->
                    if (ReservationEvent.TOPIC !in a.listTopics().names().get())
                        a.createTopics(listOf(NewTopic(ReservationEvent.TOPIC, ReservationEvent.PARTITIONS, 1.toShort()))).all().get()
                }
                return
            } catch (e: Exception) { log.warn("kafka not ready: {}", e.message); Thread.sleep(1000) }
        }
    }

    private fun connect(bootstrap: String) = KafkaConsumer<String, String>(Properties().apply {
        put("bootstrap.servers", bootstrap); put("group.id", ReservationEvent.CONSUMER_GROUP); put("auto.offset.reset", "earliest")
        put("enable.auto.commit", "false"); put("max.poll.records", "2000")
        put("key.deserializer", StringDeserializer::class.java.name); put("value.deserializer", StringDeserializer::class.java.name)
    })

    private fun serveStatus(stats: WriterStats, healthy: () -> Boolean) {
        val http = HttpServer.create(InetSocketAddress(Env.int("PORT", 8081)), 0)
        http.createContext("/stats") { it.reply(200, JSON.writeValueAsBytes(stats.toMap()), "application/json") }
        http.createContext("/health") { if (healthy()) it.reply(200, "ok".toByteArray()) else it.reply(503, "consumer stalled".toByteArray()) }
        http.start()
    }

    private fun HttpExchange.reply(status: Int, body: ByteArray, type: String = "text/plain") {
        responseHeaders.add("Content-Type", type)
        sendResponseHeaders(status, body.size.toLong())
        responseBody.use { it.write(body) }
    }
}
