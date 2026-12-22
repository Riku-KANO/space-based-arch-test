package sba.pu

import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.withTimeoutOrNull
import org.apache.kafka.clients.producer.KafkaProducer
import org.apache.kafka.clients.producer.Producer
import org.apache.kafka.clients.producer.ProducerRecord
import org.apache.kafka.common.serialization.StringSerializer
import org.slf4j.LoggerFactory
import sba.reservation.ReservationEvent
import java.time.Duration
import java.util.Properties

class EventNotStoredException(message: String, cause: Throwable? = null) : Exception(message, cause)

/** Carries sales from the PU towards the database. */
interface EventPump {
    /** @throws EventNotStoredException when the event is not known to be stored. It may still arrive later. */
    suspend fun publish(event: ReservationEvent)
}

enum class PumpMode {
    /** Wait for the broker's ack before confirming the sale. A confirmed sale survives the loss of the PU. */
    SYNC,
    /** Confirm at once, as in the published measurements: lower latency, but events still in the buffer die with the PU. */
    ASYNC,
    /** Diagnostics only: send nothing. */
    OFF;

    companion object {
        fun parse(s: String): PumpMode = entries.firstOrNull { it.name.equals(s, ignoreCase = true) }
            ?: error("PUMP_MODE must be one of ${entries.joinToString { it.name.lowercase() }}, not '$s'")
    }
}

class KafkaEventPump(
    private val producer: Producer<String, String>,
    private val mode: PumpMode,
    private val ackTimeoutMs: Long,
    private val counters: PuCounters,
) : EventPump, AutoCloseable {

    override suspend fun publish(event: ReservationEvent) {
        counters.pumpSent.incrementAndGet()
        if (mode == PumpMode.OFF) return
        val ack = CompletableDeferred<Exception?>()
        try {
            producer.send(ProducerRecord(ReservationEvent.TOPIC, event.showId.toString(), event.toJson())) { _, e ->
                (if (e == null) counters.pumpAcked else counters.pumpFailed).incrementAndGet()
                ack.complete(e)
            }
        } catch (e: Exception) {
            counters.pumpFailed.incrementAndGet()
            ack.complete(e)
        }
        if (mode == PumpMode.ASYNC) return
        var answered = false
        val error = withTimeoutOrNull(ackTimeoutMs) { ack.await().also { answered = true } }
        if (!answered) throw EventNotStoredException("no ack within $ackTimeoutMs ms")
        if (error != null) throw EventNotStoredException("broker refused the event", error)
    }

    /** Sends what is still buffered. */
    override fun close() = producer.close(Duration.ofSeconds(10))

    companion object {
        private val log = LoggerFactory.getLogger("pump")

        /** Blocks until the topic exists (the writer creates it). */
        fun connect(bootstrap: String, mode: PumpMode, ackTimeoutMs: Long, counters: PuCounters): KafkaEventPump {
            val producer = KafkaProducer<String, String>(Properties().apply {
                put("bootstrap.servers", bootstrap)
                put("acks", "all"); put("enable.idempotence", "true"); put("linger.ms", "5")
                put("max.block.ms", "2000"); put("delivery.timeout.ms", "600000"); put("request.timeout.ms", "10000")
                put("buffer.memory", (128L * 1024 * 1024).toString())
                put("key.serializer", StringSerializer::class.java.name)
                put("value.serializer", StringSerializer::class.java.name)
            })
            while (true) {
                try { producer.partitionsFor(ReservationEvent.TOPIC); break }
                catch (e: Exception) { log.warn("kafka not ready: {}", e.message); Thread.sleep(1000) }
            }
            return KafkaEventPump(producer, mode, ackTimeoutMs, counters)
        }
    }
}
