package sba.pu

import org.apache.kafka.clients.admin.AdminClient
import org.apache.kafka.clients.admin.OffsetSpec
import org.apache.kafka.common.TopicPartition
import org.slf4j.LoggerFactory
import sba.reservation.ReservationEvent
import java.util.concurrent.TimeUnit

class WriterBehindException(message: String) : Exception(message)

/** Tells whether the database already holds every sale that is in the pump. */
fun interface WriterProgress {
    /** @throws WriterBehindException if events are still waiting (or that cannot be determined) after [timeoutMs] */
    fun awaitCaughtUp(timeoutMs: Long)
}

/** Reads the lag of the writer's consumer group. */
class KafkaWriterProgress(private val bootstrap: String) : WriterProgress {
    private val log = LoggerFactory.getLogger("writer-progress")

    override fun awaitCaughtUp(timeoutMs: Long) {
        val t0 = System.currentTimeMillis()
        AdminClient.create(mapOf<String, Any>("bootstrap.servers" to bootstrap, "request.timeout.ms" to 5000)).use { admin ->
            var zeros = 0   // two in a row, so that events another PU is just sending are seen
            var last = "unknown"
            while (System.currentTimeMillis() - t0 < timeoutMs) {
                try {
                    val lag = lag(admin)
                    last = lag.toString()
                    zeros = if (lag == 0L) zeros + 1 else 0
                    if (zeros == 2) return
                    if (lag > 0) log.info("waiting for the writer before loading stock: lag={}", lag)
                } catch (e: Exception) {
                    zeros = 0
                    log.warn("lag check failed: {}", e.toString())
                }
                Thread.sleep(if (zeros > 0) 300 else 1000)
            }
            throw WriterBehindException("writer still behind after $timeoutMs ms (lag=$last)")
        }
    }

    private fun lag(admin: AdminClient): Long {
        val topic = ReservationEvent.TOPIC
        val desc = admin.describeTopics(listOf(topic)).allTopicNames().get(5, TimeUnit.SECONDS).getValue(topic)
        val parts = desc.partitions().map { TopicPartition(topic, it.partition()) }
        val ends = admin.listOffsets(parts.associateWith { OffsetSpec.latest() }).all().get(5, TimeUnit.SECONDS)
        val starts = admin.listOffsets(parts.associateWith { OffsetSpec.earliest() }).all().get(5, TimeUnit.SECONDS)
        val done = admin.listConsumerGroupOffsets(ReservationEvent.CONSUMER_GROUP).partitionsToOffsetAndMetadata().get(5, TimeUnit.SECONDS)
        // No committed offset: the writer will start at the earliest event still kept.
        return parts.sumOf { (ends.getValue(it).offset() - (done[it]?.offset() ?: starts.getValue(it).offset())).coerceAtLeast(0L) }
    }
}
