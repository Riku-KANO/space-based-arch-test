package sba.writer

import org.apache.kafka.clients.consumer.Consumer
import org.apache.kafka.clients.consumer.ConsumerRecord
import org.apache.kafka.clients.consumer.ConsumerRecords
import org.slf4j.LoggerFactory
import sba.reservation.ReservationEvent
import java.time.Duration

/**
 * Moves events from the topic to the store, at least once.
 *
 * A failed batch is rewound and read again on the next poll. The loop never waits inside a batch: a consumer that does
 * not poll for five minutes is thrown out of its group, and a long DB outage would end the writer for good.
 */
class EventConsumer(
    private val consumer: Consumer<String, String>,
    private val store: ReservationStore,
    private val stats: WriterStats,
    private val retryDelayMs: Long = 500,
) {
    private val log = LoggerFactory.getLogger("writer")

    @Volatile var lastPollAt: Long = System.currentTimeMillis()
        private set

    fun pollOnce(timeout: Duration = Duration.ofMillis(100)) {
        val records = consumer.poll(timeout)
        lastPollAt = System.currentTimeMillis()
        if (records.isEmpty) return
        val events = records.mapNotNull(::decode)
        val inserted = try {
            if (events.isEmpty()) 0 else store.insertNew(events)
        } catch (e: Exception) {
            stats.dbErrors.incrementAndGet()
            log.warn("db write failed, will retry {} events: {}", events.size, e.message)
            rewind(records)
            Thread.sleep(retryDelayMs)
            return
        }
        stats.inserted.addAndGet(inserted.toLong())
        stats.duplicates.addAndGet((events.size - inserted).toLong())
        events.lastOrNull()?.let { stats.lastLagMs.set(System.currentTimeMillis() - it.soldAtMs) }
        consumer.commitSync()   // if this throws, the process restarts and stores the batch again, which changes nothing
        stats.consumed.addAndGet(records.count().toLong())
        stats.malformed.addAndGet((records.count() - events.size).toLong())
    }

    /** An event that cannot be read will not get better by retrying, and must not block the ones behind it. */
    private fun decode(r: ConsumerRecord<String, String>): ReservationEvent? = try {
        ReservationEvent.fromJson(r.value())
    } catch (e: IllegalArgumentException) {
        log.error("skipping malformed event at {}-{}@{}: {} payload={}", r.topic(), r.partition(), r.offset(), e.message, r.value()?.take(500))
        null
    }

    private fun rewind(records: ConsumerRecords<String, String>) =
        records.partitions().forEach { tp -> consumer.seek(tp, records.records(tp).first().offset()) }
}
