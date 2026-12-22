package sba.writer

import org.apache.kafka.clients.consumer.ConsumerRecord
import org.apache.kafka.clients.consumer.MockConsumer
import org.apache.kafka.common.TopicPartition
import sba.reservation.ReservationEvent
import java.time.Duration
import java.util.UUID
import kotlin.test.Test
import kotlin.test.assertEquals

class EventConsumerTest {
    private val partition = TopicPartition(ReservationEvent.TOPIC, 0)
    private val kafka = MockConsumer<String, String>("earliest").apply {
        assign(listOf(partition))
        updateBeginningOffsets(mapOf(partition to 0L))
    }
    private val db = LinkedHashSet<UUID>()
    private var dbDown = false
    private val stats = WriterStats()
    private val loop = EventConsumer(kafka, { events ->
        if (dbDown) throw java.sql.SQLException("connection refused")
        events.count { db.add(it.id) }
    }, stats, retryDelayMs = 0)
    private var nextOffset = 0L

    private fun send(payload: String) { kafka.addRecord(ConsumerRecord(partition.topic(), partition.partition(), nextOffset++, "1", payload)) }
    private fun sale() = ReservationEvent(UUID.randomUUID(), 1, 7, 2, 1_000).also { send(it.toJson()) }
    private fun poll() = loop.pollOnce(Duration.ZERO)
    private fun committed() = kafka.committed(setOf(partition))[partition]?.offset()

    @Test fun storesThenCommits() {
        val e = sale()
        poll()
        assertEquals(setOf(e.id), db.toSet())
        assertEquals(1, committed())
        assertEquals(listOf(1L, 1L, 0L), listOf(stats.consumed.get(), stats.inserted.get(), stats.duplicates.get()))
    }

    /** Each failed attempt returns to poll(), so an outage of any length does not cost the consumer its group membership. */
    @Test fun keepsPollingWhileTheDatabaseIsDown() {
        dbDown = true
        val e = sale()
        repeat(3) {
            poll()
            assertEquals(0, kafka.position(partition))
            assertEquals(null, committed())
            nextOffset = 0; send(e.toJson())   // MockConsumer drops polled records; a broker would serve them again from here
        }
        assertEquals(3, stats.dbErrors.get())
        dbDown = false
        poll()
        assertEquals(setOf(e.id), db.toSet())
        assertEquals(1, stats.consumed.get())
    }

    @Test fun aMalformedEventDoesNotBlockTheOthers() {
        send("not json"); send("""{"id":"x"}""")
        val e = sale()
        poll()
        assertEquals(setOf(e.id), db.toSet())
        assertEquals(3, committed())
        assertEquals(2, stats.malformed.get())
    }

    @Test fun theSameEventTwiceIsOneRow() {
        val e = sale(); send(e.toJson())
        poll()
        assertEquals(1, db.size)
        assertEquals(1, stats.duplicates.get())
    }
}
