package sba.pu

import kotlinx.coroutines.CoroutineStart
import kotlinx.coroutines.async
import kotlinx.coroutines.runBlocking
import org.apache.kafka.clients.producer.MockProducer
import org.apache.kafka.common.serialization.StringSerializer
import sba.reservation.ReservationEvent
import java.util.UUID
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse

class KafkaEventPumpTest {
    private val broker = MockProducer(false, null, StringSerializer(), StringSerializer())
    private val counters = PuCounters()
    private val event = ReservationEvent(UUID.randomUUID(), 1, 7, 2, 1_000)
    private fun pump(mode: PumpMode, timeoutMs: Long = 5_000) = KafkaEventPump(broker, mode, timeoutMs, counters)

    @Test fun syncWaitsForTheAck() = runBlocking {
        val publishing = async(start = CoroutineStart.UNDISPATCHED) { pump(PumpMode.SYNC).publish(event) }
        assertFalse(publishing.isCompleted)
        broker.completeNext()
        publishing.await()
        assertEquals(1, counters.pumpAcked.get())
    }

    @Test fun syncReportsMissingAcks() = runBlocking {
        assertFailsWith<EventNotStoredException> { pump(PumpMode.SYNC, timeoutMs = 50).publish(event) }
        val refused = async(start = CoroutineStart.UNDISPATCHED) { runCatching { pump(PumpMode.SYNC).publish(event) } }
        broker.completeNext()                                      // the first one, too late
        broker.errorNext(IllegalStateException("refused"))
        assertFailsWith<EventNotStoredException> { refused.await().getOrThrow() }
        Unit
    }

    @Test fun asyncDoesNotWait() = runBlocking {
        pump(PumpMode.ASYNC).publish(event)
        assertEquals(1, broker.history().size)
    }

    @Test fun offSendsNothing() = runBlocking {
        pump(PumpMode.OFF).publish(event)
        assertEquals(0, broker.history().size)
    }

    @Test fun unknownModeIsAnError() { assertFailsWith<IllegalStateException> { PumpMode.parse("on") } }
}
