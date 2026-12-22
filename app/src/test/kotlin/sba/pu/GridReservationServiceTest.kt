package sba.pu

import kotlinx.coroutines.runBlocking
import sba.grid.StockGrid
import sba.grid.TestCluster
import sba.reservation.ReservationEvent
import sba.reservation.ReservationRequest
import sba.reservation.ReservationResult.Confirmed
import sba.reservation.ReservationResult.Reason
import sba.reservation.ReservationResult.ShowNotFound
import sba.reservation.ReservationResult.Unavailable
import java.util.UUID
import kotlin.test.AfterTest
import kotlin.test.Test
import kotlin.test.assertEquals

class GridReservationServiceTest {
    private class FakePump : EventPump {
        val stored = mutableListOf<ReservationEvent>()
        var down = false
        override suspend fun publish(event: ReservationEvent) {
            if (down) throw EventNotStoredException("down")
            stored += event
        }
    }

    private val cluster = TestCluster("t-service")
    private val grid = StockGrid(cluster.start()).apply { putIfAbsent(1, 10) }
    private val pump = FakePump()
    private var stockComplete = true
    private val service = GridReservationService(grid, pump, PuCounters(), { stockComplete })
    private fun order(qty: Int = 2, showId: Long = 1) = ReservationRequest(showId, userId = 7, qty, UUID.randomUUID())

    @AfterTest fun stop() = cluster.close()

    @Test fun aSaleIsNotConfirmedBeforeItsEventIsStored() = runBlocking {
        pump.down = true
        assertEquals(Unavailable(Reason.INDETERMINATE), service.reserve(order()))
        assertEquals(8, grid.remaining(1))   // stays taken: the event may still arrive
    }

    /** The PU that took the seats can die before it sends the event. The retry must not confirm a sale nobody recorded. */
    @Test fun aRetryPublishesTheEventAgain() = runBlocking {
        val req = order()
        pump.down = true
        service.reserve(req)
        pump.down = false
        assertEquals(Confirmed(req.requestId, 8, replay = true), service.reserve(req))
        assertEquals(listOf(req.requestId to 2), pump.stored.map { it.id to it.qty })
        assertEquals(8, grid.remaining(1))
    }

    @Test fun aMissingShowIsRetryableWhileStockIsReloading() = runBlocking {
        assertEquals(ShowNotFound, service.reserve(order(showId = 99)))
        stockComplete = false
        assertEquals(Unavailable(Reason.UNAVAILABLE), service.reserve(order(showId = 99)))
    }
}
