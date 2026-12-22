package sba.grid

import kotlinx.coroutines.runBlocking
import sba.grid.ReserveOutcome.IdReused
import sba.grid.ReserveOutcome.NotFound
import sba.grid.ReserveOutcome.Sold
import sba.grid.ReserveOutcome.SoldOut
import java.util.UUID
import kotlin.test.AfterTest
import kotlin.test.Test
import kotlin.test.assertEquals

class ReserveTest {
    private val cluster = TestCluster("t-reserve")
    private val grid = StockGrid(cluster.start()).apply { putIfAbsent(1, 10) }

    @AfterTest fun stop() = cluster.close()

    @Test fun sameRequestIdTakesSeatsOnce() = runBlocking {
        val a = UUID.randomUUID(); val b = UUID.randomUUID()
        assertEquals(Sold(8, replay = false), grid.reserve(1, 2, a, 1_000))
        assertEquals(Sold(8, replay = true), grid.reserve(1, 2, a, 1_000))    // retry: same answer, no seats taken
        assertEquals(Sold(6, replay = false), grid.reserve(1, 2, b, 1_000))
        assertEquals(SoldOut, grid.reserve(1, 7, UUID.randomUUID(), 1_000))
        assertEquals(StockSnapshot(remaining = 6, applied = 2, seats = 4, dedupHits = 1, evictedEarly = 0, ids = 2), grid.snapshot().getValue(1))
    }

    @Test fun requestIdOfAnotherOrderIsRefused() = runBlocking {
        val id = UUID.randomUUID()
        grid.reserve(1, 2, id, 1_000)
        assertEquals(IdReused, grid.reserve(1, 3, id, 1_000))
        assertEquals(8, grid.remaining(1))
    }

    @Test fun unknownShow() = runBlocking {
        assertEquals(NotFound, grid.reserve(99, 1, UUID.randomUUID(), 1_000))
        assertEquals(null, grid.remaining(99))
    }

    @Test fun idOutsideTheWindowIsForgotten() = runBlocking {
        val id = UUID.randomUUID()
        grid.reserve(1, 1, id, nowMs = 0)
        grid.reserve(1, 1, UUID.randomUUID(), nowMs = Dedup.windowMs + 1)                                // evicts `id`
        assertEquals(Sold(7, replay = false), grid.reserve(1, 1, id, nowMs = Dedup.windowMs + 2))         // a retry this late is a new sale
    }
}
