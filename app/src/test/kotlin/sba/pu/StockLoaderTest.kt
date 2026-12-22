package sba.pu

import kotlinx.coroutines.runBlocking
import sba.grid.StockGrid
import sba.grid.TestCluster
import java.util.UUID
import kotlin.test.AfterTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith

class StockLoaderTest {
    private class FakeCatalog(var seats: Map<Long, Long>) : ShowCatalog {
        override fun showIds() = seats.keys
        override fun remainingSeats() = seats
    }

    private val cluster = TestCluster("t-loader")
    private val grid = StockGrid(cluster.start())
    private val db = FakeCatalog(mapOf(1L to 100L, 2L to 50L))
    private var behind = false
    private val loader = StockLoader(grid, db, { if (behind) throw WriterBehindException("lag=1") }, waitMs = 0)

    @AfterTest fun stop() = cluster.close()

    /** The DB still shows seats as free whose sale is only in the pump. */
    @Test fun nothingIsLoadedWhileTheWriterIsBehind() {
        behind = true
        assertFailsWith<WriterBehindException> { loader.fillMissing() }
        assertFailsWith<WriterBehindException> { loader.reload() }
        assertEquals(0, grid.size)
    }

    @Test fun fillMissingKeepsLiveValues() = runBlocking {
        grid.putIfAbsent(1, 100)
        grid.reserve(1, 4, UUID.randomUUID(), 0)
        assertEquals(1, loader.fillMissing())
        assertEquals(listOf(96L, 50L), listOf(grid.remaining(1), grid.remaining(2)))
    }

    @Test fun aFullGridDoesNotNeedTheWriter() {
        db.seats.forEach { (id, n) -> grid.putIfAbsent(id, n) }
        behind = true
        assertEquals(0, loader.fillMissing())
    }

    @Test fun reloadReplacesEverything() = runBlocking {
        grid.putIfAbsent(1, 7); grid.putIfAbsent(3, 7)
        loader.reload()
        assertEquals(mapOf(1L to 100L, 2L to 50L), grid.snapshot().mapValues { it.value.remaining })
    }
}
