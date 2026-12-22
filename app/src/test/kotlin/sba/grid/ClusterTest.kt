package sba.grid

import com.hazelcast.splitbrainprotection.SplitBrainProtectionException
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import java.util.UUID
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue
import kotlin.test.fail

class ClusterTest {
    @Test fun idsSurviveLossOfTheOwner() = TestCluster("t-failover").use { cluster -> runBlocking {
        val h1 = cluster.start(); val h2 = cluster.start()
        assertEquals(2, h1.cluster.members.size)
        val before = StockGrid(h1).apply { putIfAbsent(1, 100) }
        val ids = List(20) { UUID.randomUUID() }
        ids.forEach { before.reserve(1, 1, it, 1_000) }

        val owner = h1.partitionService.getPartition(1L).owner!!
        val (dead, alive) = if (owner.uuid == h1.cluster.localMember.uuid) h1 to h2 else h2 to h1
        cluster.crash(dead)

        val after = StockGrid(alive)
        ids.forEach { assertTrue((after.reserveRetrying(1, 1, it) as ReserveOutcome.Sold).replay) }   // the backup copy kept the ids
        val s = after.snapshot().getValue(1)
        assertEquals(listOf(80L, 20L, 20L), listOf(s.remaining, s.applied, s.dedupHits))
    } }

    @Test fun tooSmallASideRefusesToSell() = TestCluster("t-quorum", minSize = 2).use { cluster -> runBlocking {
        val grid = StockGrid(cluster.start())
        eventually("a lone member should refuse writes when the minimum is 2") { refused { grid.putIfAbsent(1, 10) } }
        val second = cluster.start()
        eventually("two members should sell") { !refused { grid.putIfAbsent(1, 10); grid.reserve(1, 1, UUID.randomUUID(), 0) } }
        cluster.crash(second)
        eventually("alone again, it should stop selling") { refused { grid.reserve(1, 1, UUID.randomUUID(), 0) } }
    } }

    @Test fun losingAllCopiesIsReported() = TestCluster("t-lost").use { cluster -> runBlocking {
        val survivor = StockGrid(cluster.start())
        var lost = false
        survivor.onDataLost { lost = true }
        val others = List(2) { cluster.start() }
        (1L..100L).forEach { survivor.putIfAbsent(it, 10) }
        others.forEach { cluster.crash(it) }          // owner and backup of some shows die together
        eventually("the survivor should notice the loss") { lost && survivor.size < 100 }
    } }

    private suspend fun refused(write: suspend () -> Unit): Boolean =
        try { write(); false } catch (e: SplitBrainProtectionException) { true }

    private suspend fun eventually(what: String, condition: suspend () -> Boolean) {
        repeat(100) { if (condition()) return; delay(100) }
        fail(what)
    }
}
