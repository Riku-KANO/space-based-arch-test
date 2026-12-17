package sba

import com.hazelcast.core.Hazelcast
import com.hazelcast.core.HazelcastInstance
import com.hazelcast.map.IMap
import com.hazelcast.spi.merge.MergingValue
import com.hazelcast.splitbrainprotection.SplitBrainProtectionException
import com.hazelcast.core.IndeterminateOperationStateException
import java.util.UUID
import java.util.concurrent.ExecutionException
import kotlin.test.AfterTest
import kotlin.test.Test
import kotlin.test.assertContentEquals
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertTrue

/** Runs real embedded Hazelcast members on localhost with the same config the PU uses. */
class GridTest {
    private val started = mutableListOf<HazelcastInstance>()
    private fun member(name: String, minSize: Int = 0): HazelcastInstance {
        val cfg = Pu.hzConfig(minSize = minSize, extraProps = null, dns = null, members = listOf("127.0.0.1"))
        cfg.clusterName = name
        return Hazelcast.newHazelcastInstance(cfg).also { started += it }
    }
    private fun stock(h: HazelcastInstance): IMap<Long, Stock> = h.getMap("stock")
    private fun reserve(m: IMap<Long, Stock>, qty: Int, id: UUID, ts: Long = 1_000): LongArray =
        try { m.submitToKey(1L, Reserve(qty, id, ts)).toCompletableFuture().get() }
        catch (e: ExecutionException) { throw e.cause ?: e }

    /** What the client does: on "indeterminate" (may or may not have been applied) send the same id again. */
    private fun reserveRetrying(m: IMap<Long, Stock>, qty: Int, id: UUID): LongArray {
        repeat(10) { try { return reserve(m, qty, id) } catch (e: IndeterminateOperationStateException) { indeterminate++; Thread.sleep(200) } }
        error("still indeterminate")
    }
    private var indeterminate = 0

    @AfterTest fun stop() { started.forEach { runCatching { it.lifecycleService.terminate() } } }

    @Test fun sameRequestIdTakesSeatsOnce() {
        val m = stock(member("t-dedup"))
        m.put(1L, Stock(10))
        val a = UUID.randomUUID(); val b = UUID.randomUUID()
        assertContentEquals(longArrayOf(R.OK, 8), reserve(m, 2, a))
        assertContentEquals(longArrayOf(R.DUP, 8), reserve(m, 2, a))     // retry: same answer, no seats taken
        assertContentEquals(longArrayOf(R.OK, 6), reserve(m, 2, b))
        assertContentEquals(longArrayOf(R.SOLD_OUT, 6), reserve(m, 7, UUID.randomUUID()))
        val s = m.submitToKey(1L, Snapshot()).toCompletableFuture().get()
        assertContentEquals(longArrayOf(6, 2, 4, 1, 0, 2), s)            // remaining, applied, seats, dedupHits, evictedEarly, ids
    }

    @Test fun idsSurviveLossOfTheOwner() {
        val h1 = member("t-failover"); val h2 = member("t-failover")
        assertEquals(2, h1.cluster.members.size)
        val m1 = stock(h1)
        m1.put(1L, Stock(100))
        val ids = List(20) { UUID.randomUUID() }
        ids.forEach { reserve(m1, 1, it) }
        val owner = h1.partitionService.getPartition(1L).owner!!
        val (dead, alive) = if (owner.uuid == h1.cluster.localMember.uuid) h1 to h2 else h2 to h1
        dead.lifecycleService.terminate()                                // crash, no graceful hand-off
        val m = stock(alive)
        ids.forEach { assertEquals(R.DUP, reserveRetrying(m, 1, it)[0]) } // the backup copy kept the ids
        val s = m.submitToKey(1L, Snapshot()).toCompletableFuture().get()
        assertEquals(80, s[0]); assertEquals(20, s[1]); assertEquals(20, s[3])
    }

    @Test fun idOutsideTheWindowIsForgotten() {
        val m = stock(member("t-window"))
        m.put(1L, Stock(10))
        val a = UUID.randomUUID()
        reserve(m, 1, a, ts = 0)
        reserve(m, 1, UUID.randomUUID(), ts = Dedup.windowMs + 1)       // evicts `a`
        assertEquals(R.OK, reserve(m, 1, a, ts = Dedup.windowMs + 2)[0]) // a retry this late is a new sale
    }

    @Test fun minoritySideRejectsWrites() {
        val h1 = member("t-quorum", minSize = 2)
        val m = stock(h1)
        // Alone, below the minimum: writes are refused. (Hazelcast may need a moment to apply the check.)
        var refused = false
        for (i in 0 until 50) {
            try { m.put(1L, Stock(10)) } catch (e: SplitBrainProtectionException) { refused = true; break }
            Thread.sleep(200)
        }
        assertTrue(refused, "a lone member should refuse writes when minimum cluster size is 2")
        member("t-quorum", minSize = 2)
        var ok = false
        for (i in 0 until 50) {
            try { m.put(1L, Stock(10)); reserve(m, 1, UUID.randomUUID()); ok = true; break } catch (e: SplitBrainProtectionException) { Thread.sleep(200) }
        }
        assertTrue(ok, "with 2 members writes should succeed")
        h1.cluster.members.size.let { assertEquals(2, it) }
        assertFailsWith<SplitBrainProtectionException> {
            started[1].lifecycleService.terminate()
            for (i in 0 until 100) { reserve(m, 1, UUID.randomUUID()); Thread.sleep(100) }
        }
    }

    private class MV(val v: Stock?) : MergingValue<Stock> {
        override fun getDeserializedValue(): Stock? = v
        override fun getRawValue(): Any? = v
    }

    @Test fun mergeKeepsFewerSeatsLeft() {
        val p = LowerRemainingMergePolicy()
        val big = Stock(100); val small = Stock(40)
        assertEquals(small, p.merge(MV(small), MV(big)))
        assertEquals(small, p.merge(MV(big), MV(small)))
        assertEquals(big, p.merge(MV(big), null))
    }
}
