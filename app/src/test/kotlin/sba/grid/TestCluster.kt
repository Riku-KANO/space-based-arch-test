package sba.grid

import com.hazelcast.core.Hazelcast
import com.hazelcast.core.HazelcastInstance
import com.hazelcast.core.IndeterminateOperationStateException
import kotlinx.coroutines.delay
import java.util.UUID

/** Real embedded Hazelcast members on localhost, with the same config the PU uses. */
class TestCluster(private val name: String, private val minSize: Int = 0) : AutoCloseable {
    val members = mutableListOf<HazelcastInstance>()

    fun start(): HazelcastInstance =
        Hazelcast.newHazelcastInstance(hazelcastConfig(HazelcastSettings(minClusterSize = minSize, clusterName = name))).also { members += it }

    /** A crash: no graceful hand-off. */
    fun crash(hz: HazelcastInstance) = hz.lifecycleService.terminate()

    override fun close() = members.forEach { it.lifecycleService.terminate() }
}

/** What the client does: on "indeterminate" (may or may not have been applied) send the same id again. */
suspend fun StockGrid.reserveRetrying(showId: Long, qty: Int, id: UUID): ReserveOutcome {
    repeat(10) { try { return reserve(showId, qty, id, 1_000) } catch (e: IndeterminateOperationStateException) { delay(200) } }
    error("still indeterminate")
}
