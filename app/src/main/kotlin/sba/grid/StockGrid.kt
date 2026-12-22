package sba.grid

import com.hazelcast.core.HazelcastInstance
import com.hazelcast.map.IMap
import com.hazelcast.map.listener.MapPartitionLostListener
import kotlinx.coroutines.future.await
import java.util.UUID

sealed interface ReserveOutcome {
    data class Sold(val remaining: Long, val replay: Boolean) : ReserveOutcome
    data object SoldOut : ReserveOutcome
    data object NotFound : ReserveOutcome
    data object IdReused : ReserveOutcome
}

data class StockSnapshot(val remaining: Long, val applied: Long, val seats: Long, val dedupHits: Long, val evictedEarly: Long, val ids: Long) {
    companion object { fun of(a: LongArray) = StockSnapshot(a[0], a[1], a[2], a[3], a[4], a[5]) }
}

/** Typed access to the "stock" map: showId -> Stock. */
class StockGrid(private val hz: HazelcastInstance) {
    private val map: IMap<Long, Stock> = hz.getMap(MAP)

    val memberCount: Int get() = hz.cluster.members.size
    val size: Int get() = map.size

    /** nowMs is taken by the caller: owner and backup must see the same value. */
    suspend fun reserve(showId: Long, qty: Int, requestId: UUID, nowMs: Long): ReserveOutcome {
        val (code, remaining) = map.submitToKey(showId, Reserve(qty, requestId, nowMs)).await()
        return when (code) {
            ReserveCode.SOLD -> ReserveOutcome.Sold(remaining, replay = false)
            ReserveCode.REPLAY -> ReserveOutcome.Sold(remaining, replay = true)
            ReserveCode.SOLD_OUT -> ReserveOutcome.SoldOut
            ReserveCode.NOT_FOUND -> ReserveOutcome.NotFound
            ReserveCode.ID_REUSED -> ReserveOutcome.IdReused
            else -> error("unknown reserve code $code")
        }
    }

    suspend fun remaining(showId: Long): Long? = map.submitToKey(showId, Snapshot()).await()?.let { StockSnapshot.of(it).remaining }

    // The calls below block; keep them off the request threads.
    fun snapshot(): Map<Long, StockSnapshot> = map.executeOnEntries(Snapshot()).mapValues { StockSnapshot.of(it.value) }
    fun showIds(): Set<Long> = map.keys.toHashSet()
    fun putIfAbsent(showId: Long, remaining: Long): Boolean = map.putIfAbsent(showId, Stock(remaining)) == null
    fun replaceAll(remaining: Map<Long, Long>) {
        (showIds() - remaining.keys).forEach { map.delete(it) }
        map.putAll(remaining.mapValues { Stock(it.value) })
    }

    /** Called on every member when all copies of a partition are gone (more members lost at once than there are backups). */
    fun onDataLost(action: () -> Unit) { map.addPartitionLostListener(MapPartitionLostListener { action() }) }

    companion object { const val MAP = "stock" }
}
