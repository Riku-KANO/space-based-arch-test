package sba.grid

import com.hazelcast.core.ReadOnly
import com.hazelcast.map.EntryProcessor
import com.hazelcast.nio.ObjectDataInput
import com.hazelcast.nio.ObjectDataOutput
import com.hazelcast.nio.serialization.IdentifiedDataSerializable
import java.util.UUID

/** Result codes returned by Reserve as [code, remaining]. */
object ReserveCode {
    const val SOLD = 0L
    const val REPLAY = 1L
    const val SOLD_OUT = 2L
    const val NOT_FOUND = 3L
    const val ID_REUSED = 4L
}

/**
 * Owner-side atomic, idempotent reservation. Runs on the partition thread of the member owning showId;
 * the backup replays it with the same arguments, so it must not read clocks or randomness itself.
 */
class Reserve() : EntryProcessor<Long, Stock, LongArray>, IdentifiedDataSerializable {
    private var qty: Int = 0
    private var id: UUID = UUID(0, 0)
    private var nowMs: Long = 0
    constructor(qty: Int, requestId: UUID, nowMs: Long) : this() { this.qty = qty; id = requestId; this.nowMs = nowMs }

    override fun process(entry: MutableMap.MutableEntry<Long, Stock>): LongArray {
        val s = entry.value ?: return longArrayOf(ReserveCode.NOT_FOUND, -1)
        s.recent[id]?.let { order ->
            if (order.qty != qty) return longArrayOf(ReserveCode.ID_REUSED, s.remaining)
            // Counting the hit is a write on purpose: the answer then also waits for the backup, and a backup that
            // missed the first attempt applies it now. So a replay is only confirmed once both copies have the sale.
            s.dedupHits++
            entry.setValue(s)
            return longArrayOf(ReserveCode.REPLAY, order.remainingAfter)
        }
        if (s.remaining < qty) return longArrayOf(ReserveCode.SOLD_OUT, s.remaining)
        s.remaining -= qty
        s.applied++; s.seats += qty
        s.recent[id] = SoldOrder(s.remaining, nowMs, qty)
        forgetOldOrders(s)
        entry.setValue(s)
        return longArrayOf(ReserveCode.SOLD, s.remaining)
    }

    private fun forgetOldOrders(s: Stock) {
        val it = s.recent.entries.iterator()
        while (it.hasNext()) {
            val old = it.next().value.soldAtMs < nowMs - Dedup.windowMs
            val full = s.recent.size > Dedup.maxIds
            if (!old && !full) break
            if (!old) s.evictedEarly++
            it.remove()
        }
    }

    override fun getFactoryId() = GridTypes.FACTORY_ID
    override fun getClassId() = GridTypes.RESERVE
    override fun writeData(out: ObjectDataOutput) { out.writeInt(qty); out.writeUuid(id); out.writeLong(nowMs) }
    override fun readData(inp: ObjectDataInput) { qty = inp.readInt(); id = inp.readUuid(); nowMs = inp.readLong() }
}

/** Read-only view of a Stock without shipping its id list: [remaining, applied, seats, dedupHits, evictedEarly, ids]. */
class Snapshot : EntryProcessor<Long, Stock, LongArray>, ReadOnly, IdentifiedDataSerializable {
    override fun process(entry: MutableMap.MutableEntry<Long, Stock>): LongArray? {
        val s = entry.value ?: return null
        return longArrayOf(s.remaining, s.applied, s.seats, s.dedupHits, s.evictedEarly, s.recent.size.toLong())
    }
    override fun getBackupProcessor(): EntryProcessor<Long, Stock, LongArray>? = null
    override fun getFactoryId() = GridTypes.FACTORY_ID
    override fun getClassId() = GridTypes.SNAPSHOT
    override fun writeData(out: ObjectDataOutput) {}
    override fun readData(inp: ObjectDataInput) {}
}
