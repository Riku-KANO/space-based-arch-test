package sba

import com.hazelcast.core.ReadOnly
import com.hazelcast.map.EntryProcessor
import com.hazelcast.nio.ObjectDataInput
import com.hazelcast.nio.ObjectDataOutput
import com.hazelcast.nio.serialization.DataSerializable
import com.hazelcast.nio.serialization.DataSerializableFactory
import com.hazelcast.nio.serialization.IdentifiedDataSerializable
import com.hazelcast.spi.merge.MergingValue
import com.hazelcast.spi.merge.SplitBrainMergePolicy
import java.util.UUID

/** Limits for the per-show list of recent request ids (see Stock.recent). */
object Dedup {
    val windowMs: Long = (System.getenv("DEDUP_WINDOW_S")?.toLong() ?: 30L) * 1000
    val maxIds: Int = System.getenv("DEDUP_MAX")?.toInt() ?: 10_000
}

/**
 * Value of the "stock" map: seats left for one show, plus the ids of recent successful requests,
 * so that a retried or re-executed Reserve with the same id does not take seats twice.
 * The counters travel with the value (the backup replays the same processor), so they survive a member loss.
 */
class Stock() : IdentifiedDataSerializable {
    var remaining: Long = 0
    var applied: Long = 0        // successful, first-time reservations
    var seats: Long = 0          // seats taken by them
    var dedupHits: Long = 0      // requests answered from `recent` instead of taking seats again
    var evictedEarly: Long = 0   // ids dropped before the time window because the list was full
    val recent = LinkedHashMap<UUID, LongArray>()   // id -> [remaining after it, ts]

    constructor(rem: Long) : this() { remaining = rem }

    override fun getFactoryId() = 1
    override fun getClassId() = 2
    override fun writeData(out: ObjectDataOutput) {
        out.writeLong(remaining); out.writeLong(applied); out.writeLong(seats); out.writeLong(dedupHits); out.writeLong(evictedEarly)
        out.writeInt(recent.size)
        for ((k, v) in recent) { out.writeLong(k.mostSignificantBits); out.writeLong(k.leastSignificantBits); out.writeLong(v[0]); out.writeLong(v[1]) }
    }
    override fun readData(inp: ObjectDataInput) {
        remaining = inp.readLong(); applied = inp.readLong(); seats = inp.readLong(); dedupHits = inp.readLong(); evictedEarly = inp.readLong()
        recent.clear()
        repeat(inp.readInt()) { recent[UUID(inp.readLong(), inp.readLong())] = longArrayOf(inp.readLong(), inp.readLong()) }
    }
}

/** Result codes returned by Reserve as [code, remaining]. */
object R { const val OK = 0L; const val DUP = 1L; const val SOLD_OUT = 2L; const val NOT_FOUND = 3L }

/**
 * Owner-side atomic, idempotent reservation. Runs on the partition thread of the member owning showId;
 * the backup replays it with the same arguments, so it must not read clocks or randomness itself.
 */
class Reserve() : EntryProcessor<Long, Stock, LongArray>, IdentifiedDataSerializable {
    var qty: Int = 0
    var id: UUID = UUID(0, 0)
    var ts: Long = 0
    constructor(q: Int, requestId: UUID, nowMs: Long) : this() { qty = q; id = requestId; ts = nowMs }

    override fun process(entry: MutableMap.MutableEntry<Long, Stock>): LongArray {
        val s = entry.value ?: return longArrayOf(R.NOT_FOUND, -1)
        s.recent[id]?.let { prev ->
            s.dedupHits++
            entry.setValue(s)
            return longArrayOf(R.DUP, prev[0])
        }
        if (s.remaining < qty) return longArrayOf(R.SOLD_OUT, s.remaining)
        s.remaining -= qty
        s.applied++; s.seats += qty
        s.recent[id] = longArrayOf(s.remaining, ts)
        val it = s.recent.entries.iterator()
        while (it.hasNext()) {
            val e = it.next()
            val old = e.value[1] < ts - Dedup.windowMs
            val full = s.recent.size > Dedup.maxIds
            if (!old && !full) break
            if (!old) s.evictedEarly++
            it.remove()
        }
        entry.setValue(s)
        return longArrayOf(R.OK, s.remaining)
    }
    override fun getFactoryId() = 1
    override fun getClassId() = 1
    override fun writeData(out: ObjectDataOutput) {
        out.writeInt(qty); out.writeLong(id.mostSignificantBits); out.writeLong(id.leastSignificantBits); out.writeLong(ts)
    }
    override fun readData(inp: ObjectDataInput) { qty = inp.readInt(); id = UUID(inp.readLong(), inp.readLong()); ts = inp.readLong() }
}

/** Read-only view of a Stock without shipping its id list: [remaining, applied, seats, dedupHits, evictedEarly, ids]. */
class Snapshot : EntryProcessor<Long, Stock, LongArray>, ReadOnly, IdentifiedDataSerializable {
    override fun process(entry: MutableMap.MutableEntry<Long, Stock>): LongArray? {
        val s = entry.value ?: return null
        return longArrayOf(s.remaining, s.applied, s.seats, s.dedupHits, s.evictedEarly, s.recent.size.toLong())
    }
    override fun getBackupProcessor(): EntryProcessor<Long, Stock, LongArray>? = null
    override fun getFactoryId() = 1
    override fun getClassId() = 3
    override fun writeData(out: ObjectDataOutput) {}
    override fun readData(inp: ObjectDataInput) {}
}

object SbaFactory : DataSerializableFactory {
    override fun create(typeId: Int): IdentifiedDataSerializable = when (typeId) {
        1 -> Reserve(); 2 -> Stock(); 3 -> Snapshot()
        else -> error("unknown type $typeId")
    }
}

/**
 * Split-brain merge for "stock": after a partition heals, keep the side with FEWER seats left.
 * With split-brain protection on, only the majority side could sell, so this keeps its value.
 * Without protection both sides may have sold; this still never hands back seats one side already sold.
 */
class LowerRemainingMergePolicy : SplitBrainMergePolicy<Stock, MergingValue<Stock>, Any> {
    override fun merge(mergingValue: MergingValue<Stock>, existingValue: MergingValue<Stock>?): Any? {
        if (existingValue == null) return mergingValue.rawValue
        val m = mergingValue.deserializedValue
        val e = existingValue.deserializedValue
        if (m == null) return existingValue.rawValue
        if (e == null) return mergingValue.rawValue
        return if (m.remaining < e.remaining) mergingValue.rawValue else existingValue.rawValue
    }
    override fun writeData(out: ObjectDataOutput) {}
    override fun readData(inp: ObjectDataInput) {}
}
