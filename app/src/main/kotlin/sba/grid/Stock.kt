package sba.grid

import com.hazelcast.nio.ObjectDataInput
import com.hazelcast.nio.ObjectDataOutput
import com.hazelcast.nio.serialization.DataSerializableFactory
import com.hazelcast.nio.serialization.IdentifiedDataSerializable
import sba.common.Env
import java.util.UUID

/** Limits for the per-show list of recent request ids (see Stock.recent). Must be the same on every member. */
object Dedup {
    val windowMs: Long = Env.long("DEDUP_WINDOW_S", 30) * 1000
    val maxIds: Int = Env.int("DEDUP_MAX", 10_000)
}

/** What an already sold request got. */
class SoldOrder(val remainingAfter: Long, val soldAtMs: Long, val qty: Int)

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
    val recent = LinkedHashMap<UUID, SoldOrder>()

    constructor(remaining: Long) : this() { this.remaining = remaining }

    override fun getFactoryId() = GridTypes.FACTORY_ID
    override fun getClassId() = GridTypes.STOCK
    override fun writeData(out: ObjectDataOutput) {
        out.writeLong(remaining); out.writeLong(applied); out.writeLong(seats); out.writeLong(dedupHits); out.writeLong(evictedEarly)
        out.writeInt(recent.size)
        for ((id, o) in recent) { out.writeUuid(id); out.writeLong(o.remainingAfter); out.writeLong(o.soldAtMs); out.writeInt(o.qty) }
    }
    override fun readData(inp: ObjectDataInput) {
        remaining = inp.readLong(); applied = inp.readLong(); seats = inp.readLong(); dedupHits = inp.readLong(); evictedEarly = inp.readLong()
        recent.clear()
        repeat(inp.readInt()) { recent[inp.readUuid()] = SoldOrder(inp.readLong(), inp.readLong(), inp.readInt()) }
    }
}

object GridTypes : DataSerializableFactory {
    const val FACTORY_ID = 1
    const val RESERVE = 1
    const val STOCK = 2
    const val SNAPSHOT = 3

    override fun create(typeId: Int): IdentifiedDataSerializable = when (typeId) {
        RESERVE -> Reserve()
        STOCK -> Stock()
        SNAPSHOT -> Snapshot()
        else -> error("unknown type $typeId")
    }
}

internal fun ObjectDataOutput.writeUuid(id: UUID) { writeLong(id.mostSignificantBits); writeLong(id.leastSignificantBits) }
internal fun ObjectDataInput.readUuid() = UUID(readLong(), readLong())
