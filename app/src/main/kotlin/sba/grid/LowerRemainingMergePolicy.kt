package sba.grid

import com.hazelcast.nio.ObjectDataInput
import com.hazelcast.nio.ObjectDataOutput
import com.hazelcast.spi.merge.MergingValue
import com.hazelcast.spi.merge.SplitBrainMergePolicy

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
