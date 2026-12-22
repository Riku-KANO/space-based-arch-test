package sba.grid

import com.hazelcast.spi.merge.MergingValue
import kotlin.test.Test
import kotlin.test.assertEquals

class LowerRemainingMergePolicyTest {
    private class Value(val v: Stock?) : MergingValue<Stock> {
        override fun getDeserializedValue(): Stock? = v
        override fun getRawValue(): Any? = v
    }

    @Test fun keepsTheSideWithFewerSeatsLeft() {
        val p = LowerRemainingMergePolicy()
        val many = Stock(100); val few = Stock(40)
        assertEquals(few, p.merge(Value(few), Value(many)))
        assertEquals(few, p.merge(Value(many), Value(few)))
        assertEquals(many, p.merge(Value(many), null))
    }
}
