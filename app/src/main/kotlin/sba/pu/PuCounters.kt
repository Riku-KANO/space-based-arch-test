package sba.pu

import java.util.concurrent.atomic.AtomicLong

/** Per-process counters shown at /admin/stats. They reset when the PU restarts. */
class PuCounters {
    val pumpSent = AtomicLong()        // events handed to the producer (a replayed request sends its event again)
    val pumpAcked = AtomicLong()
    val pumpFailed = AtomicLong()
    val dupReplies = AtomicLong()      // 201 answered from the dedup list
    val indeterminate = AtomicLong()   // the grid could not tell whether the seats were taken
    val unacked = AtomicLong()         // seats taken but the event was not confirmed in time; the client was asked to retry
    val noQuorum = AtomicLong()
    val unavailable = AtomicLong()

    private val all = linkedMapOf(
        "pumpSent" to pumpSent, "pumpAcked" to pumpAcked, "pumpFailed" to pumpFailed, "dupReplies" to dupReplies,
        "indeterminate" to indeterminate, "unacked" to unacked, "noQuorum" to noQuorum, "unavailable" to unavailable,
    )
    fun toMap(): Map<String, Long> = all.mapValues { it.value.get() }
    fun reset() = all.values.forEach { it.set(0) }
}
