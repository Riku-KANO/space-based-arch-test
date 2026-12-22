package sba.writer

import java.util.concurrent.atomic.AtomicLong

class WriterStats {
    val consumed = AtomicLong()     // events stored and committed, each counted once
    val inserted = AtomicLong()
    val duplicates = AtomicLong()   // ids that were already in the DB
    val malformed = AtomicLong()    // skipped events; see the log for their payload
    val dbErrors = AtomicLong()
    val lastLagMs = AtomicLong()    // sale -> DB, for the newest event of the last batch

    fun toMap(): Map<String, Long> = linkedMapOf(
        "consumed" to consumed.get(), "inserted" to inserted.get(), "duplicates" to duplicates.get(),
        "malformed" to malformed.get(), "dbErrors" to dbErrors.get(), "lastLagMs" to lastLagMs.get(),
    )
}
