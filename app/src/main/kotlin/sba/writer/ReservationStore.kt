package sba.writer

import sba.reservation.ReservationEvent
import java.sql.Connection
import java.sql.Timestamp
import javax.sql.DataSource

fun interface ReservationStore {
    /** Stores all events or none, ignoring ids that already exist. Returns how many were new. */
    fun insertNew(events: List<ReservationEvent>): Int
}

class JdbcReservationStore(private val ds: DataSource) : ReservationStore {
    override fun insertNew(events: List<ReservationEvent>): Int = ds.connection.use { c ->
        c.autoCommit = false
        try {
            events.chunked(ROWS_PER_STATEMENT).sumOf { insert(c, it) }.also { c.commit() }
        } catch (e: Exception) {
            try { c.rollback() } catch (_: Exception) {}
            throw e
        }
    }

    private fun insert(c: Connection, rows: List<ReservationEvent>): Int {
        val sql = "INSERT INTO reservations(id, show_id, user_id, qty, created_at) VALUES " +
            rows.joinToString(",") { "(?,?,?,?,?)" } + " ON CONFLICT (id) DO NOTHING"
        return c.prepareStatement(sql).use { ps ->
            var p = 1
            for (e in rows) {
                ps.setObject(p++, e.id); ps.setLong(p++, e.showId); ps.setLong(p++, e.userId); ps.setInt(p++, e.qty)
                ps.setTimestamp(p++, Timestamp(e.soldAtMs))
            }
            ps.executeUpdate()
        }
    }

    private companion object { const val ROWS_PER_STATEMENT = 1000 }
}
