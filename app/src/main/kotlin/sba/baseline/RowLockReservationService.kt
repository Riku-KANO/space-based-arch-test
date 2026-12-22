package sba.baseline

import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.sync.Semaphore
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeoutOrNull
import sba.reservation.ReservationRequest
import sba.reservation.ReservationResult
import sba.reservation.ReservationResult.Confirmed
import sba.reservation.ReservationResult.Reason
import sba.reservation.ReservationResult.RequestIdReused
import sba.reservation.ReservationResult.ShowNotFound
import sba.reservation.ReservationResult.SoldOut
import sba.reservation.ReservationResult.Unavailable
import sba.reservation.ReservationService
import sba.reservation.ShowView
import java.sql.Connection
import java.util.UUID
import javax.sql.DataSource

/**
 * One transaction per reservation, serialized per show by `SELECT ... FOR UPDATE`.
 *
 * Every request has a deadline. Without one, requests that queued up while the DB was down were committed after it
 * came back, long after their clients had given up ("ghost" sales: 43,000 seats in scenario 5 of the local report).
 */
class RowLockReservationService(
    private val ds: DataSource,
    workers: Int,
    private val timeoutMs: Long,
) : ReservationService {
    private val slots = Semaphore(workers)   // one per DB connection: the queue is here, where waiting can be cancelled

    override suspend fun reserve(req: ReservationRequest): ReservationResult {
        val deadline = System.nanoTime() + timeoutMs * 1_000_000
        return withDbSlot { reserveInTransaction(req, deadline) } ?: Unavailable(Reason.UNAVAILABLE)
    }

    override suspend fun show(id: Long): ShowView? {
        var found: ShowView? = null
        withDbSlot {
            ds.connection.use { c ->
                c.prepareStatement("SELECT capacity, remaining FROM shows WHERE id=?").use { ps ->
                    ps.setLong(1, id)
                    ps.executeQuery().use { rs -> if (rs.next()) found = ShowView(id, capacity = rs.getLong(1), remaining = rs.getLong(2)) }
                }
            }
        } ?: error("no free DB connection within $timeoutMs ms")
        return found
    }

    /** Runs [block] on an IO thread, or returns null if no slot becomes free in time. */
    private suspend fun <T : Any> withDbSlot(block: () -> T): T? {
        var acquired = false
        try {
            withTimeoutOrNull(timeoutMs) { slots.acquire(); acquired = true }
            if (!acquired) return null
            return withContext(Dispatchers.IO) { block() }
        } finally {
            if (acquired) slots.release()
        }
    }

    private fun reserveInTransaction(req: ReservationRequest, deadline: Long): ReservationResult = ds.connection.use { c ->
        c.autoCommit = false
        try {
            val result = lockAndSell(c, req)
            // Too late to tell the client: do not sell. (Commit is the only step after this check.)
            if (result is Confirmed && !result.replay && System.nanoTime() > deadline) {
                c.rollback()
                Unavailable(Reason.UNAVAILABLE)
            } else {
                if (result is Confirmed && !result.replay) c.commit() else c.rollback()
                result
            }
        } catch (e: Exception) {
            try { c.rollback() } catch (_: Exception) {}
            throw e
        }
    }

    private fun lockAndSell(c: Connection, req: ReservationRequest): ReservationResult {
        val remaining = c.prepareStatement("SELECT remaining FROM shows WHERE id=? FOR UPDATE").use { ps ->
            ps.setLong(1, req.showId)
            ps.executeQuery().use { rs -> if (rs.next()) rs.getLong(1) else null }
        } ?: return ShowNotFound
        // Same requestId already sold (a retry): answer as before without taking seats again.
        // The show row is locked, so a concurrent retry of the same id waits here and then sees the row.
        findOrder(c, req.requestId)?.let { (showId, qty) ->
            return if (showId == req.showId && qty == req.qty) Confirmed(req.requestId, remaining, replay = true) else RequestIdReused
        }
        if (remaining < req.qty) return SoldOut
        c.prepareStatement("UPDATE shows SET remaining = remaining - ? WHERE id=?").use { ps ->
            ps.setInt(1, req.qty); ps.setLong(2, req.showId); ps.executeUpdate()
        }
        c.prepareStatement("INSERT INTO reservations(id, show_id, user_id, qty, created_at) VALUES (?,?,?,?,clock_timestamp())").use { ps ->
            ps.setObject(1, req.requestId); ps.setLong(2, req.showId); ps.setLong(3, req.userId); ps.setInt(4, req.qty); ps.executeUpdate()
        }
        return Confirmed(req.requestId, remaining - req.qty, replay = false)
    }

    private fun findOrder(c: Connection, id: UUID): Pair<Long, Int>? =
        c.prepareStatement("SELECT show_id, qty FROM reservations WHERE id=?").use { ps ->
            ps.setObject(1, id)
            ps.executeQuery().use { rs -> if (rs.next()) rs.getLong(1) to rs.getInt(2) else null }
        }
}
