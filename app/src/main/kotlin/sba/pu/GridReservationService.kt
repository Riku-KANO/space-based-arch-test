package sba.pu

import com.hazelcast.core.IndeterminateOperationStateException
import com.hazelcast.splitbrainprotection.SplitBrainProtectionException
import kotlinx.coroutines.CancellationException
import sba.grid.ReserveOutcome
import sba.grid.StockGrid
import sba.reservation.ReservationEvent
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

/**
 * Takes the seats in the grid, then hands the sale to the data pump, and only then confirms it.
 *
 * Nothing makes those two steps atomic, so a PU can die between them. What closes the gap is the retry: the client
 * sends the same requestId again, the grid answers "already sold", and the event is published AGAIN, because the PU
 * that took the seats may never have sent it. The writer ignores ids it already stored.
 */
class GridReservationService(
    private val grid: StockGrid,
    private val pump: EventPump,
    private val counters: PuCounters,
    private val stockComplete: () -> Boolean = { true },
    private val clock: () -> Long = System::currentTimeMillis,
) : ReservationService {

    override suspend fun reserve(req: ReservationRequest): ReservationResult {
        val now = clock()
        val outcome = try {
            grid.reserve(req.showId, req.qty, req.requestId, now)
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            return Unavailable(reasonFor(e))
        }
        return when (outcome) {
            ReserveOutcome.SoldOut -> SoldOut
            ReserveOutcome.IdReused -> RequestIdReused
            // After losing a partition the show exists but its stock is being reloaded: "try again", not "no such show".
            ReserveOutcome.NotFound -> if (stockComplete()) ShowNotFound else Unavailable(Reason.UNAVAILABLE)
            is ReserveOutcome.Sold -> confirm(req, outcome, now)
        }
    }

    private suspend fun confirm(req: ReservationRequest, sold: ReserveOutcome.Sold, now: Long): ReservationResult {
        if (sold.replay) counters.dupReplies.incrementAndGet()
        try {
            pump.publish(ReservationEvent(req.requestId, req.showId, req.userId, req.qty, now))
        } catch (e: EventNotStoredException) {
            // The seats stay taken. Giving them back could oversell, because the event may still reach the DB.
            counters.unacked.incrementAndGet()
            return Unavailable(Reason.INDETERMINATE)
        }
        return Confirmed(req.requestId, sold.remaining, sold.replay)
    }

    override suspend fun show(id: Long): ShowView? = grid.remaining(id)?.let { ShowView(id, it) }

    private fun reasonFor(e: Throwable): Reason {
        val causes = generateSequence(e) { it.cause }.take(20).toList()
        return when {
            causes.any { it is IndeterminateOperationStateException } -> { counters.indeterminate.incrementAndGet(); Reason.INDETERMINATE }
            causes.any { it is SplitBrainProtectionException } -> { counters.noQuorum.incrementAndGet(); Reason.NO_QUORUM }
            else -> { counters.unavailable.incrementAndGet(); Reason.UNAVAILABLE }
        }
    }
}
