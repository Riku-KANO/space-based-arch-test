package sba.reservation

import sba.common.JSON
import java.util.UUID

/** requestId is chosen by the client and reused on retries; it becomes the reservation id (one sale per id). */
data class ReservationRequest(val showId: Long, val userId: Long, val qty: Int, val requestId: UUID) {
    companion object {
        const val MAX_QTY = 4

        /** Null when the body is not a valid request. A missing requestId gets a random one, so such a request cannot be retried safely. */
        fun parse(body: String): ReservationRequest? = try {
            val n = JSON.readTree(body)
            val id = n["requestId"]?.takeIf { !it.isNull }?.asText()?.let { UUID.fromString(it) } ?: UUID.randomUUID()
            ReservationRequest(n["showId"].asLong(), n["userId"].asLong(), n["qty"].asInt(), id)
                .takeIf { it.qty in 1..MAX_QTY && it.showId > 0 }
        } catch (e: Exception) { null }
    }
}
