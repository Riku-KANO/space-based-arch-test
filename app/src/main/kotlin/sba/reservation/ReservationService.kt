package sba.reservation

import java.util.UUID

/** What systems A and B have in common. ReservationApi maps it to HTTP, so both answer in exactly the same way. */
interface ReservationService {
    suspend fun reserve(req: ReservationRequest): ReservationResult
    suspend fun show(id: Long): ShowView?
}

data class ShowView(val showId: Long, val remaining: Long, val capacity: Long? = null)

sealed interface ReservationResult {
    /** @param replay the same requestId had already been sold; no seats were taken this time */
    data class Confirmed(val id: UUID, val remaining: Long, val replay: Boolean) : ReservationResult
    data object SoldOut : ReservationResult
    data object ShowNotFound : ReservationResult
    /** The requestId was already used for a different order. */
    data object RequestIdReused : ReservationResult
    /** Not confirmed. The client should send the same requestId again. */
    data class Unavailable(val reason: Reason) : ReservationResult

    enum class Reason(val code: String) {
        UNAVAILABLE("unavailable"),
        /** The seats may or may not have been taken; only a retry with the same requestId can tell. */
        INDETERMINATE("indeterminate"),
        /** This side of a network split has too few members to sell. */
        NO_QUORUM("no_quorum"),
    }
}
