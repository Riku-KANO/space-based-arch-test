package sba.reservation

import sba.common.JSON
import java.util.UUID

/** Message on the data pump (PU -> Kafka topic -> writer). The id is the primary key in the DB, so sending it twice is harmless. */
data class ReservationEvent(val id: UUID, val showId: Long, val userId: Long, val qty: Int, val soldAtMs: Long) {
    fun toJson(): String = """{"id":"$id","showId":$showId,"userId":$userId,"qty":$qty,"ts":$soldAtMs}"""

    companion object {
        const val TOPIC = "reservations"
        const val PARTITIONS = 6
        const val CONSUMER_GROUP = "writer"

        /** @throws IllegalArgumentException when the payload is not a complete event */
        fun fromJson(payload: String): ReservationEvent {
            val n = try { JSON.readTree(payload) } catch (e: Exception) { throw IllegalArgumentException("not JSON", e) }
            fun long(field: String): Long {
                val v = n?.get(field)
                require(v != null && v.isIntegralNumber && v.canConvertToLong()) { "missing or invalid '$field'" }
                return v.asLong()
            }
            val id = UUID.fromString(requireNotNull(n?.get("id")?.takeIf { it.isTextual }?.asText()) { "missing 'id'" })
            val qty = long("qty")
            require(qty in 1..ReservationRequest.MAX_QTY) { "qty out of range: $qty" }
            return ReservationEvent(id, long("showId"), long("userId"), qty.toInt(), long("ts"))
        }
    }
}
