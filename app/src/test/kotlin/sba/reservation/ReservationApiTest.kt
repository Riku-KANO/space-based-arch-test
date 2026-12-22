package sba.reservation

import io.ktor.client.request.get
import io.ktor.client.request.post
import io.ktor.client.request.setBody
import io.ktor.client.statement.bodyAsText
import io.ktor.server.routing.routing
import io.ktor.server.testing.testApplication
import java.util.UUID
import kotlin.test.Test
import kotlin.test.assertEquals

/** Fixes the wire format: k6 and the benchmark scripts match on these exact strings. */
class ReservationApiTest {
    private val id = UUID.fromString("00000000-0000-4000-8000-000000000001")
    private val order = """{"requestId":"$id","showId":1,"userId":7,"qty":2}"""

    private fun answerTo(body: String, result: () -> ReservationResult): Pair<Int, String> {
        lateinit var answer: Pair<Int, String>
        testApplication {
            routing { reservationApi(object : ReservationService {
                override suspend fun reserve(req: ReservationRequest) = result()
                override suspend fun show(id: Long): ShowView? = null
            }) }
            val r = client.post("/reservations") { setBody(body) }
            answer = r.status.value to r.bodyAsText()
        }
        return answer
    }

    @Test fun results() {
        val expected = mapOf(
            ReservationResult.Confirmed(id, 8, replay = false) to (201 to """{"reservationId":"$id","remaining":8}"""),
            ReservationResult.Confirmed(id, 8, replay = true) to (201 to """{"reservationId":"$id","remaining":8,"replay":true}"""),
            ReservationResult.SoldOut to (409 to """{"error":"sold_out"}"""),
            ReservationResult.ShowNotFound to (404 to """{"error":"not_found"}"""),
            ReservationResult.RequestIdReused to (422 to """{"error":"request_id_reused"}"""),
            ReservationResult.Unavailable(ReservationResult.Reason.INDETERMINATE) to (503 to """{"error":"indeterminate"}"""),
            ReservationResult.Unavailable(ReservationResult.Reason.NO_QUORUM) to (503 to """{"error":"no_quorum"}"""),
        )
        for ((result, answer) in expected) assertEquals(answer, answerTo(order) { result })
        assertEquals(503 to """{"error":"unavailable"}""", answerTo(order) { error("db down") })
    }

    @Test fun badRequests() {
        for (body in listOf("", "{}", """{"showId":1,"userId":7,"qty":5}""", """{"showId":0,"userId":7,"qty":1}""", """{"requestId":"x","showId":1,"userId":7,"qty":1}"""))
            assertEquals(400 to """{"error":"bad_request"}""", answerTo(body) { error("must not be called") })
    }

    @Test fun showAndHealth() = testApplication {
        var ready = false
        routing { reservationApi(object : ReservationService {
            override suspend fun reserve(req: ReservationRequest) = error("unused")
            override suspend fun show(id: Long) = when (id) { 1L -> ShowView(1, 5); 2L -> ShowView(2, 5, capacity = 9); 3L -> error("down"); else -> null }
        }) { ready } }
        suspend fun get(path: String) = client.get(path).let { it.status.value to it.bodyAsText() }
        assertEquals(200 to """{"showId":1,"remaining":5}""", get("/shows/1"))
        assertEquals(200 to """{"showId":2,"capacity":9,"remaining":5}""", get("/shows/2"))
        assertEquals(503, get("/shows/3").first)
        assertEquals(404, get("/shows/4").first)
        assertEquals(503, get("/health").first)
        ready = true
        assertEquals(200 to "ok", get("/health"))
    }
}
