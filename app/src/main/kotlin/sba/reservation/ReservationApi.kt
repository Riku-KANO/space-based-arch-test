package sba.reservation

import io.ktor.http.ContentType
import io.ktor.http.HttpStatusCode
import io.ktor.server.application.ApplicationCall
import io.ktor.server.request.receiveText
import io.ktor.server.response.respondText
import io.ktor.server.routing.Route
import io.ktor.server.routing.get
import io.ktor.server.routing.post
import kotlinx.coroutines.CancellationException
import org.slf4j.LoggerFactory
import sba.reservation.ReservationResult.Confirmed
import sba.reservation.ReservationResult.Reason
import sba.reservation.ReservationResult.RequestIdReused
import sba.reservation.ReservationResult.ShowNotFound
import sba.reservation.ReservationResult.SoldOut
import sba.reservation.ReservationResult.Unavailable

private val log = LoggerFactory.getLogger("api")

/** The public HTTP API, identical for A and B. */
fun Route.reservationApi(service: ReservationService, ready: () -> Boolean = { true }) {
    get("/health") {
        if (ready()) call.respondText("ok") else call.respondText("not ready", status = HttpStatusCode.ServiceUnavailable)
    }
    post("/reservations") {
        val req = ReservationRequest.parse(call.receiveText())
        if (req == null) { call.respondError(HttpStatusCode.BadRequest, "bad_request"); return@post }
        val result = try { service.reserve(req) }
            catch (e: CancellationException) { throw e }
            catch (e: Exception) { log.debug("reserve failed", e); Unavailable(Reason.UNAVAILABLE) }
        when (val r = result) {
            is Confirmed -> {
                val replay = if (r.replay) ""","replay":true""" else ""
                call.respondJson("""{"reservationId":"${r.id}","remaining":${r.remaining}$replay}""", HttpStatusCode.Created)
            }
            SoldOut -> call.respondError(HttpStatusCode.Conflict, "sold_out")
            ShowNotFound -> call.respondError(HttpStatusCode.NotFound, "not_found")
            RequestIdReused -> call.respondError(HttpStatusCode.UnprocessableEntity, "request_id_reused")
            is Unavailable -> call.respondError(HttpStatusCode.ServiceUnavailable, r.reason.code)
        }
    }
    get("/shows/{id}") {
        val id = call.parameters["id"]?.toLongOrNull() ?: 0L
        val show = try { service.show(id) }
            catch (e: CancellationException) { throw e }
            catch (e: Exception) { log.debug("show failed", e); call.respondError(HttpStatusCode.ServiceUnavailable, Reason.UNAVAILABLE.code); return@get }
        if (show == null) { call.respondError(HttpStatusCode.NotFound, "not_found"); return@get }
        val capacity = show.capacity?.let { """"capacity":$it,""" } ?: ""
        call.respondJson("""{"showId":${show.showId},$capacity"remaining":${show.remaining}}""")
    }
}

suspend fun ApplicationCall.respondJson(body: String, status: HttpStatusCode = HttpStatusCode.OK) =
    respondText(body, ContentType.Application.Json, status)

private suspend fun ApplicationCall.respondError(status: HttpStatusCode, code: String) =
    respondJson("""{"error":"$code"}""", status)
