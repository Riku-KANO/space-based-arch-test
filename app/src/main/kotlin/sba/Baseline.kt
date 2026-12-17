package sba

import com.zaxxer.hikari.HikariDataSource
import io.ktor.http.*
import io.ktor.server.engine.*
import io.ktor.server.netty.*
import io.ktor.server.request.*
import io.ktor.server.response.*
import io.ktor.server.routing.*
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.withContext

/** System A: stateless API, every reservation locks the show row in PostgreSQL. */
object Baseline {
    fun run() {
        val ds = Db.pool(Env.int("DB_POOL", 16), "a")
        embeddedServer(Netty, port = Env.int("PORT", 8080), host = "0.0.0.0") {
            routing {
                get("/health") { call.respondText("ok") }
                post("/reservations") {
                    val req = parseReq(call.receiveText())
                    if (req == null) { call.respondText(JSON_BAD, ContentType.Application.Json, HttpStatusCode.BadRequest); return@post }
                    val (st, body) = try { withContext(Dispatchers.IO) { reserve(ds, req) } }
                        catch (e: Exception) { HttpStatusCode.ServiceUnavailable to JSON_UNAVAILABLE }
                    call.respondText(body, ContentType.Application.Json, st)
                }
                get("/shows/{id}") {
                    val id = call.parameters["id"]?.toLongOrNull() ?: 0L
                    val body = try {
                        withContext(Dispatchers.IO) {
                            ds.connection.use { c ->
                                c.prepareStatement("SELECT capacity, remaining FROM shows WHERE id=?").use { ps ->
                                    ps.setLong(1, id)
                                    ps.executeQuery().use { rs -> if (rs.next()) """{"showId":$id,"capacity":${rs.getLong(1)},"remaining":${rs.getLong(2)}}""" else null }
                                }
                            }
                        }
                    } catch (e: Exception) { call.respondText(JSON_UNAVAILABLE, ContentType.Application.Json, HttpStatusCode.ServiceUnavailable); return@get }
                    if (body == null) call.respondText(JSON_NOT_FOUND, ContentType.Application.Json, HttpStatusCode.NotFound)
                    else call.respondText(body, ContentType.Application.Json)
                }
            }
        }.start(wait = true)
    }

    private fun reserve(ds: HikariDataSource, req: ResReq): Pair<HttpStatusCode, String> {
        ds.connection.use { c ->
            c.autoCommit = false
            try {
                val rem = c.prepareStatement("SELECT remaining FROM shows WHERE id=? FOR UPDATE").use { ps ->
                    ps.setLong(1, req.showId)
                    ps.executeQuery().use { rs -> if (rs.next()) rs.getLong(1) else null }
                }
                if (rem == null) { c.rollback(); return HttpStatusCode.NotFound to JSON_NOT_FOUND }
                // Same requestId already sold (a retry): answer as before without taking seats again.
                // The show row is locked, so a concurrent retry of the same id waits here and then sees the row.
                val dup = c.prepareStatement("SELECT 1 FROM reservations WHERE id=?").use { ps ->
                    ps.setObject(1, req.requestId); ps.executeQuery().use { rs -> rs.next() }
                }
                if (dup) { c.rollback(); return HttpStatusCode.Created to """{"reservationId":"${req.requestId}","remaining":$rem,"replay":true}""" }
                if (rem < req.qty) { c.rollback(); return HttpStatusCode.Conflict to JSON_SOLD_OUT }
                c.prepareStatement("UPDATE shows SET remaining = remaining - ? WHERE id=?").use { ps ->
                    ps.setInt(1, req.qty); ps.setLong(2, req.showId); ps.executeUpdate()
                }
                val id = req.requestId
                c.prepareStatement("INSERT INTO reservations(id, show_id, user_id, qty, created_at) VALUES (?,?,?,?,clock_timestamp())").use { ps ->
                    ps.setObject(1, id); ps.setLong(2, req.showId); ps.setLong(3, req.userId); ps.setInt(4, req.qty); ps.executeUpdate()
                }
                c.commit()
                return HttpStatusCode.Created to """{"reservationId":"$id","remaining":${rem - req.qty}}"""
            } catch (e: Exception) {
                try { c.rollback() } catch (_: Exception) {}
                throw e
            }
        }
    }
}
