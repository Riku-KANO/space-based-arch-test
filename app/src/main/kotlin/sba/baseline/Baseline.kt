package sba.baseline

import io.ktor.server.engine.embeddedServer
import io.ktor.server.netty.Netty
import io.ktor.server.routing.routing
import sba.common.Database
import sba.common.Env
import sba.reservation.reservationApi

/** System A: stateless API, every reservation locks the show row in PostgreSQL. */
object Baseline {
    fun run() {
        val poolSize = Env.int("DB_POOL", 16)
        val timeoutMs = Env.long("REQUEST_TIMEOUT_MS", 4000)   // shorter than the clients' own timeout (k6: 5 s)
        val ds = Database.pool(poolSize, "a", statementTimeoutMs = timeoutMs, socketTimeoutS = 10)
        val service = RowLockReservationService(ds, workers = poolSize, timeoutMs = timeoutMs)
        embeddedServer(Netty, port = Env.int("PORT", 8080), host = "0.0.0.0") {
            routing { reservationApi(service) }
        }.start(wait = true)
    }
}
