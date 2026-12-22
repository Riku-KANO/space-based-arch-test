package sba.pu

import io.ktor.http.HttpStatusCode
import io.ktor.server.response.respondText
import io.ktor.server.routing.Route
import io.ktor.server.routing.get
import io.ktor.server.routing.post
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.withContext
import sba.common.JSON
import sba.grid.StockGrid
import sba.reservation.respondJson

/** For the benchmark scripts and operators. No authentication: the router must not expose /admin. */
fun Route.adminApi(grid: StockGrid, loader: StockLoader, counters: PuCounters) {
    get("/admin/grid") {
        val shows = withContext(Dispatchers.IO) { grid.snapshot() }
        call.respondJson(JSON.writeValueAsString(mapOf(
            "members" to grid.memberCount,
            "stock" to shows.entries.associate { it.key.toString() to it.value.remaining },
            "counters" to mapOf(
                "applied" to shows.values.sumOf { it.applied },
                "seats" to shows.values.sumOf { it.seats },
                "dedupHits" to shows.values.sumOf { it.dedupHits },
                "evictedEarly" to shows.values.sumOf { it.evictedEarly },
                "ids" to shows.values.sumOf { it.ids },
            ),
        )))
    }
    get("/admin/stats") {
        call.respondJson(JSON.writeValueAsString(mapOf("members" to grid.memberCount) + counters.toMap()))
    }
    post("/admin/reload") {
        try {
            withContext(Dispatchers.IO) { loader.reload() }
            call.respondJson("""{"shows":${grid.size}}""")
        } catch (e: WriterBehindException) {
            call.respondJson(JSON.writeValueAsString(mapOf("error" to e.message)), HttpStatusCode.ServiceUnavailable)
        }
    }
    post("/admin/resetstats") {
        counters.reset()
        call.respondText("ok")
    }
}
