package sba

import com.fasterxml.jackson.module.kotlin.jacksonObjectMapper
import com.zaxxer.hikari.HikariConfig
import com.zaxxer.hikari.HikariDataSource
import java.util.UUID

val M = jacksonObjectMapper()

object Env {
    fun str(k: String, d: String? = null): String = System.getenv(k) ?: d ?: error("missing env $k")
    fun int(k: String, d: Int): Int = System.getenv(k)?.toInt() ?: d
}

/** requestId is chosen by the client and reused on retries; it becomes the reservation id (one sale per id). */
data class ResReq(val showId: Long, val userId: Long, val qty: Int, val requestId: UUID)

fun parseReq(s: String): ResReq? = try {
    val n = M.readTree(s)
    val rid = n["requestId"]?.takeIf { !it.isNull }?.asText()?.let { UUID.fromString(it) } ?: UUID.randomUUID()
    val r = ResReq(n["showId"].asLong(), n["userId"].asLong(), n["qty"].asInt(), rid)
    if (r.qty in 1..4 && r.showId > 0) r else null
} catch (e: Exception) { null }

object Db {
    fun pool(size: Int, name: String): HikariDataSource {
        val c = HikariConfig()
        c.jdbcUrl = Env.str("DB_URL")
        c.username = Env.str("DB_USER", "bench")
        c.password = System.getenv("DB_PASSWORD") ?: "bench"
        c.maximumPoolSize = size
        c.minimumIdle = size
        c.connectionTimeout = 2000
        c.validationTimeout = 1000
        c.poolName = name
        c.initializationFailTimeout = -1   // start even if the DB is down
        return HikariDataSource(c)
    }
}

const val JSON_BAD = """{"error":"bad_request"}"""
const val JSON_SOLD_OUT = """{"error":"sold_out"}"""
const val JSON_NOT_FOUND = """{"error":"not_found"}"""
const val JSON_UNAVAILABLE = """{"error":"unavailable"}"""
const val JSON_INDETERMINATE = """{"error":"indeterminate"}"""   // may or may not have been applied: retry with the same requestId
const val JSON_NO_QUORUM = """{"error":"no_quorum"}"""           // this side of a split has too few members to sell

fun main() {
    when (Env.str("ROLE")) {
        "baseline" -> Baseline.run()
        "pu" -> Pu.run()
        "writer" -> Writer.run()
        else -> error("unknown ROLE")
    }
}
