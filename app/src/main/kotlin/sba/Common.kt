package sba

import com.fasterxml.jackson.module.kotlin.jacksonObjectMapper
import com.zaxxer.hikari.HikariConfig
import com.zaxxer.hikari.HikariDataSource

val M = jacksonObjectMapper()

object Env {
    fun str(k: String, d: String? = null): String = System.getenv(k) ?: d ?: error("missing env $k")
    fun int(k: String, d: Int): Int = System.getenv(k)?.toInt() ?: d
}

data class ResReq(val showId: Long, val userId: Long, val qty: Int)

fun parseReq(s: String): ResReq? = try {
    val n = M.readTree(s)
    val r = ResReq(n["showId"].asLong(), n["userId"].asLong(), n["qty"].asInt())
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

fun main() {
    when (Env.str("ROLE")) {
        "baseline" -> Baseline.run()
        "pu" -> Pu.run()
        "writer" -> Writer.run()
        else -> error("unknown ROLE")
    }
}
