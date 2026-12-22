package sba.common

import com.zaxxer.hikari.HikariConfig
import com.zaxxer.hikari.HikariDataSource

object Database {
    /**
     * @param statementTimeoutMs server-side limit per statement, including time spent waiting for a row lock (0 = none)
     * @param socketTimeoutS client-side limit on a silent connection. Without it a connection to a DB host that
     *        disappeared (no FIN/RST) blocks its thread until the kernel gives up, many minutes later.
     */
    fun pool(size: Int, name: String, statementTimeoutMs: Long = 0, socketTimeoutS: Int = 30): HikariDataSource {
        val c = HikariConfig()
        c.jdbcUrl = Env.str("DB_URL")
        c.username = Env.str("DB_USER", "bench")
        c.password = Env.str("DB_PASSWORD", "bench")
        c.maximumPoolSize = size
        c.minimumIdle = size
        c.connectionTimeout = 2000
        c.validationTimeout = 1000
        c.poolName = name
        c.initializationFailTimeout = -1   // start even if the DB is down
        c.addDataSourceProperty("socketTimeout", socketTimeoutS.toString())
        if (statementTimeoutMs > 0) c.addDataSourceProperty("options", "-c statement_timeout=$statementTimeoutMs")
        return HikariDataSource(c)
    }
}
