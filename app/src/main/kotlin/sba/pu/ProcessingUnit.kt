package sba.pu

import com.hazelcast.core.Hazelcast
import io.ktor.server.engine.embeddedServer
import io.ktor.server.netty.Netty
import io.ktor.server.routing.routing
import org.slf4j.LoggerFactory
import sba.common.Database
import sba.common.Env
import sba.grid.HazelcastSettings
import sba.grid.StockGrid
import sba.grid.hazelcastConfig
import sba.reservation.reservationApi
import java.util.concurrent.atomic.AtomicBoolean

/** System B: processing unit = HTTP API + embedded Hazelcast member + data pump producer. */
object ProcessingUnit {
    private val log = LoggerFactory.getLogger("pu")

    fun run() {
        val bootstrap = Env.str("KAFKA_BOOTSTRAP")
        val pumpMode = PumpMode.parse(Env.str("PUMP_MODE", "sync"))
        val counters = PuCounters()
        val ready = AtomicBoolean(false)

        val hz = Hazelcast.newHazelcastInstance(hazelcastConfig(HazelcastSettings.fromEnv()))
        val grid = StockGrid(hz)
        val ds = Database.pool(Env.int("DB_POOL", 2), "reader", socketTimeoutS = 60)
        val pump = KafkaEventPump.connect(bootstrap, pumpMode, Env.long("PUMP_ACK_TIMEOUT_MS", 3000), counters)
        val loader = StockLoader(grid, JdbcShowCatalog(ds), KafkaWriterProgress(bootstrap), Env.long("LOAD_WAIT_LAG_S", 60) * 1000)
        grid.onDataLost(loader::refillInBackground)

        loader.fillMissingUntilDone()
        val service = GridReservationService(grid, pump, counters, stockComplete = loader::complete)

        System.setProperty("io.ktor.server.engine.ShutdownHook", "false")   // stopped below, in order
        val server = embeddedServer(Netty, port = Env.int("PORT", 8080), host = "0.0.0.0") {
            routing {
                reservationApi(service, ready::get)
                adminApi(grid, loader, counters)
            }
        }
        Runtime.getRuntime().addShutdownHook(Thread({
            log.info("shutting down")
            ready.set(false)
            Thread.sleep(Env.long("SHUTDOWN_DRAIN_MS", 2000))   // the router needs two failed health checks to stop sending
            server.stop(1000, 5000)    // finish the requests in flight
            pump.close()               // send every event still buffered
            hz.shutdown()              // hand the partitions over to the other members
            ds.close()
            log.info("shutdown complete")
        }, "pu-shutdown"))

        ready.set(true)
        log.info("PU ready, members={}, shows={}, pump={}", grid.memberCount, grid.size, pumpMode)
        server.start(wait = true)
    }
}
