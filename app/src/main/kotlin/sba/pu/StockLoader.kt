package sba.pu

import org.slf4j.LoggerFactory
import sba.grid.StockGrid
import java.util.concurrent.Executors
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import javax.sql.DataSource

/** The database as the data reader sees it. */
interface ShowCatalog {
    fun showIds(): Set<Long>
    /** capacity minus the seats in stored reservations */
    fun remainingSeats(): Map<Long, Long>
}

class JdbcShowCatalog(private val ds: DataSource) : ShowCatalog {
    override fun showIds(): Set<Long> = ds.connection.use { c ->
        c.createStatement().use { st ->
            st.executeQuery("SELECT id FROM shows").use { rs -> buildSet { while (rs.next()) add(rs.getLong(1)) } }
        }
    }
    override fun remainingSeats(): Map<Long, Long> = ds.connection.use { c ->
        c.createStatement().use { st ->
            st.executeQuery("SELECT s.id, s.capacity - COALESCE((SELECT SUM(qty) FROM reservations r WHERE r.show_id = s.id), 0) FROM shows s").use { rs ->
                buildMap { while (rs.next()) put(rs.getLong(1), rs.getLong(2)) }
            }
        }
    }
}

/**
 * Data reader: fills the grid from the database.
 *
 * The DB runs behind the grid, so a value read too early shows sold seats as free. Every load therefore waits until
 * the writer has stored all events, and FAILS if that does not happen in time: not selling is better than overselling.
 */
class StockLoader(private val grid: StockGrid, private val db: ShowCatalog, private val writer: WriterProgress, private val waitMs: Long) {
    private val log = LoggerFactory.getLogger("loader")
    private val refills = AtomicInteger()
    private val refillQueued = AtomicBoolean()
    private val worker = Executors.newSingleThreadExecutor { Thread(it, "stock-refill").apply { isDaemon = true } }

    /** False while shows known to the DB are being put back into the grid. */
    val complete: Boolean get() = refills.get() == 0

    /** Adds shows the grid does not hold (fresh cluster, or partitions lost with all copies) and keeps live values. Returns how many. */
    fun fillMissing(): Int {
        if (grid.showIds().containsAll(db.showIds())) return 0
        writer.awaitCaughtUp(waitMs)
        return db.remainingSeats().count { (id, remaining) -> grid.putIfAbsent(id, remaining) }
    }

    /** Replaces everything. Sales made while this runs are lost from the grid: stop the traffic first. */
    fun reload() {
        writer.awaitCaughtUp(waitMs)
        grid.replaceAll(db.remainingSeats())
    }

    fun fillMissingUntilDone() {
        while (true) {
            try {
                val added = fillMissing()
                if (added > 0) log.info("loaded {} shows from the database", added)
                return
            } catch (e: Exception) {
                log.warn("loading stock failed, retrying: {}", e.toString())
                Thread.sleep(1000)
            }
        }
    }

    /** Refill in the background after data loss. One lost member raises an event per partition; they share one refill. */
    fun refillInBackground() {
        if (!refillQueued.compareAndSet(false, true)) return
        refills.incrementAndGet()
        log.warn("grid partitions were lost with all their copies; reloading the missing shows")
        worker.execute {
            refillQueued.set(false)
            try { fillMissingUntilDone() } finally { refills.decrementAndGet() }
        }
    }
}
