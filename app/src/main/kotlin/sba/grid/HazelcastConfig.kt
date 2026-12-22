package sba.grid

import com.hazelcast.config.Config
import com.hazelcast.config.InMemoryFormat
import com.hazelcast.config.SplitBrainProtectionConfig
import com.hazelcast.splitbrainprotection.SplitBrainProtectionOn
import org.slf4j.LoggerFactory
import sba.common.Env

/**
 * @param minClusterSize members a side of a network split needs to keep selling; set it to the majority. 0 or 1 = no protection
 * @param backupCount synchronous copies of each show besides the owner's; losing more members than this at once loses data
 * @param serviceDns DNS name that resolves to all members (Kubernetes headless Service, Compose network alias)
 * @param members fixed member list, used when serviceDns is not set
 * @param networkInterface address pattern to bind to when the host has several networks, e.g. "10.0.1.*"
 * @param overrides extra Hazelcast properties
 */
data class HazelcastSettings(
    val minClusterSize: Int = 0,
    val backupCount: Int = 1,
    val serviceDns: String? = null,
    val members: List<String> = listOf("127.0.0.1"),
    val networkInterface: String? = null,
    val overrides: Map<String, String> = emptyMap(),
    val clusterName: String = "sba-ticket",
) {
    companion object {
        fun fromEnv() = HazelcastSettings(
            minClusterSize = Env.int("HZ_MIN_CLUSTER", 0),
            backupCount = Env.int("HZ_BACKUP_COUNT", 1),
            serviceDns = Env.strOrNull("HZ_SERVICE_DNS"),
            members = Env.str("HZ_MEMBERS", "127.0.0.1").split(","),
            networkInterface = Env.strOrNull("HZ_INTERFACE"),
            overrides = parseProps(Env.strOrNull("HZ_PROPS")),
        )

        /** "k=v,k=v" */
        fun parseProps(s: String?): Map<String, String> =
            s.orEmpty().split(",").filter { "=" in it }.associate { val (k, v) = it.split("=", limit = 2); k.trim() to v.trim() }
    }
}

private val log = LoggerFactory.getLogger("hazelcast-config")
private const val PROTECTION = "stock-majority"

/** Failure detection, merge timing, shutdown and "fail instead of guessing". Every test runs with these same values. */
private val DEFAULT_PROPS = mapOf(
    "hazelcast.phone.home.enabled" to "false",
    "hazelcast.logging.type" to "slf4j",
    "hazelcast.heartbeat.interval.seconds" to "1",
    "hazelcast.max.no.heartbeat.seconds" to "10",
    "hazelcast.merge.first.run.delay.seconds" to "10",
    "hazelcast.merge.next.run.delay.seconds" to "10",
    "hazelcast.operation.fail.on.indeterminate.state" to "true",
    "hazelcast.shutdownhook.enabled" to "false",        // ProcessingUnit shuts down in order: HTTP, pump, then the member
    "hazelcast.graceful.shutdown.max.wait" to "40",     // with the steps before it, fits the 60 s termination grace period
)

fun hazelcastConfig(s: HazelcastSettings): Config {
    val cfg = Config()
    cfg.clusterName = s.clusterName
    val props = DEFAULT_PROPS + s.overrides
    props.forEach { (k, v) -> cfg.setProperty(k, v) }
    cfg.serializationConfig.addDataSerializableFactory(GridTypes.FACTORY_ID, GridTypes)

    val map = cfg.getMapConfig(StockGrid.MAP).setBackupCount(s.backupCount).setAsyncBackupCount(0)
    map.inMemoryFormat = InMemoryFormat.OBJECT   // the processor works on the object; no (de)serialization of the id list per request
    map.mergePolicyConfig.policy = LowerRemainingMergePolicy::class.java.name
    if (s.minClusterSize > 1) {
        cfg.addSplitBrainProtectionConfig(SplitBrainProtectionConfig(PROTECTION, true, s.minClusterSize).setProtectOn(SplitBrainProtectionOn.WRITE))
        map.splitBrainProtectionName = PROTECTION
    } else {
        log.warn("split-brain protection is OFF (HZ_MIN_CLUSTER={}): both sides of a network split would sell the same seats", s.minClusterSize)
    }
    log.info("settings={} props={}", s, props)

    val net = cfg.networkConfig
    net.port = 5701
    net.isPortAutoIncrement = s.serviceDns == null
    s.networkInterface?.let { net.interfaces.setEnabled(true).addInterface(it) }
    val join = net.join
    join.multicastConfig.isEnabled = false
    if (s.serviceDns != null) join.kubernetesConfig.setEnabled(true).setProperty("service-dns", s.serviceDns)
    else join.tcpIpConfig.setEnabled(true).setMembers(s.members)
    return cfg
}
