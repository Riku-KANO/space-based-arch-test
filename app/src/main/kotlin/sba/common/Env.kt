package sba.common

/** All settings come from environment variables; docs/configuration.md lists them. */
object Env {
    fun str(k: String, d: String? = null): String = System.getenv(k) ?: d ?: error("missing env $k")
    fun strOrNull(k: String): String? = System.getenv(k)
    fun int(k: String, d: Int): Int = System.getenv(k)?.toInt() ?: d
    fun long(k: String, d: Long): Long = System.getenv(k)?.toLong() ?: d
}
