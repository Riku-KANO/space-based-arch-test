package sba

import sba.baseline.Baseline
import sba.common.Env
import sba.pu.ProcessingUnit
import sba.writer.Writer

/** One jar, three roles. See docs/architecture.md. */
fun main() {
    when (val role = Env.str("ROLE")) {
        "baseline" -> Baseline.run()
        "pu" -> ProcessingUnit.run()
        "writer" -> Writer.run()
        else -> error("unknown ROLE: $role (expected baseline, pu or writer)")
    }
}
