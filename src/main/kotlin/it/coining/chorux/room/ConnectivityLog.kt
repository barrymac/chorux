package it.coining.chorux.room

import org.slf4j.LoggerFactory

object ConnectivityLog {
    private val log = LoggerFactory.getLogger(ConnectivityLog::class.java)

    fun emit(
        target: String,
        kind: String,
        outcome: String,
        latencyMs: Long,
        detail: String,
        plane: String? = null,
    ) {
        val planeField = if (plane != null) ""","plane":"${esc(plane)}"""" else ""
        val line =
            """{"event":"chorux.connect","component":"chorux-core","target":"${esc(target)}","kind":"${esc(kind)}","outcome":"${esc(outcome)}","latency_ms":$latencyMs,"detail":"${esc(detail)}"$planeField}"""
        if (outcome == "fail") log.warn(line) else log.info(line)
    }

    private fun esc(s: String): String =
        s.replace("\\", "\\\\")
            .replace("\"", "\\\"")
            .replace("\n", "\\n")
            .replace("\r", "")
}
