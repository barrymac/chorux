package it.coining.chorux.room

import org.slf4j.LoggerFactory
import org.springframework.scheduling.annotation.Scheduled
import org.springframework.stereotype.Component
import java.time.Instant

/**
 * The room's idle reaper (docs/14 "What the room owes" — L19's named debt:
 * *law but not yet code*), its tick. A holder connection silent past
 * `chorux.holder-liveness` is released exactly as on DELETE.
 *
 * The WINDOW is a required stated property (in [HolderLiveness]); the sweep
 * CADENCE is an operational knob, not a law — a minute is prompt and cheap
 * against a window measured in days.
 */
@Component
class HolderReaper(private val liveness: HolderLiveness) {
    private val log = LoggerFactory.getLogger(HolderReaper::class.java)

    @Scheduled(fixedDelayString = "\${chorux.holder-reaper-ms:60000}")
    fun reap() {
        val released = liveness.sweep(Instant.now())
        if (released.isNotEmpty()) {
            log.info(
                "idle reaper: released {} lapsed holder connection(s): {}",
                released.size, released.keys,
            )
        }
    }
}
