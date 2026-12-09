package it.coining.chorux.surface

import org.springframework.http.HttpStatus
import org.springframework.web.bind.annotation.DeleteMapping
import org.springframework.web.bind.annotation.GetMapping
import org.springframework.web.bind.annotation.PathVariable
import org.springframework.web.bind.annotation.PostMapping
import org.springframework.web.bind.annotation.RequestBody
import org.springframework.web.bind.annotation.RestController
import org.springframework.web.server.ResponseStatusException

data class UpsertScheduleRequest(
    val group: String,
    val periodSeconds: Long,
    val content: String,
    val maxIdleTicks: Int,
    val handle: String,
    val backoffMultiplier: Double = 1.0,
    val maxPeriodSeconds: Long? = null,
    val excludePrefixes: List<String> = emptyList(),
    val doneFormats: List<String> = emptyList(),
    val requireSeatedPeer: Boolean = false,
)

@RestController
class RoomScheduleController(private val service: RoomScheduleService) {

    @GetMapping("/schedules")
    fun list(): Map<String, Any> = mapOf("schedules" to service.list())

    @PostMapping("/schedules")
    fun upsert(@RequestBody req: UpsertScheduleRequest): RoomSchedule = try {
        service.upsert(
            RoomSchedule(
                group = req.group.trim(),
                periodSeconds = req.periodSeconds,
                content = req.content.trim(),
                maxIdleTicks = req.maxIdleTicks,
                handle = req.handle.trim(),
                backoffMultiplier = req.backoffMultiplier,
                maxPeriodSeconds = req.maxPeriodSeconds ?: req.periodSeconds,
                excludePrefixes = req.excludePrefixes.map { it.trim() }.filter { it.isNotEmpty() },
                doneFormats = req.doneFormats.map { it.trim() }.filter { it.isNotEmpty() },
                requireSeatedPeer = req.requireSeatedPeer,
            ),
        )
    } catch (e: IllegalArgumentException) {
        throw ResponseStatusException(HttpStatus.BAD_REQUEST, e.message, e)
    }

    @DeleteMapping("/schedules/{group}")
    fun cancel(@PathVariable group: String): Map<String, Any> =
        mapOf("ok" to true, "group" to group, "removed" to service.cancel(group))
}
