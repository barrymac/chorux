package it.coining.chorux.surface

import it.coining.chorux.room.RoomRegistry
import org.springframework.http.MediaType
import org.springframework.web.bind.annotation.GetMapping
import org.springframework.web.bind.annotation.RestController

/**
 * The live rooms' READ surface: a data endpoint, never a fifth tool (L8 —
 * the namespace and events.stream precedent). One law-bound projection of
 * the RoomRegistry:
 *
 * - `GET /rooms` — every live room as `group`, `occupantCount` (live seat
 *   claims, L19) and `lastEventAt` (the newest event the room has recorded).
 *   An empty registry answers `[]` — an honest empty, never an error.
 *
 * The room tracks no formation time — that fact exists nowhere in the room,
 * the registry, or the journal — so the response omits `formedAt` rather
 * than inventing a source for it. Read-only by construction: the only verb
 * is GET, and a data endpoint carries no write path.
 */
@RestController
class RoomsController(
    private val registry: RoomRegistry,
) {
    @GetMapping("/rooms", produces = [MediaType.APPLICATION_JSON_VALUE])
    fun rooms(): List<Map<String, Any?>> = registry.snapshot().map { room ->
        mapOf(
            "group" to room.group,
            "occupantCount" to room.occupantCount,
            "lastEventAt" to room.lastEventAt?.toString(),
        )
    }
}
