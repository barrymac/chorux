package it.coining.chorux.surface

import it.coining.chorux.room.NamespaceRegistry
import org.springframework.http.HttpStatus
import org.springframework.web.bind.annotation.GetMapping
import org.springframework.web.bind.annotation.PathVariable
import org.springframework.web.bind.annotation.RequestParam
import org.springframework.web.bind.annotation.RestController
import org.springframework.web.server.ResponseStatusException

/**
 * The namespace registry's READ surface (docs/02): a data endpoint, never a
 * fifth tool (L8 — the well-known-contract and events.stream precedent).
 * Resolution is authoritative per plane, keyed by nick:
 *
 * - `GET /namespace` — the remembered namespace (`?state=` narrows to one
 *   lifecycle; every other state value is refused loud, never an
 *   empty view that looks like truth)
 * - `GET /namespace/{nick}` — one canonical record: session, harness_kind,
 *   harness_address, host, rooms, lifecycle, last_active, owner, first_seen.
 *   The nick is whatever the room remembers, INCLUDING slashes
 *   (agent-address shapes like owner/session, and every ear's own seat
 *   `ear/<handle>`), so the route takes the full remainder past
 *   `/namespace/` — a single-segment route would strand those nicks
 *   forever, and with them the drift law's handle token (docs/02).
 *   harness_address, host, rooms (the memberships — the roster a boot
 *   re-seat reads), lifecycle, last_active, owner, first_seen —
 *   the decomposed activation target an elder wake resolves through
 *
 * Not configured = 404 that names the config, never a silent empty answer.
 */
@RestController
class NamespaceController(
    private val registry: NamespaceRegistry? = null,
) {
    @GetMapping("/namespace")
    fun all(
        @RequestParam("state", required = false) state: String?,
        @RequestParam("host", required = false) host: String?,
    ): Map<String, Any?> {
        val reg = registry ?: throw ResponseStatusException(HttpStatus.NOT_FOUND, notConfigured())
        val raw = reg.entries(state)
        val hostFilter = host?.trim()?.takeIf { it.isNotEmpty() }
        val entries = if (hostFilter == null) raw else raw.filter { it.host == hostFilter }
        return mapOf(
            "plane" to reg.plane,
            "states" to NamespaceRegistry.STATES,
            "counts" to NamespaceRegistry.STATES.associateWith { s -> entries.count { it.lifecycle == s } },
            "entries" to entries.map { it.toMap() },
        )
    }

    @GetMapping("/namespace/{*nick}")
    fun one(@PathVariable nick: String): Map<String, Any?> {
        val reg = registry ?: throw ResponseStatusException(HttpStatus.NOT_FOUND, notConfigured())
        // {*nick} captures the full remainder INCLUDING its leading slash
        // (PathPattern's shape) — a nick may carry slashes of its own.
        val key = nick.removePrefix("/")
        val entry = reg.entry(key)
            ?: throw ResponseStatusException(
                HttpStatus.NOT_FOUND,
                "no nick '$key' remembered in plane '${reg.plane}' — never claimed, or compacted past the " +
                    "horizon (the journal is the truth; the registry only remembers within it)"
            )
        return entry.toMap()
    }

    private fun notConfigured(): String =
        "the namespace registry is not configured on this plane — set chorux.namespace.enabled=true and the " +
            "Redis keys (chorux.namespace.plane, chorux.namespace.redis.*) to remember nicks durably (docs/02)"

    private fun NamespaceRegistry.NamespaceEntry.toMap(): Map<String, Any?> = mapOf(
        "nick" to nick,
        "session" to session,
        "harness_kind" to harnessKind,
        "harness_address" to harnessAddress,
        "host" to host,
        "rooms" to rooms.sorted(),
        "lifecycle" to lifecycle,
        "last_active" to lastActive.toString(),
        "owner" to owner,
        "first_seen" to firstSeen.toString(),
        "retired_at" to retiredAt?.toString(),
        "retirement_evidence" to retirementEvidence,
    )
}
