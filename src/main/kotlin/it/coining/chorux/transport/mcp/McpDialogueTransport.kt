package it.coining.chorux.transport.mcp

import it.coining.chorux.message.ChatEvent
import it.coining.chorux.message.DialogueInbox
import it.coining.chorux.message.EventTransport
import it.coining.chorux.room.HolderLiveness
import it.coining.chorux.room.RoomRegistry
import org.springframework.beans.factory.annotation.Value
import org.springframework.scheduling.annotation.Scheduled
import org.springframework.stereotype.Component
import java.util.concurrent.ArrayBlockingQueue
import java.util.concurrent.ConcurrentHashMap

/**
 * MCP dialogue carriage for poll-tier seats (docs/10): the direct Said is
 * queued only to the live session holding the addressed seat and drained by
 * that session's pulse. Nothing enters room history, the ledger, or wall taps.
 */
@Component
class McpDialogueTransport(
    private val registry: RoomRegistry,
    private val liveness: HolderLiveness,
    @Value("\${chorux.dialogue-inbox-capacity:64}") private val inboxCapacity: Int,
) : EventTransport, DialogueInbox {

    private data class Address(val group: String, val session: String)

    private val inboxes = ConcurrentHashMap<Address, ArrayBlockingQueue<ChatEvent.Said>>()

    init { require(inboxCapacity > 0) { "chorux.dialogue-inbox-capacity must be positive" } }

    /** Direct-only carriage: wall fan-out belongs to the ordinary seam taps. */
    override fun emit(event: ChatEvent) = Unit

    override fun sayTo(event: ChatEvent.Said, nick: String) {
        val session = registry.room(event.group)?.sessionFor(nick)
            ?: throw IllegalArgumentException("UNDELIVERABLE: no occupant '$nick' in ${event.group}")
        check(liveness.lastLife(session) != null) {
            "UNDELIVERABLE: '$nick' in ${event.group} is not held by a live MCP session"
        }
        val address = Address(event.group, session)
        val inbox = inboxes.computeIfAbsent(address) { ArrayBlockingQueue(inboxCapacity) }
        if (!inbox.offer(event)) {
            throw IllegalStateException(
                "UNDELIVERABLE: MCP dialogue inbox full for '$nick' in ${event.group} (capacity $inboxCapacity)",
            )
        }
    }

    override fun drain(group: String, session: String): List<ChatEvent.Said> {
        val inbox = inboxes[Address(group, session)] ?: return emptyList()
        val direct = mutableListOf<ChatEvent.Said>()
        inbox.drainTo(direct)
        return direct
    }

    fun release(session: String) {
        inboxes.keys.removeIf { it.session == session }
    }

    @Scheduled(fixedDelayString = "\${chorux.dialogue-reaper-ms:60000}")
    fun reap() {
        inboxes.keys.removeIf { liveness.lastLife(it.session) == null }
    }
}
