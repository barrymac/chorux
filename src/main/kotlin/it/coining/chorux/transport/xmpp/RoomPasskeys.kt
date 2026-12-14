package it.coining.chorux.transport.xmpp

/**
 * The seam's passkey gate (docs/07, L11) — and nowhere else. The ROOM stays
 * gateless and reflexive (L4/L5): no room method, no tool, no envelope field
 * knows a secret exists. What the deployment names here is enforced by the
 * rail at the boundary (MUC room secret, XEP-0045): a client that arrives
 * without it is refused by the transport, loud, before any stanza reaches the
 * mirror. Absent for a group = unchanged corridor: formation stays gateless.
 *
 * Fail-loud: a group named with a blank secret is refused rather than read as
 * "no gate" — blank is the unset value everywhere else in this config surface,
 * so accepting it would ungate a room the operator believed gated.
 */
class RoomPasskeys private constructor(private val secrets: Map<String, String>) {

    companion object {
        fun of(props: XmppTransportProperties): RoomPasskeys = RoomPasskeys(props.roomPasskeys)

        private fun key(group: String) = "chorux.transport.xmpp.room-passkeys.$group"
    }

    /** The secret this deployment holds for [group], or null when the group was never named (gateless). */
    fun passkey(group: String): String? {
        val secret = secrets[group] ?: return null
        check(secret.isNotBlank()) {
            "${key(group)} is set but blank — a room named for a passkey with an empty secret would be " +
                "silently gateless; refusing (no silent defaults, docs/07)"
        }
        return secret
    }

    /** Logging vocabulary: which rooms are gated, never what their secrets are. */
    fun gatedGroups(): Set<String> = secrets.filterValues { it.isNotBlank() }.keys

    fun describe(group: String): String =
        if (secrets.containsKey(group)) "password join" else "plain join"
}
