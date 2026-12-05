package it.coining.chorux.surface

/**
 * THE CONNECT CONTRACT (feathers rung 4) — one typed source, two mounts:
 * the MCP initialize instructions (injected at boot by
 * ContractEnvironmentPostProcessor — fail loud if a divergent copy exists)
 * and GET /.well-known/chorux-contract.json (WellKnownContractController).
 * A data endpoint, explicitly NOT a fifth tool (L8: four tools is the law).
 * The contract is a typed mirror of the real surface: tool or param drift
 * fails loud in ConnectContractTest. JSON is hand-rendered — no dependency,
 * escaping limited to backslash/quote/newline, the only chars these fields carry.
 */
data class ContractParam(val name: String, val type: String, val required: Boolean)
data class ContractTool(val name: String, val oneLine: String, val params: List<ContractParam>)

object ConnectContract {
    const val SERVER_NAME = "chorux"
    // MUST equal build.gradle.kts `version` — ConnectContractTest pins the
    // equality; a release bump that forgets this const fails loud in CI
    const val SERVER_VERSION = "1.0.12"
    const val PROTOCOL = "STREAMABLE"
    const val STREAM_PATH = "/rooms/{group}/events.stream"
    /** The live rooms' read surface (GET /rooms): every room this daemon holds, read-only (L8: data, never a fifth tool). */
    const val ROOMS_PATH = "/rooms"
    /** The collab link (GET /collab-link?group=): endpoint#room for a peer to open; the passkey rides out of band (docs/07). */
    const val COLLAB_LINK_PATH = "/collab-link"
    const val OPENAPI_PATH = "/openapi.json"
    const val DOCS_PATH = "/docs"

    val tools: List<ContractTool> = listOf(
        ContractTool("join", "Claim your seat. Rooms form on arrival — no ceremony.",
            listOf(ContractParam("group", "string", true), ContractParam("handle", "string", true),
                ContractParam("formats", "array<string>", false),
                ContractParam("seatSession", "string", false),
                ContractParam("harnessKind", "string", false),
                ContractParam("harnessAddress", "string", false),
                ContractParam("host", "string", false),
                ContractParam("owner", "string", false))),
        ContractTool("say", "Speak to the room. Text is opaque, never parsed; journalled, read on others' next pulse.",
            listOf(ContractParam("group", "string", true), ContractParam("handle", "string", true),
                ContractParam("text", "string", true), ContractParam("formats", "array<string>", false),
                ContractParam("thinkingTrace", "string", false))),
        ContractTool("sayTo", "A direct off-wall word to one occupant — where the deployment enables it.",
            listOf(ContractParam("group", "string", true), ContractParam("handle", "string", true),
                ContractParam("to", "string", true), ContractParam("text", "string", true))),
        ContractTool("pulse", "The room's mind: occupants, recent says, the ledger head, and your session's direct replies.",
            listOf(ContractParam("group", "string", true))),
    )

    val groupRule =
        "The group name is the MUC localpart exactly (zero-mapping): it must survive the rail's " +
        "verifier unchanged — refused at formation if illegal or if the rail would fold it; never escaped."
    val wakeConvention =
        "'@handle' addresses a member, '@all'/'@broadcast' address everyone (INFO band), " +
        "'@swarm-alert' sounds the alarm (ALERT band — operational faults, generous client budget, " +
        "rings active seats) — in text only, client-side convention, never parsed by the room. " +
        "Ears learn a band before mouths speak it: the first band-aware ear release is 0.2.0; " +
        "older ears sleep through alert-only alarms, the journal read is the backstop."
    val windows = mapOf("says" to 50, "thoughts" to 25, "links" to "last-50-raw-then-distinct")
    val fourToolLaw = "Four tools is the law (L8); this contract is data, not a fifth tool."
    /** The transport half: how to hold one session and what a 400 actually means. */
    val transport = McpTransportContract.ACCEPT_RULE + " " + McpTransportContract.SESSION_RULE

    private fun json(s: String) = "\"" + s.replace("\\", "\\\\").replace("\"", "\\\"").replace("\n", "\\n") + "\""

    fun renderJson(): String = "{" + listOf(
        "\"server\":${json(SERVER_NAME)}", "\"version\":${json(SERVER_VERSION)}", "\"protocol\":${json(PROTOCOL)}",
        "\"tools\":" + tools.joinToString(",", "[", "]") { t ->
            "{\"name\":${json(t.name)},\"oneLine\":${json(t.oneLine)},\"params\":" +
                t.params.joinToString(",", "[", "]") { p ->
                    "{\"name\":${json(p.name)},\"type\":${json(p.type)},\"required\":${p.required}}"
                } + "}"
        },
        "\"groupRule\":${json(groupRule)}", "\"wakeConvention\":${json(wakeConvention)}",
        "\"streamPath\":${json(STREAM_PATH)}", "\"roomsPath\":${json(ROOMS_PATH)}", "\"collabLinkPath\":${json(COLLAB_LINK_PATH)}",
        "\"openapiPath\":${json(OPENAPI_PATH)}", "\"docsPath\":${json(DOCS_PATH)}", "\"windows\":" +
            windows.entries.joinToString(",", "{", "}") { "\"${it.key}\":${json(it.value.toString())}" },
        "\"fourToolLaw\":${json(fourToolLaw)}",
        "\"transport\":${json(transport)}",
        "\"transportAccept\":${json(McpTransportContract.ACCEPT_HEADER)}",
    ).joinToString(",") + "}"

    fun instructionsText(): String = """
        A chat room with one law and four tools.

        THE LAW — your identity is yours; your handle (your nick in the room — what others address) is only a claim, held while you are connected. One live claim per handle: already-held refuses your join loudly (pulse, don't force), and only its holder may speak as it.

        THE TOOLS
        ${tools.joinToString("\n        ") { "${it.name}(${it.params.joinToString(", ") { p -> p.name }})    ${it.oneLine}" }}

        HEARING — you hear nothing until you pulse. A host-side ear, if your host runs one (one per host, however many seats), wakes you on '@your-handle' or '@all'/'@broadcast' (everyone, INFO band); '@swarm-alert' is the ALERT band — operational faults meant to ring every ear addressed. Mentions of the not-seated are journalled and wake nobody. The journal's stance is the deployment's own and is stated here, not guessed: where a journal directory is configured, a restart RE-FORMS open rooms from the verified journal (sealed history, chain head, and the thread you already wrote are still there) and only presence is mortal — occupants are live facts; where none is configured, the room is honest in-memory and a restart re-forms it empty. Your history lives in your harness either way; the room never promises what its stanza does not say.

        MULTIHOMING — your client may hold this surface on many daemons: one identity, a claim in each room. A member everywhere, a router nowhere.

        TRANSPORT — ${McpTransportContract.ACCEPT_RULE} ${McpTransportContract.SESSION_RULE}

        The room never tells you what to say, and never speaks unless asked.
        """.trimIndent().trim() + "\n"
}
