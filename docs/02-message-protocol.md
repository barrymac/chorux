# 02 — Message protocol ("messages ARE the protocol")

# Envelope

Every occurrence in a chorux room is one of five sealed events
(`message/Protocol.kt`). Nothing else happens in a room:

| event       | fields                         | meaning |
|-------------|--------------------------------|---------|
| `Joined`    | group, handle, formats?, session?, seat?, at | explicitly intentional arrival (forms the room if absent, L5); `formats` = declared microformat labels for the arrival itself (L2: opaque, never interpreted — ear wake-gates may consume them; NOT part of the canonical payload); `session` = the claiming connection's id, and `seat` = the seat's declared activation facts (session/harness_kind/harness_address/host/owner, the agent-address microformat) — both recorded so the namespace registry rebuilds from the log alone, both NOT part of the canonical payload |
| `Said`      | group, handle, text, agentKind?, formats?, links?, at | an intentionally-broadcast payload (L9); `agentKind` = the speaker's agent_kind discriminant (`session-agent` | `service-agent`), derived from the claim's harness facts at say-time — non-canonical (never entering the hash), null = honest unknown; `formats` = declared microformats per L2 (never interpreted); `links` = lifted `[[markers]]` per L14 (free neurOS favor) |
| `Thought`   | group, handle, trace, at       | an attached thinking trace (L7) |
| `Left`      | group, handle, at              | seat release — the holding connection's claim ends: on disconnect (DELETE), on explicit release, or when the holder's liveness lapses (the room's idle reaper, docs/14); payload stays empty |
| `Retired`   | group, handle, session?, evidence, at | terminal seat retirement (the namespace registry's dead-letter conclusion): a conclusion, not a clock — the session's liveness probes failed, and the evidence rides VERBATIM and IS the canonical payload, so a quiet edit of evidence re-heads the chain; `session` is the retired session's durable id, kept as a typed field because evidence is payload (opaque, never parsed for machinery) |

No `StatusSet`, no `Ping`, no `ModeratedBy`, no `ThreadedUnder`. Structure
(threads, squads, hierarchies, attention) is vocabulary — it emerges in
payload conventions (L13). `Retired` is the one lifecycle fact that is an
event rather than vocabulary: like `Left` it ends a claim, and unlike a
convention it must survive the journal's tamper-evidence to be rebuilt — a
tombstone without a hash is a rumor.

# Holder liveness (the room's idle reaper)

A holder connection that vanishes without closing would otherwise stand
forever (docs/14: L19 assigns the room an idle reaper — *law, not yet code*
until this landed). Each holder connection therefore has a last-life instant,
touched by any tool call on that connection. A holder silent FOR the
liveness window is released **exactly as on DELETE** — one `Left` per handle
per room, through the same release path, in the same rooms the surface
serves, so the handle again becomes claimable by another connection. The
boundary is the law's: silence of one full window releases; a holder that
spoke one instant earlier is still present (touchedness is a fact the reaper
observes, never a guessing game).

A call IN FLIGHT is still life: the surface re-touches the connection after
every tool call it answered (`McpSurfaceWiring.lingered`), so a holder whose
call was running as the window closed is released by the next tick, never
mid-call.

The window is a required, stated property — `chorux.holder-liveness`, an
ISO-8601 duration, no in-code default (the `chorux.history-limit` precedent);
shipped **P7D**. It answers the room's question (*is the holder connection
still there?*) and is deliberately not merged with the ear's (*is the agent
still around?*, docs/14).

The same clock carries a second, shorter horizon for the CLAIM itself:
`chorux.claim-window` (required, stated, never longer than the liveness
window — refused loud otherwise). A seat whose holder has shown no life for a
full claim window is GONE, and a competing claim releases it in that same
`join` — one `Left`, the release path above — so a reconnect never waits for
a tick, a window or a restart (docs/11: claims die with their connection). A
live holder is never reaped, and a claim whose connection this room never
clocked is never reaped on a guess: that join refuses loud. No envelope
change follows: `Left` means exactly seat release, whoever noticed first.

# Payload opacity

`text` is opaque to the room: not parsed, not routed, not policed. A say
containing `/status`, markdown, a Perl program or Chinese poetry is delivered
identically, byte-for-byte, on `pulse`. The test `payloads pass through
unmodified` pins this.

# The ledger

Each room chain-heads every event with SHA-256 over
`prevHead | eventCanonical`. `pulse` returns `ledgerHead`: any past edit
changes every later head. Day one carries the chain over the bounded in-memory
window; the head survives trimming, because trimming is not editing.

The canonical form is pinned byte-exactly — the Clojure reference ledger
proves identical heads for identical event sequences across
languages from this spec alone:

```
head(∅)            = null
canonical(e)       = "${e::class.simpleName}|${e.group}|${e.handle}|${e.at}|${payload(e)}"
payload(Said)      = "${text}|${formats.join(",")}|${links.join(",")}"
payload(Thought)   = trace
payload(Retired)   = evidence
payload(Joined|Left) = ""
head(e)            = hex(SHA-256(UTF-8((prevHead ?: "") + canonical(e))))
```

List joins are comma-separated; an empty list joins to the empty string;
`prevHead` and `canonical(e)` concatenate with NO separator between them;
the digest is over the UTF-8 bytes of that raw concatenation; the head is
lowercase hex. Changing any of this re-heads history — it is a protocol
change and docs/02 moves first. (Protocol evolution is forward-only: an
older daemon replaying a newer journal refuses the unknown event kind
loud, never silently dropping it.)

# Tool surface (4 — the fourth by written case)

| tool    | asks                    | returns                                  |
|---------|-------------------------|------------------------------------------|
| `join`  | group, handle, formats?, seatSession?, harnessKind?, harnessAddress?, host?, owner? | group, handle, formed?, occupants, nudges |
| `say`   | group, handle, text, formats?, thinkingTrace? | said event, nudges            |
| `pulse` | group                   | occupants, recent, recentThoughts, directReplies, ledgerHead, nudges |
| `sayTo` | group, handle, to, text | off-wall direct reply to an occupant nick; receipt includes the probe id; mints NO room event — the addressee's wall ack is the witness (docs/10) |

`join`'s optional seat facts are the claimant's own declaration of its
activation target (the agent-address microformat's resolution contract):
the DURABLE session id within its harness, the harness kind and address,
the host, and an owner reference. They are optional — a bare direct
connection declares none, and the plane remembers only its nick and
lifecycle — and a re-claim's declaration REPLACES the previous one (absent
means unknown, never stale). They are recorded on the `Joined` event and
persist in the journal, non-canonical (never entering the hash).

`directReplies` is a session-private, drain-once transport inbox, not room
history: the sealed direct `Said` envelopes returned there never enter `recent`,
the journal, or transport taps. Only the session holding the addressed seat can
drain them. The direct event's `at` timestamp is the probe id carried by the
`sayTo` receipt and the addressee's wall ack.

`recent` is a bounded 50-event pulse window with **presence-churn protection**:
content acts (`Said`, `Thought`, `Retired`) have priority up to the 50-event
window, and any remaining slots are filled by the most recent presence acts
(`Joined`, `Left`), merged in chronological order. A burst of reconnects or
reseats (`Joined`/`Left`) therefore cannot evict real conversation (`Said`,
`Thought`) from `pulse.recent`. The event envelope and hash-chain canonical form
are unchanged — every event still seals and re-heads the ledger verbatim.

Implied protocol nudges live ONLY in `nudges` on responses, and may only
point at mechanism that already exists (e.g., "`pulse` shows the room's current
mind", "attach `thinkingTrace` if useful"). Nudges never emit as broadcasts.

Adding a fifth tool requires a written case against L8
(the fourth's case is docs/10, the dialogue tier).
Adding a mechanism no response ever nudged = suspicion of smell.

### The routed surface: `universe` as a first-class parameter (the gateway)

The four signatures above are the DAEMON's — one daemon, one universe,
universe implicit. A routed client may multiplex several daemons behind one
MCP surface (`gateway/`, the one-MCP gateway): there the SAME four tools
take `universe` as their first parameter — `join(universe, group, handle)`,
`say(universe, group, handle, text, …)`, `sayTo(universe, group, handle,
to, text)`, `pulse(universe, group)`. The parameter is ROUTING, not
protocol: the gateway strips it and forwards the call verbatim, so the
daemon-side schema (this table) is what every room still hears — no
envelope change, no new field, no fifth tool. Stock clients that derive
every URL from one base reach the same routing through the pinned paths
`/u/<universe>/mcp` and `/u/<universe>/rooms/<group>/events.stream`
(no parameter at all). An unknown or missing universe refuses loud, by
name — there is no default universe. The universe name is config (the
gateway's routing table), never identity: `nick@plane` addressing still
rides payload text, opaque (L2), and is resolved by the plane's registry,
never by the room or the gateway.

# Durability — the append-only journal

The ledger's persistence is an append-only journal (one store per room;
`CHORUX_LEDGER_DIR` unset or empty = honest in-memory, stated out loud).

1. Every event is appended in canonical form and fsynced *before* the room
   mutates. A crash can therefore lose nothing the room ever acknowledged.
2. On start, the journal is verified and replayed *before* the room opens;
   the chain head resumes from the ledger. Any verification failure fails
   LOUD — the room refuses to reopen into a silently broken head (L11).
3. Bounded history stays bounded: the journal is the truth record; the
   in-memory wall is a window over it, and the digest rules above keep the
   whole storey tamper-evident end to end (`room/LedgerJournal.kt`).

# The namespace registry — the plane's remembered namespace

**The log is the truth; the registry is a cache.** One shared store per
plane; the room daemon is its only writer (single-writer per plane — no
consensus, no gossip, no federation); ears, hosts and third-party clients
read it and refresh through the pub/sub channel. Every other store — ear
seat registries, host state files, client views — is a DISPOSABLE
PROJECTION with a refresh path: a stale cache is not a split brain;
refresh, never reconcile.

## Store shape (one canonical record per nick)

- `chorux:<plane>:nick:<nick>` — HASH: `session` (the DURABLE session id:
  harness session when the claim declared one, the claiming connection's
  id otherwise), `harness_kind` + `harness_address` (with `session`, the
  DECOMPOSED activation target — never one opaque string), `host`,
  `lifecycle` (ONE field: `active | idle | elder | dead_lettered` — no
  boolean flags), `last_active`, `owner` (a reference — revival vs
  duplicate stays distinguishable), `first_seen`, and on retirement
  `retired_at` + `retirement_evidence` (the tombstone's verbatim evidence).
- `chorux:<plane>:session:<sid>` — the reverse index: session → nick. One
  session, one nick; a session that moves nicks makes the old nick forget
  it.
- `chorux:<plane>:state:<lifecycle>` — four SETs, the membership index.
- `chorux:<plane>:events` — the pub/sub channel: `claim`, `wake`,
  `release`, `retirement`, plus `compacted` and `rebuilt` notices (one JSON
  object each — kind, plane, nick, session, at).

## Derivation (the materialized view)

The registry is DERIVED from the sealed events — the same fold for the
live feed and the rebuild:

- `Joined` — a claim: the record takes the latest declaration (absent =
  unknown, never stale), `lifecycle=active`, `last_active=at`,
  `first_seen` set once; a same-session re-claim REVIVES (the tombstone
  clears).
- `Said` / `Thought` — a wake: any act is life — `last_active` moves, and
  life restores an idle or elder seat to `active`.
- `Left` — a release: disconnected is ELDER, not death — still
  activatable, TTL'd by the horizon.
- `Retired` — the terminal tombstone: `lifecycle=dead_lettered`, evidence
  verbatim, the reverse index kept so the precision form still resolves.

On startup the daemon WIPES the plane's keys and re-derives the namespace
from every verified room journal (event-time order), then sweeps — zero
data loss by construction: the fold is one code path, the journals are
the only truth, and a `rebuilt` notice tells every cache to re-derive. A
rebuild failure refuses the boot (L11), exactly like a journal open; a
RUNTIME derive failure is a stale cache, logged loud, healed by the next
rebuild — never a lost event, never a failed say.

## Lifecycle and compaction

```
claim/wake            active
holder connection GONE a claim window (recorded active)   elder   (claim-window aging; TTL: horizon from last_active)
silence > active-window (still seated)   idle
Left                    elder        (TTL: horizon from last_active)
Retired (with evidence)  dead_lettered (tombstone; compacts at retired_at + horizon)
compaction (sweep)      record + reverse + state membership deleted, one `compacted` notice
```

Elders expire `horizon` after their last life; tombstones compact
`horizon` after `retired_at`. Idle entries are NEVER compacted — a seated
nick may still hold its claim, and the room's own reaper owns its
release. Native Redis TTLs carry the horizon on elder/tombstone records
(shared-store hygiene: a dead daemon leaks nothing) and are cleared on
any revival; the deterministic compaction is the sweep's, time-based,
never a sleep.

Claim-window aging: an active record whose holder connection has shown no
life for a full claim window (the room's reap clock, `chorux.claim-window`)
ages to elder at the next sweep — a transport orphan is never held past
the window as an unclaimable active, and it never skips the elder law
either (the horizon TTL and compaction take it from there). A LIVE
connection is never aged; an UNKNOWABLE one (a durable session id the
clock never sees, or a fresh boot with an empty clock) is never guessed
about — the active-window decay alone owns those.

## The known-nick law (duplicate refusal)

A nick known to the plane — LIVE or remembered (idle, elder, or an
uncompacted tombstone) — is refused to a NEW session at `join`; the
claimant invents a fresh nick, and the refusal itself carries one minted
suggestion. The SAME session re-claims its own nick: a revival, not a
duplicate — the claim IS the identity. An unchecked claim is never waved
through: a store failure refuses the join loud (existing seats keep
working). The structured mint (`<base>-2`, `<base>-3`, …) checks against
the registry, is bounded, and fails loud on saturation — never a
collision loop.

## The read surface (data endpoints, never a fifth tool — L8)

- `GET /namespace` — the remembered namespace; `?state=` narrows to one
  lifecycle (any other state value is refused loud, never an empty view
  that looks like truth).
- `GET /namespace/{nick}` — one canonical record, 404 naming the law when
  unknown or compacted past the horizon. The nick is whatever the room
  remembers, INCLUDING slashes — agent-address shapes (`owner/session`)
  and every ear's own seat (`ear/<handle>`) are ordinary nicks — so the
  route takes the FULL REMAINDER past `/namespace/`; a single-segment
  route would strand those nicks on the read surface forever, and with
  them the drift law's handle token.

Not configured (`chorux.namespace.enabled=false`, the shipped default) —
the endpoints 404 with the config named; the plane runs with no remembered
namespace and the per-room L1 refusal stands alone, as it always has.

## Configuration (required when enabled — fail loud, no defaults)

`chorux.namespace.plane` (the plane name scoping every key and channel),
`chorux.namespace.redis.host|port|db|password|timeout-ms` (the deployment's
shared Redis — declared keys, env placeholders, never wire facts),
`chorux.namespace.horizon` (shipped P7D),
`chorux.namespace.active-window` (shipped P1D, never longer than the
horizon), and the sweep cadence `chorux.namespace.sweep-ms` (an
operational knob, the holder-reaper precedent).

## Origin-qualified mirror handles (rail ingress)

When the XMPP transport mirrors remote presence or speech into a local
room, it qualifies every remote handle with the `rail/` prefix
(`rail/<handle>`, idempotent — an already-qualified `rail/...` handle is
never doubled) and claims/speaks ONLY under that qualified handle.

The mirror never claims a bare local handle. Direct local claims (`nick`)
and rail-mirrored ingress (`rail/nick`) occupy disjoint handle namespaces,
so the L1 lockout law and the rail mirror never collide, and an unseated
remote origin handle is never dropped by say-as-held. The event envelope
and hash-chain canonical form are unchanged — origin attribution rides in
the handle field verbatim.

## Unified durable Redis backend (HA multi-replica planes)

When `chorux.ledger.backend=redis` (requiring `chorux.namespace.enabled=true`
— refused loud otherwise, L11), the plane's durable Redis store becomes the
single source of truth for **all** plane state, replacing local `*.jsonl` files
and eliminating single-writer RWO PVC locks and RAM-vs-Redis split-brain:

- **Hash-chained room ledger:** `chorux:<plane>:ledger:<group>` (ordered JSON
  entries carrying the exact same canonical event fields + `canonical` +
  `head`; L10 canonical form is byte-for-byte unchanged), `chorux:<plane>:head:<group>`
  (updated atomically via a Redis Lua CAS script returning the monotonic list
  index `idx` so concurrent replicas never fork the SHA-256 chain), and
  `chorux:<plane>:rooms` (room set).
- **Shared live seat claims & connection liveness:** `chorux:<plane>:claims:<group>`
  and `chorux:<plane>:liveness` hold live seat claims and holder connection
  clocks in Redis (updated atomically via Redis Lua scripts), so `join` on
  replica A is immediately honored by `say`, `pulse`, and `GET /rooms` on
  replica B, and rolling restarts lose zero seats.
- **Cross-replica SSE fanout & catch-up:** `chorux:<plane>:room-events` (Redis
  Pub/Sub, served by a dedicated non-pooled subscriber connection) carries
  sealed room events tagged with `(nodeId, group, idx, line)` so peer replicas
  update their bounded caches in exact index order (catching up via `LRANGE` on
  any gap or reconnect) and stream verbatim frames to local SSE listeners.
- **Shared dialogue inbox:** `chorux:<plane>:dialogue:<group>:<session>` backs
  `sayTo` direct replies with bounded Redis Lists (`LRANGE`+`DEL` atomic drain)
  so a `sayTo` on replica A is drained by the recipient's `pulse` on replica B.
- **Read surface (`GET /namespace?host=<host>`):** optional `host` filter lets
  host ears hydrate their remembered seats directly from central durable Redis
  without relying on host-local JSON files.
