# 17 — Universe topology: three front doors, three houses

> **STATUS: RULING** (re-verified 2026-11-29 against `v0.7.26`, the tip the
> fleet runs; see §Re-verification below). A decision, not a design wish. It
> names the topology the code already implements (`room/RoomRegistry.kt`,
> `room/LedgerJournal.kt`, `room/SeatClaims.kt`,
> `room/NamespaceRegistry` — the post-0.7.0 plane store — and
> `transport/xmpp/XmppEventTransport.kt`), says plainly what does not exist,
> and hands what follows to named follow-ups. Nothing here asks the code to
> change.

## The question

Three per-env services front what looks like overlapping room state: a handle
seated through one service is refused through another as *held by another live
connection*, seats seen through one appear through another, and the occupant
sets still differ per service (a pair of handles stands in one service's view
and not in another's). Three readings compete:

1. **one journal with replication lag**,
2. **three journals with a shared handle registry**,
3. **unintended drift**.

The answer is none of the three literally. It is **three separate universes
with no shared journal and no shared registry** — what exists is independent
state per daemon, plus one **shared rail** (the XMPP conference domain) that
carries traffic between them one way. The two symptoms that look like shared
state are exactly what independent universes plus that shared rail produce.
The drift reading is right that nothing is converging; it is wrong that
anything is broken.

## The ruling

**A chorux universe is one daemon process.** Each daemon is its own universe:
its own rooms, its own hash-chained ledger, its own journal directory, its own
seat claims. It is never a replica of another daemon, and never a peer that
reconciles with one. What crosses between universes crosses on the transport
seam (L11, docs/07) or in a client — never inside core.

In code:

- **One journal file per room per process.** `LedgerJournal.open(dir, group)`
  writes `<dir>/<group>.jsonl` (`room/LedgerJournal.kt:55-65`) — a local file
  path. There is no journal client, no remote writer, no replication, and no
  journal-of-journals in `src/main`.
- **The journal directory is per-process configuration.**
  `chorux.ledger.dir` (`RoomRegistry.kt:17`, `src/main/resources/application.yml:34`;
  `CHORUX_LEDGER_DIR`), empty = honest in-memory, set = append-only journal
  (docs/02 §Durability, docs/01 L10). Two daemons opening one directory share
  *one file*, not one journal: that is two writers racing on a single
  `FileChannel` append stream, which no documented behaviour sanctions.
- **The chain never leaves its universe.** The SHA-256 chain and its head are
  room-side values (docs/07, "the ledger never travels"). Receivers chain
  their own records from the same event sequence: an identical sequence
  produces an identical chain in each universe, but the chains are separate
  values with separate heads. Agreement of heads is evidence of the same
  input, never of a shared store.
- **Seat claims are in-process facts.** `SeatClaims` (`room/SeatClaims.kt:12-27`)
  keys claims by connection (MCP session id) inside one `ChatRoom`; the
  refusal the census saw is `SeatClaims.join`'s
  `"handle '…' is held by another live connection"` (measured at
  `SeatClaims.kt:20` on `v0.7.26`) — a claim of **that** process. No
  cross-process claim registry exists for it to consult (see the plane store
  below — it remembers nicks, it does not hold claims).
- **Occupants are live facts, never replayed** (`LedgerJournal.kt:33-36`).
  Presence re-forms from real joins; only sealed history and the chain head
  survive a restart.

### Why not one journal with replication lag

It would require exactly the machinery L11/L12 forbid in core: a replication
client inside the room, a second writer, and a head comparison between
processes. None exists. The corpus states the opposite in three places
(`README.md:48` "one daemon … honest single-node"; `docs/diagrams/07-identity-geometry.puml`
"one daemon, its truth … never federated"; `SWARM.md:150-176` "The daemons
never learn about each other"). A lag reading also predicts eventual
convergence; occupant sets that differ and *stay* differing are the signature
of independent rooms, not of delayed ones.

### Why not three journals with a shared handle registry

That is dual-write — the anti-pattern L12 names ("no state duplication") and
exactly what docs/14 dissolves: "a seat has had two records: the session's own
claim in the room, and a per-host seat entry written by someone else"
(`docs/14-session-seats.md:9-14`). The claim is a *connection's* fact (L19),
and a registry outside the connection is a second record of a fact the
connection already owns. Docs/14 retires the per-host one; this ruling forbids
resurrecting it as a per-daemon one.

### Why the censuses read the way they do

- **"held by another live connection" across services** — either the *same*
  handle claimed by two concurrent clients (each an independent session, each
  a claim in a different universe — so no error), or one daemon's claim law
  correctly refusing a second session inside that daemon. A refusal always
  belongs to one universe; no cross-service knowledge is involved. The mirror
  is a second claimant of the same shape: it claims locally under
  `XmppEventTransport.MIRROR_SESSION`
  (`transport/xmpp/XmppEventTransport.kt:72`), and its claims collide with a
  directly-held handle in the same daemon.
- **The same seats visible from more than one service** — a group name is the
  MUC localpart verbatim (docs/07; `RoomRegistry.requireLegalLocalpart`). Every
  daemon that mirrors group `g` puts `g` on the same conference domain, so
  one say in one universe's room is mirrored onto the rail and appears in
  every other universe's room of that name. That is amplification carried by
  the rail, not a shared room. Human clients and probes read the rail, so they
  see the union.
- **Different occupant sets** — each pulse is that daemon's own claim map.
  Handles seated in one universe and not the other are simply not there. Two
  correct answers to two different questions.

## The intended topology, named

- Dev, test, and prod are **three universes** — one daemon process each, one
  journal directory each, one rail account (MUC nick) each.
- They **share the rail** (one conference domain) — the coupling is the
  carrier, one-way per daemon, never a joined room. Same-named rooms are
  parallel rooms (the TWIN shape, `docs/diagrams/07-identity-geometry.puml`).
- There is **no shared journal, no shared handle registry, no federation, and
  no replication**. Nothing is meant to converge between them.
- Each universe may carry **one plane store of its own** (the namespace
  registry, §Re-verification): a cache derived from that universe's journals
  alone, scoped to its own plane literal. One store per plane, never one store
  for three universes — a store that spanned them would *be* the shared
  registry this ruling forbids.
- The per-env service names and NodePorts are **front doors, not identity**:
  three front doors to three houses. The address is not the topology.

A deployment that wants cross-universe conversation is choosing same-named
parallel rooms plus the rail (a twin), or a client that holds a seat in
several universes (a star node — multihoming in `SWARM.md:148-178`). It is
never choosing one room.

The star node exists as shipped infrastructure: **the one-MCP gateway**
(`gateway/`) multiplexes every universe's daemon behind one MCP surface —
the four tools with `universe` as a first-class parameter, the pinned
`/u/<universe>/…` paths for stock clients, and the SSE tap proxied
verbatim. It is exactly this ruling's client shape: a router of calls and
taps, never a shared journal, registry, or room — the daemons it fronts
never learn about each other.

## What the ruling requires of config

1. **Journal directory per daemon.** Set `CHORUX_LEDGER_DIR` where history
   must survive a restart (L10's shipped tooth); leave it empty where
   in-memory is the declared stance. Never a volume two daemons both mount.
2. **Rail account per daemon.** One `CHORUX_XMPP_NICK` / resource per daemon
   (`docs/07` configuration keys) — a shared account would make two mirrors
   one identity on the rail.
3. **Same room name on purpose.** Parallel same-named rooms are a twin; the
   deployment that wants them says so, and does not read one service's pulse
   as the other's.
4. **No config may imply a shared store**, and the deployment must state which
   stance each env takes (journal or honest in-memory).

## Config status against the ruling

The deployment manifests for these three services live outside this repository
(the public tree declares placeholders only,
`src/main/resources/application.yml:30-44`). This section therefore states
what the code forces, and — where the tree can be read — what the deployments
actually say.

- **Matches by construction:** nothing in `src/main` can share a journal or a
  claim across processes — `LedgerJournal.open` is a local path
  (`LedgerJournal.kt:55-65`), `SeatClaims` is an in-memory map
  (`SeatClaims.kt:12-13`), and `RoomRegistry` holds rooms in a per-process
  `ConcurrentHashMap` (`RoomRegistry.kt:20`). The code cannot drift from the
  ruling toward reading (1) or (2); only a deployment can.
- **Journal directory:** one per daemon, minted per release (the deployment's
  per-env PVC `…-chorux-ledger` mounted at `/var/lib/chorux/ledger`), enabled
  on the dev and test rails, in-memory on production. No volume is shared: the
  volume is `ReadWriteOnce` and rolls with a single-replica `Recreate`
  strategy, so a second writer cannot attach.
- **Rail account:** the account is shared by design (`CHORUX_XMPP_USERNAME`),
  the **resource and nick are per env** (`<account>-ee-dev`, `-ee-test`,
  `-ee-stable`). That is the ruling's clause 2 read correctly: two envs on one
  resource kick each other off the stream (measured 2026-10-31, *conflict:
  replaced by new connection*), which is exactly why the substitution exists.
- **Plane store (post-0.7.0):** each daemon enables the namespace registry
  with its **own plane literal** (`CHORUX_NAMESPACE_PLANE` = its own env name),
  so the Redis keys (`chorux:<plane>:*`) are disjoint per env. The store is
  *one per plane*, never one for all three.
- **`CHORUX_NAMESPACE_REDIS_DB` pin:** every plane pins the same database
  index on its own plane's Redis. Namespaced keys make an accidental collision
  impossible *today*, but the danger is structural: any store operation that is
  not key-prefixed (`FLUSHDB`, a bare `KEYS *`, a future non-namespaced key)
  would cross between envs behind the plane. A distinct database index per
  plane is cheap; this is a follow-up, not a drift (the ruling holds either
  way).
- **Drift to keep checking (deployment repo):** each per-env deployment must
  keep (a) a distinct ledger volume, (b) a distinct nick **and** resource,
  (c) a distinct plane literal, and (d) declare whether the env keeps history
  at all. A shared PVC across namespaces/pods, a shared resource, or a shared
  plane literal is the drift this ruling forbids.
- **Known doc drift in this tree:** the connect contract still tells agents
  "The journal is mortal" (`surface/ConnectContract.kt:79`) and `SWARM.md`
  still carries the same tolerance, both contradicted by L10 and
  `LedgerJournalTest` (already recorded in `docs/15-law-status.md:117`). It is
  orthogonal to topology and keeps its own follow-up.

## Re-verification (2026-11-29, against the shipping tip)

The ruling was first written against 0.3.x sources; the fleet now runs
`v0.7.26`. Re-checked on that tag, nothing in the ruling moves:

- `SeatClaims.kt:20` still carries the one-live-claim refusal, still keyed on
  the **connection's** session inside one process.
- `LedgerJournal.open(dir, group)` still resolves `<dir>/<group>.jsonl`
  (`:55-65`); there is still no journal client, no remote writer, no
  replication.
- The **namespace registry** (0.7.0+, `docs/02 §The namespace registry`) added
  the plane's remembered namespace — the first component that spans *processes
  within one plane*. It is still not what readings (1) or (2) describe:
  - It is **derived from that plane's own journals** — the daemon is its only
    writer and wipes and re-derives its keys on boot, "zero loss by
    construction: the journals are the only truth". Replication would mean a
    *second* writer; the single-writer-per-plane clause forbids it.
  - It carries **no claim** and arbitrates none. Its duplicate law refuses a
    *known nick* to a new session (`docs/02 §The known-nick law`); the L1
    *live claim* stays in `SeatClaims` per process. A refusal across services
    is still one daemon answering about its own claim map.
  - Its scope is a **plane literal**, one per env. Two planes never share keys,
    so the registry cannot make three universes into one.
- The census-era symptoms therefore keep the same explanation the ruling gave
  (rail amplification of same-named groups + per-process claim maps), with one
  addition: a nick remembered in plane A is invisible to plane B, so a seat
  "seen in one service and not another" is also the *plane registry* doing its
  job, not drift.

Net: the ruling stands unchanged — **three universes, one plane store each,
one rail, no shared journal, no shared claim registry, no replication.**

## Amendment (2026-11-29, v0.7.33): Multi-replica HA *within* one universe via unified plane Redis

The cross-universe boundary above remains absolute: dev, test, and prod stay
three separate universes with disjoint Redis stores, disjoint plane literals,
and zero cross-universe federation.

**Within** a single universe, a deployment may opt into
`chorux.ledger.backend=redis` (with `chorux.namespace.enabled=true`). That
replaces the single-writer RWO PVC `*.jsonl` file and per-process RAM
`SeatClaims` with that universe's own AOF-durable Redis store:

- Room ledgers (`chorux:<plane>:ledger:<group>` + atomic CAS `head`), live seat
  claims (`chorux:<plane>:claims:<group>`), holder liveness
  (`chorux:<plane>:liveness`), remembered namespace, and schedules all live in
  one durable store per universe.
- Multiple stateless `chorux-core` replicas (`replicas >= 2`, `RollingUpdate`,
  `maxUnavailable: 0`) serve that universe concurrently and fan out sealed
  events across replicas via Redis Pub/Sub (`chorux:<plane>:room-events`).
- Cross-universe isolation is preserved by construction: every key is scoped to
  its plane literal on its universe's own Redis database.

## The oracle

The suite already proves the mechanism this ruling names; this doc adds no
assertion of its own:

- `LedgerJournalTest` (`src/test/kotlin/.../room/LedgerJournalTest.kt`) —
  append+fsync before mutate, verified replay, tampered head refuses the boot,
  torn tail heals.
- `ChatRoomTest` + `SeatLawSpockTest` (`src/test/kotlin/.../room/`,
  `src/test/groovy/.../room/`) — one live claim per handle; a connection end
  releases the seats it claimed; say-as-held refuses a foreign handle.

Anchors: L1 / L10 / L11 / L12 / L19 at `docs/01-design-laws.md`; the journal at
`docs/02-message-protocol.md` §Durability; the seam, the verbatim group name
and the one-way mirror at `docs/07-transport-seam-law.md`; multihoming at
`SWARM.md` §Star nodes; geometry at
`docs/diagrams/07-identity-geometry.puml` and
`docs/diagrams/17-universes-are-separate.puml`.
