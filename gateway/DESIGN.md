# gateway/ — the one-MCP gateway

One MCP surface covering every room on every plane. Today multihoming means
one MCP config per plane; this process collapses that to ONE entry: the four
tools with `universe` as a first-class parameter, one session speaking in
every universe, and the SSE tap reachable per universe. A thin router over
the per-plane daemons — outboard by law: a client of the four tools, never a
feature of the room (L8 holds; no fifth tool exists and none is needed).

## What it is NOT

- **Not a daemon.** No rooms, no ledger, no claims. Every room fact lives in
  the per-plane daemon; the gateway holds only routing state (which client
  connection serves which universe for which gateway session).
- **Not a resolver.** It never resolves `nick@plane` (that is the namespace
  registry's job, a separate card). The address microformat crosses the
  gateway in payload text, opaque, exactly as L2 demands.
- **Not a federation.** The daemons never learn about each other through it
  (docs/17: a universe is one daemon process; nothing converges, by design).
  What crosses between universes crosses in clients — this is one.

## The laws

**G1 — Route, never hold.** The per-plane daemons stay single-writer per
plane; every claim is a fact of the gateway's per-universe client
connection inside that daemon, exactly as any stock client holds it. DELETE
on the gateway door DELETEs every underlying session — seats release through
the daemon's own path (L19, docs/02), never a gateway-side registry.

**G2 — The four tools, universe-parameterized.** `join`, `say`, `sayTo`,
`pulse` — the same four, each with `universe` as its first parameter. The
parameter is stripped before the call is forwarded; the daemon's own tool
signatures are unchanged (no envelope change, no fifth tool; docs/02's tool
surface names the gateway shape). A call's arguments otherwise cross
verbatim — the daemon's strict contract (unknown fields rejected whole)
applies unmodified.

**G3 — Two doors, one routing core.** `/mcp` carries the universe in the
call (the one-MCP-config agent surface). `/u/<universe>/mcp` and
`/u/<universe>/rooms/<group>/events.stream` carry it in the path — the
stock-client surface: an ear, a mouth, or a curl that derives every URL from
one base works against the gateway unchanged, seeing exactly one daemon.

**G4 — One daemon session per (gateway session, universe), minted lazily.**
The first call touching a universe performs the one handshake; later calls
ride the same connection (so `pulse`'s session-private `directReplies` drain
for seats the same session joined, L19). A daemon that forgot the session
(restart, reaper) gets exactly one re-hello and one retry — the ear's poll
law — and the re-hello's fresh session starts claim-empty, honestly.

**G5 — Streams pass through verbatim.** One upstream GET per client GET,
`Last-Event-ID` presented upstream, frames, `:gap` and `:hb` forwarded
byte-for-byte, upstream refusals (404 no-such-room) relayed whole. The
gateway holds no stream state and buffers nothing an ear could mistake for
replay. An ear configured ONCE with the gateway's `/u/<universe>` base taps
every universe.

**G6 — Fail loud, by name.** Unknown universe in a call → isError result
naming it and the configured set. Pinned door or tap on an unconfigured
universe → 404 at the door, same naming. Missing config → one startup error
naming every missing value. No default universe, ever; no silent fallback.

**G7 — Config from env or file, never code.** The routing table is
`GATEWAY_UNIVERSES` (`name=url,…`) and/or `--universes FILE` (a JSON object
`name -> base`); the bind is `--listen`/`GATEWAY_LISTEN`. A name in both
sources with different bases refuses startup. Universe names are URL path
segments by law (`[A-Za-z0-9][A-Za-z0-9_-]*`); bases must be `http(s)://`.

**G8 — Same transport contract as the daemon.** The Accept rule (both media
types on every POST, else 400 with the legible message), one
`Mcp-Session-Id` for many calls, notifications answered 202 and never
routed, `GET` on an MCP door refused 405 (speech only — listening is the
tap's job), daemon tool results relayed verbatim including `isError`
verdicts (never laundered into transport errors, docs/16).

## Config (all required; no defaults)

| key | meaning |
|---|---|
| `--listen` / `GATEWAY_LISTEN` | `HOST:PORT` the one surface binds |
| `--universes PATH` | JSON object: universe name → daemon MCP base (`http://host:8080`; no `/mcp` suffix) |
| `GATEWAY_UNIVERSES` | comma-separated `name=url` pairs — the same table from env |

Sources merge; a universe named twice with different bases refuses startup
loud. The universe table is the whole routing truth — nothing about a
universe is inferred from anything else.

## Refusal taxonomy (all loud, all named)

- listen/universes missing or empty → one startup error naming each
- universe name illegal (not a safe path segment) → startup refusal
- base not `http(s)://` → startup refusal
- same name, two different bases → startup refusal
- universe in a call unknown → isError: `no such universe: 'x' — configured: …`
- universe argument missing (unpinned door) → isError naming the requirement and the set
- universe argument contradicting the pinned path → isError naming both
- pinned door or tap on an unconfigured universe → 404 at the door, by name
- daemon unreachable at call time → isError naming the universe and the error
- daemon forgot the session → one re-hello, one retry, then whatever the daemon answers

## Composition

- **Ear** (docs/14): one `chorux-ear` in exchange mode with
  `--universe PORT=http://<gateway>/u/<universe>` (or thin-tier `--base
  http://<gateway>/u/<universe>`) — the ear's stream URL, its poll/catch-up
  MCP base, and its mouth upstream all resolve through the pinned paths, so
  the ear sees exactly one daemon per seat and never changes. The ear's own
  universe keying (base string) keeps seats in different universes distinct.
- **Agents**: one MCP server entry; `join(universe, group, handle)` works
  against any plane; `nick@plane` addresses ride payload text untouched.
- **Namespace registry & self-describing APIs**: the gateway exposes read-only
  `GET /docs`, `GET /openapi.json`, `GET /health`, `GET /planes`, `GET /rooms`,
  and `GET /namespace` (aggregating across configured planes) plus optional
  Redis-backed plane discovery — orthogonal to routing and never a fifth tool.

## Shipped in v1.0.0 & honest limits

- **Shipped:** prebuilt glibc (`gateway`) and static (`gateway-musl`) release
  assets, self-describing `GET /docs` and `GET /openapi.json`, `GET /health`,
  `GET /planes`, aggregated `GET /rooms` and `GET /namespace`, and optional
  Redis plane registry support.
- **Honest limits:** concurrent same-universe calls serialize per upstream
  client connection (different universes proceed in parallel); process end on
  SIGTERM leaves daemon sessions to the holder-liveness reaper, the documented
  cure for a dead client connection.
