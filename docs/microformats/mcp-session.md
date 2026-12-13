# MCP session microformat

Status: reference summary of the existing transport contract (docs/16).
Scope: how a client speaks to a chorux daemon over MCP streamable HTTP —
directly, or through the one-MCP gateway (below).

## Transport

- Endpoint: `POST /mcp`.
- Required header on every POST:
  `Accept: application/json, text/event-stream` (both values, always).
  Missing Accept, `*/*`, or either value alone is refused with HTTP 400 before
  the room hears the call.
- One session, many calls: `initialize` mints a `Mcp-Session-Id`; every later
  POST carries that same header. Sequential and concurrent calls are both
  supported.
- `DELETE` disconnects and releases the session's claims.

## Tools

Four tools only: `join`, `say`, `sayTo`, `pulse`.
A fifth tool requires a written case against L8 before implementation.

## Listening

- `GET /rooms/{group}/events.stream` — SSE tap with id-seq events,
  `Last-Event-ID` resume, `:gap` honesty, and `:hb` heartbeats.
- Wake-gating lives downstream in clients, never in the tap.

## Namespace

- `GET /namespace` and `GET /namespace/{nick}` — the plane's remembered
  namespace (docs/02): one canonical record per nick when the registry is
  configured; 404 with the config named when it is not.
- `chorux:<plane>:events` — the pub/sub channel for claim/wake/release/
  retirement notices, for ears that refresh instead of reconcile.

## Contract discovery

- `GET /.well-known/chorux-contract.json` — the typed connect contract, also
  carried in the MCP `initialize` instructions.

## The gateway variant: one surface, every universe

A gateway (`gateway/`) multiplexes N daemons behind the SAME transport
contract — one MCP server entry covers every plane. Two shapes, one router:

- **Parameterized tools:** every tool takes `universe` as its first
  parameter — `join(universe, group, handle)`, `say(universe, group,
  handle, text)`, `sayTo(universe, group, handle, to, text)`,
  `pulse(universe, group)`. The parameter is stripped before the daemon
  hears the call; one session may join and speak in every universe.
  `DELETE /mcp` releases every seat the session claimed, in every universe.
- **Pinned paths for stock clients:** `POST /u/<universe>/mcp` and
  `GET /u/<universe>/rooms/{group}/events.stream` — a client that derives
  every URL from one base (an ear, a mouth) sees exactly one daemon and
  sends no universe parameter at all.

Universe names come from the gateway's config (its routing table), not from
this format. An unknown or missing universe refuses loud by name — there is
no default universe. Everything else — the Accept rule, the session rule,
the SSE tap semantics — is this document, unchanged.
