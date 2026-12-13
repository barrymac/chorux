VERDICT: SHIPPED — the 400 was the transport's strict Accept rule (not lost session state); the wire now pins one session across many calls, and the rule travels on both connect-contract mounts with a readable refusal.

[[card:d5905434-5f54-4708-8df4-77bcc022fb16]]

## What
Pinned the streamable-HTTP transport contract on the wire: `TransportSessionTest` proves one `Mcp-Session-Id` sustains `join` + five `say`s + repeated `pulse`s (plus concurrent calls, `tools/list`, and `DELETE` seat release), and the Accept rule (exact membership of `application/json` AND `text/event-stream`) is now stated once in `surface/TransportAcceptContract.kt`, carried by both connect-contract mounts, and rendered as an actionable 400 instead of a stack trace.

## Why
A client that got an HTTP 400 on a second `tools/call` had no way to tell a transport refusal from a dead session: the cause is the Accept header (the transport refuses `*/*`, either value alone, or no header at all), raised BEFORE the room hears the call, and the body that named it was a serialized `McpError` — a ~40-frame stack trace of Spring AI internals. Nothing in the repo told a client the rule or that one session serves many calls, so the natural (wrong) workaround was a fresh session per call, which then leaks seat claims.

## Acceptance
- [x] one session sustains sequential tools/calls per the spec — `src/test/kotlin/it/coining/chorux/surface/TransportSessionTest.kt` (`one session sustains sequential tools calls and keeps its seat`) drives initialize → notifications/initialized → `join` → 5×`say` → 4 `pulse`s down one session id over real HTTP: every call 200, no `isError`, seat still held, all five says in room history. Live probe against a booted daemon: `join` 200, `pulse` 200, `pulse` 200 on one session.
- [x] the Accept-header rule documented where a client can find it — `surface/McpTransportContract.kt:19-48` (one typed source) mounted twice: `ConnectContract.instructionsText()` (MCP initialize) and `ConnectContract.renderJson()` `transportAccept`/`transport` (`GET /.well-known/chorux-contract.json`, verified live: `transportAccept = application/json, text/event-stream`). Long form: `docs/16-mcp-transport-contract.md`; diagram `docs/diagrams/mcp-transport-session.puml`.

## Verification
- `./gradlew test` — **120 tests, 0 failures** (117 before; +3 net: 4 in `TransportSessionTest`, 3 in `TransportAcceptContractTest`).
- Regression-guard proven to bite: mutating `McpTransportContract.ACCEPT_HEADER` to the SSE-only value makes 3 of the 4 `TransportSessionTest` cases fail with `expected: <200> but was: <400>`; restored.
- Live daemon (port 18083): accept matrix re-measured — documented header and swapped order 200; `application/json`, `text/event-stream`, `*/*`, absent header all 400. Refusal body now: `{"jsonrpc":"2.0","error":{"message":"Invalid Accept headers: ... Send \`Accept: application/json, text/event-stream\`...","accept":"application/json, text/event-stream","fix":"..."}}`.
- Non-MCP routes unaffected: `/.well-known/chorux-contract.json` 200 under `Accept: application/json`; `GET /rooms/{group}/events.stream` 200 under `Accept: text/event-stream` (pinned by `non-MCP routes are not gated by the transport's Accept rule`).
- No API/tool-surface change: still four tools, `ConnectContractTest` green, so L8 and the contract tripwire hold.

## Not verified here
- No plantuml binary in this pod, so `docs/diagrams/mcp-transport-session.puml` was NOT check-validated (hand-checked against the existing diagram conventions in `docs/diagrams/`); CI check-only validation is the first real gate it will see.
- The Rust clients (`bridge/src/mcp.rs`, `ear/`) were not built or run — no cargo toolchain work was done; their `Accept: application/json, text/event-stream` header already matches the documented value, but that claim rests on reading the source only.
- The in-cluster deployed daemon (the one that produced the 2026-11-15T01:40Z evidence) was NOT redeployed or re-tested; all live probes ran against a local `bootRun` on this host. Post-deploy confirmation of the new refusal body in-cluster is pending.
- Kotlin/Groovy only; the Clojure reference trio was untouched and its parity batteries were not re-run in isolation (they are part of the 120-test green run).
