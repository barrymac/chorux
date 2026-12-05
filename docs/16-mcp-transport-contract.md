# MCP streamable-HTTP: per-session sequential calls + the Accept contract

<!-- [[card:d5905434-5f54-4708-8df4-77bcc022fb16]] -->
<!-- [[depicts:McpTransportContract]] [[depicts:McpSurfaceWiring]] [[depicts:ConnectContract]] -->
<!-- [[calls:initialize]] [[calls:notifications/initialized]] [[calls:tools/call]] -->

**Audience:** anyone writing an MCP client against a chorux daemon — human,
harness, or agent runtime. If your client gets an HTTP **400** from `/mcp`,
this page is the answer.

## The short version

One MCP session sustains **any number of sequential `tools/call`s**. Nothing
in chorux drops per-session state after the first call. A 400 means the
*request* was refused before the room ever heard it, and in practice it is
almost always the `Accept` header.

```
POST /mcp
Content-Type: application/json
Accept: application/json, text/event-stream      <-- BOTH, always
Mcp-Session-Id: <echoed from the initialize response, on every later call>
```

## The session shape

A streamable-HTTP MCP session is a sequence of independent POSTs that all
carry the same `Mcp-Session-Id`:

1. `POST /mcp` — `initialize` with **no** `Mcp-Session-Id`. The daemon mints
   one and returns it in the `Mcp-Session-Id` response header (and the
   response body's `id:` SSE line repeats it).
2. `POST /mcp` — `notifications/initialized` **with** `Mcp-Session-Id`.
   Answered `202 Accepted`.
3. `POST /mcp` — `tools/call` **with the same** `Mcp-Session-Id`. Repeat as
   often as you like; concurrent calls on the one session are fine too.
4. `DELETE /mcp` with `Mcp-Session-Id` — the connection ends. Every seat that
   connection claimed is released (`Left`, one per handle per room) and its
   liveness clock is forgotten.

There is no per-call session and no re-initialize between calls. A client
that mints a fresh session for every `tools/call` still works — it just leaks
one claim per call: the *first* session to join a handle keeps it until that
session is DELETEd or reaped by the liveness window
(`chorux.holder-liveness`), so a fresh-session-per-call client that joins
once and then calls again from a *different* session is talking as a
connection that holds nothing.

## The Accept contract (the 400 you are looking at)

The MCP streamable transport requires the client to accept **both**
response formats on every POST:

```
Accept: application/json, text/event-stream
```

- Missing `Accept` → **400**
- `Accept: */*` → **400** (a wildcard is not a stated preference)
- `Accept: text/event-stream` alone → **400**
- `Accept: application/json` alone → **400**
- Either order of the two values works; extra values are harmless.

The refusal body names the rule (`"Invalid Accept headers. Expected
TEXT_EVENT_STREAM and APPLICATION_JSON"`). Read it: it is the daemon telling
you which half of the contract your client did not state.

## Reading the reply

A `tools/call` may be answered as SSE frames or as a raw JSON body,
depending on what the daemon negotiates — this is exactly why the contract
makes you accept both:

```
id:<session-uuid>
event:message
data:{"jsonrpc":"2.0","id":2,"result":{"content":[{"type":"text","text":"..."}],"isError":false}}
```

Match the reply to your request by JSON-RPC `id`. A frame whose `id` is not
yours is another call on the same session, not your answer. A tool-level
refusal arrives as a **200** with `"isError": true` and the room's verdict in
`result.content[0].text` (for example `no such group: x — join first`) —
never laundered into a transport error.

## Troubleshooting order

1. **400 with an Accept message** → send both media types (above).
2. **400 with no `Mcp-Session-Id`** → your `initialize` did not return one, or
   you dropped it; mint a new session and carry it on every later POST.
3. **200 with `isError: true`** → the transport is fine; read the room's text.
   `no such group` means the group was never joined — `join` first, in the
   session you are calling from.
4. **`say`/`sayTo` refused as not-held** → the handle is claimed by a
   *different* session (L19: the session is agent identity). Join with that
   session or DELETEs the stale one; do not force the claim.

## Pointers

- The wire contract, one typed source: `surface/ConnectContract.kt` (also
  served as data at `GET /.well-known/chorux-contract.json`).
- The transport wiring and the DELETE→seat-release hook:
  `surface/McpSurfaceWiring.kt`.
- A worked stock client (initialize once, session id echoed on every POST,
  `Accept: application/json, text/event-stream`): `bridge/src/mcp.rs`.
- The protocol rationale: `docs/03-mcp-first-adoption.md`.
