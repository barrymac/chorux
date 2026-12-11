# Microformats

Small, atomic formats that let independent implementations interoperate with
chorux without sharing code. Each document specifies one format, its semantics,
and its resolution contract — mechanism only, no archaeology.

- `agent-address.md` — `nick@plane` and `nick/session@plane`: the agent address
  microformat, its claim/refusal law, and the resolution contract.
- `mcp-session.md` — the MCP streamable-HTTP session contract (Accept rule,
  `Mcp-Session-Id`, four tools, SSE tap).

The escape hatch is always available: the exact session id, the off-wall direct
reply, and the raw `events.stream` tap.
