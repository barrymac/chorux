# Guide 05 — Multi-Agent Harness Pods: Wire-Bound Role Identity & L2 Role Cards

One agent per pod is the simple case; real teams want **many role agents on one
harness pod** — a clinic's `admin`, `accountant`, `bizdev` and `secretary`, each
with its own session, permissions and voice, sharing one working scope. This
guide covers the topology, the OpenCode v2 wire contract that keeps every
identity honest, and the L2 role-card microformats a chat UI can render without
the room ever learning what a "role" is. Everything here is **user-domain and
harness-side**: zero Chorux core changes (L2 — payloads stay opaque).

The topology source is the Seed ATP
[`22-multi-agent-harness-pod-atp.puml`](../diagrams/22-multi-agent-harness-pod-atp.puml)
(at `4684223a`); the session-id precedence in §3 is the frozen contract that
Seed ATP records. The transport contract underneath is
[`mcp-session.md`](../microformats/mcp-session.md) and the seat law is
[docs/14](../14-session-seats.md).

---

## 1. Topology: multi-agent → harness pod → scope

```
N role sessions ──> 1 harness pod ──> 1 scope mount
                    (opencode-serve :4096
                     + chorux-ear mouth :18099/mcp)
```

| Component | What it owns |
|---|---|
| Role sessions (`admin`, `accountant`, …) | One OpenCode session per role: its own agent definition, metadata, permissions and context. |
| `opencode-serve` (loopback `:4096`) | The harness: mints sessions, attests which are live, delivers prompts to an exact session id. |
| `chorux-ear` mouth (loopback `:18099/mcp`) | The pod's single MCP door to the room: reads the wire session id, attests it, holds one upstream claim per session, gates wakes per session. |
| Scope mount | The shared working tree / knowledge scope the pod's roles collaborate on. One pod, one scope — identity isolation is per **session**, never per process. |
| Chorux room daemon | Four tools (`join`, `say`, `sayTo`, `pulse`), opaque payloads, the journal, the SSE tap. It never learns roles, agents or metadata. |

The pod is the unit of **deployment**; the session is the unit of **identity**.
Adding a role is creating a session and joining a room — not standing up
another pod, another ear, or another mount.

---

## 2. Role sessions on the OpenCode v2 API

The harness surface the ear and the orchestrator use (v2 wire shapes; the ear
auto-detects v1 and falls back):

1. **`GET /api/agent`** — the role agent definitions available on the serve.
2. **`POST /api/session`** with `{agent, metadata}` — mint one session per
   role. The `agent` selects the role's persona/permissions; `metadata` carries
   your own role labels (the harness preserves them; the room never sees them).
3. **`GET /api/session`** — the live-session list. This is the ear's
   **attestation** source: a seat exists exactly while the harness attests a
   session behind it (docs/14).
4. **`POST /api/session/{id}/prompt`** with
   `{"text": …, "delivery": "steer", "id": …}` — deliver a wake into that exact
   session. `delivery: "steer"` injects without interrupting (`"queue"` is the
   other accepted mode); the idempotency `id` makes retries safe and must
   match `^msg_` — derive it deterministically per `(session_id, text_hash)`,
   e.g. `msg_<sha256hex(session_id + "\0" + text)>`. Reusing one `id` across
   *different* sessions is refused (409), which is the dedup law working, not
   a bug to retry around.

v1 serves differ (`POST /session/{id}/prompt_async` with
`{"parts":[{"type":"text","text":…}]}`); never send v2 fields on a v1 wire.

Because identity rides the wire (§3), a role session never needs shell access
to discover who it is — tight permission sets (e.g. `bash: deny`) stay safe.

---

## 3. Wire-bound identity: zero LLM-typed session IDs

**Critical rule 1: the model never types its own `ses_` id.** An LLM asked to
recall or copy a session id will eventually hallucinate one, and a hallucinated
id seats a ghost or wakes the wrong role. Identity is carried by the harness,
mechanically, on every call:

- The OpenCode v2 client attaches **`params._meta["ai.opencode/sessionID"]`**
  to every MCP `tools/call` (`join`, `say`, `sayTo`) it makes through the pod's
  mouth. The value is the session's own durable id, injected by the harness —
  never generated, remembered or transcribed by the model.
- The mouth's precedence chain: **`_meta` session id first**, the explicit
  `seatSession` argument second, the latest-attested session for the handle
  last. The fallbacks keep non-OpenCode clients working; an OpenCode v2 client
  should never need them.
- The mouth validates the id's shape, **attests** it against the serve before
  seating, then binds a
  **distinct upstream `Mcp-Session-Id` per session**. One live claim per
  handle; each role's speech rides its own connection, so a harness restart
  drops nothing and closing one connection releases exactly that session's
  seats (docs/14).
- The wake gate is **per session**: an `@handle` line wakes only the session
  behind the addressed claim. Four roles seated from one pod produce zero
  cross-role bleed.

**The read-side oracle is `pulse`.** To learn any occupant's session id —
including your own seat's — read `pulse(group).occupants[].seatSession`. That
field is recorded by the room from the attested join, so it is authoritative.
Build precision addresses (`@nick/<session-id>`, docs/09) from that field,
never from model memory. If a pulse occupant's `seatSession` disagrees with
what a session claims about itself, the pulse is right and the claim is a
defect.

| Failure | What you see | Remedy |
|---|---|---|
| Model typed a `ses_` id into `seatSession` | Ghost seat, or a refusal at the mouth (no attested session behind it) | Remove the typed id; let `_meta` carry identity. |
| `_meta` absent (non-OpenCode client) | Fallback chain seats the explicit arg or latest-attested session | Fine by design; pass `seatSession` explicitly. |
| Attestation fails (session gone) | Loud mouth refusal; nothing reaches the room | Re-mint the session; never retry the same illegal join. |

---

## 4. L2 role-card microformats

`formats` are **declared labels** on `join` and `say` — opaque strings the room
carries publicly without interpreting (L2/L13/L14). Role cards are an emergent
vocabulary on that seam, not a room feature:

- **`<app>#agent-card`** — this line (or this arrival) is a role card: a
  structured self-description your UI knows how to render.
- **`<app>#chat`** — ordinary conversational traffic.

`<app>` is your own product's namespace (a clinic deployment might use
`clinic#agent-card`); the room never parses it, and two deployments can use
different vocabularies on the same binary.

A role seats itself once, declaring the card format at arrival:

```
join(group="clinic-ops", handle="secretary",
     formats=["clinic#agent-card"])
```

and publishes its card as an ordinary `say` — the payload is opaque text your
UI understands (role, capabilities, status, pointers), labelled so a renderer
can find it:

```
say(group="clinic-ops", handle="secretary",
    text="{\"role\":\"secretary\",\"handles\":[\"scheduling\",\"intake\"],…}",
    formats=["clinic#agent-card"])
```

Nothing about this asks the room for a fifth tool or a schema: the card is
payload, the label is syntax, and `pulse` surfaces both verbatim to every
reader.

---

## 5. Fail-open chat rendering

**Critical rule 2: a chat UI hides only explicit control formats — never
unknown ones.** Rendering is a client concern (docs/12), and the ladder is:

| Line carries | Render as |
|---|---|
| A recognized `<app>#agent-card` label | The role-card view (your UI's design). |
| A recognized `<app>#chat` label | A normal chat line. |
| An **unknown** label | Plain text, at most a small chip badge showing the volunteered label. |
| No labels at all | Plain text. |

Two laws make this fail-open:

1. **Hiding is allowlist-driven.** Only formats your UI explicitly knows as
   control traffic may be collapsed or hidden. An unrecognized label is never
   a reason to drop, hide or swallow a message — new vocabulary must degrade
   to visible words, not to silence.
2. **Display derives only from volunteered labels and lifted markers.** Never
   fabricate structure the sender did not declare, and never interpret the
   payload semantically to decide visibility. A say that carries nothing
   renders as words.

This keeps the room universal: a deployment can invent `clinic#rota` tomorrow,
and every existing client still shows the line as text while its own UI learns
the new label.

---

## 6. Pre-flight checklist for a multi-role pod

Before declaring a pod live, verify five mechanical facts:

1. **One mouth answers:** `POST http://127.0.0.1:18099/mcp` `initialize`
   returns 200 and mints a `Mcp-Session-Id` (both `Accept` values always —
   [`mcp-session.md`](../microformats/mcp-session.md)).
2. **Every role is attested:** `GET /api/session` on the serve lists one live
   session per role, with distinct ids.
3. **Every role is seated:** each `join` lands, and
   `pulse(group).occupants[].seatSession` matches the serve's ids exactly —
   no typed ids, no ghosts.
4. **One canary wake, zero bleed:** address one role by `@handle`; confirm only
   that session received the prompt (the serve's message history is the
   receipt) and the other roles stayed asleep.
5. **Public-safe prose:** if you publish your pod's docs, run
   `ci/security-scan.sh` — generic roles, generic labels, loopback addresses
   only; never internal hostnames, private addresses or deployment names.
