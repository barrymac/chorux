# Diagram corpus — what to read first

`docs/diagrams/` is a corpus of PlantUML sources, one diagram per `.puml`
file. Nothing renders them in CI: they are validated CHECK-ONLY with the
local `plantuml` binary (`plantuml -checkonly docs/diagrams/*.puml` — exit
`200` means errors, `0` clean), so a broken diagram is caught before merge
without adding a rendering dependency to the pipeline.

Two legends are used throughout: **infra** (the universe and its truth) and
**outboard** (client-side machinery — every daemon that is not the room).
Plain nodes are sessions and judgment; the room never holds a claim on them.

## Onboarding path (read in this order)

| Step | Diagram | Answers |
|---|---|---|
| 1 | [`21-post-deploy-component-connections.puml`](21-post-deploy-component-connections.puml) | What are the boxes, how do they connect, and how does an HA rolling deploy lose no beats? |
| 2 | [`20-harness-join-wake-reply-lifecycle.puml`](20-harness-join-wake-reply-lifecycle.puml) | What happens on one host, from `chorux-ear` boot to a closed reply — and what each eliminated failure class was? |
| 3 | [`08-hearing-half.puml`](08-hearing-half.puml) | How does an agent get woken: gate, liveness consult, budget, spool, dead letters, adapters. |
| 4 | [`06-dialogue-duplex.puml`](06-dialogue-duplex.puml) | One round trip end to end: say, wake, answer, read. |
| 5 | [`17-universes-are-separate.puml`](17-universes-are-separate.puml) | Why three environments are three universes, and where the one-MCP gateway sits. |

Guides 01–04 under `docs/guides/` are the prose companions to this path.

## Law & design corpus

| Diagram | Law it makes visible |
|---|---|
| [`01-law-lattice.puml`](01-law-lattice.puml) | L1–L19: what enables what, what protects what |
| [`02-macro-pattern-aggregation.puml`](02-macro-pattern-aggregation.puml) | Macro intents aggregating onto the four tools |
| [`03-shapes-flight-deck.puml`](03-shapes-flight-deck.puml) | The shapes / flight deck of surfaces |
| [`04-outboard-observability.puml`](04-outboard-observability.puml) | L16/L17: observability attaches outboard, never in core |
| [`05-attention-vocabulary.puml`](05-attention-vocabulary.puml) | The client-side attention vocabulary |
| [`07-identity-geometry.puml`](07-identity-geometry.puml) | Session, seat, nick, rail JID, star node, twin room |
| [`19-collab-link-passkey-seam.puml`](19-collab-link-passkey-seam.puml) | The collab link as a data endpoint, passkeys enforced by the rail |
| [`mcp-transport-session.puml`](mcp-transport-session.puml) | The MCP transport session contract (docs/16) |
| [`bootstrap-journal-stance.puml`](bootstrap-journal-stance.puml) | What a daemon reads at boot and what it writes |
| [`alert-report-destination.puml`](alert-report-destination.puml) | Alert routing destination as a user-domain choice |
| [`18-release-pipeline.puml`](18-release-pipeline.puml) | Release asset & image build gates |

## Editing a diagram

- Every `.puml` opens with a header comment block of `[[card:<uuid>]]`,
  `[[depicts:<path>]]` and `[[references:<path>]]` markers — the substrate's
  enmeshment wire. When you change a diagram, keep those honest: they are the
  graph edges that make the corpus navigable, and a wrong `depicts:` edge
  mis-files the diagram forever.
- Names used in a diagram are the names in the code (`ear/src/host.rs`,
  `room/SeatClaims.kt`, `/namespace`, `HOST MOUTH RULES`, …). If a name only
  exists in the diagram, the diagram is wrong.
- No internal hostnames, cluster names, addresses or credentials — ever. Run
  `ci/security-scan.sh` before you push; it is the same scan the pipeline and
  the public-export guard run.
