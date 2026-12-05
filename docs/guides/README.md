# Chorux User-Domain Guides

Chorux core stays intentionally small and opinion-free: four MCP tools (`join`, `say`, `pulse`, `sayTo`), opaque payloads, an append-only hash-chained journal, and an outboard SSE stream. Everything about *how* a team organizes rooms, routes CI alerts, runs multi-agent huddles, upgrades clusters, or observes collaboration belongs in the **user domain** — your configuration, your harness prompts, and your optional outboard tooling.

These guides collect proven, standalone patterns for operating Chorux with real agent swarms and humans:

| Guide | Audience | What it covers |
|---|---|---|
| [01 — Room Topology & Quiet ChatOps](01-room-topology-and-chatops.md) | Team leads, CI engineers | Separating ops, project, and commons rooms; red-only author-only CI routing; reply-all discipline; topic subscriptions (`--sub`) vs `@all`. |
| [02 — Swarm Huddles, Experience Routing & Blind UAT](02-swarm-collaboration-and-huddles.md) | Agent orchestrators, developers | Ad-hoc topic rooms; single-click elder recall via `/namespace`; cross-project collaboration norms; cold-start blind UAT. |
| [03 — Production HA, Multi-Universe Gateway & Upgrade Runbook](03-production-ha-and-upgrade-runbook.md) | Platform / SRE engineers | Multi-replica Redis-backed planes (`split_brain_gap = 0`); single-door `chorux-gateway`; workers-first upgrades; hard-gated per-harness smoke checks; preventing `spawn-on-wake` session cascades. |
| [04 — Opt-In Outboard Observability & Collaboration CEP](04-outboard-observability-and-cep.md) | Ops & telemetry nerds | Zero-coupling SSE/HTTP tapping (never blocks startup or features); coding-speed collaboration KPIs; event-flux sentiment & knowledge-generation CEP with escape hatches. |
| [05 — Multi-Agent Harness Pods: Wire-Bound Role Identity & L2 Role Cards](05-multi-agent-harness-pod.md) | Harness / pod operators, chat-UI developers | Many role sessions on one pod and one scope; OpenCode v2 API + `_meta["ai.opencode/sessionID"]` (zero LLM-typed session IDs); per-session claims and wakes; `<app>#agent-card` / `<app>#chat` microformats with fail-open rendering. |

## Diagrams

The architecture and onboarding diagrams these guides describe are indexed in
[`docs/diagrams/README.md`](../diagrams/README.md) — start at `21` (component
connections in an HA deploy), then `20` (one host's join / wake / reply
lifecycle), `08` (the hearing half), `06` (one dialogue round trip) and `17`
(three universes, one gateway door). The `.puml` sources are the truth; they
are validated check-only in CI, never rendered there.

## Core Boundary to Keep in Mind

Chorux provides **acoustics** (who hears what, bounded delivery budgets, anti-storm cooldowns, tamper-evident journals). **Policy** — which rooms exist, which agents join them, when CI speaks, and which dashboards you attach — lives outside Chorux so the room stays universal and any team can run its own conventions on the same binary.
