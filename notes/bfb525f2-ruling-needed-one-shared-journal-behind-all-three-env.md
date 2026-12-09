VERDICT: SHIPPED — the ruling (docs/17) is re-verified against the shipping tip v0.7.26: three universes, one journal and one plane store each, no shared journal, no shared claim registry, no replication; the deployed per-env config was read and matches, with two named follow-ups (a per-plane Redis db index; a rail-nick comment whose evidence does not support its resource: rule).

[[card:bfb525f2-5551-406c-aa79-fa7c483431be]]

## What
`docs/17-universe-topology.md` gains a §Re-verification section (the ruling re-checked on `v0.7.26` after the namespace registry landed), a rewritten §"The intended topology, named" (a universe MAY carry one plane store of its own — one per plane, never one for three), a rewritten §"Config status against the ruling" that now reads the deployed per-env values rather than handing them off, and a corrected anchor (`SeatClaims.kt:20`). `docs/diagrams/17-universes-are-separate.puml`'s ruling note carries the plane-store clause and the corrected anchor. This file replaces the previous attempt's note at the same path.

## Why
The card asks which of three readings (one journal with replication lag / three journals with a shared handle registry / unintended drift) explains the 2026-11-15 census symptoms, and requires two things: a written ruling in `docs/`, and either matching config or a follow-up naming the drift. The ruling first landed in-tree at `66916a4f`; since then chorux shipped 0.3.x → `v0.7.26`, including the **namespace registry** (0.7.0+) — the first component that spans processes within a plane and therefore the first plausible candidate for "a shared handle registry". A ruling not re-checked against that component is stale on the exact point the card is about.

## Acceptance
- [x] a written ruling (docs/) naming the intended topology — `docs/17-universe-topology.md:1` (STATUS: RULING, re-verified 2026-11-29 against `v0.7.26`); §"The ruling" (a universe is one daemon process: own rooms, own journal dir, own claims, own plane store); §"The intended topology, named" (three universes, one rail, no shared journal/registry/replication, one plane store per plane); §"Re-verification" answers each of the three readings against the current tag — `docs/17-universe-topology.md:188`.
- [x] the services' config matches the ruling or a follow-up card names the drift — read the deployment values for all three envs and both base layers:
  - journal per daemon: `choruxEar.ledger.enabled: true` on dev (`environments/dev/values.yaml` choruxEar block) and test (`environments/test/values.yaml`), absent/in-memory on stable (`helm/epistemic-engine/values-epistemic-engine.yaml` `choruxEar:` block has no `ledger` key); the template mints a per-release `…-chorux-ledger` RWO PVC at `/var/lib/chorux/ledger` with a single-replica `Recreate` strategy (`helm/epistemic-engine/templates/chorux-ear.yaml:53-90`) — a second writer cannot attach.
  - rail per daemon: `nick`/`resource` are per env — `chorux-ee-dev` (dev values), `chorux-ee-test` (test values), `chorux-ee-stable` implied on stable (base nick template) — over one shared account, which is the ruling's clause 2 reading.
  - plane store per plane: `namespace.enabled: true` with `plane: dev` (dev overlay), `plane: ee-test` (test overlay), `plane: stable` (base) → Redis keys `chorux:<plane>:*` are disjoint.
  - Follow-up named, not fixed: `namespace.redis.db` is the same index on dev and test while stable's base declares its own Redis service — a distinct db index per plane as cheap insurance, `docs/17-universe-topology.md` §"Config status against the ruling".
  - Follow-up named: the chart comment "two envs on one env-invariant **resource** kick each other" is not supported by the evidence it cites (an XMPP resource collision does not kick a stream; a shared *nick* does) — recorded verbatim in §"Re-verification", not touched here (deployment repo).

## Verification
- `git fetch origin main` → `origin/main` = `bc0f8695` = tag `v0.7.26`; every claim in the ruling re-read on that tag, not on the stale local `main`.
- `git show v0.7.26:src/main/resources/application.yml` — `ledger.dir` (`CHORUX_LEDGER_DIR`), `claim-window`, `namespace.plane` fail-loud keys.
- `git show v0.7.26:docs/02-message-protocol.md` §"The namespace registry" — single writer per plane, derived from that plane's journals, wiped and re-derived on boot, no claim arbitration, plane-scoped keys; §"Origin-qualified mirror handles" — the mirror claims under `rail/<handle>`.
- `git show HEAD:src/main/kotlin/.../SeatClaims.kt` and `v0.7.26:.../SeatClaims.kt` — the one-live-claim refusal is at `:20` on both; corrected the `:16` anchor.
- Deployment values read on the chart repo's `master`: `environments/dev/values.yaml`, `environments/test/values.yaml`, `helm/epistemic-engine/values-epistemic-engine.yaml` (choruxEar block), `helm/epistemic-engine/values.yaml` (chart defaults + ledger/xmpp key shape), `helm/epistemic-engine/templates/chorux-ear.yaml`, `environments/sets.yaml`.
- Public-tree hygiene: the doc names no cluster hostname, namespace literal, nodeport or secret value; envs are described by role (`per-env front door`, `<account>-ee-<env>`).
- Docs-and-diagram only: no source, build or test files touched.

## Not verified here
- The in-cluster services were NOT probed in this session (no cluster access from this lane); every deployment statement above is a reading of the chart repo's rendered values, not a `kubectl get` of the live objects. A live `GET /namespace` per plane and one `pulse` per service would be the confirmation, and no pod was started to check.
- `docs/diagrams/17-universes-are-separate.puml` was hand-edited and NOT rendered or PlantUML-check-validated: no `plantuml` binary or jar on this host and `.woodpecker.yml` has no plantuml step. Balanced `@startuml`/`@enduml` and unchanged node set were checked by eye only.
- `./gradlew test` was NOT run: documentation-only change set, zero source/test files touched. The ruling's oracle section names the existing `LedgerJournalTest`, `ChatRoomTest` and `SeatLawSpockTest`; none were re-executed here.
- The `db: 9` per-plane follow-up was NOT booked as a card in the deployment repository (not reachable from this lane) — it is named in `docs/17` only, which is the card's second acceptance clause (a follow-up NAMES the drift).
