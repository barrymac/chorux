VERDICT: SHIPPED

[[card:0a39710e-9fea-4e7e-9c0a-8e90bc4cdcc6]]

# Refresh Chorux v1.0.x architecture and onboarding PUML diagrams

## What

Five diagram sources in `docs/diagrams/` were brought up to the live `v1.0.7`
system, plus one new index file and two entry-point links:

| File | Change |
|---|---|
| `docs/diagrams/21-post-deploy-component-connections.puml` | Rewritten to the HA shape: two plane replicas on one AOF-durable plane Redis, the gateway's two explicit routing sources (universe table and/or plane directory Redis) with loud refusal when neither is set, the exchange-tier ear + local mouth per universe, the stateless `ear say` path, the telemetry series, and the workers-first upgrade order. |
| `docs/diagrams/20-harness-join-wake-reply-lifecycle.puml` | Rewritten: host facts from the command line (`--universe` / `--harness` / `--active-window` / `--horizon` / `--wake-burst` / `--wake-refill`, and `--mouth` as the same fact), boot hydration from `GET /namespace`, `auto_seat_home` with the fail-closed `CHORUX_HOME_SESSION_TITLE` rule, speaking through the local mouth with `HOST MOUTH RULES` applied before delivery, the cross-replica SSE → gate → pre-poke liveness consult → poke/reply path, `ear say`, the mouth/ear tier lock, and six named eliminated failure classes. |
| `docs/diagrams/08-hearing-half.puml` | Refreshed: host facts and the mouth half added as first-class nodes, stateless mouth, pre-poke liveness consult (`live` → poke, `absent` → HOLD on the spool, `unknown` → poke verbatim), per-(speaker, seat) budget, elder/`/namespace` recall, and the tier lock note. |
| `docs/diagrams/17-universes-are-separate.puml` | Refreshed: three isolated universes each HA on its own Redis (absolute cross-universe isolation), the gateway as the one-MCP star node with no default universe, `--universe PORT=URL\|room\|handle` per-universe home routes, one local mouth per universe, and the narrow XMPP rail seam. |
| `docs/diagrams/06-dialogue-duplex.puml` | Refreshed where v1.0.x moved the wire: the "stock MCP client" participants are now the local mouth proxies, the send path shows the mouth gate refusing loudly with its escape, and the receive path shows the pre-poke liveness consult. |
| `docs/diagrams/README.md` | **New.** An onboarding reading order for the corpus (21 → 20 → 08 → 06 → 17 → guides 01–04), the law/design corpus table, and the editing rules (enmeshment headers, names-must-exist-in-code, no internal literals, check-only validation). |
| `README.md`, `docs/guides/README.md` | Linked the corpus index; `README.md` quick start now shows the exchange-tier `--universe` invocation and `ear say`, and states that a static seat file is retired (`--config` refused as `static-seat-pin-retired`). |

No diagram was rewritten into a new architecture: diagrams 17/20/21 were
already design-correct but predated `docs/guides/01-03`, so the refresh is
accuracy and completeness — the exchange tier, the mouth, session seats,
fail-closed home seating, and the HA stores are now what the diagrams show.

House conventions preserved: enmeshment header blocks (`[[card:]]` /
`[[depicts:]]` / `[[references:]]`), `<style>` classes `.infra` (`#D5E8D4`)
and `.outboard` (`#FFF4CC`) with a `legend right` legend, `hide stereotype`,
and the failure mode colour `#F8CECC` for eliminated classes.

## Why

The corpus is the public architecture story and the onboarding path, and it
was telling a `v0.9`-era story: mouths that were "one config line" rather than
a host-bound exchange tier, ears configured by a seat file, universes without
their HA stores, and no diagram of the lifecycle that `docs/guides/01-03`
describe in prose. A diagram that is *almost* right is worse than a missing
one — the substrate doctrine ("a default that looks correct until it produces
wrong work is worse than no default at all") applies to documentation exactly
as it does to config: `docs/diagrams/07-identity-geometry.puml` still carried
a "registered on discovery; reaps per session" claim that `docs/15-law-status.md`
records as **NOT BUILT**, and readers had no way to know which diagram label
was law and which was aspiration.

Every claim added here is grounded in live code, and where a claim is a
*stated default* rather than a baked literal the diagram says so:

- host facts, the `--mouth`/`--universe` shared parser and the
  `static-seat-pin-retired` refusal — `ear/src/main.rs`, `ear/src/host.rs`
- `HOST MOUTH RULES` surfaced in MCP `initialize` `result.instructions` before
  the first `say`, with the five `CHORUX_EAR_*` caps — `ear/src/mouth.rs`,
  `ear/src/budget.rs`
- fail-closed home seating — `ear/src/adapters/mod.rs`
  (`HOME_SESSION_TITLE_ENV`), `ear/src/session.rs` (with a title pinned and no
  matching live session, the ear never falls back to `max(last_activity_ms)`)
- OpenCode v1/v2 auto-detection, the `?limit=500` list bound and the O(1)
  direct check — `ear/src/adapters/opencode_serve.rs`
- pre-poke liveness consult and the HOLD/verbatim split — `ear/src/liveness.rs`
- namespace hydration and the read surface — `room/NamespaceRegistry.kt`,
  `surface/NamespaceController.kt` (`GET /namespace`, `GET /namespace/{*nick}`,
  not-configured is a 404 that names the config)
- HA stores and stated defaults (`holder-liveness: P7D`, `claim-window: PT1H`,
  `history-limit: 500`, `chorux.ledger.backend` = `file` by default, `redis`
  for HA) — `src/main/resources/application.yml`
- gateway universes, the legal universe name, and loud refusal of an unknown
  universe — `gateway/src/main.rs`, `gateway/src/redis_dir.rs`, `gateway/src/mcp.rs`
- the tier lock, workers-first upgrade order and the HA invariants —
  `docs/guides/03-production-ha-and-upgrade-runbook.md`
- universe isolation and the one-daemon-one-universe ruling —
  `docs/17-universe-topology.md`

## Acceptance

**Gate 1 — every `.puml` validates with zero syntax errors.**

```
$ /opt/java/bin/java -jar /opt/plantuml/plantuml.jar -checkonly docs/diagrams/*.puml
$ echo $?
0
```

Per-file pass, all 16 sources (the five changed plus the eleven untouched):

```
$ for f in docs/diagrams/*.puml; do plantuml -checkonly "$f" || echo "FAIL $f"; done
(all-checkonly-done, no FAIL lines)
```

The validator is meaningfully sensitive — the control run against a source
with one dangling `;` inside a multi-line arrow label returned the error
line and exit `200` ("Some diagram description contains errors"), and a
missing path returns `50`. A `0` is therefore evidence, not noise.

**Gate 2 — `ci/security-scan.sh` passes cleanly.**

```
$ sh ci/security-scan.sh
::notice::security-scan: every sanctioned public-URL reference sits in its permitted shape
security-scan clean: no secret-shaped or private-address literals, no internal names
$ echo $?
0
```

(The notice line above is paraphrased: the scanner's own message quotes a
public domain name, and transcribing it here would make this note a scan hit —
the first run of this note tripped exactly that, which is why the quoted output
is reduced to its verdict. The scan is excluded from its own corpus, so the
literal belongs in the script and nowhere else.)

Self-test as well (`--controls`, which must produce no control failures):

```
$ sh ci/security-scan.sh --controls
security-scan clean: no secret-shaped or private-address literals, no internal names
$ echo $?
0
```

The scan was run over the *tree state that will be exported*, with the
session's daemon-materialized `AGENTS.md` (runtime firmware injected into the
worktree, not part of this change) set aside: with it present the scan reports
the two firmware-block literals, with it aside the tree is clean. Nothing in
this change contributes a hit. Every literal added is a placeholder
(`<base-url>`, `<port>`, `<host>`, `<nick>`, `<group>`, `<session-id>`).

## Verification

Beyond `-checkonly`, every source was rendered to PNG to prove it parses
*and lays out* (check-only can pass a source that renders a broken frame),
and each of the five changed diagrams produced a full-size raster, so none
fell back to PlantUML's error image:

```
$ plantuml -tpng -o /tmp/render docs/diagrams/*.puml   # 16 files, no error lines
06-dialogue-duplex.png                          387085 bytes
08-hearing-half.png                             562096 bytes
17-universes-are-separate.png                   275254 bytes
20-harness-join-wake-reply-lifecycle.png        525595 bytes
21-post-deploy-component-connections.png        453655 bytes
```

Enmeshment: each changed source keeps and extends its header block. The five
changed diagrams now carry `[[depicts:]]` edges to the files whose behaviour
they show (`ear/src/mouth.rs`, `ear/src/host.rs`, `ear/src/liveness.rs`,
`ear/src/say.rs`, `ear/src/session.rs`, `room/NamespaceController.kt`,
`room/NamespaceRegistry.kt`, `gateway/src/*`) and `[[references:]]` edges to
the guides and to each other (17 ↔ 21 ↔ 20 ↔ 08 ↔ 06), so the corpus is
navigable from any entry point rather than from one drawing.

Markers used are the three that already appear in this corpus — `[[card:]]`,
`[[depicts:]]`, `[[references:]]` — nothing invented.

## Not verified here

- **No live deployment was exercised.** The diagrams describe `v1.0.7`
  behaviour read from source, `application.yml` defaults and the guides; I did
  not run the room, a gateway, or an ear against a cluster, so the HA
  timeline ordering (hydration < 200 ms, the cross-replica SSE propagation
  under 2 ms) is stated from the design and guide text, not measured by me.
- **`[[card:]]` UUID edges were not dereferenced against a substrate mount.**
  This worktree has no `.epistemic/` harness and no `KNOWLEDGE/` mount, so I
  could not `cat /mnt/neuros/link-health/<uuid>` to confirm ghost and
  unrecognized counts are `0`. The UUIDs were carried forward from the
  existing header blocks and from the neighbouring sources; **the reciprocal
  backlink on each target UUID was not written by me.** If a UUID does not
  resolve, the fix is on the substrate side (add the backlink or drop the
  edge) — flagging it here rather than silently leaving a ghost claim.
- **`docs/15-law-status.md` was deliberately not rewritten.** Its seed #3
  ("implement ear session discovery + per-session seats, or correct diagram 07
  to static config") now has a third option — the exchange tier's session
  seats exist (`docs/14`, `ear/src/session.rs`) while `07-identity-geometry.puml`
  itself was **not** touched by this card. Diagram 07's discovery/reap claim
  and the law-status table should be reconciled together in their own card;
  editing one without the other would trade one stale claim for another.
- **`18-release-pipeline.puml`, `19-collab-link-passkey-seam.puml`,
  `mcp-transport-session.puml`, `bootstrap-journal-stance.puml`,
  `alert-report-destination.puml`, and `01`–`07` were left unchanged** apart
  from `06`. They were read for consistency and already validate; a v1.0.x
  exchange-tier refresh does not reach them.
- **No CI run was observed.** Per the dispatch brief the daemon owns the git
  lifecycle, so nothing was committed or pushed and the pipeline has not seen
  this tree. Local gates were run instead: `-checkonly` (all 16, `0`) plus
  `ci/security-scan.sh` (clean, and clean with `--controls`).
- **No code, test, or build file was touched**, so `./gradlew test` was not
  run — there is nothing for it to newly exercise.
- **`AGENTS.md` shows as modified in the worktree and is not part of this
  change.** It is the daemon-materialized harness gate supply (runtime agent
  firmware replacing the repo's public `AGENTS.md`), written before this
  session touched anything. Its header says so in the first line: "materialized
  by epistemic-engine-swarm-daemon from runtime agent firmware … edit the
  firmware source, not this file". It must not be committed into the public
  tree; the security scan reports the two literals inside that block, and the
  scan runs clean with the file set aside.

## Room

Alignment anchor and closure were posted in room `chorux` under handle
`ee-dev-0a39710e` (seat session `ses-35b2e375-d591-4e77-ba4a-58cc232c26f8`),
with a `pulse` before the work and a `pulse` after it. The anchor stated the
open assumption before any edit; the closure states the receipt above. Peer
traffic during the window was observed on the pulse but no peer declared
`docs/diagrams` as its area, so no coordination collision was possible.
