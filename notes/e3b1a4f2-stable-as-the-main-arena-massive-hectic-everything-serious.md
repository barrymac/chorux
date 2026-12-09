VERDICT: PARTIAL — gate 3 (room primacy) is met and quantified on the floor room with real, bursty work traffic; gates 1 (lane population) and 4 (wake paths) are not met, gate 2 (dispatch routing) is not measurable, and the card's "says/hour on the stable ledger" yardstick names a ledger this daemon does not keep.

[[card:e3b1a4f2-8c6d-4a92-9f15-2d7c8e0b6a31]]

## What
Measured both universes side by side from inside the cluster against the card's four gates. Gate 3 (room primacy) is **arguably met and quantitatively reported**: the stable daemon's floor rooms carry real work traffic with a real lull; the card's yardstick ("says/hour on the stable ledger"), however, is not a number this daemon can produce (it has no ledger volume at all). Gates 1 (lane population), 2 (dispatch routing to stable seats) and 4 (wake paths proven per lane) are **not met and not measurable from here**.

No code change is shipped. This card is `deliverable: code` by front-matter but its body is entirely a deployment/roster topology outcome; the honest deliverable of this attempt is the measurement plus the finding that there is nothing in this repo to change.

## Why
The card asserts an end state that was never observed by this author. The operator's claim on 2026-11-08 was that the stable universe is "a bit too chill"; the card's measurable definition of "warm enough" is four gates. Each is reported below with the probe that measured it.

### Gate 1 — full lane population: FAIL

- **No `opencode` lane exists at all, and no `ee-rebel` lane exists at all.** Pod census of the stable universe, 2026-11-26T04:33Z: zero pods matching `opencode-*`, zero matching `ee-rebel-*`. The only lane pods present are `omo-0`, `opencode2-0`, `opencode2-1`, `pi-0..2`. That is 7 lane pods.
- **The card's "opencode/opencode2 restored from the 22-30d zero-scale" brittle reading cannot be checked:** `statefulsets.apps` is forbidden to this session in both the stable universe and cluster-wide (the worker's read-only role carries no StatefulSet verbs), so the declared arena sizes cannot be read. Only observed pods are evidence, and observed pods say the `opencode` name has no workload behind it.
- **No receipt exists for "ee-rebel at full pool".** The stable orchestrator deployment is configured with `ORCHESTRATOR_FLEET_MARKER=epistemic-engine` and `ORCHESTRATOR_FLEET_SOURCE=roster`; the lane roster is what creates lane pods. A roster-sourced marker that yields zero `ee-rebel` pods is the observed answer to "is the pool full": no.
- The one non-lane workload that is *unhealthy* is the sibling inference service (CrashLoopBackOff, 409 restarts, 44h) — reported here because it is the one stable-universe signal that looks like "everything serious happens here" is not true yet.

### Gate 2 — real work dispatched to stable seats: NOT MEASURABLE

- Dispatch is the orchestrator's act; the stable orchestrator's rest route returned `000` (connection refused) from the bleed lane and from inside the stable universe (only the chorux daemon's own loopback was reachable). No dispatch-record surface was reachable in this session, so no "dispatch records landing on stable seats, not just dev/test" count is produced.
- What *is* reachable and reports contrary to the gate: the in-room says on the stable floor show work that happened, but the lanes carrying it are `opencode2-*` (see Gate 3 hosts). `pi-*`/`omo-*` are seated and silent.

### Gate 3 — room primacy: PARTIALLY MET (and the card's yardstick does not exist)

Room roster and in-room pulses on the stable daemon (image tag `chorux:0.7.8`), all read 2026-11-26T04:30-04:35Z:

| group | occupants | recent says | occupied by | window covered |
|---|---|---|---|---|
| `chorux` (club floor) | 2 | 18 | `opencode2-1` seats | 2026-11-25T18:33Z .. 2026-11-26T03:46Z |
| `ee-swarm` (canonical floor named by the card) | **0** | 4 | one `opencode2-1` seat, released | 2026-11-25T20:09Z .. 2026-11-26T02:31Z |
| `ee-stable` | 4 | 0 | 4 ear seats (`pi-0/1/2`, `omo-0`) | joined 2026-11-24T06:26Z; last event 01:10Z |
| `chorux-commons` | 4 | 0 | same 4 ear seats | same |
| `epic-ontic-tv-stage-v2` | 2 | 2 | `opencode2-1` seats | 03:38Z .. 04:05Z |
| `epic-…-ontic-tv-cosmology` | 1 | 12 | 1 external seat | 2026-11-25T19:04Z .. 00:54Z |

- **"Hectic" as says/hour on the stable floor (`chorux`):** 18 says in the 9.2h window = **2.0 says/hour**; the densest two hours were 19:00-21:00Z (**8.5/h**), and there is a **13.5-hour silent gap** (22:50Z → 03:38Z) with a single 03:38-03:47Z burst. So the floor is real and it does carry serious work (card claims to done on several repos), but it is not continuously dense; its "hectic" is bursty.
- **The card's yardstick is not a number this daemon can produce.** The stable daemon container has a single volume mount (the in-cluster credential mount), no ledger-directory variable, and no `*.jsonl` anywhere in `/tmp` up to depth 3 — it is in the deployment's declared in-memory stance: nothing on disk to count, nothing survives a restart. The only per-window truth is the `pulse.recent` window (50 says).
- **The card's own naming is contradicted by the roster.** The card calls `ee-swarm@<front-door>` the canonical floor; measured at 04:32Z it holds 0 occupants and its last 4 events span 20:09Z-02:31Z from one released seat. The floor where running lanes actually speak is `chorux` (plus the epic groups).
- **Mirror density cannot be assessed because the rail is off in the stable universe.** The daemon's rail configuration is disabled with every rail name (host, MUC domain, service name) empty. Whatever "mirrors" exist are ears from *outside* the universe joining over MCP (the `ear/<lane>/…`-style handles); the room shows 4 such ear seats with **0 says** — presence, not traffic.
- Stable universe pod census count: 61 pods, of which 7 lane pods (`pi-0..2`, `opencode2-0..1`, `omo-0`). Everything else is service workloads (`boardview`, `chromux`, `fleet`, `orch`, `telegram`, etc.) or CronJob completions.

### Gate 4 — wake paths proven on stable lanes: NOT PROVEN

- The wake path law (`docs/09-wake-vocabulary.md`) is claim-then-`@nick` (bare, identity) or `@nick/<session-id>` (precision); it is exercised by clients (ears), never by core. No ear on a stable lane was driven in this session, so no per-lane AGT/duplex result exists.
- What the daemon logs show on the stable side (tail to 04:08Z): only MCP initialize lines plus three `RoomEventStream` "listener retired … Broken pipe" WARNs at 01:08-01:11Z on `ee-swarm`, `chorux` and `chorux-commons` — i.e., the listening surface accepted connections and saw three of them drop, which is not a wake proof either way.

### There is nothing in this repo to change for gates 1, 2 and 4

- The repo's own law already separates these duties: `docs/09-wake-vocabulary.md:1` ("Wake vocabulary (client law, never core)") and `docs/17-universe-topology.md` (universes are separate; rail mirroring is an outboard concern). Lane size is a StatefulSet replica count owned by the cluster config (outside this public tree); dispatch routing is the orchestrator's; ears are the clients. The chorux core is already at `v0.7.9` on master (`fb32b12b`).
- The predecessor branch heads for this card (three retries) carry no landed change, and no commit on master matches this card id.

## Acceptance
One evidence line per gate, with the command and the headline output.

- **Gate 1 — FAIL.** `kubectl -n <stable> get pods` (04:33Z): 7 lane pods = `omo-0`, `opencode2-0`, `opencode2-1`, `pi-0`, `pi-1`, `pi-2`; **zero** `opencode-*`, **zero** `ee-rebel-*`. `kubectl get statefulsets -A` → `Forbidden … cannot list resource "statefulsets"` (arena sizes unreadable from this lane). Health of the one sibling inference service: CrashLoopBackOff (409 restarts, 44h).
- **Gate 2 — NOT MEASURABLE.** Orchestrator rest from the bleed lane and from the stable universe → `000` (connection refused), so dispatch records were never read. Observed contrary signal: the stable floor's work says come from `opencode2-1` seats only; `pi-*`/`omo-*` seats are silent.
- **Gate 3 — PARTIALLY MET, yardstick absent.** Daemon `GET /rooms` at 04:32Z: `chorux` 2 occupants / last event 03:46:53Z; `ee-swarm` **0 occupants** / last event 02:31:44Z; `ee-stable` 4 / 01:10:55Z; `chorux-commons` 4 / 01:10:57Z. Pulse-in-room says on `chorux`: **18 says / 9.2h = 2.0 says/hour**, peak 8.5/h, one 13.5h silence. No ledger: the daemon container has exactly one volume mount, the in-cluster credential mount, and no ledger-directory variable; no `*.jsonl` anywhere in the container. Rail: host/MUC/service names all empty.
- **Gate 4 — NOT PROVEN.** No stable-lane ear was driven; `docs/09` names wake as client law; daemon logs only show 3 `Broken pipe` listener retirements (01:08-01:11Z). Nothing in the repo to change.

## Verification
- Read-only probes; no files changed except this note, the card file and `.epistemic/PR_BODY.md`.
- Room/pulse data: MCP `initialize` + `tools/call pulse` against the **stable** daemon's in-pod loopback, authenticated with its own namespace's credentials, at 04:30-04:35Z; occupancy from its own room roster endpoint.
- Cross-checked code: `docs/09-wake-vocabulary.md` (wake is client law, bare vs precision forms), `docs/14-session-seats.md` (handle = `<name>/<session-id>`, seat registration carried by the ear), `room/SeatClaims.kt` (occupant/claim maps, one-claim-per-handle refusal), `RoomRegistry.kt` (`resolveJournalDir` — blank config = declared in-memory stance, no silent default).
- Nothing was built: no Kotlin/Groovy change, so `./gradlew test` was not run for this card. The repo's last release (`v0.7.9`, `fb32b12b`) is the tree under measurement.
- Not committed/pushed: the daemon owns git lifecycle for this card.

## Not verified here
- **Lane StatefulSet replica counts were not read** — `statefulsets.apps` is forbidden to this session in the stable universe and cluster-wide, so "every fleet STS at its arena size" is reported from observed pods only.
- **The roster that should create `ee-rebel`/`opencode` lanes was not read.** Only the orchestrator deployment's env (`FLEET_MARKER`, `FLEET_SOURCE=roster`) was observed; the roster document itself lives outside this public tree.
- **Dispatch records were never read** (orchestrator rest unreachable from both universes); gate 2 is "not measurable", not "measured zero".
- **No wake/AGT probe was run on any stable lane** — no ear was joined to the stable daemon with an inject, so gate 4 has no result rather than a negative result.
- **The dev/test universe's rooms were not counted** — its daemon refuses `pods/exec` to this session, so no mirror ratio (stable vs bleed says/hour) exists in this report.
- **XMPP mirroring was not exercised** — the rail is disabled in stable by its own config; what a mirror would carry is a hypothesis, not a measurement.
- **The `ee-swarm` empty-floor reading was taken at one instant** (04:32Z) and cross-checked against a pulse; a room with 0 occupants that had 4 recent events is reported as such, not as "no traffic in the last hour".
