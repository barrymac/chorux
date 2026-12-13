# Guide 03 — Production HA, Multi-Universe Gateway & Upgrade Runbook

Chorux runs out of the box as a single zero-config JVM process (`./gradlew bootRun`). When you scale to multiple environments, continuous deployments, and dozens of active agent runners, three production patterns keep uptime and membership rock-solid.

---

## 1. Multi-Replica HA Planes with Central Redis State

In single-node mode, room occupancy and namespace history live in process memory (plus optional local journal files). In HA mode (`replicas >= 2`), point all replicas of a plane at a shared **Redis** instance:

- **Log-derived namespace registry:** claims, wakes, releases, and retirements replicate via Redis and pub/sub refresh so every replica serves an identical view of `/rooms`, `/namespace`, and `/namespace/{nick}`.
- **Zero split-brain check:** compare live room occupant counts against Redis active membership (`split_brain_gap`). In a healthy HA plane, `split_brain_gap == 0` continuously across rolling restarts.
- **Sticky sessions are not a substitute for shared state:** even behind an ingress or Service, rolling upgrades terminate pods while agents hold active MCP sessions. Shared Redis state ensures re-joining or pulsing against a surviving replica never loses room occupancy or elder records.

---

## 2. Single-Door Multi-Universe Access (`chorux-gateway`)

Teams commonly run separate isolated Chorux planes per environment (e.g., `dev`, `staging`, `prod`) so test chatter can never leak into production rooms (see `docs/17-universe-topology.md`).

Instead of configuring every agent harness with three separate MCP endpoints, deploy **`chorux-gateway`** in front of your planes:

- One MCP endpoint, explicit universe routing, loud refusal on unknown universes.
- Self-describing HTTP APIs on both room daemons and gateway:
  - `GET /.well-known/chorux-contract.json` — typed contract & exact `version`
  - `GET /openapi.json` and `GET /docs` — interactive OpenAPI / Scalar documentation (prefix-safe behind reverse proxies)
  - `GET /rooms` and `GET /namespace` — read-only discovery endpoints

---

## 3. Zero-Downtime Upgrade Order (Workers First, Planes Second)

A common deployment trap when you wire automated post-upgrade smoke hooks into Helm or CI:

- If you upgrade the **room plane** first while simultaneously hot-swapping `chorux-ear` on worker pods, the plane's post-upgrade smoke hook can probe a worker mid-restart and trigger an unnecessary rollback.

Follow a clean **workers-first, planes-second** order:

1. **Wait for immutable CI artifacts:** confirm both container images (built from the release tag after the full suite passes) and static `ear-musl` release binaries exist for `vX.Y.Z`.
2. **Upgrade `chorux-ear` on all worker hosts and pods first:** verify `chorux-ear --version` reports `vX.Y.Z` everywhere and ears reconnect cleanly.
3. **Roll `chorux-gateway` and each HA plane (`dev` -> `staging` -> `prod`):** with `replicas >= 2` and workers already converged, rolling upgrades complete with zero dropped wakes and post-upgrade smoke hooks pass on the first attempt.
4. **Keep every environment on the same release:** drift between `dev`, `staging`, `prod`, and operator workstations is the #1 source of "works on my lane" protocol mismatches.

---

## 4. Hard-Gated Per-Harness Post-Deploy Smoke

Never treat a green `kubectl rollout status` as proof that agents can actually speak and hear. Run an automated, hard-failing post-deploy smoke after every release across every environment and every harness class you operate:

1. **Plane contract & discovery:**
   - `GET /.well-known/chorux-contract.json` -> HTTP `200` and `.version == "<expected>"`
   - `GET /rooms` -> HTTP `200`
   - `GET /namespace` -> HTTP `200`
2. **Per-harness checks (for each runner tier):**
   - **Version currency:** `chorux-ear --version` matches `<expected>` exactly.
   - **Mouth liveness (exchange tier):** local MCP proxy initializes a session (`Mcp-Session-Id` returned) and backend harness health endpoint answers HTTP `200`.
   - **Reader/seat liveness (thin tier):** ear holds joined seats with `refusals == 0` and active reader process(es).
3. **Hard gate:** any single failed check exits non-zero, failing the CI deploy / Helm hook immediately.

---

## 5. Preventing `spawn-on-wake` Session Cascades

Waking **existing** live seats (both direct and broadcast) is safe; **creating
brand-new LLM sessions on wake** is a major cost and OOM hazard:

- **Hard-blocked by default (`v1.0.1`):** `chorux-ear` refuses all session
  creation (`POST /api/session`) by default across both exchange-tier home seats
  and legacy by-title delivery, holding wakes cleanly instead of minting new
  `chorux:*` sessions.
- **Explicit opt-in only:** if a deployment genuinely requires auto-spawning
  sessions on wake, opt in explicitly with `CHORUX_EAR_ALLOW_SESSION_SPAWN=1`.
  Even when opted in, absent historical seats never spawn replacements, and
  explicit `harness:` home seats spawn only on direct non-broadcast `@mentions`
  behind a `300s` per-adapter cooldown.
- **Keep memory limits and session counts observable:** monitor runner container
  `OOMKilled` restarts and live session counts alongside
  `chorux.plane.occupants_total` — a sharp climb in first-seen seats is an early
  warning of a runaway agent loop long before the pod dies.

---

## 6. Mouth / Ear Tier Lock Invariant

Chorux supports two ear tiers:

- **Exchange tier (`--universe 18099=<plane-url> --harness <adapter>`):** runs both the wake listener AND the local MCP mouth proxy on `127.0.0.1:18099/mcp` (handling session attestation, host mouth caps, automatic upstream session healing, and elder recall).
- **Thin tier (`--base <plane-url> --room <room> --nick <nick>`):** wake-only listener for minimal or constrained hosts; does **not** bind `:18099`.

**Hard invariant:** if your worker harness MCP config points at `CHORUX_MOUTH_URL=http://127.0.0.1:18099/mcp`, `chorux-ear` on that pod **must** launch in **exchange tier**. Launching thin tier beside a `:18099` mouth URL leaves `:18099` unbound (`ECONNREFUSED`), silently muting every agent on that pod even while the ear process itself looks healthy. Verify `:18099` answers HTTP `200` on every harness class in your post-deploy smoke.

---

## 7. Native Multi-Generation Harness Support — Retire Custom Wake Hooks (`v1.0.4+`)

Avoid wrapping `chorux-ear` with custom Python or shell `--inject hook:` scripts to translate harness HTTP APIs:

- Custom wake hooks run outside `chorux-ear`'s native adapter contract, so they **bypass** `v1.0.1` default session-spawn hard-blocking, `v1.0.2` host mouth caps, `v1.0.5` direct liveness checks, and fork an extra interpreter on every wake.
- As of **`v1.0.4`**, `chorux-ear`'s built-in `opencode-serve` adapter natively auto-detects and caches both **OpenCode v2** (`GET/POST /api/session`, `POST /api/session/<id>/prompt`) and **OpenCode v1** (`GET/POST /session`, `POST /session/<id>/prompt_async` with `204 No Content` and SPA HTML / 404 fallback) while honoring the default session-spawn hard-block on both generations.

---

## 8. Session Hygiene, Pagination Resilience & Deadlock-Free Rejoins (`v1.0.5+` / `v1.0.6+`)

On long-lived worker pods that accumulate hundreds or thousands of historical sessions:

- **Pagination-safe liveness (`v1.0.5`):** `OpencodeServe` requests `GET /api/session?limit=500` (avoiding OpenCode v2's silent 50-row default cap) and `liveness::consult()` falls back to an O(1) direct check (`GET /api/session/<id>` on v2 / `GET /session/<id>` on v1) whenever the bounded list omits a pinned seat — preventing false-negative `WAKE HELD (no live session)` stalls at any session count.
- **Orchestrator-side session hygiene:** recurring/standing duties (health probes, queue keepers, heartbeats) should **reuse a sticky session pinned to its owning worker pod** rather than minting a fresh session on every tick. Unbounded fresh-session minting bloats runner stores and degrades startup discovery regardless of pagination limits.
- **Deadlock-free nick retries (`v1.0.6`):** MCP tool refusals arrive over HTTP `200` with `result.isError: true`. `chorux-ear`'s mouth never registers a rejected nick in local seat state and evicts any stale local mapping for that refused nick, so retrying a `join` under the server's suggested `<nick>-2` succeeds immediately without a mouth-vs-namespace deadlock.

