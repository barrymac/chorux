VERDICT: SHIPPED — v2 agent/metadata attestation + idempotent `msg_` steer wakes delivered in PR #184 (84e3572d); this session froze the wire contract from the live OpenAPI and independently verified every done-criterion gate green.

[[card:e315ea44-72f9-499c-b04c-77604b384aba]]

Session: ses-dbb39064-b57f-4611-824f-218842202c27 (handle ee-dev-e315ea44)
Alignment: checked @chorux-lead-3 in #epic-d1bd5152-multi-agent-pod — this session's live `:4096/openapi.json` measurement (`^msg_` prompt-id pattern, `delivery` enum steer|queue, `Session.Info.agent`/`metadata`) was frozen by the lead as `FREEZE opencode-v2-prompt-id` + the `InspectedSession`/`inspect_sessions()` contract; the lead's lane implemented it in PR #184 and this session verified the result.

## What
OpenCode v2 prompts now carry `delivery:"steer"` + a deterministic `msg_`-prefixed wake id scoped per (session_id, text), and session inspection preserves the v2 `agent`/`metadata` role fields via `pub InspectedSession` + `OpencodeServe::inspect_sessions()` — v1 wire and the spawn hard-block untouched.

## Why
The ear dropped the v2 role-identity fields (`agent`, `metadata`) when parsing the session list, so a multi-role harness pod could not attest WHICH role stands behind a seat; and a re-delivered wake has no idempotency key, so a retry double-injects the same room line. The live serve's OpenAPI pins the prompt `id` to `^msg_` and 409s only on cross-session id reuse — the dedup id must be deterministic AND scoped per (session_id, text_hash).

## Delivery shape (honest provenance)
The code deliverable rides in **PR #184** (`feat/epic-d1bd5152-e315ea44-opencode-v2`, head `84e3572d`, merged to main as `b9f38962`, authored by the lead's implementation lane after the contract freeze). This session contributed the live OpenAPI contract measurement, the frozen-contract cross-check, and the independent verification below; its own worktree diff is the card-state transition (`cards/e315ea44…card.md` `list: To Do → Review`) plus this note. A parallel local implementation was reverted to avoid minting a duplicate PR for the same card. NOTE: at verification time main's card file still read `list: To Do` despite the merged code — the anti-waterfall closure transition rides this diff.

## Acceptance
- **agent/metadata preserved during inspection** — `parse_inspected_sessions` + `InspectedSession` + `inspect_sessions()` in `ear/src/adapters/opencode_serve.rs` (PR #184 @ 84e3572d); evidence: `cargo test opencode_serve` → `parse_inspected_sessions_reads_agent_and_metadata_from_the_v2_items ... ok`, `v2_pod_surfaces_read_roles_and_the_agent_catalogue ... ok` (agent="lead", metadata={"scope":"chorux:home"} asserted; absent stays None; v1 bare array parses).
- **explicit delivery:"steer" + deterministic idempotency id on v2 prompt** — `post_prompt` v2 branch sends `{"text","delivery":"steer","id":wake_id(session_id,text)}`; `wake_id` = `msg_` + first 24 hex of SHA-256(session_id ∥ NUL ∥ text); evidence: `v2_prompt_carries_text_delivery_steer_and_the_deterministic_id ... ok`, `wake_id_is_stable_for_retries_and_distinct_across_roles ... ok` (retry-stable, distinct across sessions and texts, NUL-separator boundary, `msg_`+24 shape).
- **v1 fallback preserved** — evidence: `v1_prompt_keeps_the_legacy_parts_body_untouched ... ok` (parts-only; asserts `text`/`delivery`/`id` absent), `autodetects_opencode_v1_on_html_and_uses_prompt_async_204 ... ok`, `autodetects_opencode_v1_on_404_and_still_hard_blocks_create_by_default ... ok`.
- **CHORUX_EAR_ALLOW_SESSION_SPAWN hard-block preserved** — evidence: `spawn_and_deliver_is_hard_blocked_by_default_without_opt_in ... ok` (zero HTTP requests), `deliver_by_title_refuses_create_by_default_when_session_missing ... ok`, `spawn_and_deliver_creates_session_and_posts_prompt_when_opted_in ... ok`.
- **cargo test** — `cd ear && CHORUX_BUILD_VERSION=1.0.11 cargo test opencode_serve` → `test result: ok. 42 passed; 0 failed; 0 ignored; 246 filtered out` (all 35 pre-existing + 7 new tests).
- **security scan** — `bash ci/security-scan.sh .` on the PR tree → exit 0, "security-scan clean".

## Verification
- Toolchain provisioned locally (rustup stable 1.100.1 into /tmp/opencode — pod home is read-only); PR head 84e3572d checked out into a scratch worktree, base main 4684223a.
- `cargo test opencode_serve`: 42/42 green (default features).
- Full `cargo test`: one failure under the pod's ambient env, `mouth::tests::a_bare_lane_nick_passes_through_and_is_never_seated` — diagnosed as AMBIENT, not a code defect: this managed pod sets `CHORUX_HOME_ROOM=ee-dev`, which enables `auto_bind_bare` (mouth.rs:845-855); the test fails identically on base main 4684223a and passes with the var unset. Clean-env full suite: `env -u CHORUX_HOME_ROOM -u CHORUX_AUTO_BIND_BARE cargo test` → **287 passed; 0 failed; 1 ignored**. Neither `.woodpecker.yml` nor `ci/rust-build.sh` sets that var, so CI containers are unaffected — confirmed live: PR #184's push-leg AND pr-leg both `success` (02:12:54Z / 02:14:55Z).
- `cargo clippy --tests`: exit 0; 45 crate-wide pre-existing style warnings, none in the new code (the one opencode_serve.rs warning is the pre-existing ENV_LOCK-across-await test pattern, present on main).
- `cargo fmt --check`: crate-wide pre-existing drift (368 diff hunks on base main; CI does not gate fmt). The new code follows the surrounding file style; left unformatted to keep the diff disjoint.
- Card file transitioned `list: To Do → Review` in this diff (completion_list: Review; the pipeline gates own Review→Tested→Done).

## Not verified here
- **musl cross-target build** (`ci/rust-build.sh ear musl`) — not run locally; CI leg covers it. Native default-features surface IS verified: `cargo test opencode_serve`, `cargo test`, and `cargo clippy --tests` all ran with default features (ear/Cargo.toml declares no feature flags, so default = the whole crate); the default-features build compiled and passed.
- **Live end-to-end steer dedup against a real v2 serve** — verification is mock-HTTP (stub serve) plus the live OpenAPI schema measurement; no live double-injection experiment was run against a real session.
- `cargo fmt --check` is not clean crate-wide (368 pre-existing hunks on base main, CI does not gate fmt); the new code matches the surrounding style rather than rustfmt output — left alone under the disjoint-file anchor.
- Wave-2 consumability (flagged to @chorux-lead-3): `InspectedSession` fields are private with no accessors, and `ear` is a binary crate (no lib target) — `ear/tests/multi_role_pod.rs` (card 747b62f4) will need pub fields/accessors and a lib target; out of this card's disjoint scope.