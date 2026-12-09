VERDICT: SHIPPED — the ear's speaker-side prefix collision and its replay-prone delivery place are fixed and locked by regression tests; the room already refused impersonation.

[[card:b716fd0e-b4bb-41b4-9f45-a5f9f62d52fc]] [[repo:barry/chorux]]

[[depicts:ear/src/gate.rs]] [[depicts:ear/src/main.rs]] [[references:docs/09-wake-vocabulary.md]]

## What

Two ear defects fixed (both proven by tests that fail on the pre-fix code), plus the addressing-law documentation:

- `ear/src/gate.rs` — one predicate, `speaks_as`, decides whether a room line is a seat's own speech: whole-string against the seat's precision form `<nick>/<session id>` or its bare nick, case-insensitive, never a prefix. Used by the address reader and by both self-skip sites in `ear/src/main.rs`.
- `ear/src/main.rs` — every seat now has a delivery ledger on disk (`<state>/delivered-<universe>-<room>@<handle>`): forward-only watermark plus the frame ids it was handed, written under a per-path lock before delivery. `deliver_to_seats` hands a seat a frame once, ever.
- `docs/09-wake-vocabulary.md` — new amendment recording both rules.

## Why

D2 (nick prefix collision) and D3 (backlog replay flood) are the two defect classes the ear could still commit after the room side was fixed:

- **D2.** The precision form was matched whole on ADDRESSES only. The separate tap's self-skip compared the room's recorded speaker against the bare nick with `eq_ignore_ascii_case`, so `omo-3` speaking was "own speech" for a seat seated `omo`: the line was swallowed as life and its address was never evaluated. Chat's `own_line` already had the rule; the path that feeds it did not.
- **D3.** A seat's place was a low-water mark (`at`) alone, read into memory each connection. A mark cannot distinguish two lines sharing one timestamp, and a mark that lives only in process memory resets with the process — so a restart, a hot reload, or a ring replay could hand a session mid-work the history it had already read.

D1 (handle impersonation) needed no ear change: the room's `say`/`sayTo` already route through `SeatClaims.requireHeld(handle, session)` and refuse loud, and `ToolsEmissionTest`/`SayToToolTest`/`SeatLawSpockTest` pin it. The defect reached the room only when a client bypassed a mouth — that is the client-integration boundary, not this repo.

## Acceptance

| card gate | evidence |
|---|---|
| (2) `@omo-3` never matches an ear seated as `omo` | `ear/src/gate.rs::speaks_as_is_the_whole_token_never_a_prefix` (unit) and `ear/src/main.rs::a_lane_seat_never_treats_a_longer_handle_as_its_own_speech` (end-to-end through `deliver_to_seats`). Both FAIL against the reverted prefix predicate (`speaks_as` with `starts_with(nick)` → 2 failed / 199 passed) and PASS with the fix. |
| (3) a session mid-work receives ZERO replayed backlog lines; per-seat place survives restart + hot reload | `ear/src/main.rs::the_delivery_ledger_never_hands_a_line_twice_across_a_restart` — the second claim reads only the file (a new process), by id and by watermark; `two_sessions_of_one_lane_keep_separate_ledgers` — two sessions of one lane never share a place. The pre-fix code cannot pass either: it had no persisted record at all. |
| (1) a say as handle X from a session not holding X is refused, never silently spoken | Already enforced and already tested in this repo: `ChatRoomTools.say` → `room.say(handle, session, …)` → `requireHeld`; `ToolsEmissionTest."say-as-held at the surface"`, `SayToToolTest`, `SeatLawSpockTest."say-as-held: a handle in the room is not a handle"`. |
| zero cross-delivery between two sessions sharing one lane | `two_sessions_of_one_lane_keep_separate_ledgers` + the per-seat key (`pilot/abc` ≠ `pilot/abc12345`) in `ledger_file`, exercised end-to-end in `a_lane_seat_never_treats_a_longer_handle_as_its_own_speech`. |

## Verification

- `cd ear && CHORUX_BUILD_VERSION=0.7.2 cargo test` → **201 passed, 0 failed, 1 ignored** (the ignore is pre-existing).
- Failing-first proof: reverting `speaks_as` to the old prefix behaviour → **199 passed, 2 failed** (the two D2 tests). Restored fix → green.
- `cargo clippy --all-targets` warning count identical to the pre-change baseline (41) — no new lint debt.
- Delivery-ledger tests were validated by the fixture, not by assertion theatre: when they first failed, the cause was measured (room fixtures reusing the place `t` for distinct lines, which the ledger correctly treats as a replay) and the fixtures corrected — no test was weakened to pass.

## Not verified here

- **Live probe receipts on a real 2-session pod** — the card's done criterion asks for three receipts from a running pod. This session has no in-cluster ear/pod pair to seat against; the evidence above is the code-level equivalent (end-to-end through `deliver_to_seats`, plus restarted-process semantics in the ledger tests). Fleet-level UAT on a 2-session pod is still owed.
- **Room-side (Kotlin/Spring) test suite** — not run in this session (gradle not exercised); the Kotlin production code is untouched by this change, only `docs/09` moved on that side.
- **`--source poll` thin-tier path** — the ledger is wired into the exchange tap (`exchange_stream_once`) and the `deliver_to_seats` decision shared by both tiers, but the poll loop's own resume was not exercised by a test here.
- **CI** — not reproduced; the repo's CI owns the verdict.
- **cross-repo wiring** (`epistemic-engine-swarm` entrypoint passing session-discovery to the ear) — out of scope for this repo and not changed.
