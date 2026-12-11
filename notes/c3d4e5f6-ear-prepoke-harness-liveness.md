VERDICT: SHIPPED — the ear now asks "is a session live?" before the poke and HOLDS the line (re-queued, no token spent, delivered on the next live session) instead of dead-lettering it

[[card:c3d4e5f6-7890-4b12-c3d4-e5f607182933]]

## What
Adds the ear's pre-poke liveness consult (`ear/src/liveness.rs`), makes the
`fifo` and `pi-rpc` injectors answer it from the kernel (`fifo_has_reader`),
and adds `Budgets::hold` so a wake with no live session behind its seat is
re-queued and delivered on the next permitted wake.

## Why
The 2026-11-15 dead-letter receipt — `inject refused: session dead`,
842 bytes dead-lettered — was avoidable. The injector poked the pi-rpc fifo
without first asking whether any session was live behind the seat. The line
was already durable on the spool (the spool append precedes every poke), so
the dead-letter bought nothing and cost the wake.

## Acceptance
- [x] **the ear holds (not dead-letters) lines when no session is live,
      delivering on the next live session** —
      `ear/src/liveness.rs` `consult()` returns `Liveness::Absent` when the
      harness attests no live session; `ear/src/main.rs` `deliver_to_seats`
      then calls `budgets.hold(...)` and skips the poke. `ear/src/budget.rs`
      `hold()` re-queues the line on the `(speaker, seat)` bucket WITHOUT
      spending a burst token, and the next `permit()` drains held lines first,
      oldest first — proven by
      `budget::tests::a_liveness_hold_rides_the_next_permitted_wake_and_costs_no_token`.
- [x] **the consult named in code with the contract documented** —
      `ear/src/liveness.rs` module doc states the live / absent / unknown law
      in full, names the loss it closes, and cross-references the orchestrator
      half (`HarnessStateConsult`) by card; `ear/DESIGN.md` carries the same
      law beside the injector list.
- [x] An unanswerable probe never suppresses a wake —
      `liveness::tests::a_refusing_adapter_is_UNKNOWN_so_the_poke_proceeds_verbatim`
      and `a_hanging_attest_times_out_as_UNKNOWN_never_ABSENT`.

## Verification
- `fifo_has_reader` is proven by the kernel's own syscall in
  `adapters::fifo::tests::has_reader_is_false_with_no_reader_and_true_with_one`
  and `has_reader_refuses_on_a_missing_path_and_on_a_plain_file`.
- `pi-rpc` answers the question: `adapters::pi_rpc::tests::attest_is_EMPTY_with_no_reader_and_set_with_one`.
- The hold costs no token and drains on the next permit:
  `budget::tests::a_liveness_hold_rides_the_next_permitted_wake_and_costs_no_token`,
  `holding_twice_still_leaves_the_burst_intact`.
- Two pre-existing adapter-registry tests asserted the OPPOSITE law (that a
  fifo cannot answer liveness). They were rewritten to prove the refusing
  DEFAULT on the `hook` adapter — which genuinely has no session surface —
  plus a new positive test that both fifo trails now answer.

## Not verified here
- **I could not run `cargo`, `cargo test`, `cargo clippy`, or `cargo build`
  in this session: there is no Rust toolchain on this host** (`cargo` is not
  on PATH; `/usr/local/cargo` and `~/.cargo` do not exist). Every Rust claim
  above is a code-read + test-authoring claim, NOT an execution claim. CI
  (or the next lane with a toolchain) must run `cargo test` in `ear/` before
  merge.
- `cargo fmt --check` was not run (no toolchain) — formatting is hand-matched
  to the surrounding files, not verified.
- The default-features surface was not compiled. The ear is a single binary
  crate with no `[features]` table, so there is no feature matrix to declare,
  but I could not compile ANY surface locally.
- The end-to-end pump path (`wake_pump` → `flush_wakes` → `deliver`) was not
  executed: the hold is wired in `deliver_to_seats` (the seat path), and the
  pump's adapter-level `deliver`/`deliver_to` are library-verified only.
- The orchestrator-side half (admission consult) is a SEPARATE PR against
  `barry/epistemic-engine-orchestrator`; nothing here exercises it.

## Fix (PR #66 CI, 2026-11-19)
The compile risk above was real: PR pipeline 501 went RED at `ear-build` —
`ear/src/liveness.rs` imported its adapter contract as
`use super::{AttestedSession, HarnessAdapter};`, but `liveness` is a
top-level module (declared in `main.rs`), so `super` is the crate root where
neither name lives (E0432, unresolved imports). One line now imports the
same contract every sibling uses: `use crate::adapters::{AttestedSession,
HarnessAdapter};` (`session.rs`/`mouth.rs` precedent). With that line, the
suite the note above could only author now RUNS: `cargo test` in `ear/` —
196 passed, 0 failed, 1 ignored, debug and release profiles.
