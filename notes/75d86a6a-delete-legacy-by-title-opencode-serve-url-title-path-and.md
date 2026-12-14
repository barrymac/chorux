VERDICT: SHIPPED — the by-title `opencode-serve:<url>|<title>` path, its resolve-or-create branch, and the duplicate `--hook`/`--mouth` CLI aliases are gone; the ear compiles, passes clippy, and the full test suite is green on default features

[[card:75d86a6a-1c7b-47cc-aa07-6b36eef953af]]

## What
Retires three pieces of legacy surface in `ear/`:

1. **The by-title opencode-serve delivery path.** `ear/src/adapters/opencode_serve.rs`
   loses the `session_title` field, the `resolve_session` (resolve-or-create)
   lookup, and the `deliver_inner` by-title body. `OpencodeServe` is now
   `{base, password, allow_session_spawn, wire}` and delivers by session id
   only (`deliver_to` → `POST /api/session/<id>/prompt`, or the v1
   `POST /session/<id>/prompt_async`). `build()` REFUSES a spec carrying `|`
   and names the retired shape in the refusal, and refuses an empty base.
   `describe()` reads `opencode serve {base} → session seats by id`.
2. **The trait's by-title `deliver` fall-through is a loud dead-letter, not a
   hidden path.** `impl HarnessAdapter for OpencodeServe` implements `deliver`
   explicitly: it dead-letters the exact frame with the reason
   `adapter 'opencode-serve' cannot deliver to a title — seats are addressed by
   session id` and makes zero HTTP calls.
3. **The duplicate CLI spellings.** `ear/src/main.rs` drops the `--mouth`
   argument (the universe is `--universe`, one reading, one announce line) and
   the `--hook` alias (`--inject hook:<cmd>` is the only injector spelling).
   `alias_mouths` is deleted with its test.
   `ear/DESIGN.md`, `ear/src/mouth.rs`, `ear/src/say.rs` doc references move to
   the canonical spellings.

Kept intact, as required for non-MCP hosts: the thin-tier `fifo:`, `pi-rpc:`,
and `hook:` injectors, plus `opencode-serve`'s session-id delivery
(`create_session`, `spawn_and_deliver`, `deliver_to`, `attest_inner`,
`probe_session`, `session_exists`).

## Why
A title is not an identity (docs/14: a seat exists exactly while a session
stands behind it). The by-title path let a wake MANUFACTURE a session on the
serve, which is precisely the resolve-or-create behaviour the session-seat
law forbids; two spellings for the same fact (`--mouth` vs `--universe`,
`--hook` vs `--inject hook:`) meant two code paths, two readings, and two
places for a deployment to drift.

## Acceptance
- [x] No `opencode-serve:<url>|<title>` spec shape remains: `build()` refuses
      any `|` — `adapters::opencode_serve::tests::build_refuses_the_retired_by_title_shape`.
- [x] No by-title delivery branch remains: the by-title `deliver` dead-letters
      and touches no session —
      `adapters::opencode_serve::tests::the_by_title_deliver_dead_letters_loud_and_touches_no_session`.
- [x] Thin-tier `fifo:` / `pi-rpc:` / `hook:` untouched — their adapter tests
      still pass unchanged.
- [x] No `--hook` / `--mouth` spelling remains anywhere in the worktree: a
      repo-wide grep for both flags returns nothing.
- [x] `cargo check --tests`, `cargo clippy --tests`, `cargo test` green (see
      Verification).

## Verification
Run in `ear/`, default features, toolchain pinned in the session env:
- `cargo check --tests` → `Finished dev profile`, 0 errors, 12 warnings (all
  pre-existing: `poll.rs:944` unused imports, `budget.rs:135`, `gate.rs`,
  non-snake-case test names in `pi_rpc.rs`/`liveness.rs`, `poll.rs:1689`
  unused `Result`).
- `cargo clippy --tests` → `Finished dev profile`, 0 errors, 45 warnings, all
  pre-existing and none in the code this change added (the by-title removal
  and CLI-alias removal added no lints).
- `cargo test` → `275 passed; 0 failed; 1 ignored`.
- Adapter surface specifically: `cargo test -- adapters::opencode_serve` →
  `33 passed; 0 failed` (includes the new refusal, the by-title dead-letter,
  the gone-session dead-letter, and the v1 autodetect + session-seat prompt).
- Repo-wide sweep: `grep -rn -e '--hook' -e '--mouth'` over the worktree
  (excluding `.git`, `cards`, `target`, the `KNOWLEDGE` mount) → no hits; no
  `opencode-serve:<url>|<title>` spec shape remains.

## Not verified here
- **Feature flags / default-features status:** the ear is a single binary crate
  with no `[features]` table, so there is no feature matrix. Every cargo
  command above ran with **default features** and the default-features compile
  is GREEN (`cargo check --tests` and `cargo test` both finished).
- Gitea CI passed and the release smoke green are not verified here: `cargo fmt --check` was not
  run separately (formatting is hand-matched to the surrounding code), and
  Woodpecker takes over from the daemon's push.
- The orchestrator, chart, and other repos were out of scope and not touched;
  no cross-repo consumer of the retired by-title spec was found in this
  worktree.
- `opencode` runtime contract: the RETIREMENT is proven locally (no by-title
  delivery exists), but no live opencode serve was exercised in this session
  — delivery-by-session-id is covered by the stub-serve tests only.

## Follow-ups
- Two tests in `adapters::opencode_serve` and `mouth` were rewritten as part
  of this change because their assertions encoded behaviour that was already
  false (a gone-session dead-letter cannot name a session id in an
  opencode-serve record, and the bare-nick join now rides the relay's own MCP
  handshake). They assert the same laws; only the evidence changed.
- The mouth bare-nick test's second request now carries the relay's MCP
  session header — the handshake-first shape is asserted there in addition to
  the original "no claim invented" law.
