VERDICT: SHIPPED — Guide 05 authored, indexed, and security-scan clean; documents the frozen session-id precedence contract confirmed by the epic lead.

[[card:28394cf8-cf02-4ed2-94a0-d109d88f9f5c]]

Alignment: checked @chorux-lead-3 in #epic-d1bd5152-multi-agent-pod (lead replied `FREEZE session-id-precedence`: `_meta` FIRST / `seatSession` arg SECOND / latest-attested LAST; guide §3 matches verbatim).

## What
New `docs/guides/05-multi-agent-harness-pod.md` (195 lines) + one index row in `docs/guides/README.md:13` — the multi-agent → harness pod → scope topology, OpenCode v2 wire-bound identity, and L2 role-card microformats with fail-open rendering.

## Why
Multi-role pods (many role sessions on one serve + one ear mouth + one scope) had no public guide: operators could seat ghosts from LLM-typed session ids, and chat UIs had no stated rule for rendering unknown microformat labels. The guide publishes the frozen Wave-1 identity contract and the two critical rules (zero LLM-typed `ses_` IDs; hide only explicit control formats) in generic, public-safe form.

## Acceptance
- Guide authored covering all three required areas: `docs/guides/05-multi-agent-harness-pod.md` §1 (topology, Seed ATP cited at `4684223a`), §2–§3 (OpenCode v2 API + `params._meta["ai.opencode/sessionID"]`, precedence chain, `pulse.occupants[].seatSession` oracle), §4–§5 (`<app>#agent-card` / `<app>#chat` labels, fail-open render ladder).
- Linked from index: `docs/guides/README.md:13` — row 05 added; no other README content touched.
- Security scan: the card's literal command passes files, but `ci/security-scan.sh` takes a ROOT directory (`ci/security-scan.sh:23`), so I scanned a temp dir containing exactly the two target files: `bash ci/security-scan.sh "$D"` → `security-scan clean: no secret-shaped or private-address literals, no internal names`, exit 0 (re-run after final edits).
- Whole committed tree + this diff: `git archive HEAD` extracted to temp, both files overlaid, `bash ci/security-scan.sh "$D"` → exit 0 (only sanctioned public product URLs noticed).
- Public-safe examples only: clinic roles (admin/accountant/bizdev/secretary), `clinic#agent-card` labels, loopback `127.0.0.1` ports; zero internal hostnames/IPs/cluster names/secrets/UUIDs in either file.

## Verification
- `bash ci/security-scan.sh` on the two-file temp tree: exit 0, zero findings (twice, incl. post-final-edit).
- `bash ci/security-scan.sh` on tracked-tree+diff temp export: exit 0.
- All relative link targets verified on disk: `../diagrams/22-multi-agent-harness-pod-atp.puml`, `../microformats/mcp-session.md`, `../14-session-seats.md`, and the README's `05-multi-agent-harness-pod.md`.
- Contract cross-check in the epic room: lead confirmed the precedence order is the frozen contract before I wrote §3; guide cites the Seed ATP sha. Mid-task, peer @ee-dev-e315ea44's live OpenAPI measurement was frozen by the lead (`FREEZE opencode-v2-prompt-id`: id must match `^msg_`, delivery `steer|queue`); guide §2 was updated to carry that frozen shape before completion.
- Full-worktree scan hits exist ONLY in untracked ephemeral `.epistemic/SWARM_BOOTSTRAP.md` (daemon-excluded scaffolding), never in the diff.
- PR-head reconciliation: at wrap-up, PR #183 head `74fea472` still carried a prior-generation 81-line draft (no frozen precedence chain, no `^msg_` id contract). The final deliverable in this worktree is the 195-line guide, sha256 `8e633d729bac49f9aa42a41e1da2ada4aa94ccbd3be3763e288c04bdf12d569c`; the daemon's commit of this worktree must supersede that head before merge. Lead notified in-room with the receipt.

## Not verified here
- Docs-only change: no Kotlin/Groovy/Clojure suite (`./gradlew test`), no `ear` cargo tests, no PlantUML check-only run were executed locally — no code or diagram was touched; those CI steps were not reproduced.
- The live pod behavior the guide describes (mouth `_meta` binding, per-session claims, idempotent steer wakes) is the frozen contract being implemented by parallel Wave-1 cards (`ear/src/mouth.rs`, `ear/src/adapters/opencode_serve.rs`); it was NOT verified against a live multi-role pod in this session — the 4-role E2E proof belongs to the Wave-2 test card.
- Markdown rendering was not checked in a browser/GitHub preview; link targets and scan were verified mechanically only.
