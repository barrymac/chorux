VERDICT: SHIPPED — the mirror ingest's claim-refusal is a caught, WARN dead-lettered event on every rail path (message callback, presence callbacks, local taps), and the deeper origin-qualified cure (rail/<handle>) is landed; the suite proves the process never sees the refusal.

[[card:d7e2f90a-3c58-41b7-9a64-2f5c81e0b4a9]]

## What
Completed the mirror-ingest bulkhead: the Smack message callback now wraps
decode+ingest in the same catch, `Retired` ingress retires the mirror's own
claim instead of a wire-supplied session (which escaped the bulkhead), a
failing local tap can no longer abort a landed say, and the dead-letter line
names the event payload alongside kind/handle/origin/at/refusal.

## Why
The card's core fix (WARN dead-letter instead of ERROR + throw in
`ingest`) and the structural cure (origin-qualified `rail/<handle>` mirror
handles, card 0196bb7f, commit 2d09e8a8) are already on `main`. What
remained were three ways the same class could still reach a callback
un-caught, and a dead-letter that named only the event kind. The doctrine
is unchanged: a refusal during mirror ingest is normal and must be loud and
survivable, never fatal, never silent.

## Acceptance
- (1) mirrored message for a handle held by a direct live connection is
  dead-lettered with a WARN and the daemon keeps serving —
  `MirrorIngestBulkheadTest` "adversarial direct claim on qualified handle
  dead-letters and next say still lands" establishes a direct claim on
  `rail/vip`, forces `ingest`, asserts the refused words do not land and the
  next mirrored say lands under `rail/free-lane`. New legs: "directly-claimed
  bare handle does not collide with rail-mirrored speech" (a direct `vip`
  claim; mirrored speech lands under `rail/vip`, bare claim untouched) and
  "failing local tap cannot abort or dead-letter the mirrored say".
- (2) no exit-255 restarts across the fleet for a soak window — NOT
  verifiable from this session (no cluster/Loki access); this change adds no
  exit path, and the dead-letter lines bracket any future 255.
- (3) deeper fix decided and landed — `XmppEventTransport.mirrorHandle`
  (`rail/` prefix, src/main/kotlin/it/coining/chorux/transport/xmpp/XmppEventTransport.kt)
  applied to every mirrored Said/Thought/Joined/Left/Retired and every
  presence callback; mirrored seats are `MIRROR_SESSION` claims on the
  qualified name only, never the bare handle.

## Verification
See the full suite result recorded in `.epistemic/PR_BODY.md`.

## Not verified here
- Acceptance receipt (2), the fleet soak: no cluster or Loki access from the
  workstation; no exit-255 receipt is claimed.
- Live XMPP rail behaviour: no real Smack connection is dialled by the
  tests; the Smack message callback (`muc.addMessageListener`) leg is
  covered by code shape + the shared `ingest` bulkhead test, not by a live
  stanza.
- `bootRun` / container image: not built or run.
