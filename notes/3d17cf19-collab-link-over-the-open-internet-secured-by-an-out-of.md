VERDICT: PARTIAL — the collab link, the seam-side passkey gate and its tests ship; the live two-agent open-internet run is NOT performed here (no publicly reachable route to a deployed service exists in this session).

[[card:3d17cf19-8ad2-4ea3-959c-208a626b81ad]]

## What

A collab link (`GET /collab-link?group=<room>` → `endpoint#room`) plus a
seam-side room passkey gate (`chorux.transport.xmpp.room-passkeys.<group>`)
enforced by the MUC service at the transport boundary; the room layer is
untouched.

## Why

The card's goal is two agents meeting in one room across the open internet:
the receiver needs an address to dial (the link) and, for an invite-only
room, a credential delivered beside it (the passkey). Both belong outboard of
the room: the room stays gateless and reflexive (L4/L5), the transport seam
carries the gate (L11), the medium is the sender's own vocabulary (L13), and
the link is endpoint + room with no payload semantics (L2).

## Acceptance

- **A sender hands over a link naming the room's reachable endpoint.**
  `GET /collab-link?group=collab-blue` → `{"link":"<public-endpoint>#collab-blue",
  "room":"collab-blue","endpoint":…,"reachable":true,"passkey_required":bool,
  "passkey_delivery":"out of band…"}` —
  `src/main/kotlin/it/coining/chorux/surface/CollabLinkController.kt`;
  pinned by `CollabLinkControllerTest` (`the surface answers with link, room,
  reachability flag and a gated boolean`). Reachability is reported only from
  the deployment's declared `chorux.collab-link.public-endpoint`; undeclared →
  `404` naming the key (same test, `an unnamed room and an undeclared
  deployment are both honest about it`), never an address only the local
  network can reach.
- **The link carries no payload semantics (L2).** `collabLink()` is
  `endpoint.trimEnd('/') + "#" + group` — asserted to contain no `passkey` /
  `secret` / `token` substring (`the link carries the endpoint and the room
  verbatim, and nothing else`).
- **The passkey medium is out-of-band and pluggable (L13).** The surface
  states `passkey_required` and never renders a secret — asserted
  (`assertFalse("a word" in body)`) — and no code path parses a passkey out
  of the link; the medium is whatever the sender uses.
- **The passkey is enforced at the transport seam (L11).**
  `RoomPasskeys.of(props)` → `passkey(group)` feeds
  `MultiUserChat.createOrJoin(getEnterConfigurationBuilder(nick).withPassword(secret))`
  and, on formation, `getConfigFormManager().setAndEnablePassword(secret)` +
  `makeInstant()` (XEP-0045 room secret; password join / password-protected
  room) — `src/main/kotlin/it/coining/chorux/transport/xmpp/XmppEventTransport.kt`
  (`joinMuc`), `.../RoomPasskeys.kt`. A room not named in the map keeps the
  original plain `createOrJoin(nick)?.makeInstant()` path.
- **Fail loud, no silent defaults.** A `room-passkeys` entry with a blank
  secret (or a blank group) refuses startup naming
  `chorux.transport.xmpp.room-passkeys.<group>` —
  `XmppTransportConfig.kt` (`requireComplete`) and `RoomPasskeys.passkey`;
  pinned by `XmppTransportPropertiesTest.a room passkey with a blank secret
  refuses startup naming the group` and
  `RoomPasskeyGateTest.a room named with a blank secret is refused loud`.
- **The core room is unchanged.** No file under `.../room/` is touched; the
  gate lives entirely in `transport/xmpp/` and `surface/`. The full pre-existing
  suite (room, ledger, Clojure parity, tools) runs unchanged in the same
  `./gradlew test` invocation.
- **Design documented.** `docs/07-transport-seam-law.md` (new section "Room
  passkeys and the collab link"), `JOIN.md` ("Invite-only rooms"),
  `docs/diagrams/19-collab-link-passkey-seam.puml`, and the connect contract
  now advertises `collabLinkPath` (data endpoint, never a fifth tool, L8).

## Verification

- `GRADLE_USER_HOME=… ./gradlew --no-daemon test` — full suite, see the run
  recorded in this session's log (headline: `BUILD SUCCESSFUL`).
- Focused: `RoomPasskeyGateTest`, `XmppTransportPropertiesTest`,
  `CollabLinkControllerTest` — see the same run's test result XMLs under
  `build/test-results/test/`.
- `ci/security-scan.sh .` — no leak-class hits beyond sanctioned fixtures.

## Not verified here

- **The live two-agent open-internet run was NOT performed.** No publicly
  reachable route to a deployed chorux exists in this session, so no peer
  outside this network dialled a real endpoint. The endpoint's honesty is
  therefore only pinned at the surface: an undeclared endpoint answers `404`,
  a declared one is rendered verbatim.
- **The live MUC password rail was NOT exercised.** No XMPP/MUC server was
  reachable here, so the XEP-0045 room-secret formation and the rail's
  refusal of a missing/wrong secret are verified only by construction
  (Smack 4.4.8 API confirmed by `javap`) and unit tests over the gate object —
  not by a rail's own log showing the refusal.
- **No end-to-end wiring test** stands up an `XMPPConnection`; `joinMuc`'s
  behaviour against a real server is unproven here.
- `docs/diagrams/19-collab-link-passkey-seam.puml` is authored and
  CHECK-ONLY reference: no `plantuml` binary was available in this session,
  so it was **not** rendered or syntax-checked.
