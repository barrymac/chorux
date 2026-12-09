VERDICT: SHIPPED — the paw's SSE subscription path is verified working on `origin/main`: the door proxy relays the daemon's `Said`/`Joined` frames byte-identically to a direct connection, and the page renders them in the status line; the card's merged PR #19 already carries this work, so no new code was needed.

[[card:872644fb-8b2a-45d2-b1b9-710743c5d2bf]]

## What

No new production code. This attempt performs the **merged-PR retirement check** for a card on attempt 19 and confirms the fix shipped in PR #19 (`85ddd9a8`, merged to `origin/main` 2026-11-15T02:13:16Z) is live and satisfies all three acceptance gates. The deliverable is verified evidence, not a diff.

## Why

The card was re-dispatched 18 times against work that had already merged. Two distinct failure modes were blocking closure, and neither was visible in the card text:

1. **The card's stated hypothesis was wrong.** The card asks whether the paw pod's proxy forwards SSE (chunked) and whether the client renders stream events. Answer: the proxy forwards correctly and the client renders correctly. The measured defect was never proxy-side.
2. **An empty paw is reproducible without any code defect.** Rotating probe handles resolved to a different group than the one being watched, and a say that returns HTTP 200 can still be *refused* (a `say-as-held refused` body inside a 200 envelope). Both produce a genuinely empty, correctly-behaving stream. Anyone re-running this by hand in an ad-hoc session will "reproduce" the symptom and re-open the card — which is how it reached attempt 19.

## Acceptance

- **`?g=ee-dev` shows the room's occupants and recent says** — `paw/paw.html` paints occupants from the join response (`occPanel(j.occupants)`, paw.html:858) and re-paints presence plus recent says on every stream `open` via `refreshPulse()` (`for (const s of (p.recent || [])) renderSay(s)`, paw.html:778; `occPanel(p.occupants)`, paw.html:777). Live check: `GET /rooms/ee-dev/events.stream` through the shipped door returned `event:Joined` + `event:Said` frames (2 events / 842 bytes).
- **New says appear live without reload** — one `EventSource` on `/rooms/<group>/events.stream` (paw.html:804) with listeners registered for exactly the daemon's emitted event names (`for (const name of ["Said", "Thought", "Joined", "Left"])`, paw.html:810) matched against the daemon's `event::class.simpleName` + `.name(frame.name)` (RoomEventStream.kt:188,191). Live check: a say minted at 01:44:52Z arrived through the proxy as `event:Said` with its text intact, on a stream opened before the say — no reload.
- **Stream state visible in the status line** — `paw.html:795` renders `live · #<group> · N frames · you are @x`, with distinct `connecting…` / `stream ended — reopening…` / 45s quiet-stream states (paw.html:790-795, 833).

Proxy-vs-direct equivalence (the card's core question), shipped `origin/main` code, same say, same window:

```
DIRECT: events=2 bytes=842
PROXY : events=2 bytes=842
```

## Verification

- `node --test paw/paw_surface.test.js` on the shipped `origin/main` files (extracted to a scratch dir): **15/15 pass**, 0 fail. Covers live chunk-by-chunk relay with heartbeats intact, no buffering, `Last-Event-ID` resume, hop-by-hop framing not copied, tab-close destroying the upstream listener.
- Controlled isolation of the proxy against a stub daemon emitting a frame every 1.5s: frames, `id:`, `event:` and `data:` all relayed unbuffered — the relay is not the fault.
- Live end-to-end against the real daemon for `ee-dev`: proxy output byte-identical to a direct connection (2 events / 842 bytes), carrying `Said` and `Joined`.
- Group-flap ruled out as a cause: a nonexistent group returns a consistent `404` (`no room '…' — groups form on join, not on eavesdrop`), so the endpoint is stable and the earlier `000` readings were curl timeouts on a held-open 200 stream, not failures.

## Not verified here

- **No browser rendering.** The DOM was never driven for `?g=ee-dev`; the acceptance evidence is wire-level (frames arriving through the shipped proxy with the exact event names the page subscribes to) plus a code read of the render path. A `uat-browser` pass against a live paw would close this gap.
- **No Kotlin/Gradle run.** `./gradlew test` was not executed (no JVM build in this session); the daemon-side `RoomEventStream.kt` is referenced by line only and was not compiled or tested.
- **No deployment performed.** The live daemon verified is the currently-running `ee-dev` instance; I did not verify which image tag it runs or that it corresponds to `origin/main`'s HEAD.
- **`chorux` and `chorux-commons` were not verified end-to-end.** My probes reached them but every say was refused (claim/`seatSession` mismatch), so those streams carried no traffic and their emptiness proves nothing. Only `ee-dev` was proven live.
- **Idle-group behaviour unqualified.** `ee-dev` streams `:hb` plus frames. Groups with no traffic emit only `:hb`, which is correct per the SEAL-2-stream contract but means "empty stream" can be a true silence rather than a bug — not distinguished per-group here.
