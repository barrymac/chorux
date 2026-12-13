VERDICT: SHIPPED — the paw now reads `#<room>` as a room address (the join for `#ee-dev` carries `group=ee-dev`), says so in its status line, and always shows the `?g=<room>` address line in its own UI.

[[card:cf779bb8-fdae-4985-afca-c66aecb9a9c3]]

## What

`paw/paw.html` derives its room from `?g=` first, then a bare `#<room>`, then the default `chorux`; a new `#addr` line under the header shows the room's written-down address `?g=<room>` on every load.

## Why

A shared link like `…/#ee-dev` looked like a room address and opened the default room instead, with no feedback — the paw's only documented room form was the undocumented query param.

## Acceptance

- **hash switches the room** — browser QA (`/workspace/sessions/omo-3/qa/cf779bb8/paw-qa.mjs`: harness serves the unmodified page + an MCP stub over raw CDP in headless Chromium; for each case it navigates, types a handle, submits the paw's own join form, then reads the MCP `tools/call` the page actually sent from the stub's `/__log`). `http://127.0.0.1:18090/#ee-dev` → heading `#ee-dev`, join sent `{"tool":"join","group":"ee-dev","handle":"qa-paw"}`; address line reads `at ?g=ee-dev — this paw's room address; append it to the URL to open a room directly (#ee-dev read as the room)`. Verdict JSON: `evidence/driver.json` → `scenarios.hashOnly`; screen: `evidence/hashOnly.png`. Code: `paw/paw.html:195-201` (`hashRoom`), `:202` (`GROUP`).
- **`?g=` documented in the paw's own UI** — every case renders the `#addr` line with `?g=<room>`; `?g=ee-dev` → `at ?g=ee-dev — this paw's room address; …`, `no params` → `at ?g=chorux — …`. Code: `paw/paw.html:157` (`#addr`), `:206-216` (`addressLine`). Screens: `evidence/query.png`, `evidence/none.png`.

## Verification

Browser QA, 5 URL cases, one run, `consoleErrors []` (both the room heading and the join argument agree in every case):

| URL | heading | join argument sent | address line |
|---|---|---|---|
| `/#ee-dev` | `#ee-dev` | `group=ee-dev` | `?g=ee-dev` + "(#ee-dev read as the room)" |
| `/?g=ee-dev` | `#ee-dev` | `group=ee-dev` | `?g=ee-dev` |
| `/?g=chorux#ee-dev` | `#chorux` (query wins) | `group=chorux` | `?g=chorux` + "(#ee-dev read as the room)" |
| `/` | `#chorux` | `group=chorux` | `?g=chorux` |
| `/?g=ee-dev#repo/x` | `#ee-dev` | `group=ee-dev` | `?g=ee-dev` (slash hash is not a room name) |

`./gradlew test` → `BUILD SUCCESSFUL in 45s`; JUnit XML totals: 113 tests, 0 skipped, 0 failures, 0 errors.

Teardown receipt: `pgrep paw-qa.mjs|paw-harness.js|chromium…9333` → 0 processes, listeners on 18090/9333 → none, `/tmp/paw-qa-*` → none.

## Not verified here

- No repo test covers the paw: `paw/` lives outside the Gradle source set, so the browser run above is the only automated proof of this change; no unit test was added because the repository keeps none for paw.
- The real `:30508` fleet deployment was not exercised — QA ran against a local harness that serves the same `paw/paw.html` with an MCP stub, so the fix is proven in the page, not in the deployed instance.
- The suite ran with `GRADLE_USER_HOME=/tmp/gradle-home` (a pre-populated cache on this host) because the default `~/.gradle` wrapper install is not writable here; `./gradlew test` with the stock home was not reproduced.
- Screenshots were captured but not visually inspected in this session (no image-view capability available); the claims above are read from the DOM values and server-side tool-call log, not from pixels.
