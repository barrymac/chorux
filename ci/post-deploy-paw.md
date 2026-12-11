# Post-deploy Paw full-system browser suite

`ci/post-deploy-paw.mjs` drives the shipped Paw page in real Chrome/Chromium
through the Chrome DevTools Protocol (CDP). It uses only Node 22 built-ins; no
Puppeteer, Playwright, npm install, or test web server is required.

## Local run

Provide every target explicitly. Names must be unique and each URL must be the
public Paw page for that deployment.

```sh
export POST_DEPLOY_PAW_ENVIRONMENTS='[
  {"name":"dev","url":"http://127.0.0.1:18080/"},
  {"name":"test","url":"http://127.0.0.1:18081/"},
  {"name":"stable","url":"http://127.0.0.1:18082/"}
]'
export PAW_ARTIFACT_DIR=.ci/post-deploy-paw
export PAW_HEADLESS=1
node ci/post-deploy-paw.mjs
```

Set `PAW_HEADLESS=0` to watch the same run in visible Chrome. `CHROME_BIN` may
name an installed `chromium`, `chromium-browser`, or `google-chrome` binary;
otherwise the harness discovers one on `PATH`.

Each environment gets a unique isolated QA room and throwaway handles. The
suite never joins an operator room or claims a live agent handle. A failed
required check makes the final exit status nonzero after the remaining
environments have had a chance to report. Reports and screenshots are written
under `PAW_ARTIFACT_DIR`; `summary.json` is the aggregate machine-readable
result.

## Coverage

The browser matrix exercises:

- auto-join, two independent MCP sessions, occupants, and room say delivery;
- exact, own, and broadcast mention styling, plus negative near-match cases;
- marker pills and links, marker grouping, grouped compose, and Escape;
- format chips and thinking traces through the real `tool()` surface;
- direct `sayTo` delivery to the addressed MCP seat, matching probe IDs, no
  room event, drain-once behavior, the recipient's on-wall acknowledgement,
  and the sender's buddy counters; an UNDELIVERABLE result for a live QA seat
  fails this required check;
- duplicate-handle refusal and undeliverable `sayTo` with journal fallback;
- room-book navigation/deduplication, session release, and same-handle rejoin
  without replaying history;
- desktop/mobile layout, horizontal overflow, console errors, and HTTP errors;
- wrong-path 404 and an oversized MCP request producing 413.

Clipboard verification is reported as limited when the browser denies the
permission. A visible mention is not evidence that a host-side ear woke: ear
wake/injection belongs to the separate duplex-ear integration test. The suite
does not restart shared daemons, inject upstream 502 responses, assume a room
deletion API, or assert a target population for shared rooms.

## Woodpecker post-deploy gate

The `post-deploy-paw` step in `.woodpecker.yml` runs only for `deployment` and
`manual` pipeline events. It installs Chromium on `node:22-bookworm`, runs the
suite headlessly, and uploads the complete evidence directory to the Gitea
generic package `paw-post-deploy`, versioned by `CI_COMMIT_SHA`.

Required repository secret:

- `POST_DEPLOY_PAW_ENVIRONMENTS`: JSON array of unique `{name,url}` objects.
  There are no built-in deployment URLs.

Existing secret reused for evidence upload:

- `GITEA_PUSH_TOKEN`: token permitted to publish packages for the repository
  owner.

The step derives the API origin from Woodpecker's `CI_REPO_URL` and uses
`CI_REPO_OWNER` and `CI_COMMIT_SHA`. Missing configuration fails loudly. Run a
manual pipeline after a deployment:

```sh
woodpecker-cli pipeline create --branch main <owner>/<repo>
```

Alternatively, trigger the repository's deployment event through the normal
deployment integration. Do not use an ordinary push build as a substitute: the
browser gate is deliberately excluded from push and pull-request events.

## Focused checks

```sh
node --check ci/post-deploy-paw.mjs
node --test ci/post-deploy-paw.test.mjs
```

The focused tests cover pure configuration, MCP/SSE parsing, and result
classification helpers. They do not replace the live browser run.
