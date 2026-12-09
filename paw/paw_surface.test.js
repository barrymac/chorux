#!/usr/bin/env node
/*
 * The paw door's own regression guard (zero deps, node:test):
 *
 *   node --test paw/paw_surface.test.js
 *
 * It pins the surface's whole reason to exist — a paw visit reaches the
 * room — by running paw/server.js against a stand-in upstream:
 *
 *  - GET /rooms/<g>/events.stream is relayed LIVE (a frame written after
 *    the response began arrives on the paw's socket), with SSE headers,
 *    no buffering hint, and the daemon's own `:hb` comments intact. This
 *    is the regression: the door used to 404 every stream URL, so the page
 *    could never subscribe and the wall stayed empty.
 *  - Last-Event-ID is forwarded, hop-by-hop framing is NOT copied, a
 *    leftover tab destroys its listener upstream, and an unanswerable
 *    upstream is a loud 502 rather than a hang.
 *  - /config names the door's seat, / serves the page, unknown paths 404.
 */
"use strict";

const test = require("node:test");
const assert = require("node:assert");
const http = require("node:http");
const path = require("node:path");
const { spawn } = require("node:child_process");
const vm = require("node:vm");

const here = __dirname;
const PORT = 18090 + (Number(process.env.PAW_TEST_SLOT || 0) % 100);
const BASE = `http://127.0.0.1:${PORT}`;

/* a stand-in daemon: the SSE tap's contract exactly as RoomEventStream
   writes it (named frames, numeric ids, `:` heartbeat comments), plus just
   enough /mcp for the page's handshake not to matter here. */
function fakeDaemon() {
  const state = { listeners: 0, closedListeners: 0, lastEventId: null, gotTe: null };
  const server = http.createServer((req, res) => {
    const url = new URL(req.url, "http://daemon.local");
    if (/^\/rooms\/[^/]+\/events\.stream$/.test(url.pathname)) {
      state.listeners++;
      state.lastEventId = req.headers["last-event-id"] || null;
      state.gotTe = req.headers["transfer-encoding"] || null;
      res.writeHead(200, {
        "content-type": "text/event-stream",
        "cache-control": "no-store",
        "transfer-encoding": "chunked",
      });
      res.write(":hb\n\n");
      res.write("id: 7\nevent: Said\n" +
        'data: {"type":"Said","group":"ee-dev","handle":"barrymac","at":"2026-11-15T01:00:00Z","text":"the room speaks","formats":[],"links":[]}\n\n');
      // a live frame lands AFTER the response began — the relay must not wait
      // for the end of the stream to hand it over
      setTimeout(() => { try { res.write(":hb\n\n"); } catch {} }, 120);
      res.on("close", () => { state.closedListeners++; });
      return;
    }
    res.writeHead(404, { "content-type": "text/plain" });
    res.end("no such room");
  });
  return new Promise((ok) => server.listen(0, "127.0.0.1", () => ok({ server, state, port: server.address().port })));
}

let daemon, paw;
const upstreamOf = (p) => `http://127.0.0.1:${p}`;

test.before(async () => {
  daemon = await fakeDaemon();
  paw = spawn(process.execPath, [path.join(here, "server.js")], {
    env: {
      ...process.env,
      PAW_PORT: String(PORT),
      PAW_UPSTREAM: `http://127.0.0.1:${daemon.port}`,
      PAW_HANDLE: "paw-test",
      PAW_VOCAB_GROUP: "",
    },
    stdio: ["ignore", "pipe", "pipe"],
  });
  paw.stderr.on("data", (c) => process.stderr.write("[paw] " + c));
  paw.stderr.on("data", (c) => process.stderr.write("[paw] " + c));
  await new Promise((ok, fail) => {
    const t = setTimeout(() => fail(new Error("paw door never came up")), 5000);
    paw.stdout.on("data", (c) => {
      if (String(c).includes("paw surface")) { clearTimeout(t); ok(); }
    });
  });
});

test.after(() => {
  if (paw) paw.kill();
});

/* GET a stream and collect until `until` is satisfied or the wire goes idle */
function readStream(pathname, headers, until, idleMs = 1500) {
  return new Promise((resolve, reject) => {
    const req = http.request(BASE + pathname, { headers }, (res) => {
      const chunks = [];
      let idle = null;
      const done = (why) => {
        if (idle) clearTimeout(idle);
        req.destroy();
        resolve({ status: res.statusCode, headers: res.headers, body: Buffer.concat(chunks).toString(), why });
      };
      const bump = () => {
        if (idle) clearTimeout(idle);
        idle = setTimeout(() => done("idle"), idleMs);
      };
      bump();
      res.on("data", (c) => {
        chunks.push(c);
        const body = Buffer.concat(chunks).toString();
        if (until(body)) return done("until");
        bump();
      });
      res.on("end", () => done("end"));
    });
    req.on("error", reject);
    req.end();
  });
}

test("the stream URL is relayed live, chunk by chunk, heartbeats intact", async () => {
  const r = await readStream(
    "/rooms/ee-dev/events.stream",
    { accept: "text/event-stream" },
    (body) => body.includes("event: Said") && (body.match(/:hb/g) || []).length >= 1,
  );
  assert.strictEqual(r.status, 200, "the door must not refuse the stream");
  assert.match(String(r.headers["content-type"]), /text\/event-stream/);
  assert.strictEqual(r.headers["x-accel-buffering"], "no", "a buffering hop would starve the paw");
  assert.match(r.body, /^:hb$/m, "the daemon's heartbeat comment survives verbatim");
  assert.match(r.body, /^id: 7$/m);
  assert.match(r.body, /^event: Said$/m);
  assert.match(r.body, /"text":"the room speaks"/, "payloads stay opaque and untouched (L2)");
});

test("a frame written after the response began reaches the paw (no buffering)", async () => {
  // read until the stream ends on its own: the stand-in daemon writes one
  // heartbeat immediately, one ~120ms later, then never again — so "two
  // heartbeats before the wire idles" can ONLY happen if the relay flushed
  // the live write instead of holding it until close.
  const r = await readStream(
    "/rooms/ee-dev/events.stream",
    {},
    (body) => (body.match(/:hb/g) || []).length >= 2,
    1200,
  );
  assert.strictEqual(r.why, "until", "the late frame arrived live, before the wire went idle");
  assert.ok((r.body.match(/:hb/g) || []).length >= 2);
});

test("Last-Event-ID rides through to the daemon (resume, not replay from zero)", async () => {
  await readStream("/rooms/ee-dev/events.stream", { "last-event-id": "41" }, (b) => b.includes(":hb"));
  assert.strictEqual(daemon.state.lastEventId, "41");
});

test("the relay does not copy hop-by-hop framing", async () => {
  const r = await readStream("/rooms/ee-dev/events.stream", {}, (b) => b.includes(":hb"));
  assert.strictEqual(r.headers["content-length"], undefined,
    "a copied content-length would cut a held-open stream off at the first frame");
  // Node owns the framing here: it re-chunks an unframed relay itself
  if ("transfer-encoding" in r.headers) assert.strictEqual(r.headers["transfer-encoding"], "chunked");
});

test("a tab that goes away destroys its listener upstream", async () => {
  const before = daemon.state.closedListeners;
  await readStream("/rooms/ee-dev/events.stream", {}, (b) => b.includes(":hb"), 300);
  // give the close a beat to travel; no sleep-loop elsewhere — this awaits the
  // daemon's own close callback, which is the state change under test
  const ok = await new Promise((resolve) => {
    const t0 = Date.now();
    const poll = () => {
      if (daemon.state.closedListeners > before) return resolve(true);
      if (Date.now() - t0 > 3000) return resolve(false);
      setImmediate(poll);
    };
    poll();
  });
  assert.ok(ok, "the daemon must see the listener retire, not fan into a closed tab");
});

test("an unanswerable upstream is a loud 502, never a hang", async () => {
  const dead = spawn(process.execPath, [path.join(here, "server.js")], {
    env: { ...process.env, PAW_PORT: String(PORT + 1), PAW_UPSTREAM: "http://127.0.0.1:1" },
    stdio: ["ignore", "pipe", "pipe"],
  });
  try {
    await new Promise((ok) => dead.stdout.on("data", (c) => String(c).includes("paw surface") && ok()));
    const res = await fetch(`http://127.0.0.1:${PORT + 1}/rooms/ee-dev/events.stream`);
    assert.strictEqual(res.status, 502);
    assert.match(await res.text(), /room unreachable/);
  } finally {
    dead.kill();
  }
});

test("/config names the door's seat so a bare ?g= visit can stand somewhere", async () => {
  const c = await (await fetch(BASE + "/config")).json();
  assert.strictEqual(c.handle, "paw-test");
});

test("/ serves the paw page with its stream subscription", async () => {
  const res = await fetch(BASE + "/");
  assert.strictEqual(res.status, 200);
  const body = await res.text();
  assert.match(body, /new EventSource\(/, "the page listens on the stream, not on a poll");
  assert.match(body, /\/rooms\/" \+ encodeURIComponent\(GROUP\) \+ "\/events\.stream/);
});

test("the served page wraps the compose row at phone widths (whisper chip must fit)", async () => {
  const body = await (await fetch(BASE + "/")).text();
  /* the mobile media query is the fix's whole surface: without wrap, a
     whisper chip makes the compose row outgrow the viewport at 390px */
  const mobile = body.match(/@media \(max-width: 520px\) \{[\s\S]*?\n  \}/);
  assert.ok(mobile, "the phone-width media query is present");
  assert.match(mobile[0], /form \{ flex-wrap: wrap; \}/, "the compose row may wrap");
  assert.match(mobile[0], /#to, #thr \{ order: -1; flex: 1 1 100%; min-width: 0; overflow: hidden;/,
    "chips take their own full-width row and ellipsize");
});

test("the page carries a durable client id as seatSession on every join (a refresh is a revival)", async () => {
  const body = await (await fetch(BASE + "/")).text();
  /* the registry keys nick revival on the DURABLE session id, never the
     mortal MCP connection id: without this, every page load orphans the
     visitor's nick and the SAME stable visitor is refused as a new lineage,
     forced onto -2, -2-2, … nick successions */
  assert.match(body, /book\.clientId/, "the durable client token lives in the paw's book");
  assert.match(
    body,
    /if \(!book\.clientId\) \{ book\.clientId = uuid\(\); saveBook\(\); \}/,
    "minted once per browser, persisted with the book",
  );
  assert.match(body, /crypto\.randomUUID/, "the UUIDv4 mint");
  assert.match(body, /getRandomValues/, "the fallback mint — randomUUID needs a secure context, plain-http paws do not have one");
  assert.match(
    body,
    /tool\("join", \{ group: GROUP, handle, seatSession: book\.clientId \}\)/,
    "every join the page performs carries the durable id — hello() and rejoin() share this one call",
  );
});

/* ---- agent class badges (docs/12) ------------------------------------
 * A seat's class is data on the claim. The page runs headlessly under vm with
 * a minimal DOM stub, so these pin the ONE render path — the function the
 * occupants panel calls — through every rung of the ladder: pulse formats, a
 * volunteered say label, the pulse's agentKind. No class is ever invented for
 * a claim that declared none. */
function el(id) {
  return {
    id, value: "inspector", textContent: "", title: "", hidden: false, type: "",
    children: [], className: "", style: {}, listeners: {},
    append(...k) { this.children.push(...k); },
    replaceChildren(...k) { this.children = k; },
    addEventListener(n, f) { this.listeners[n] = f; },
    focus() {},
  };
}
function domStub() {
  const made = [];
  const byId = {};
  const doc = {
    createElement: () => { const e = el(""); made.push(e); return e; },
    createTextNode: (t) => ({ text: t }),
    getElementById: (id) => (byId[id] ||= el(id)),
    querySelector: () => null,
    addEventListener() {},
  };
  return { doc, made, byId };
}
async function loadPaw() {
  const res = await fetch(BASE + "/paw.js");
  assert.strictEqual(res.status, 200, "the door serves the page as an evaluable module");
  const src = await res.text();
  const dom = domStub();
  const sandbox = {
    document: dom.doc, console, URLSearchParams,
    // ?as= is the door's own seat; the panel lists everyone else
    location: { search: "?g=ee-dev&as=me", hash: "", href: "http://paw.local/?g=ee-dev&as=me" },
    localStorage: { getItem: () => null, setItem() {}, removeItem() {} },
    EventSource: function () { return { addEventListener() {}, close() {}, readyState: 2 }; },
    // a stub, not a throw: a stray boot call must never surface as an
    // unhandled rejection that poisons an unrelated test
    fetch: async () => ({ status: 503, ok: false, headers: new Headers(), json: async () => ({}), text: async () => "" }),
    AbortController, setTimeout, clearTimeout, setInterval: () => 0, clearInterval,
    addEventListener() {}, removeEventListener() {},
    encodeURIComponent, decodeURIComponent, Math, Date, JSON, Intl,
    crypto: { randomUUID: () => "seed-1", getRandomValues: (a) => a },
  };
  sandbox.window = sandbox;
  sandbox.pawReady = true;
  sandbox.module = { exports: {} };
  vm.runInNewContext(src, sandbox, { filename: "paw.js" });
  return { paw: sandbox.module.exports, dom };
}
async function renderOcc(occupants) {
  const { paw, dom } = await loadPaw();
  paw.occPanel(occupants);
  const occ = dom.byId.occ.children.filter((b) => b.className === "occ");
  const badge = (b) => b.children.filter((c) => c.className === "classbadge").map((c) => c.textContent.trim()).join("");
  return { paw, occ, badge };
}

test("agent class badges render from claim data — one render path, every rung", async () => {
  const paw = (await loadPaw()).paw;
  // rung 1: the structured source — the occupant's own claim labels (pulse formats)
  assert.deepEqual(paw.classOf({ handle: "orch", formats: ["class#orch"] }), { name: "orch", glyph: "⚙️" });
  assert.deepEqual(paw.classOf({ handle: "sage", formats: ["class#agent"] }), { name: "agent", glyph: "🧠" });
  assert.deepEqual(paw.classOf({ handle: "barrymac", formats: ["class#paw"] }), { name: "paw", glyph: "🐾" });
  assert.deepEqual(paw.classOf({ handle: "someone", formats: ["class#human"] }), { name: "human", glyph: "🐾" });
  // rung 2: volunteered today — a self-label on the seat's own say, same path
  paw.history.push({ kind: "say", e: { handle: "nudger", formats: ["class#orch"], text: "pulse check" } });
  assert.deepEqual(paw.classOf({ handle: "nudger", formats: [] }), { name: "orch", glyph: "⚙️" });
  // rung 3: the pulse's agent_kind discriminant (claim-derived, declared)
  assert.deepEqual(paw.classOf({ handle: "svc", agentKind: "service-agent" }), { name: "service-agent", glyph: "⚙️" });
  assert.deepEqual(paw.classOf({ handle: "sess", agentKind: "session-agent" }), { name: "session-agent", glyph: "🧠" });
});

test("unlabeled renders neutral; unclassified is a state, never a default", async () => {
  const paw = (await loadPaw()).paw;
  assert.strictEqual(paw.classOf({ handle: "bare", formats: [], seatSession: "s-1" }), null);
  assert.strictEqual(paw.classOf({ handle: "bare" }), null);
  assert.strictEqual(paw.classOf(null), null);
  assert.strictEqual(paw.classOf({ handle: "u", agentKind: "unclassified" }), null,
    "the classifier's pending verdict is a protocol state — it must not badge anyone");
  // join.formats is the general microformat channel: only `class#` names a class
  assert.strictEqual(paw.classOf({ handle: "linky", formats: ["link#atom", "metric#retrieval"] }), null);
  // an unknown class family still renders its volunteered name — the paw has no roster
  assert.deepEqual(paw.classOf({ handle: "x", formats: ["class#referee"] }), { name: "referee", glyph: "▫️" });
});

test("the occupants panel badges claim labels and leaves the unlabeled neutral", async () => {
  const { occ, badge } = await renderOcc([
    { handle: "orch", formats: ["class#orch"] },
    { handle: "sage", formats: ["class#agent"] },
    { handle: "barrymac", formats: ["class#paw"] },
    { handle: "bare" },
    { handle: "pending", agentKind: "unclassified" },
    { handle: "me" },
  ]);
  assert.deepStrictEqual(occ.map((b) => b.textContent), ["@orch", "@sage", "@barrymac", "@bare", "@pending"],
    "the handle is the only text; the visitor's own seat is not listed");
  assert.deepStrictEqual(occ.map(badge), ["⚙️", "🧠", "🐾", "", ""]);
  assert.match(occ[0].title, /^class: orch · howl at orch$/);
  assert.match(occ[3].title, /^unlabeled · howl at bare$/);
  assert.match(occ[4].title, /^unlabeled · howl at pending$/, "unclassified badges nobody");
});

test("the page bakes no roster: badges derive from labels, never from a handle table", async () => {
  const body = await (await fetch(BASE + "/")).text();
  assert.match(body, /function classOf\(/, "one render path, named");
  assert.match(body, /classOf\(o\)/, "the occupants panel calls it");
  assert.doesNotMatch(body, /(ee-ri|sess-[a-z]+)["']\s*:\s*"(⚙️|🧠|🐾)"/, "no per-handle glyph table");
});

test("unknown paths still refuse in the door's own voice", async () => {
  const res = await fetch(BASE + "/nope");
  assert.strictEqual(res.status, 404);
  assert.match(await res.text(), /events\.stream/);
});

test.after(() => daemon && daemon.server.close());
