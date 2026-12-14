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
 *  - the Layer-1 graph-identity UX (docs/12): the coalition-ratified Layer-0
 *    v1.1 grammar parses mechanically (closed verdict set, ISO-colon gate
 *    split, age-from-since), the reducers supersede honestly, and the chips
 *    are lookups — clicking one filters the wall, Esc clears. The gate ×
 *    verdict 2×2 reconciles (SATISFIED / UNPROVEN / BLOCKED / PENDING), and
 *    a malformed gate# token surfaces loudly as UNPARSEABLE, never dropped.
 */
"use strict";

const test = require("node:test");
const assert = require("node:assert");
const http = require("node:http");
const path = require("node:path");
const { spawn } = require("node:child_process");
const vm = require("node:vm");

const here = __dirname;
let BASE = "";

function startPaw(env) {
  const child = spawn(process.execPath, [path.join(here, "server.js")], {
    env: { ...process.env, PAW_PORT: "0", ...env },
    stdio: ["ignore", "pipe", "pipe"],
  });
  child.stderr.on("data", (c) => process.stderr.write("[paw] " + c));
  return new Promise((resolve, reject) => {
    let out = "";
    const t = setTimeout(() => reject(new Error("paw door never came up")), 5000);
    child.stdout.on("data", (c) => {
      out += String(c);
      const m = out.match(/paw surface: (http:\/\/localhost:\d+)\//);
      if (m) {
        clearTimeout(t);
        resolve({ proc: child, base: m[1].replace("localhost", "127.0.0.1") });
      }
    });
  });
}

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
  const started = await startPaw({
    PAW_UPSTREAM: `http://127.0.0.1:${daemon.port}`,
    PAW_HANDLE: "paw-test",
    PAW_VOCAB_GROUP: "",
  });
  paw = started.proc;
  BASE = started.base;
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
  const { proc: dead, base: deadBase } = await startPaw({
    PAW_UPSTREAM: "http://127.0.0.1:1",
  });
  try {
    const res = await fetch(`${deadBase}/rooms/ee-dev/events.stream`);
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
    placeholder: "", disabled: false, scrollTop: 0, scrollHeight: 0,
    classList: { add() {}, remove() {} },
    append(...k) { this.children.push(...k); },
    appendChild(c) { this.children.push(c); return c; },
    replaceChildren(...k) { this.children = k; },
    addEventListener(n, f) { this.listeners[n] = f; },
    remove() {},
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

/* ---- Layer-1 graph-identity UX (docs/12): Layer-0 v1.1 grammar ----
 * The coalition-ratified grammar is a CLOSED vocabulary, parsed mechanically
 * from volunteered `formats` labels only (L2/L14). These pin the pure
 * parser/reducers (exported through the pageAsModule seam) and the surfaces
 * they feed: the aged spine, clickable filter chips, proof-of-activity seats.
 * Mutation-worthy by design: invented verdict words, ISO-colon splitting,
 * age-from-since (never message time), receipt supersession, quiet-vs-blocked. */
const NOW = Date.parse("2026-12-10T10:00:00Z");
const say = (handle, at, formats, text) => ({ kind: "say", e: { handle, at, formats, text: text || "words" } });

test("Layer-0 v1.1 parser: the ratified grammar parses mechanically", async () => {
  const paw = (await loadPaw()).paw;
  const p = paw.parseLayer0Formats([
    "receipt#a1b2c3d4", "subject#release-pipeline", "verdict#pass",
    "gate#ci-green:open:2026-12-01T10:00:00Z",
    "cap#deploy", "cap#review", "cap#deploy", "blocked-by#sign-off", "LINEAGE=wave-7",
  ]);
  assert.strictEqual(p.receipt, "a1b2c3d4");
  assert.strictEqual(p.subject, "release-pipeline");
  assert.strictEqual(p.verdict, "pass");
  assert.deepEqual(p.gate, { id: "ci-green", state: "open", since: "2026-12-01T10:00:00Z", sinceMs: Date.parse("2026-12-01T10:00:00Z") });
  assert.deepEqual(p.caps, ["deploy", "review"], "held caps, deduped, order of volunteering");
  assert.deepEqual(p.blockedBy, ["sign-off"]);
  assert.strictEqual(p.lineage, "wave-7");
  // singular fields: the LAST valid label wins, deterministically
  const q = paw.parseLayer0Formats(["receipt#aaaaaa11", "receipt#bbbbbb22", "verdict#fail", "verdict#go"]);
  assert.strictEqual(q.receipt, "bbbbbb22");
  assert.strictEqual(q.verdict, "go");
  // nothing volunteered, nothing invented
  assert.deepEqual(paw.parseLayer0Formats([]), { receipt: null, subject: null, verdict: null, gate: null, caps: [], blockedBy: [], lineage: null, unparseableGates: [] });
  assert.deepEqual(paw.parseLayer0Formats(null).caps, []);
  assert.strictEqual(paw.parseLayer0Formats([42, null, "class#orch"]).verdict, null, "non-strings and foreign families are not Layer-0");
});

test("verdict is a CLOSED 9-state set — invented words never parse as verdicts", async () => {
  const paw = (await loadPaw()).paw;
  const nine = ["pass", "fail", "inconclusive", "unattested", "go", "conditional", "blocked", "defect", "refused"];
  for (const v of nine) assert.strictEqual(paw.parseLayer0Formats(["verdict#" + v]).verdict, v, v + " is ratified");
  for (const v of ["proposed", "verified", "approved", "done", "lgtm", "PASS", "Pass", "passed", ""]) {
    assert.strictEqual(paw.parseLayer0Formats(["verdict#" + v]).verdict, null,
      "verdict#" + v + " is out of set — it must never render as a valid verdict");
  }
});

test("receipt and subject ids are strict; out-of-grammar labels reject cleanly", async () => {
  const paw = (await loadPaw()).paw;
  assert.strictEqual(paw.parseLayer0Formats(["receipt#abcdef"]).receipt, "abcdef", "6 chars is the floor");
  assert.strictEqual(paw.parseLayer0Formats(["receipt#0123456789abcdef"]).receipt, "0123456789abcdef", "16 chars is the ceiling");
  for (const bad of ["receipt#abcde", "receipt#0123456789abcdefg", "receipt#ABCDEF12", "receipt#a1b2_c3d4", "receipt#"]) {
    assert.strictEqual(paw.parseLayer0Formats([bad]).receipt, null, bad + " is out of grammar");
  }
  assert.strictEqual(paw.parseLayer0Formats(["subject#release-pipeline-2"]).subject, "release-pipeline-2");
  assert.strictEqual(paw.parseLayer0Formats(["subject#a1b2c3d4"]).subject, "a1b2c3d4", "uuid8 shape is a stable key");
  for (const bad of ["subject#with.dots", "subject#Upper", "subject#with space", "subject#"]) {
    assert.strictEqual(paw.parseLayer0Formats([bad]).subject, null, bad + " is out of grammar");
  }
  assert.strictEqual(paw.parseLayer0Formats(["LINEAGE=wave-7"]).lineage, "wave-7");
  assert.strictEqual(paw.parseLayer0Formats(["LINEAGE="]).lineage, null, "an empty lineage labels nothing");
  assert.strictEqual(paw.parseLayer0Formats(["lineage=wave-7"]).lineage, null, "the prefix is exactly LINEAGE=");
});

test("gate# splits on the FIRST TWO colons — the ISO stamp keeps its colons", async () => {
  const paw = (await loadPaw()).paw;
  const p = paw.parseLayer0Formats(["gate#ci-green:open:2026-12-01T10:00:00Z"]);
  assert.strictEqual(p.gate.id, "ci-green");
  assert.strictEqual(p.gate.state, "open");
  assert.strictEqual(p.gate.since, "2026-12-01T10:00:00Z", "a naive split(':') would shred the timestamp");
  const off = paw.parseLayer0Formats(["gate#ci-green:closed:2026-12-01T10:00:00+05:30"]);
  assert.strictEqual(off.gate.since, "2026-12-01T10:00:00+05:30", "offset colons survive too");
  assert.strictEqual(off.gate.state, "closed");
  for (const bad of [
    "gate#ci-green:ajar:2026-12-01T10:00:00Z",      // state outside {open, closed}
    "gate#ci-green:open",                            // no since at all
    "gate#ci-green:open:",                           // empty since
    "gate#ci-green:open:yesterday",                  // not an ISO stamp
    "gate#ci-green:open:2026-13-45T99:00:00Z",       // impossible date
    "gate#:open:2026-12-01T10:00:00Z",               // no id
    "gate#ci.green:open:2026-12-01T10:00:00Z",       // dotted id
  ]) {
    assert.strictEqual(paw.parseLayer0Formats([bad]).gate, null, bad + " must reject cleanly");
  }
});

test("gate age derives from since-iso, NEVER message time; a repost never resets it", async () => {
  const paw = (await loadPaw()).paw;
  const since = "2026-12-01T10:00:00Z";
  const first = { handle: "orch", at: "2026-12-10T09:00:00Z", formats: ["gate#ci-green:open:" + since, "blocked-by#sign-off"] };
  const g = paw.reduceAgedGates([first], NOW)["ci-green"];
  assert.strictEqual(g.ageMs, NOW - Date.parse(since), "9 days since the DECLARED open, not since the say");
  assert.strictEqual(g.ageText, "9d 0h");
  assert.strictEqual(g.state, "open");
  assert.deepEqual(g.blockedBy, ["sign-off"]);
  // a repost minutes before now, same declaration: the age must not budge
  const repost = { handle: "orch", at: "2026-12-10T09:59:00Z", formats: ["gate#ci-green:open:" + since] };
  const g2 = paw.reduceAgedGates([first, repost], NOW)["ci-green"];
  assert.strictEqual(g2.ageMs, g.ageMs, "a fresh message time never resets a gate's age");
  assert.deepEqual(g2.blockedBy, ["sign-off"], "the accumulated blocker survives a bare repost");
  // and the age ticks with now, still anchored to since
  const later = paw.reduceAgedGates([first], NOW + 3600000)["ci-green"];
  assert.strictEqual(later.ageMs, g.ageMs + 3600000);
  assert.strictEqual(later.ageText, "9d 1h");
});

test("closing a gate clears its blocked-by caps; caps accumulate while open", async () => {
  const paw = (await loadPaw()).paw;
  const says = [
    { handle: "orch", at: "2026-12-10T09:00:00Z", formats: ["gate#ci-green:open:2026-12-01T10:00:00Z", "blocked-by#sign-off"] },
    { handle: "sage", at: "2026-12-10T09:10:00Z", formats: ["gate#ci-green:open:2026-12-01T10:00:00Z", "blocked-by#review-quorum"] },
  ];
  const open = paw.reduceAgedGates(says, NOW)["ci-green"];
  assert.deepEqual(open.blockedBy, ["sign-off", "review-quorum"], "lacked caps accumulate while open");
  const closedAt = "2026-12-10T09:45:00Z";
  const closed = paw.reduceAgedGates([...says,
    { handle: "orch", at: closedAt, formats: ["gate#ci-green:closed:" + closedAt] }], NOW)["ci-green"];
  assert.strictEqual(closed.state, "closed");
  assert.deepEqual(closed.blockedBy, [], "a closed gate is blocked by nothing");
  assert.strictEqual(closed.ageMs, NOW - Date.parse(closedAt), "age follows the newest declaration's since");
  assert.strictEqual(closed.ageText, "15m");
  // a blocked-by with no gate has no key to attach to — it invents no gate
  assert.deepEqual(paw.reduceAgedGates([{ handle: "x", at: "2026-12-10T09:00:00Z", formats: ["blocked-by#sign-off"] }], NOW), {});
});

/* ---- gate × verdict reconciliation + loud UNPARSEABLE (pre-merge audit) ----
 * A closed gate is a CLAIM; only a passing verdict makes it proof. The 2×2
 * (closed/open × passing/blocked-or-absent) reconciles to SATISFIED /
 * UNPROVEN / BLOCKED / PENDING, and a malformed gate# token is never
 * silently dropped — it surfaces loudly as UNPARSEABLE, attributed. */

test("reconcileGateStatus: the pure 2×2 — closed needs a passing verdict, open blocks on verdict or caps", async () => {
  const paw = (await loadPaw()).paw;
  const f = paw.reconcileGateStatus;
  assert.strictEqual(typeof f, "function", "exposed through the headless seam alongside the reducers");
  for (const v of ["pass", "go", "conditional"]) {
    assert.strictEqual(f("closed", v, []), "SATISFIED", "closed + verdict#" + v + " is attested");
  }
  for (const v of ["blocked", "fail", "defect", "refused", "unattested", "inconclusive", null, undefined]) {
    assert.strictEqual(f("closed", v, []), "UNPROVEN", "closed + " + v + " is a claim, not proof");
    assert.notStrictEqual(f("closed", v, []), "SATISFIED");
  }
  assert.strictEqual(f("open", "blocked", []), "BLOCKED");
  assert.strictEqual(f("open", null, ["sign-off"]), "BLOCKED");
  assert.strictEqual(f("open", "pass", ["sign-off"]), "BLOCKED", "lacked caps block even under a passing verdict");
  assert.strictEqual(f("open", "pass", []), "PENDING");
  assert.strictEqual(f("open", null, []), "PENDING");
  assert.strictEqual(f("open", "blocked", null), "BLOCKED", "a missing blocked-by list never throws");
});

test("2×2 through reduceAgedGates: closed + verdict#pass/go/conditional is SATISFIED", async () => {
  const paw = (await loadPaw()).paw;
  const at = "2026-12-10T09:00:00Z";
  const closed = "gate#ship:closed:" + at;
  for (const v of ["pass", "go", "conditional"]) {
    const g = paw.reduceAgedGates([{ handle: "orch", at, formats: [closed, "verdict#" + v] }], NOW)["ship"];
    assert.strictEqual(g.status, "SATISFIED", "verdict#" + v + " attests the closure");
    assert.strictEqual(g.verdict, v);
    assert.strictEqual(g.state, "closed", "the declared state is untouched");
    assert.strictEqual(g.since, at);
    assert.strictEqual(g.handle, "orch");
    assert.strictEqual(g.at, at);
    assert.strictEqual(g.ageMs, NOW - Date.parse(at), "age still derives from since-iso");
    assert.strictEqual(g.ageText, "1h 0m");
    assert.deepEqual(g.blockedBy, []);
  }
});

test("2×2 through reduceAgedGates: closed without a passing verdict is UNPROVEN — never SATISFIED", async () => {
  const paw = (await loadPaw()).paw;
  const at = "2026-12-10T09:00:00Z";
  const closed = "gate#ship:closed:" + at;
  for (const v of ["blocked", "fail", "defect", "refused", "unattested", "inconclusive"]) {
    const g = paw.reduceAgedGates([{ handle: "orch", at, formats: [closed, "verdict#" + v] }], NOW)["ship"];
    assert.strictEqual(g.status, "UNPROVEN", "closed + verdict#" + v + " is not proof");
    assert.notStrictEqual(g.status, "SATISFIED");
    assert.strictEqual(g.verdict, v);
  }
  const bare = paw.reduceAgedGates([{ handle: "orch", at, formats: [closed] }], NOW)["ship"];
  assert.strictEqual(bare.status, "UNPROVEN", "a bare closure is a claim, not proof");
  assert.notStrictEqual(bare.status, "SATISFIED");
  assert.strictEqual(bare.verdict, null);
});

test("2×2 through reduceAgedGates: open is BLOCKED on verdict#blocked or lacked caps, else PENDING", async () => {
  const paw = (await loadPaw()).paw;
  const at = "2026-12-10T09:00:00Z";
  const open = "gate#ship:open:" + at;
  const bv = paw.reduceAgedGates([{ handle: "orch", at, formats: [open, "verdict#blocked"] }], NOW)["ship"];
  assert.strictEqual(bv.status, "BLOCKED");
  assert.strictEqual(bv.verdict, "blocked");
  const bc = paw.reduceAgedGates([{ handle: "orch", at, formats: [open, "blocked-by#sign-off"] }], NOW)["ship"];
  assert.strictEqual(bc.status, "BLOCKED");
  assert.deepEqual(bc.blockedBy, ["sign-off"]);
  const pending = paw.reduceAgedGates([{ handle: "orch", at, formats: [open] }], NOW)["ship"];
  assert.strictEqual(pending.status, "PENDING");
  assert.strictEqual(pending.verdict, null);
  assert.deepEqual(pending.blockedBy, []);
});

test("the newest valid declaration governs the verdict; a bare repost attests nothing", async () => {
  const paw = (await loadPaw()).paw;
  const at = "2026-12-10T09:00:00Z";
  const closed = "gate#ship:closed:" + at;
  const attested = { handle: "orch", at, formats: [closed, "verdict#pass"] };
  const bare = { handle: "orch", at: "2026-12-10T09:30:00Z", formats: [closed] };
  const g = paw.reduceAgedGates([attested, bare], NOW)["ship"];
  assert.strictEqual(g.verdict, null, "the repost carries no verdict — it governs, and attests nothing");
  assert.strictEqual(g.status, "UNPROVEN");
  const reattested = paw.reduceAgedGates([attested, bare,
    { handle: "sage", at: "2026-12-10T09:45:00Z", formats: [closed, "verdict#go"] }], NOW)["ship"];
  assert.strictEqual(reattested.verdict, "go");
  assert.strictEqual(reattested.status, "SATISFIED");
  assert.strictEqual(reattested.handle, "sage");
  assert.strictEqual(reattested.ageMs, NOW - Date.parse(at), "the since anchor survives every repost");
});

test("the real pre-v1.1 malformed gate token surfaces UNPARSEABLE — never silently dropped", async () => {
  const paw = (await loadPaw()).paw;
  // the live token: a cap# label glued onto the ISO stamp shreds the since field
  const raw = "gate#x:closed:2026-12-12T18:00:00Z:cap#y";
  const p = paw.parseLayer0Formats([raw]);
  assert.strictEqual(p.gate, null, "out of grammar — it must never parse as a valid gate");
  assert.deepEqual(p.unparseableGates, [raw], "collected, not dropped");
  const gates = paw.reduceAgedGates([{ handle: "orch", at: "2026-12-12T18:00:00Z", formats: [raw] }], NOW);
  const rec = gates["unparseable:" + raw];
  assert.ok(rec, "keyed deterministically — a colon can never collide with a valid gate id");
  assert.strictEqual(rec.id, raw);
  assert.strictEqual(rec.raw, raw);
  assert.strictEqual(rec.state, "unparseable");
  assert.strictEqual(rec.status, "UNPARSEABLE");
  assert.strictEqual(rec.since, null);
  assert.strictEqual(rec.sinceMs, null);
  assert.strictEqual(rec.ageMs, null);
  assert.strictEqual(rec.ageText, "unparseable");
  assert.strictEqual(rec.verdict, null);
  assert.deepEqual(rec.blockedBy, []);
  assert.strictEqual(rec.handle, "orch");
  assert.strictEqual(rec.at, "2026-12-12T18:00:00Z");
  assert.strictEqual(gates["x"], undefined, "a malformed token never invents a valid gate");
  // a verdict volunteered alongside still rides the record, honestly
  const withVerdict = paw.reduceAgedGates([{ handle: "orch", at: "2026-12-12T18:00:00Z", formats: [raw, "verdict#pass"] }], NOW);
  assert.strictEqual(withVerdict["unparseable:" + raw].verdict, "pass");
  assert.strictEqual(withVerdict["unparseable:" + raw].status, "UNPARSEABLE", "a passing verdict never repairs a malformed token");
});

test("synthetic malformed gate tokens reject cleanly and surface UNPARSEABLE", async () => {
  const paw = (await loadPaw()).paw;
  for (const raw of ["gate#ci-green:ajar:2026-12-01T10:00:00Z", "gate#ci-green:open"]) {
    const p = paw.parseLayer0Formats([raw]);
    assert.strictEqual(p.gate, null, raw + " must reject cleanly");
    assert.deepEqual(p.unparseableGates, [raw]);
    const gates = paw.reduceAgedGates([{ handle: "orch", at: "2026-12-10T09:00:00Z", formats: [raw] }], NOW);
    assert.strictEqual(gates["unparseable:" + raw].status, "UNPARSEABLE");
    assert.strictEqual(gates["ci-green"], undefined);
  }
  // valid and malformed tokens on one say: the valid gate stands, the malformed surfaces
  const mixed = paw.reduceAgedGates([{ handle: "orch", at: "2026-12-10T09:00:00Z",
    formats: ["gate#ci-green:open:2026-12-01T10:00:00Z", "gate#ci-green:open"] }], NOW);
  assert.strictEqual(mixed["ci-green"].status, "PENDING");
  assert.strictEqual(mixed["unparseable:gate#ci-green:open"].status, "UNPARSEABLE");
});

test("spinePanel badges every gate chip with its reconciled status", async () => {
  const { paw, dom } = await loadPaw();
  paw.history.push(say("orch", "2026-12-10T09:00:00Z", ["gate#ship:closed:2026-12-10T09:00:00Z", "verdict#pass"]));
  paw.history.push(say("orch", "2026-12-10T09:05:00Z", ["gate#bare-closed:closed:2026-12-10T09:00:00Z"]));
  paw.history.push(say("orch", "2026-12-10T09:10:00Z", ["gate#held:open:2026-12-10T09:00:00Z", "blocked-by#sign-off"]));
  paw.history.push(say("orch", "2026-12-10T09:15:00Z", ["gate#waiting:open:2026-12-10T09:00:00Z"]));
  paw.spinePanel(NOW);
  const byGate = {};
  for (const chip of dom.byId["spine-gates"].children) {
    const label = chip.children.find((c) => c.className.startsWith("s-gate")).textContent;
    byGate[label] = chip.children.find((c) => c.className.startsWith("s-gstat"));
  }
  assert.strictEqual(byGate["gate#ship"].textContent, " · SATISFIED");
  assert.match(byGate["gate#ship"].className, /gstat-satisfied/);
  assert.strictEqual(byGate["gate#bare-closed"].textContent, " · UNPROVEN");
  assert.match(byGate["gate#bare-closed"].className, /gstat-unproven/);
  assert.strictEqual(byGate["gate#held"].textContent, " · BLOCKED");
  assert.match(byGate["gate#held"].className, /gstat-blocked/);
  assert.strictEqual(byGate["gate#waiting"].textContent, " · PENDING");
  assert.match(byGate["gate#waiting"].className, /gstat-pending/);
});

test("spinePanel renders UNPARSEABLE loudly: the exact raw token, attributed, never hidden", async () => {
  const { paw, dom } = await loadPaw();
  const raw = "gate#x:closed:2026-12-12T18:00:00Z:cap#y";
  paw.history.push(say("orch", "2026-12-12T18:00:00Z", [raw]));
  paw.spinePanel(NOW);
  assert.strictEqual(dom.byId.spine.hidden, false, "a malformed gate is never hidden away");
  const chip = dom.byId["spine-gates"].children[0];
  assert.match(chip.className, /unparseable/);
  const text = chip.children.map((c) => c.textContent).join("");
  assert.ok(text.includes("UNPARSEABLE"), "the refusal is visible");
  assert.ok(text.includes(raw), "the exact offending token is visible");
  assert.match(chip.title, /@orch/, "the speaker is attributed");
  assert.match(chip.title, /never silently dropped/);
  assert.strictEqual(chip.listeners.click, undefined, "no filter it cannot honor");
  const badge = chip.children.find((c) => c.className.startsWith("s-gstat"));
  assert.match(badge.className, /gstat-unparseable/);
});

test("reconcileStateSpine: the newest valid receipt supersedes, age is production-time", async () => {
  const paw = (await loadPaw()).paw;
  const says = [
    { handle: "a", at: "2026-12-10T09:00:00Z", formats: ["subject#release-pipeline", "receipt#aaaaaa11", "verdict#conditional"] },
    { handle: "b", at: "2026-12-10T09:30:00Z", formats: ["subject#release-pipeline", "receipt#bbbbbb22", "verdict#pass"] },
    { handle: "c", at: "2026-12-10T09:40:00Z", formats: ["subject#docs-refresh", "receipt#cccccc33", "verdict#go"] },
  ];
  const spine = paw.reconcileStateSpine(says, NOW);
  const r = spine["release-pipeline"];
  assert.strictEqual(r.receipt, "bbbbbb22", "the newest receipt supersedes the stale one");
  assert.strictEqual(r.verdict, "pass");
  assert.strictEqual(r.handle, "b");
  assert.strictEqual(r.at, "2026-12-10T09:30:00Z");
  assert.strictEqual(r.ageMs, 30 * 60000);
  assert.strictEqual(r.ageText, "30m", "a state chip always carries its production-time age");
  assert.strictEqual(spine["docs-refresh"].receipt, "cccccc33", "subjects reconcile independently");
  // out-of-order input reconciles the same way (chronology, not arrival order)
  const shuffled = paw.reconcileStateSpine([says[2], says[0], says[1]], NOW);
  assert.deepStrictEqual(shuffled, spine);
});

test("a say without a receipt never displaces an attested state; an invented verdict never rides one", async () => {
  const paw = (await loadPaw()).paw;
  const base = [
    { handle: "a", at: "2026-12-10T09:00:00Z", formats: ["subject#release-pipeline", "receipt#aaaaaa11", "verdict#pass"] },
  ];
  const opinion = { handle: "b", at: "2026-12-10T09:45:00Z", formats: ["subject#release-pipeline", "verdict#fail"] };
  const r = paw.reconcileStateSpine([...base, opinion], NOW)["release-pipeline"];
  assert.strictEqual(r.receipt, "aaaaaa11", "an unattested opinion is not a state supersession");
  assert.strictEqual(r.verdict, "pass");
  const invented = { handle: "c", at: "2026-12-10T09:50:00Z", formats: ["subject#release-pipeline", "receipt#cccccc33", "verdict#verified"] };
  const r2 = paw.reconcileStateSpine([...base, invented], NOW)["release-pipeline"];
  assert.strictEqual(r2.receipt, "cccccc33", "the receipt is valid and supersedes");
  assert.strictEqual(r2.verdict, null, "but the invented verdict word never becomes a state");
  assert.strictEqual(r2.ageText, "10m");
});

test("summarizeSeatActivity: quiet vs blocked vs active, lineage grouping, caps, latest receipt", async () => {
  const paw = (await loadPaw()).paw;
  const occupants = [
    { handle: "quiet" },
    { handle: "blockseat", formats: ["cap#deploy"] },
    { handle: "worker", formats: ["LINEAGE=wave-7", "cap#review"] },
    { handle: "worker2", formats: ["LINEAGE=wave-7"] },
    { handle: "plain" },
    { handle: "fake" },
    { handle: "late" },
  ];
  const says = [
    { handle: "blockseat", at: "2026-12-10T09:00:00Z", formats: ["verdict#blocked"] },
    { handle: "worker", at: "2026-12-10T09:10:00Z", formats: ["receipt#cccccc33", "LINEAGE=wave-7"] },
    { handle: "worker2", at: "2026-12-10T09:20:00Z", formats: ["blocked-by#sign-off"] },
    { handle: "plain", at: "2026-12-10T09:30:00Z", formats: [] },
    { handle: "fake", at: "2026-12-10T09:35:00Z", formats: ["verdict#verified"] },
    { handle: "late", at: "2026-12-10T09:40:00Z", formats: ["LINEAGE=wave-7"] },
  ];
  const groups = paw.summarizeSeatActivity(occupants, says);
  const byKey = Object.fromEntries(groups.map((g) => [g.key, g]));
  assert.strictEqual(byKey["quiet"].status, "exists-but-wrote-nothing", "present, zero says in the window");
  assert.strictEqual(byKey["quiet"].lineage, null, "no lineage volunteered — the handle is the key");
  assert.strictEqual(byKey["blockseat"].status, "wrote-and-still-blocked");
  assert.deepEqual(byKey["blockseat"].caps, ["deploy"]);
  assert.strictEqual(byKey["plain"].status, "active");
  assert.strictEqual(byKey["fake"].status, "active", "an invented verdict word blocks nobody");
  const wave = byKey["wave-7"];
  assert.deepEqual(wave.handles, ["worker", "worker2", "late"], "lineage groups seats; a say can volunteer it too");
  assert.strictEqual(wave.status, "wrote-and-still-blocked", "one blocked member marks the lineage");
  assert.deepEqual(wave.caps, ["review"], "held caps union across the lineage");
  assert.deepEqual(wave.receipt, { receipt: "cccccc33", handle: "worker", at: "2026-12-10T09:10:00Z" }, "latest receipt across the lineage");
  // blocked-by alone (no verdict) is still a block; a later plain say does not unblock
  const still = paw.summarizeSeatActivity([{ handle: "w" }], [
    { handle: "w", at: "2026-12-10T09:00:00Z", formats: ["blocked-by#sign-off"] },
    { handle: "w", at: "2026-12-10T09:30:00Z", formats: [] },
  ]);
  assert.strictEqual(still[0].status, "wrote-and-still-blocked");
  assert.deepEqual(paw.summarizeSeatActivity([], says), [], "no seats, no groups — nothing invented");
});

test("occPanel badges proof-of-activity and lineage/caps tooltips, honestly", async () => {
  const { paw, dom } = await loadPaw();
  paw.history.push(say("blockseat", "2026-12-10T09:00:00Z", ["verdict#blocked"]));
  paw.history.push(say("plain", "2026-12-10T09:30:00Z", []));
  paw.occPanel([
    { handle: "quiet" },
    { handle: "blockseat", formats: ["cap#deploy", "LINEAGE=wave-7"] },
    { handle: "plain" },
  ]);
  const btn = (h) => dom.byId.occ.children.find((b) => b.textContent === "@" + h);
  const marks = (b) => b.children.filter((c) => String(c.className).startsWith("actmark"));
  assert.strictEqual(marks(btn("quiet")).length, 1);
  assert.strictEqual(marks(btn("quiet"))[0].className, "actmark quiet");
  assert.match(marks(btn("quiet"))[0].title, /exists-but-wrote-nothing/);
  assert.strictEqual(marks(btn("blockseat"))[0].className, "actmark blocked");
  assert.match(marks(btn("blockseat"))[0].title, /wrote-and-still-blocked/);
  assert.strictEqual(marks(btn("plain")).length, 0, "an active seat needs no marker");
  assert.match(btn("blockseat").title, /^unlabeled · howl at blockseat · lineage: wave-7 · caps: deploy$/);
  assert.strictEqual(btn("quiet").title, "unlabeled · howl at quiet", "no volunteered labels, no tooltip inventions");
});

test("spinePanel renders aged subject and gate chips, and hides whole when empty", async () => {
  const { paw, dom } = await loadPaw();
  paw.spinePanel(NOW);
  assert.strictEqual(dom.byId.spine.hidden, true, "a quiet room gets zero clutter");
  paw.history.push(say("b", "2026-12-10T09:30:00Z", ["subject#release-pipeline", "receipt#bbbbbb22", "verdict#pass"]));
  paw.history.push(say("orch", "2026-12-10T09:00:00Z", ["gate#ci-green:open:2026-12-01T10:00:00Z", "blocked-by#sign-off"]));
  paw.spinePanel(NOW);
  assert.strictEqual(dom.byId.spine.hidden, false);
  const stateChip = dom.byId["spine-state"].children[0];
  const part = (cls) => stateChip.children.find((c) => c.className.startsWith(cls));
  assert.strictEqual(part("s-subject").textContent, "release-pipeline");
  assert.strictEqual(part("s-verdict").textContent, " · pass");
  assert.match(part("s-verdict").className, /v-good/);
  assert.strictEqual(part("s-receipt").textContent, " · receipt#bbbbbb22");
  assert.strictEqual(part("s-age").textContent, " · 30m", "the state carries its production-time age");
  const gateChip = dom.byId["spine-gates"].children[0];
  const gpart = (cls) => gateChip.children.find((c) => c.className.startsWith(cls));
  assert.strictEqual(gpart("s-gate").textContent, "gate#ci-green");
  assert.strictEqual(gpart("s-state").textContent, " · open");
  assert.strictEqual(gpart("s-age").textContent, " · 9d 0h since open", "age since the DECLARED open, not the say");
  assert.strictEqual(gpart("s-blocked").textContent, " · blocked-by#sign-off");
  // every spine chip is a lookup
  stateChip.listeners.click();
  assert.strictEqual(dom.byId.flt.hidden, false);
  assert.strictEqual(dom.byId.flt.textContent, "subject#release-pipeline ×");
  paw.clearFormatFilter();
  gateChip.listeners.click();
  assert.strictEqual(dom.byId.flt.textContent, "gate#ci-green ×");
});

test("clicking a Layer-0 chip filters the wall; the flt chip and Esc both clear it", async () => {
  const { paw, dom } = await loadPaw();
  paw.history.push(say("a", "2026-12-10T09:00:00Z", ["subject#release-pipeline", "receipt#aaaaaa11", "verdict#pass"], "first words"));
  paw.history.push(say("b", "2026-12-10T09:10:00Z", ["subject#other-thing", "receipt#bbbbbb22"], "second words"));
  const line = paw.sayLineDom(paw.history[0].e, "me");
  const chip = line.children.find((c) => String(c.className).includes("chip") && c.textContent === "release-pipeline");
  assert.ok(chip && chip.className.includes("chip-l0"), "a valid subject chip is a lookup");
  chip.listeners.click();
  assert.strictEqual(dom.byId.flt.hidden, false, "the filter chip sits beside #thr, dismissible");
  assert.strictEqual(dom.byId.flt.textContent, "subject#release-pipeline ×");
  const sayLines = () => dom.byId.log.children.filter((c) => c.className === "line");
  assert.deepEqual(sayLines().map((l) => l.children[1].textContent), ["a"], "the wall shows only matching says");
  // Esc clears (the say box's own keydown path)
  dom.byId.say.listeners.keydown({ key: "Escape" });
  assert.strictEqual(dom.byId.flt.hidden, true);
  assert.deepEqual(sayLines().map((l) => l.children[1].textContent), ["a", "b"]);
  // a receipt chip filters too, and tapping the flt chip dismisses
  const line2 = paw.sayLineDom(paw.history[1].e, "me");
  line2.children.find((c) => String(c.className).includes("chip") && c.textContent === "bbbbbb22").listeners.click();
  assert.deepEqual(sayLines().map((l) => l.children[1].textContent), ["b"]);
  dom.byId.flt.listeners.click();
  assert.strictEqual(dom.byId.flt.hidden, true);
  assert.deepEqual(sayLines().map((l) => l.children[1].textContent), ["a", "b"]);
});

test("gate chips filter by stable id across reposts; LINEAGE matches the seat's volunteered lineage", async () => {
  const { paw, dom } = await loadPaw();
  paw.history.push(say("orch", "2026-12-10T09:00:00Z", ["gate#ci-green:open:2026-12-01T10:00:00Z"], "gate first declared"));
  paw.history.push(say("orch", "2026-12-10T09:10:00Z", ["gate#ci-green:open:2026-12-02T10:00:00Z"], "gate reposted, new stamp"));
  paw.history.push(say("x", "2026-12-10T09:20:00Z", ["subject#other-thing"], "unrelated"));
  paw.chipEl("gate#ci-green:open:2026-12-01T10:00:00Z").listeners.click();
  assert.strictEqual(dom.byId.flt.textContent, "gate#ci-green ×", "the filter is the stable id, not the full stamp");
  const sayLines = () => dom.byId.log.children.filter((c) => c.className === "line");
  assert.deepEqual(sayLines().map((l) => l.children[1].textContent), ["orch", "orch"], "reposts share the gate id");
  paw.clearFormatFilter();
  // LINEAGE: a say carrying the label, or a seat whose claim/says volunteered it
  paw.occPanel([{ handle: "w", formats: ["LINEAGE=wave-7"] }]);
  paw.history.push(say("w", "2026-12-10T09:30:00Z", [], "seat of the lineage, label on the claim"));
  paw.history.push(say("y", "2026-12-10T09:35:00Z", ["LINEAGE=wave-7"], "label on the say"));
  paw.history.push(say("z", "2026-12-10T09:40:00Z", ["LINEAGE=other-wave"], "another lineage"));
  paw.chipEl("LINEAGE=wave-7").listeners.click();
  assert.deepEqual(sayLines().map((l) => l.children[1].textContent).sort(), ["w", "y"]);
});

test("out-of-grammar chips stay plain volunteered labels — no tone, no lookup", async () => {
  const paw = (await loadPaw()).paw;
  const plain = paw.chipEl("verdict#proposed");
  assert.strictEqual(plain.className, "chip", "an invented verdict word renders as a label, never a verdict");
  assert.strictEqual(plain.listeners.click, undefined, "it offers no filter it cannot honor");
  assert.strictEqual(paw.chipEl("verdict#verified").listeners.click, undefined);
  assert.strictEqual(paw.chipEl("receipt#SHORT").className, "chip");
  assert.strictEqual(paw.chipEl("subject#with.dots").className, "chip");
  assert.match(paw.chipEl("verdict#pass").className, /tone-good/);
  assert.match(paw.chipEl("verdict#go").className, /tone-good/);
  assert.match(paw.chipEl("verdict#blocked").className, /tone-bad/);
  assert.match(paw.chipEl("verdict#defect").className, /tone-bad/);
  assert.match(paw.chipEl("verdict#conditional").className, /tone-warn/);
  assert.match(paw.chipEl("verdict#unattested").className, /tone-warn/);
});

test("the served page carries the Layer-1 surfaces, still zero-dep single-file", async () => {
  const body = await (await fetch(BASE + "/")).text();
  assert.match(body, /id="spine"/, "the reconciled state & aged-gate spine sits above the log");
  assert.match(body, /id="logcol"/);
  assert.match(body, /id="flt"/, "the dismissible format-filter chip rides beside #thr");
  assert.match(body, /function parseLayer0Formats\(/);
  assert.match(body, /function reconcileStateSpine\(/);
  assert.match(body, /function reduceAgedGates\(/);
  assert.match(body, /function reconcileGateStatus\(/);
  assert.match(body, /function summarizeSeatActivity\(/);
  assert.match(body, /unparseableGates/);
  assert.match(body, /gstat-unparseable/);
  assert.match(body, /exists-but-wrote-nothing/);
  assert.match(body, /wrote-and-still-blocked/);
  assert.doesNotMatch(body, /<script[^>]*\ssrc=/, "zero dependencies: no external script ever");
});

test("unknown paths still refuse in the door's own voice", async () => {
  const res = await fetch(BASE + "/nope");
  assert.strictEqual(res.status, 404);
  assert.match(await res.text(), /events\.stream/);
});

test.after(() => daemon && daemon.server.close());
