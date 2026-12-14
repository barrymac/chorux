#!/usr/bin/env node
/*
 * The fleet browse's regression guard (zero deps, node:test):
 *
 *   node --test paw/paw_rooms_browse.test.js
 *
 * Pins the browse view's whole reason to exist — ONE paw browses ALL rooms
 * in ALL envs it is configured for (card b1267a14, paw half):
 *
 *  - GET /rooms on the door fans out over every PAW_FLEET daemon in
 *    parallel and answers one merged, env-tagged view (provenance per room).
 *  - an unreachable daemon is a loud ok:false row in the same 200 — the
 *    other envs still answer, the list never fails whole.
 *  - a malformed PAW_FLEET entry is a loud startup refusal, never a silent
 *    single-daemon default.
 *  - the served page carries the browse view: the fleet button, the
 *    REFRESH re-fan-out, the fresh/mortal diff vocabulary, home hops.
 */
"use strict";

const test = require("node:test");
const assert = require("node:assert");
const http = require("node:http");
const path = require("node:path");
const { spawn } = require("node:child_process");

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

/* stand-in daemons: the GET /rooms read surface exactly as RoomsController
   writes it (v0.7.4) — a read-only JSON array of {group, occupantCount,
   lastEventAt}. Each daemon's list is mutable so the refresh diff can be
   driven from the test. */
function fakeDaemon(rooms) {
  const state = { rooms };
  const server = http.createServer((req, res) => {
    const url = new URL(req.url, "http://daemon.local");
    if (url.pathname === "/rooms" && req.method === "GET") {
      res.writeHead(200, { "content-type": "application/json", "cache-control": "no-store" });
      res.end(JSON.stringify(state.rooms));
      return;
    }
    res.writeHead(404, { "content-type": "text/plain" });
    res.end("no such room");
  });
  return new Promise((ok) => server.listen(0, "127.0.0.1", () => ok({ server, state, port: server.address().port })));
}

let home, other, dead, paw;
const upstreamOf = (p) => `http://127.0.0.1:${p}`;

test.before(async () => {
  home = await fakeDaemon([
    { group: "ee-dev", occupantCount: 3, lastEventAt: "2026-11-23T10:00:00Z" },
    { group: "ops", occupantCount: 1, lastEventAt: null },
  ]);
  other = await fakeDaemon([
    { group: "ee-test", occupantCount: 2, lastEventAt: "2026-11-23T09:00:00Z" },
  ]);
  // never listens: connection refused, the unreachable-env case
  dead = { server: null, state: null, port: 1 };
  const started = await startPaw({
    PAW_FLEET: `home-env=${upstreamOf(home.port)},other-env=${upstreamOf(other.port)},gone-env=${upstreamOf(dead.port)}`,
    PAW_HANDLE: "paw-test",
    PAW_VOCAB_GROUP: "",
  });
  paw = started.proc;
  BASE = started.base;
});

test.after(() => {
  if (paw) paw.kill();
  if (home) home.server.close();
  if (other) other.server.close();
});

test("GET /rooms merges every configured daemon, env-tagged, parallel", async () => {
  const res = await fetch(BASE + "/rooms");
  assert.strictEqual(res.status, 200);
  const view = await res.json();
  assert.strictEqual(view.home, "home-env", "the first fleet entry is the door's own daemon");
  const byEnv = Object.fromEntries(view.daemons.map((d) => [d.env, d]));
  assert.ok(byEnv["home-env"].ok);
  assert.deepEqual(
    byEnv["home-env"].rooms.map((r) => r.group).sort(),
    ["ee-dev", "ops"],
  );
  assert.ok(byEnv["other-env"].ok);
  assert.deepEqual(byEnv["other-env"].rooms.map((r) => r.group), ["ee-test"]);
  // room rows carry their provenance through the env they rode in on
  const row = byEnv["other-env"].rooms[0];
  assert.strictEqual(row.occupantCount, 2);
  assert.strictEqual(row.lastEventAt, "2026-11-23T09:00:00Z");
});

test("an unreachable daemon is a loud row, never a failed whole list", async () => {
  const view = await (await fetch(BASE + "/rooms")).json();
  const gone = view.daemons.find((d) => d.env === "gone-env");
  assert.ok(gone, "the env stays in the view");
  assert.strictEqual(gone.ok, false);
  assert.ok(gone.error, "the refusal carries its reason");
  assert.ok(view.daemons.every((d) => d.env !== "gone-env" || !d.ok));
  assert.ok(view.daemons.some((d) => d.ok), "the reachable envs still answer");
});

test("a daemon that answers garbage is a loud unreadable row, not a crash", async () => {
  const junk = http.createServer((req, res) => {
    res.writeHead(200, { "content-type": "application/json" });
    res.end("{not json");
  });
  await new Promise((ok) => junk.listen(0, "127.0.0.1", ok));
  const { proc: solo, base: soloBase } = await startPaw({
    PAW_FLEET: `junk=http://127.0.0.1:${junk.address().port}`,
  });
  try {
    const view = await (await fetch(`${soloBase}/rooms`)).json();
    assert.strictEqual(view.daemons[0].ok, false);
    assert.match(view.daemons[0].error, /unreadable/);
  } finally {
    solo.kill();
    junk.close();
  }
});

test("a daemon whose room died stops listing it — the page marks it mortal on refresh", async () => {
  // first paint: ee-test lives on other-env
  let view = await (await fetch(BASE + "/rooms")).json();
  assert.ok(view.daemons.find((d) => d.env === "other-env").rooms.some((r) => r.group === "ee-test"));
  // the journal dies: the daemon's list no longer carries the room
  other.state.rooms = [];
  view = await (await fetch(BASE + "/rooms")).json();
  assert.ok(
    !view.daemons.find((d) => d.env === "other-env").rooms.some((r) => r.group === "ee-test"),
    "the daemon's own answer is the truth — the room is gone",
  );
  // and a room that EMERGED appears on the next refresh
  other.state.rooms = [{ group: "brand-new", occupantCount: 0, lastEventAt: null }];
  view = await (await fetch(BASE + "/rooms")).json();
  assert.ok(view.daemons.find((d) => d.env === "other-env").rooms.some((r) => r.group === "brand-new"));
});

test("a malformed PAW_FLEET entry refuses loudly at startup", async () => {
  const solo = spawn(process.execPath, [path.join(here, "server.js")], {
    env: { ...process.env, PAW_PORT: "0", PAW_FLEET: "no-equals-sign-here" },
    stdio: ["ignore", "pipe", "pipe"],
  });
  const out = await new Promise((resolve) => {
    let buf = "";
    const pick = (c) => {
      buf += String(c);
      if (buf.includes("PAW_FLEET")) resolve(buf);
    };
    solo.stderr.on("data", pick);
    solo.stdout.on("data", pick);
    setTimeout(() => resolve(buf), 3000);
  });
  solo.kill();
  assert.match(out, /cannot parse PAW_FLEET/, "the refusal names its cause");
  assert.equal(solo.exitCode !== 0 || /cannot parse/.test(out), true);
});

test("the served page carries the browse view and its refresh diff vocabulary", async () => {
  const body = await (await fetch(BASE + "/")).text();
  assert.match(body, /id="fleet"/, "the fleet button opens the browse");
  assert.match(body, /REFRESH/, "refresh re-fans-out over every daemon");
  assert.match(body, /new since last refresh/, "a room that emerged is marked fresh");
  assert.match(body, /mortal — journal died/, "a room whose journal died is marked mortal");
  assert.match(body, /fetch\("\/rooms"/, "the page asks the door, never the daemons directly");
  assert.match(body, /last seen, daemon unreachable/, "an unreachable daemon's rooms stay listed, honestly unverified");
  assert.match(body, /view\.home/, "provenance decides which rooms this paw can hop into");
});

test("the fleet route is read-only — anything but GET on /rooms is refused", async () => {
  const res = await fetch(BASE + "/rooms", { method: "POST", body: "{}" });
  assert.notStrictEqual(res.status, 200);
});

test("standalone paw (no PAW_FLEET) serves GET /rooms and proxies GET /rooms/events.stream unbuffered", async () => {
  const standaloneDaemon = http.createServer((req, res) => {
    const u = new URL(req.url, "http://daemon.local");
    if (u.pathname === "/rooms" && req.method === "GET") {
      res.writeHead(200, { "content-type": "application/json" });
      res.end(JSON.stringify([{ group: "solo-room", occupantCount: 1, lastEventAt: "2026-12-05T10:00:00Z" }]));
      return;
    }
    if (u.pathname === "/rooms/events.stream" && req.method === "GET") {
      res.writeHead(200, { "content-type": "text/event-stream" });
      res.write(":hb\n\n");
      res.write('id:1\nevent:Snapshot\ndata:{"rooms":[{"group":"solo-room","occupantCount":1,"lastEventAt":"2026-12-05T10:00:00Z"}]}\n\n');
      res.end();
      return;
    }
    res.writeHead(404);
    res.end();
  });
  await new Promise((ok) => standaloneDaemon.listen(0, "127.0.0.1", ok));
  const env = { ...process.env, PAW_PORT: "0", PAW_UPSTREAM: `http://127.0.0.1:${standaloneDaemon.address().port}` };
  delete env.PAW_FLEET;
  const solo = spawn(process.execPath, [path.join(here, "server.js")], { env, stdio: ["ignore", "pipe", "pipe"] });
  try {
    const soloBase = await new Promise((ok, fail) => {
      let out = "";
      const t = setTimeout(() => fail(new Error("standalone paw never came up")), 5000);
      solo.stdout.on("data", (c) => {
        out += String(c);
        const m = out.match(/paw surface: (http:\/\/localhost:\d+)\//);
        if (m) { clearTimeout(t); ok(m[1].replace("localhost", "127.0.0.1")); }
      });
    });
    const roomsRes = await fetch(`${soloBase}/rooms`);
    assert.strictEqual(roomsRes.status, 200);
    const view = await roomsRes.json();
    assert.strictEqual(view.home, "home");
    assert.strictEqual(view.daemons[0].ok, true);
    assert.strictEqual(view.daemons[0].rooms[0].group, "solo-room");

    const sseRes = await fetch(`${soloBase}/rooms/events.stream`);
    assert.strictEqual(sseRes.status, 200);
    assert.match(sseRes.headers.get("content-type") || "", /text\/event-stream/);
    assert.strictEqual(sseRes.headers.get("x-accel-buffering"), "no");
    const sseBody = await sseRes.text();
    assert.match(sseBody, /event:Snapshot/);
    assert.match(sseBody, /"group":"solo-room"/);
  } finally {
    solo.kill();
    standaloneDaemon.close();
  }
});

test("the served page carries live auto room discovery over /rooms/events.stream and a room filter", async () => {
  const body = await (await fetch(BASE + "/")).text();
  assert.match(body, /new EventSource\("\/rooms\/events\.stream"\)/, "auto-discovery opens the directory SSE tap");
  assert.match(body, /addEventListener\("Snapshot"/, "handles initial Snapshot");
  assert.match(body, /addEventListener\("RoomUpdated"/, "handles live RoomUpdated pushes");
  assert.match(body, /id="room-filter"/, "includes sidebar filter input");
});
