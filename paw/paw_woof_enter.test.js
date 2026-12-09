/*
 * The woof box's own regression guard (zero deps, node:test):
 *
 *   node --test paw/paw_woof_enter.test.js
 *
 * A real browser keeps this door honest — the woof box is only as good as
 * the gesture a paw actually makes, and no DOM stub can witness a browser's
 * own default action. The guard drives BOTH halves:
 *
 *  1. the browser's own choice — a bare form shaped like the paw's (two
 *     type="button" chips in front of WOOF, no page script): Enter must
 *     submit WOOF, never a chip. This is the half the page's script cannot
 *     demonstrate about itself, and the half that broke: a chip as the
 *     browser's first submitter means the say goes nowhere;
 *  2. the served paw — Enter with text posts exactly one say carrying the
 *     typed words, clicking WOOF still posts exactly one, and an empty box
 *     posts nothing either way.
 *
 * Needs a Chromium binary (CHROME_PATH or the usual names on PATH).
 */
"use strict";

const test = require("node:test");
const assert = require("node:assert");
const http = require("node:http");
const fs = require("node:fs");
const path = require("node:path");
const { spawn, execFileSync } = require("node:child_process");

const here = __dirname;
const pageUnderTest = path.join(here, "paw.html");
const GROUP = "paw-woof-test";
const PORT = 18190 + (Number(process.env.PAW_TEST_SLOT || 0) % 100);
const BASE = `http://127.0.0.1:${PORT}`;

const CHROME = process.env.CHROME_PATH || findChrome();

/* The paw's own keydown gesture, lifted verbatim from paw.html into a page
   with ONE submitter — the minimal pair. Two copies of this page differ only
   in the argument to requestSubmit(), so the page script, the input events
   and the browser are all held constant and the submitter choice is the only
   variable. `chips` puts the paw's type="button" chips in front of WOOF the
   way the paw renders them while howling at someone (?to=) or grouped by a
   marker (?m=). */
const GESTURE_PAGE = ({ afterEnter, chips }) => `<!doctype html><meta charset="utf-8"><body><div id="out">none</div>
<form id="f">
<input id="who">
${chips ? `<button id="to" class="tochip" type="button" title="howling at one">to</button>
<button id="thr" class="thrchip" type="button" title="grouped by a marker">thr</button>` : `<button id="to" type="button" hidden>to</button>
<button id="thr" type="button" hidden>thr</button>`}
<input id="say">
<button id="b" class="act" type="submit">WOOF</button>
</form>
<script>
const $ = (id) => document.getElementById(id);
$("say").addEventListener("keydown", (e) => {
  if (e.key === "Enter" && !e.isComposing) {
    e.preventDefault();
    ${afterEnter}
    return;
  }
});
$("f").addEventListener("submit", (e) => {
  e.preventDefault();
  const out = $("out");
  out.textContent = (out.textContent === "none" ? "" : out.textContent + " ") +
    "submit:" + (e.submitter ? e.submitter.id : "none") + ":" + ($("say").value || "");
});
</script>`;
const BARE_FORM = GESTURE_PAGE({ afterEnter: '$("f").requestSubmit();', chips: false });

function findChrome() {
  for (const name of ["chromium", "chromium-browser", "google-chrome", "google-chrome-stable", "chrome"]) {
    try { return execFileSync("sh", ["-c", `command -v ${name}`], { encoding: "utf8" }).trim(); } catch {}
  }
  return "";
}

/* a stand-in daemon: just enough MCP for the page's handshake, and a journal
   of every say the page posts. */
function fakeDaemon() {
  const state = { says: [], posts: 0 };
  const answer = (id, result) => ({ jsonrpc: "2.0", id, result });
  const server = http.createServer((req, res) => {
    let raw = "";
    req.on("data", (c) => { raw += c; });
    req.on("end", () => {
      if (req.method === "DELETE") { res.writeHead(200); res.end(); return; }
      res.writeHead(200, { "content-type": "application/json", "mcp-session-id": "stand-in" });
      let msg = {};
      try { msg = JSON.parse(raw); } catch {}
      const id = msg.id || 0;
      if (msg.method === "notifications/initialized") { res.end(); return; }
      if (msg.method === "initialize") {
        res.end(JSON.stringify(answer(id, {
          protocolVersion: "2025-03-26",
          capabilities: { tools: {} },
          serverInfo: { name: "stand-in", version: "0" },
        })));
        return;
      }
      if (msg.method === "tools/call") {
        state.posts++;
        const call = msg.params || {};
        state.says.push({ name: call.name, ...(call.arguments || {}) });
        const result = call.name === "join"
          ? { handle: "tester", occupants: [{ handle: "tester" }] }
          : call.name === "pulse"
          ? { occupants: [{ handle: "tester" }], recent: [], recentLinks: [], recentThoughts: [], directReplies: [], ledgerHead: "h" }
          : call.name === "say"
          ? { said: true }
          : {};
        res.end(JSON.stringify(answer(id, { content: [{ type: "text", text: JSON.stringify(result) }] })));
        return;
      }
      res.end(JSON.stringify(answer(id, {})));
    });
  });
  return new Promise((ok) => server.listen(0, "127.0.0.1", () => ok({ server, state, port: server.address().port })));
}

/* --- Chrome over the DevTools wire: no deps, no puppeteer --- */
function launchChrome() {
  const userDataDir = fs.mkdtempSync(path.join(process.env.TMPDIR || "/tmp", "paw-woof-chrome-"));
  const proc = spawn(CHROME, [
    "--headless=new", "--no-sandbox", "--disable-gpu", "--no-first-run",
    "--remote-debugging-port=0", "--user-data-dir=" + userDataDir,
    "--window-size=1280,900", "about:blank",
  ], { stdio: ["ignore", "ignore", "pipe"] });
  const wsUrl = new Promise((ok, fail) => {
    let buf = "";
    const t = setTimeout(() => fail(new Error("chrome never printed a DevTools endpoint")), 15000);
    proc.stderr.on("data", (c) => {
      buf += c;
      const m = buf.match(/DevTools listening on (ws:\/\/\S+)/);
      if (m) { clearTimeout(t); ok(m[1]); }
    });
  });
  return { proc, wsUrl, userDataDir };
}

let seq = 0;
function cdp(ws) {
  const waiting = new Map();
  ws.addEventListener("message", (ev) => {
    const msg = JSON.parse(ev.data);
    if (msg.id && waiting.has(msg.id)) {
      const { ok, fail } = waiting.get(msg.id);
      waiting.delete(msg.id);
      if (msg.error) fail(new Error(msg.error.message)); else ok(msg.result);
    }
  });
  return (method, params = {}, sessionId) => new Promise((ok, fail) => {
    const id = ++seq;
    waiting.set(id, { ok, fail });
    ws.send(JSON.stringify({ id, method, params, ...(sessionId ? { sessionId } : {}) }));
  });
}

function connect(url) {
  return new Promise((ok, fail) => {
    const ws = new WebSocket(url);
    ws.addEventListener("open", () => ok(ws));
    ws.addEventListener("error", () => fail(new Error("DevTools socket refused: " + url)));
  });
}

function chromeOn() {
  if (!CHROME) return Promise.resolve(null);
  const c = launchChrome();
  return c.wsUrl.then(async (url) => {
    const ws = await connect(url);
    return { ...c, ws, send: cdp(ws) };
  }).catch((e) => {
    try { c.proc.kill("SIGKILL"); } catch {}
    return null;
  });
}

function enterKey(type) {
  const text = type === "keyDown" ? "\r" : undefined;
  return { type, key: "Enter", code: "Enter", windowsVirtualKeyCode: 13, nativeVirtualKeyCode: 13, text, unmodifiedText: text };
}

async function waitFor(fn, ms, what) {
  const deadline = Date.now() + ms;
  for (;;) {
    if (await fn()) return;
    if (Date.now() > deadline) throw new Error("condition never held within " + ms + "ms: " + what);
    await new Promise((r) => setTimeout(r, 25));
  }
}

/* one CDP tab, its own session, driven with real input events */
async function openTab(chrome, url) {
  const target = await chrome.send("Target.createTarget", { url: "about:blank" });
  const att = await chrome.send("Target.attachToTarget", { targetId: target.targetId, flatten: true });
  const sid = att.sessionId;
  const send = (m, p) => chrome.send(m, p, sid);
  await send("Page.enable");
  await send("Runtime.enable");
  // headless tabs report no document focus unless emulation says otherwise
  await send("Emulation.setFocusEmulationEnabled", { enabled: true });
  const loaded = new Promise((ok) => {
    const on = (ev) => {
      const msg = JSON.parse(ev.data);
      if (msg.method === "Page.loadEventFired" && msg.sessionId === sid) { chrome.ws.removeEventListener("message", on); ok(); }
    };
    chrome.ws.addEventListener("message", on);
  });
  await send("Page.navigate", { url });
  await loaded;
  await send("Page.bringToFront");
  const evaluate = async (expr) => {
    const r = await send("Runtime.evaluate", { expression: expr, awaitPromise: true, returnByValue: true });
    if (r.exceptionDetails) throw new Error(r.exceptionDetails.text + " " + JSON.stringify(r.exceptionDetails.exception || {}));
    return r.result.value;
  };
  const pressEnter = async () => {
    await send("Input.dispatchKeyEvent", enterKey("keyDown"));
    await send("Input.dispatchKeyEvent", enterKey("keyUp"));
  };
  return { sid, send, evaluate, pressEnter };
}

test("the paw's Enter gesture hands the form to WOOF, never to a chip", async (t) => {
  assert.ok(CHROME, "a Chromium binary is required (CHROME_PATH) — the submitter is the browser's");
  const chrome = await chromeOn();
  assert.ok(chrome, "chrome did not come up");
  t.after(() => {
    try { chrome.ws.close(); } catch {}
    try { chrome.proc.kill("SIGKILL"); } catch {}
    try { fs.rmSync(chrome.userDataDir, { recursive: true, force: true }); } catch {}
  });

  /* one door, two pages chosen by path: /fixed (the paw's own gesture, WOOF
     named explicitly) and /unfixed (the same page without the name) */
  const pages = {
    "/fixed": GESTURE_PAGE({ afterEnter: '$("f").requestSubmit($("b"));', chips: true }),
    "/unfixed": GESTURE_PAGE({ afterEnter: '$("f").requestSubmit();', chips: true }),
  };
  const door = http.createServer((req, res) => {
    const html = pages[new URL(req.url, "http://x").pathname];
    if (!html) { res.writeHead(404); res.end(); return; }
    res.writeHead(200, { "content-type": "text/html; charset=utf-8", "cache-control": "no-store" });
    res.end(html);
  });
  await new Promise((ok) => door.listen(0, "127.0.0.1", ok));
  t.after(() => { door.close(); door.closeAllConnections && door.closeAllConnections(); });
  const origin = `http://127.0.0.1:${door.address().port}`;

  const enterIn = async (pathname) => {
    const { evaluate, pressEnter } = await openTab(chrome, origin + pathname);
    await evaluate("(() => { document.getElementById('say').focus(); document.getElementById('say').value = 'hi'; return true; })()");
    assert.strictEqual(await evaluate("document.activeElement.id"), "say", "the woof box must hold the keyboard");
    await pressEnter();
    await waitFor(() => evaluate("document.getElementById('out').textContent !== 'none'"), 3000, "Enter must submit the form");
    return evaluate("document.getElementById('out').textContent");
  };

  // the discriminating half: without the name the browser's first submit
  // button in tree order is a chip, and the room never sees the woof
  assert.strictEqual(await enterIn("/unfixed"), "submit:to:hi",
    "the unfixed gesture must hand the form to the whisper chip — this is the bug");
  assert.strictEqual(await enterIn("/fixed"), "submit:b:hi",
    "the paw's gesture must hand the form to WOOF, not a type=\"button\" chip");
});

test("Enter in the woof box submits; WOOF click submits; an empty box never does", async (t) => {
  assert.ok(CHROME, "a Chromium binary is required (CHROME_PATH) — the bug is a browser default");
  const daemon = await fakeDaemon();
  const paw = spawn(process.execPath, [path.join(here, "server.js")], {
    env: {
      ...process.env,
      PAW_PORT: String(PORT),
      PAW_UPSTREAM: `http://127.0.0.1:${daemon.port}`,
      PAW_HANDLE: "tester",
      PAW_VOCAB_GROUP: "",
    },
    stdio: ["ignore", "pipe", "pipe"],
  });
  const chrome = await chromeOn();
  assert.ok(chrome, "chrome did not come up");
  t.after(() => {
    try { chrome.ws.close(); } catch {}
    try { chrome.proc.kill("SIGKILL"); } catch {}
    try { fs.rmSync(chrome.userDataDir, { recursive: true, force: true }); } catch {}
    try { paw.kill("SIGKILL"); } catch {}
    daemon.server.close();
    daemon.server.closeAllConnections && daemon.server.closeAllConnections();
  });

  await new Promise((ok, fail) => {
    const timer = setTimeout(() => fail(new Error("paw door never came up")), 8000);
    paw.stdout.on("data", (c) => { if (String(c).includes("paw surface")) { clearTimeout(timer); ok(); } });
    paw.stderr.on("data", (c) => process.stderr.write("[paw door] " + c));
  });

  const tab = await openTab(chrome, `${BASE}/?g=${GROUP}&as=tester`);
  const { evaluate, pressEnter } = tab;

  // the page must be seated before its woof box takes anything
  await waitFor(() => evaluate("(() => { const s = document.getElementById('say'); return !!s && !s.disabled; })()"), 15000, "the paw must seat");
  const says = () => daemon.state.says.filter((a) => a.name === "say");

  // a real click on the box, then the text: the key must reach the page, not
  // a script — CDP focus is the browser's own, same road a paw walks
  const typedIn = async (text) => {
    const box = JSON.parse(await evaluate("JSON.stringify(document.getElementById('say').getBoundingClientRect())"));
    for (const type of ["mousePressed", "mouseReleased"]) {
      await tab.send("Input.dispatchMouseEvent", { type, x: box.x + box.width / 2, y: box.y + box.height / 2, button: "left", clickCount: 1 });
    }
    await evaluate(`(() => { const s = document.getElementById('say'); s.value = ${JSON.stringify(text)}; return true; })()`);
    assert.strictEqual(await evaluate("document.activeElement.id"), "say", "the woof box must hold the keyboard");
  };

  // 1. Enter with text — exactly one say carrying the typed words
  await typedIn("Enter carries the woof");
  await pressEnter();
  await waitFor(() => says().length >= 1, 5000, "Enter must post a say");
  assert.deepStrictEqual(says().map((s) => s.text), ["Enter carries the woof"], "Enter must post exactly one say");
  assert.strictEqual(says()[0].group, GROUP);
  assert.strictEqual(says()[0].handle, "tester");
  assert.strictEqual(await evaluate("document.getElementById('say').value"), "", "a posted woof clears the box");

  // 2. WOOF click with text — still exactly one more say
  await evaluate("(() => { document.getElementById('say').value = 'click carries the woof'; return true; })()");
  await evaluate("document.getElementById('b').click()");
  await waitFor(() => says().length >= 2, 5000, "the WOOF button must still submit");
  assert.deepStrictEqual(says().map((s) => s.text), ["Enter carries the woof", "click carries the woof"],
    "the WOOF button must keep submitting");

  // 3. an empty box — Enter and click post nothing. Nothing to wait for, so
  // poll for a stray post while the page drains: the counters must stay put.
  await typedIn("   ");
  await pressEnter();
  await evaluate("document.getElementById('b').click()");
  const held = await evaluate("(() => true)()");
  assert.ok(held);
  await waitFor(() => false, 400, "drain window").catch(() => {});
  assert.strictEqual(says().length, 2, "an empty box submits nothing, either way");
});
