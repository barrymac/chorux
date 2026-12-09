#!/usr/bin/env node
/*
 * The woof box's own regression guard (zero deps, node:test):
 *
 *   node --test paw/paw_woof_enter.test.js
 *
 * A real browser drives the served page against a stand-in daemon, because
 * the bug lived in the browser's own default action, not in the page's
 * script: the form has more than one button, so Enter on the woof box ran
 * implicit submission, whose first submitter was the join chip (#to — a
 * type="button" chip, never WOOF). The say went nowhere. The page now asks
 * the form to submit WOOF explicitly.
 *
 *  - Enter with text posts exactly one say carrying the typed words
 *  - clicking WOOF still posts exactly one say
 *  - an empty box posts nothing, by Enter or by click
 *
 * Needs a Chromium binary (CHROME_PATH or the usual names on PATH) — it is
 * a browser-default regression, and only a browser can witness it.
 */
"use strict";

const test = require("node:test");
const assert = require("node:assert");
const http = require("node:http");
const fs = require("node:fs");
const path = require("node:path");
const { spawn, execFileSync } = require("node:child_process");

const here = __dirname;
// the page under test is ALWAYS the tracked one — a scratch copy of this
// guard (paw/.foo.test.js) must not accidentally exercise itself
const pageUnderTest = path.join(here, "paw.html");
const CHROME = process.env.CHROME_PATH || findChrome();
const GROUP = "paw-woof-test";
const PORT = 18190 + (Number(process.env.PAW_TEST_SLOT || 0) % 100);
const BASE = `http://127.0.0.1:${PORT}`;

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
        state.says.push(call.arguments || null);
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

function key(type, extra) {
  return { type, key: "Enter", code: "Enter", windowsVirtualKeyCode: 13, nativeVirtualKeyCode: 13, text: type === "keyDown" ? "\r" : undefined, unmodifiedText: type === "keyDown" ? "\r" : undefined, ...extra };
}

test("Enter in the woof box submits; WOOF click submits; an empty box never does", async (t) => {
  assert.ok(CHROME, "a Chromium binary is required (CHROME_PATH) — the bug is a browser default");
  const pageHtml = fs.readFileSync(pageUnderTest);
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
  const closeWs = () => { try { chrome.ws.close(); } catch {} };
  const closeChrome = () => {
    closeWs();
    try { chrome.proc.kill("SIGKILL"); } catch {}
    try { fs.rmSync(chrome.userDataDir, { recursive: true, force: true }); } catch {}
  };
  t.after(() => {
    closeChrome();
    try { paw.kill("SIGKILL"); } catch {}
    daemon.server.close();
    daemon.server.closeAllConnections && daemon.server.closeAllConnections();
  });

  await new Promise((ok, fail) => {
    const timer = setTimeout(() => fail(new Error("paw door never came up")), 5000);
    paw.stdout.on("data", (c) => { if (String(c).includes("paw surface")) { clearTimeout(timer); ok(); } });
  });
  // the door serves its sibling paw.html; this is the same bytes, so the
  // walking order is the real page in both the fixed and the unfixed tree
  assert.ok(pageHtml.length > 0, "the tracked paw.html must exist");

  // fresh blank tab, this tab's own CDP session
  const target = await chrome.send("Target.createTarget", { url: "about:blank" });
  const att = await chrome.send("Target.attachToTarget", { targetId: target.targetId, flatten: true });
  const sid = att.sessionId;
  const send = (m, p) => chrome.send(m, p, sid);
  await send("Page.enable");
  await send("Runtime.enable");
  await send("Emulation.setFocusEmulationEnabled", { enabled: true });
  const loaded = new Promise((ok) => {
    chrome.ws.addEventListener("message", function on(ev) {
      const msg = JSON.parse(ev.data);
      if (msg.method === "Page.loadEventFired" && msg.sessionId === sid) { ok(); }
    });
  });
  await send("Page.navigate", { url: `${BASE}/?g=${GROUP}&as=tester` });
  await loaded;

  const evaluate = async (expr) => {
    const r = await send("Runtime.evaluate", { expression: expr, awaitPromise: true, returnByValue: true });
    if (r.exceptionDetails) throw new Error(r.exceptionDetails.text + " " + JSON.stringify(r.exceptionDetails.exception || {}));
    return r.result.value;
  };

  // the page must be seated before its woof box takes anything
  await waitFor(() => evaluate("(() => { const s = document.getElementById('say'); return !!s && !s.disabled; })()"), 10000);
  const says = () => daemon.state.says.filter((a) => a && a.text !== undefined);

  // 1. Enter with text — exactly one say carrying the typed words. The key
  // goes through CDP's own focus (Page.bringToFront), never a script focus:
  // a headless tab reports no document focus, and a scripted focus there
  // lands nowhere — the Enter would be swallowed by the browser, not the page.
  await send("Page.bringToFront");
  const typedIn = async (text) => {
    const box = JSON.parse(await evaluate("JSON.stringify(document.getElementById('say').getBoundingClientRect())"));
    for (const type of ["mousePressed", "mouseReleased"]) {
      await send("Input.dispatchMouseEvent", { type, x: box.x + box.width / 2, y: box.y + box.height / 2, button: "left", clickCount: 1 });
    }
    if (text) await evaluate(`(() => { const s = document.getElementById('say'); s.value = ${JSON.stringify(text)}; return true; })()`);
    assert.strictEqual(await evaluate("document.activeElement.id"), "say", "the woof box must hold the keyboard");
  };
  const pressEnter = async () => {
    await send("Input.dispatchKeyEvent", key("keyDown"));
    await send("Input.dispatchKeyEvent", key("keyUp"));
  };

  // 1. Enter with text — exactly one say carrying the typed words
  await typedIn("Enter carries the woof");
  await pressEnter();
  await waitFor(() => says().length >= 1, 5000);
  console.log("DEBUG says:", JSON.stringify(daemon.state.says), "whichPage:", await evaluate("document.documentElement.outerHTML.length"), "reqSubmit:", await evaluate("(() => { const e = document.createElement(\"form\"); return typeof e.requestSubmit; })()"));
  await new Promise((r) => setTimeout(r, 150));
  assert.deepStrictEqual(says().map((s) => s.text), ["Enter carries the woof"], "Enter must post exactly one say");
  assert.strictEqual(says()[0].group, GROUP);
  assert.strictEqual(says()[0].handle, "tester");
  assert.strictEqual(await evaluate("document.getElementById('say').value"), "", "a posted woof clears the box");

  // 2. WOOF click with text — still exactly one more say
  await evaluate(`(() => { const s = document.getElementById('say'); s.value = 'click carries the woof'; return true; })()`);
  await evaluate("document.getElementById('b').click()");
  await waitFor(() => says().length >= 2, 5000);
  await new Promise((r) => setTimeout(r, 150));
  assert.deepStrictEqual(says().map((s) => s.text), ["Enter carries the woof", "click carries the woof"], "the WOOF button must keep submitting");

  // 3. empty box — Enter and click post nothing
  await typedIn("   ");
  await pressEnter();
  await evaluate("document.getElementById('b').click()");
  // give a stray post time to land before asserting silence
  await new Promise((r) => setTimeout(r, 400));
  assert.strictEqual(says().length, 2, "an empty box submits nothing, either way");
});

async function waitFor(fn, ms) {
  const deadline = Date.now() + ms;
  for (;;) {
    if (await fn()) return;
    if (Date.now() > deadline) throw new Error("condition never held within " + ms + "ms");
    await new Promise((r) => setTimeout(r, 25));
  }
}
