#!/usr/bin/env node
/* Post-deploy Paw system test: real Chrome, real Paw DOM, zero dependencies. */
import { spawn } from "node:child_process";
import { randomBytes } from "node:crypto";
import { accessSync, constants, mkdirSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { delimiter, isAbsolute, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";

const DEFAULT_TIMEOUT = 20_000;

export function parseEnvironments(raw) {
  let value;
  try { value = JSON.parse(raw || ""); } catch { throw new Error("POST_DEPLOY_PAW_ENVIRONMENTS must be valid JSON"); }
  if (!Array.isArray(value) || value.length === 0) throw new Error("POST_DEPLOY_PAW_ENVIRONMENTS must be a non-empty array");
  const names = new Set();
  return value.map((entry, index) => {
    if (!entry || typeof entry !== "object" || Array.isArray(entry)) throw new Error(`environment ${index} must be an object`);
    const { name, url } = entry;
    if (typeof name !== "string" || !/^[A-Za-z0-9][A-Za-z0-9_-]{0,31}$/.test(name)) throw new Error(`environment ${index} has an invalid name`);
    if (names.has(name)) throw new Error(`duplicate environment name: ${name}`);
    names.add(name);
    let parsed;
    try { parsed = new URL(url); } catch { throw new Error(`environment ${name} has an invalid URL`); }
    if (!["http:", "https:"].includes(parsed.protocol) || parsed.username || parsed.password || parsed.hash) {
      throw new Error(`environment ${name} URL must be HTTP(S), without credentials or a fragment`);
    }
    return { name, url: parsed.href };
  });
}

export function parseMcpMessages(raw, id = null) {
  if (typeof raw !== "string") return [];
  const messages = [];
  const candidates = [];
  for (const block of raw.split(/\r?\n\r?\n/)) {
    const data = block.split(/\r?\n/).filter((line) => line.startsWith("data:")).map((line) => line.slice(5).trim()).join("");
    if (data) candidates.push(data);
  }
  if (candidates.length === 0) candidates.push(raw);
  for (const candidate of candidates) {
    try {
      const message = JSON.parse(candidate);
      if (id === null || message.id === id) messages.push(message);
    } catch { /* an incomplete or non-JSON SSE block is not a response */ }
  }
  return messages;
}

export function endpointFor(environmentUrl, path) {
  return new URL(path, environmentUrl).href;
}

export function overallStatus(reports) {
  return reports.some((report) => report.status === "failed" || report.checks?.some((check) => check.status === "failed")) ? "failed" : "passed";
}

class LimitedCapability extends Error {
  constructor(message, details) { super(message); this.details = details; }
}

function errorDetails(error) {
  return { name: error?.name || "Error", message: String(error?.message || error), stack: error?.stack || "" };
}

function findExecutable(configured) {
  const names = configured ? [configured] : ["chromium", "chromium-browser", "google-chrome"];
  for (const name of names) {
    const candidates = name.includes("/") || isAbsolute(name) ? [name] : (process.env.PATH || "").split(delimiter).map((dir) => join(dir, name));
    for (const candidate of candidates) {
      try { accessSync(candidate, constants.X_OK); return resolve(candidate); } catch { /* try the next candidate */ }
    }
  }
  throw new Error(`Chrome/Chromium not found (CHROME_BIN=${configured || "unset"})`);
}

async function launchChrome(headless) {
  const executable = findExecutable(process.env.CHROME_BIN);
  const profile = mkdtempSync(join(tmpdir(), "paw-post-deploy-chrome-"));
  const args = [
    `--user-data-dir=${profile}`, "--remote-debugging-port=0", "--remote-allow-origins=*",
    "--no-first-run", "--no-default-browser-check", "--disable-dev-shm-usage", "--window-size=1280,900",
  ];
  if (headless) args.push("--headless=new");
  if (typeof process.getuid === "function" && process.getuid() === 0) args.push("--no-sandbox");
  args.push("about:blank");
  const child = spawn(executable, args, { stdio: ["ignore", "ignore", "pipe"], detached: true });
  let stderr = "";
  let wsUrl;
  const ready = new Promise((resolveReady, rejectReady) => {
    const timer = setTimeout(() => rejectReady(new Error(`Chrome did not expose CDP within 20s: ${stderr}`)), 20_000);
    child.stderr.on("data", (chunk) => {
      stderr += chunk.toString();
      const match = stderr.match(/DevTools listening on (ws:\/\/\S+)/);
      if (match && !wsUrl) {
        wsUrl = match[1];
        clearTimeout(timer);
        resolveReady(wsUrl);
      }
    });
    child.once("error", (error) => { clearTimeout(timer); rejectReady(error); });
    child.once("exit", (code) => { if (!wsUrl) { clearTimeout(timer); rejectReady(new Error(`Chrome exited (${code}): ${stderr}`)); } });
  });
  try {
    const browserWs = await ready;
    return {
      browserWs,
      async close() {
        const exited = child.exitCode === null && child.signalCode === null
          ? new Promise((resolveExit) => child.once("exit", resolveExit))
          : Promise.resolve();
        try { process.kill(-child.pid, "SIGKILL"); } catch {
          if (child.exitCode === null && child.signalCode === null) child.kill("SIGKILL");
        }
        await exited;
        rmSync(profile, { recursive: true, force: true, maxRetries: 20, retryDelay: 100 });
      },
    };
  } catch (error) {
    try { process.kill(-child.pid, "SIGKILL"); } catch { child.kill("SIGKILL"); }
    rmSync(profile, { recursive: true, force: true, maxRetries: 20, retryDelay: 100 });
    throw error;
  }
}

class Cdp {
  static async connect(url) {
    const ws = new WebSocket(url);
    await new Promise((resolveOpen, rejectOpen) => {
      const timer = setTimeout(() => rejectOpen(new Error("CDP WebSocket open timed out")), 10_000);
      ws.addEventListener("open", () => { clearTimeout(timer); resolveOpen(); }, { once: true });
      ws.addEventListener("error", () => { clearTimeout(timer); rejectOpen(new Error("CDP WebSocket failed")); }, { once: true });
    });
    return new Cdp(ws);
  }

  constructor(ws) {
    this.ws = ws;
    this.nextId = 0;
    this.pending = new Map();
    this.listeners = new Set();
    ws.addEventListener("message", (event) => {
      const message = JSON.parse(event.data);
      if (message.id) {
        const pending = this.pending.get(message.id);
        if (!pending) return;
        this.pending.delete(message.id);
        clearTimeout(pending.timer);
        if (message.error) pending.reject(new Error(`${pending.method}: ${message.error.message} ${message.error.data || ""}`));
        else pending.resolve(message.result || {});
      } else if (message.method) {
        for (const listener of [...this.listeners]) listener(message);
      }
    });
    ws.addEventListener("close", () => {
      for (const pending of this.pending.values()) { clearTimeout(pending.timer); pending.reject(new Error("CDP connection closed")); }
      this.pending.clear();
    });
  }

  call(method, params = {}, sessionId = undefined, timeout = 30_000) {
    const id = ++this.nextId;
    return new Promise((resolveCall, rejectCall) => {
      const timer = setTimeout(() => { this.pending.delete(id); rejectCall(new Error(`${method} timed out`)); }, timeout);
      this.pending.set(id, { resolve: resolveCall, reject: rejectCall, timer, method });
      this.ws.send(JSON.stringify({ id, method, params, ...(sessionId ? { sessionId } : {}) }));
    });
  }

  waitEvent(method, predicate = () => true, sessionId = undefined, timeout = DEFAULT_TIMEOUT) {
    return new Promise((resolveEvent, rejectEvent) => {
      const listener = (message) => {
        if (message.method !== method || (sessionId && message.sessionId !== sessionId)) return;
        let matched = false;
        try { matched = predicate(message.params); } catch { return; }
        if (!matched) return;
        clearTimeout(timer);
        this.listeners.delete(listener);
        resolveEvent(message.params);
      };
      const timer = setTimeout(() => { this.listeners.delete(listener); rejectEvent(new Error(`timed out waiting for CDP ${method}`)); }, timeout);
      this.listeners.add(listener);
    });
  }

  close() { this.ws.close(); }
}

class PawPage {
  constructor(cdp, targetId, sessionId, name) {
    this.cdp = cdp;
    this.targetId = targetId;
    this.sessionId = sessionId;
    this.name = name;
    this.console = [];
    this.network = [];
    this.listener = (message) => {
      if (message.sessionId !== sessionId) return;
      if (message.method === "Runtime.consoleAPICalled" && ["error", "warning"].includes(message.params.type)) {
        this.console.push({ type: message.params.type, text: message.params.args.map((arg) => arg.value ?? arg.description ?? "").join(" ") });
      }
      if (message.method === "Runtime.exceptionThrown") this.console.push({ type: "exception", text: message.params.exceptionDetails?.exception?.description || message.params.exceptionDetails?.text || "exception" });
      if (message.method === "Network.responseReceived" && message.params.response.status >= 400 && !message.params.response.url.endsWith("/favicon.ico")) {
        this.network.push({ status: message.params.response.status, url: message.params.response.url, type: message.params.type });
      }
    };
    cdp.listeners.add(this.listener);
  }

  static async create(cdp, name) {
    const { targetId } = await cdp.call("Target.createTarget", { url: "about:blank" });
    const { sessionId } = await cdp.call("Target.attachToTarget", { targetId, flatten: true });
    const page = new PawPage(cdp, targetId, sessionId, name);
    await page.call("Page.enable");
    await page.call("Runtime.enable");
    await page.call("Network.enable");
    return page;
  }

  call(method, params = {}, timeout) { return this.cdp.call(method, params, this.sessionId, timeout); }

  async evaluate(expression, timeout = 30_000) {
    const result = await this.call("Runtime.evaluate", { expression, awaitPromise: true, returnByValue: true, userGesture: true }, timeout);
    if (result.exceptionDetails) throw new Error(result.exceptionDetails.exception?.description || result.exceptionDetails.text || "page evaluation failed");
    return result.result?.value;
  }

  async navigate(url) {
    await this.cdp.call("Target.activateTarget", { targetId: this.targetId });
    const origin = new URL(url).origin;
    const contextReady = this.cdp.waitEvent("Runtime.executionContextCreated", (params) => params.context?.auxData?.isDefault && params.context.origin === origin, this.sessionId);
    await Promise.all([this.call("Page.navigate", { url }), contextReady]);
  }

  async wait(expression, timeout = DEFAULT_TIMEOUT) {
    await this.cdp.call("Target.activateTarget", { targetId: this.targetId });
    await this.evaluate(`(async () => {
      if (typeof refreshPulse === "function" && typeof joined !== "undefined" && joined) await refreshPulse();
      else if (typeof poll === "function" && typeof joined !== "undefined" && joined && (typeof recovering === "undefined" || !recovering)) await poll();
      return true;
    })()`);
    const source = `(async () => {
      const test = () => { try { return Boolean(${expression}); } catch { return false; } };
      if (test()) return true;
      return await new Promise((resolveWait, rejectWait) => {
        const timer = setTimeout(() => { observer.disconnect(); rejectWait(new Error("DOM wait timed out: " + ${JSON.stringify(expression)})); }, ${timeout});
        const observer = new MutationObserver(() => {
          if (!test()) return;
          clearTimeout(timer); observer.disconnect(); resolveWait(true);
        });
        observer.observe(document.documentElement, { subtree: true, childList: true, attributes: true, characterData: true });
      });
    })()`;
    return this.evaluate(source, timeout + 5_000);
  }

  async waitJoined() {
    await this.wait(`typeof joined !== "undefined" && joined && !$("say").disabled`, DEFAULT_TIMEOUT);
    await this.wait(`$("head").textContent !== "…"`, DEFAULT_TIMEOUT);
  }

  async submit(text) {
    await this.evaluate(`(() => { $("say").value = ${JSON.stringify(text)}; $("f").requestSubmit(); return true; })()`);
  }

  async release() {
    return this.evaluate(`(async () => {
      joined = false;
      if (!session) return 0;
      const old = session; session = null;
      const response = await fetch("/mcp", { method: "DELETE", headers: { "mcp-session-id": old } });
      return response.status;
    })()`);
  }

  async viewport(width, height, mobile = false) {
    await this.call("Emulation.setDeviceMetricsOverride", { width, height, deviceScaleFactor: 1, mobile });
    await this.evaluate(`new Promise((resolveFrame) => requestAnimationFrame(() => requestAnimationFrame(resolveFrame)))`);
  }

  async screenshot(path) {
    const { data } = await this.call("Page.captureScreenshot", { format: "png", captureBeyondViewport: false });
    writeFileSync(path, Buffer.from(data, "base64"));
  }

  async close() {
    this.cdp.listeners.delete(this.listener);
    await this.cdp.call("Target.closeTarget", { targetId: this.targetId }).catch(() => {});
  }
}

function roomUrl(environment, room, handle, marker = "") {
  const url = new URL(environment.url);
  url.search = `?g=${encodeURIComponent(room)}&as=${encodeURIComponent(handle)}${marker ? `&m=${encodeURIComponent(marker)}` : ""}`;
  return url.href;
}

async function directHttp(url, options = {}) {
  return fetch(url, { redirect: "manual", signal: AbortSignal.timeout(15_000), ...options });
}

async function runEnvironment(environment, artifactRoot, headless, runId) {
  const started = Date.now();
  const directory = join(artifactRoot, environment.name);
  mkdirSync(directory, { recursive: true });
  const room = `paw-post-deploy-${runId}-${environment.name}`;
  const handle1 = `qaone${runId}`.slice(0, 24);
  const handle2 = `qatwo${runId}`.slice(0, 24);
  const absent = `qaabsent${runId}`.slice(0, 24);
  const marker = `qa:${runId}`;
  const token = (label) => `${label}-${runId}`;
  const report = { name: environment.name, url: environment.url, room, handles: [handle1, handle2], status: "running", checks: [], console: [], network: [], artifacts: {} };
  const pages = [];
  let chrome;
  let cdp;
  const check = async (name, fn) => {
    const checkStarted = Date.now();
    try {
      const details = await fn();
      report.checks.push({ name, status: "passed", durationMs: Date.now() - checkStarted, ...(details === undefined ? {} : { details }) });
      writeFileSync(join(directory, "report.json"), `${JSON.stringify(report, null, 2)}\n`);
    } catch (error) {
      const isLimited = error instanceof LimitedCapability;
      report.checks.push({ name, status: isLimited ? "limited" : "failed", durationMs: Date.now() - checkStarted, error: errorDetails(error), ...(error.details ? { details: error.details } : {}) });
      writeFileSync(join(directory, "report.json"), `${JSON.stringify(report, null, 2)}\n`);
      if (!isLimited) throw error;
    }
  };

  try {
    await check("config and bounded HTTP error handling", async () => {
      const config = await directHttp(endpointFor(environment.url, "/config"));
      if (config.status !== 200) throw new Error(`/config returned ${config.status}`);
      if (!(config.headers.get("cache-control") || "").toLowerCase().includes("no-store")) throw new Error("/config is not no-store");
      await config.arrayBuffer();
      const missing = await directHttp(endpointFor(environment.url, "/paw-post-deploy-definitely-missing"));
      await missing.arrayBuffer();
      if (missing.status !== 404) throw new Error(`wrong path returned ${missing.status}, expected 404`);
      const oversized = await directHttp(endpointFor(environment.url, "/mcp"), {
        method: "POST", headers: { "content-type": "application/json", accept: "application/json, text/event-stream" }, body: "x".repeat(70 * 1024),
      });
      await oversized.arrayBuffer();
      if (oversized.status !== 413) throw new Error(`oversized MCP request returned ${oversized.status}, expected 413`);
      return { config: 200, wrongPath: 404, oversized: 413 };
    });

    chrome = await launchChrome(headless);
    cdp = await Cdp.connect(chrome.browserWs);
    const page1 = await PawPage.create(cdp, "seat-one");
    pages.push(page1);
    await check("first seat joins and renders the quiet room", async () => {
      await page1.navigate(roomUrl(environment, room, handle1));
      await page1.waitJoined();
      await page1.wait(`document.getElementById("empty") !== null`);
    });

    const quietLines = await page1.evaluate(`document.querySelectorAll("#log .line").length`);
    const page2 = await PawPage.create(cdp, "seat-two");
    pages.push(page2);
    await check("second seat joins and presence churn adds no wall lines", async () => {
      await page2.navigate(roomUrl(environment, room, handle2));
      await page2.waitJoined();
      await page1.wait(`[...document.querySelectorAll("#occ .occ")].some((b) => b.textContent === "@" + ${JSON.stringify(handle2)})`);
      const after = await page1.evaluate(`document.querySelectorAll("#log .line").length`);
      if (after !== quietLines) throw new Error(`presence changed wall line count ${quietLines} -> ${after}`);
    });

    await check("occupant mention, own mention, broadcast, and negative near-matches", async () => {
      const exact = token("exact");
      await page1.evaluate(`(() => { [...document.querySelectorAll("#occ .occ")].find((b) => b.textContent === "@" + ${JSON.stringify(handle2)}).click(); return true; })()`);
      await page1.submit(exact);
      await page2.wait(`[...document.querySelectorAll("#log .line")].some((line) => line.textContent.includes(${JSON.stringify(exact)}))`);
      const exactStyle = await page2.evaluate(`(() => { const line = [...document.querySelectorAll("#log .line")].find((l) => l.textContent.includes(${JSON.stringify(exact)})); return [...line.querySelectorAll(".ment.you")].map((m) => m.textContent); })()`);
      if (!exactStyle.includes(`@${handle2}`)) throw new Error("addressee mention is not styled as you");

      const own = token("own");
      await page1.evaluate(`(() => { clearTo(); return true; })()`);
      await page1.submit(`@${handle1} ${own}`);
      await page1.wait(`[...document.querySelectorAll("#log .line")].some((line) => line.textContent.includes(${JSON.stringify(own)}))`);
      const ownStyle = await page1.evaluate(`(() => { const line = [...document.querySelectorAll("#log .line")].find((l) => l.textContent.includes(${JSON.stringify(own)})); return [...line.querySelectorAll(".ment.you")].map((m) => m.textContent); })()`);
      if (!ownStyle.includes(`@${handle1}`)) throw new Error("own mention is not styled as you");

      const broadcast = token("broadcast");
      await page1.submit(`@all ${broadcast}`);
      await page2.wait(`[...document.querySelectorAll("#log .line")].some((line) => line.textContent.includes(${JSON.stringify(broadcast)}))`);
      const broadcastStyle = await page2.evaluate(`(() => { const line = [...document.querySelectorAll("#log .line")].find((l) => l.textContent.includes(${JSON.stringify(broadcast)})); return { broadcast: line.querySelectorAll(".ment.bcast").length, you: line.querySelectorAll(".ment.you").length }; })()`);
      if (broadcastStyle.broadcast !== 1 || broadcastStyle.you !== 0) throw new Error("broadcast mention styling is wrong");

      const negative = token("negative");
      await page1.submit(`@All ${negative} ann@all @allx`);
      await page2.wait(`[...document.querySelectorAll("#log .line")].some((line) => line.textContent.includes(${JSON.stringify(negative)}))`);
      const negativeStyle = await page2.evaluate(`(() => { const line = [...document.querySelectorAll("#log .line")].find((l) => l.textContent.includes(${JSON.stringify(negative)})); return { mentions: [...line.querySelectorAll(".ment")].map((m) => m.textContent), broadcast: line.querySelectorAll(".ment.bcast").length, you: line.querySelectorAll(".ment.you").length }; })()`);
      if (negativeStyle.mentions.join(",") !== "@All,@allx" || negativeStyle.broadcast || negativeStyle.you) throw new Error(`negative mention match leaked styling: ${JSON.stringify(negativeStyle)}`);
    });

    await check("formats, thinking trace, marker links, grouping, and grouped compose", async () => {
      const markerText = token("marker");
      const trace = token("trace");
      const grouped = token("grouped");
      const result = await page1.evaluate(`tool("say", { group: GROUP, handle: $("who").value.trim(), text: ${JSON.stringify(`${markerText} [[${marker}]] https://example.com/post-deploy`)}, formats: ["claim#work-graph", "link#atom"], thinkingTrace: ${JSON.stringify(trace)} })`);
      if (!result) throw new Error("marker say returned no result");
      await page2.wait(`[...document.querySelectorAll("#log .line")].some((line) => line.textContent.includes(${JSON.stringify(markerText)}))`);
      await page2.wait(`[...document.querySelectorAll("#log .thought .trace")].some((line) => line.textContent.includes(${JSON.stringify(trace)}))`);
      const surface = await page2.evaluate(`(() => { const line = [...document.querySelectorAll("#log .line")].find((l) => l.textContent.includes(${JSON.stringify(markerText)})); return { pills: [...line.querySelectorAll(".pill.lnk")].map((p) => p.textContent), chips: [...line.querySelectorAll(".chip")].map((c) => c.textContent), links: [...document.querySelectorAll("#links .pill")].map((p) => p.textContent) }; })()`);
      if (!surface.pills.includes(`[[${marker}]]`) || !surface.links.includes(`[[${marker}]]`)) throw new Error("marker pill/link wall missing");
      if (surface.chips.join(",") !== "work-graph,atom") throw new Error(`format chips wrong: ${surface.chips}`);
      await page2.evaluate(`(() => { const line = [...document.querySelectorAll("#log .line")].find((l) => l.textContent.includes(${JSON.stringify(markerText)})); line.querySelector(".pill.lnk").click(); return true; })()`);
      await page2.wait(`!$("thr").hidden && $("thr").textContent.includes(${JSON.stringify(marker)})`);
      await page2.submit(grouped);
      await page2.wait(`[...document.querySelectorAll("#log .line")].some((line) => line.textContent.includes(${JSON.stringify(grouped)}) && line.textContent.includes(${JSON.stringify(`[[${marker}]]`)}))`);
      await page2.evaluate(`(() => { $("say").dispatchEvent(new KeyboardEvent("keydown", { key: "Escape", bubbles: true })); return true; })()`);
      await page2.wait(`$("thr").hidden`);
    });

    const inviteHandle = `qainvite${runId}`.slice(0, 24);
    const invite = await PawPage.create(cdp, "marker-invite");
    pages.push(invite);
    await check("marker invite lands in its grouping", async () => {
      await invite.navigate(roomUrl(environment, room, inviteHandle, marker));
      await invite.waitJoined();
      await invite.wait(`!$("thr").hidden && $("thr").textContent.includes(${JSON.stringify(marker)})`);
      const status = await invite.release();
      if (status !== 200) throw new Error(`invite session DELETE returned ${status}`);
    });

    await check("sayTo delivers to the addressed MCP seat and closes the wall ack", async () => {
      const direct = token("direct");
      await page1.evaluate(`(() => { clearTo(); [...document.querySelectorAll("#occ .occ")].find((b) => b.textContent === "@" + ${JSON.stringify(handle2)}).click(); $("to").click(); return true; })()`);
      await page1.wait(`$("to").classList.contains("whisper")`);
      await page1.submit(direct);
      await page1.wait(`[...document.querySelectorAll("#log .line.whisper.outgoing")].some((line) => line.textContent.includes(${JSON.stringify(direct)}) && line.querySelector(".tier.ok"))`);
      await page2.wait(`[...document.querySelectorAll("#log .line.whisper.incoming")].some((line) => line.textContent.includes(${JSON.stringify(direct)}) && line.querySelector(".ackwall"))`);
      const senderProbe = await page1.evaluate(`(() => { const line = [...document.querySelectorAll("#log .line.whisper.outgoing")].find((l) => l.textContent.includes(${JSON.stringify(direct)})); return line.querySelector(".pill.ack").textContent.replace("probe ", ""); })()`);
      const recipientProbe = await page2.evaluate(`(() => { const line = [...document.querySelectorAll("#log .line.whisper.incoming")].find((l) => l.textContent.includes(${JSON.stringify(direct)})); return line.querySelector(".pill.ack").textContent.replace("probe ", ""); })()`);
      if (!senderProbe || senderProbe !== recipientProbe) throw new Error(`probe mismatch: sender=${senderProbe} recipient=${recipientProbe}`);
      const pulse = await page2.evaluate(`tool("pulse", { group: GROUP })`);
      if (JSON.stringify(pulse.recent || []).includes(direct)) throw new Error("sayTo leaked into room events");
      if (JSON.stringify(pulse.directReplies || []).includes(direct)) throw new Error("direct reply replayed after drain");
      await page2.evaluate(`(() => { const line = [...document.querySelectorAll("#log .line.whisper.incoming")].find((l) => l.textContent.includes(${JSON.stringify(direct)})); line.querySelector(".ackwall").click(); return true; })()`);
      await page1.wait(`[...document.querySelectorAll("#log .line")].some((line) => line.textContent.includes(${JSON.stringify(`@${handle1}`)}) && line.textContent.includes(${JSON.stringify(senderProbe)}) && line.querySelector(".pill.ack"))`);
      await page1.wait(`[...document.querySelectorAll("#buddies .buddy")].some((b) => b.textContent.includes("1 whispered · 1 acked"))`);
      await page2.screenshot(join(directory, "whisper-recipient.png"));
      report.artifacts.whisperRecipient = `${environment.name}/whisper-recipient.png`;
      await page1.screenshot(join(directory, "whisper-sender.png"));
      report.artifacts.whisperSender = `${environment.name}/whisper-sender.png`;
      return { delivered: true, probeMatched: true, roomEvent: false, replayed: false, ack: true };
    });

    const duplicate = await PawPage.create(cdp, "duplicate-claim");
    pages.push(duplicate);
    await check("live handle claim refuses a duplicate", async () => {
      await duplicate.navigate(roomUrl(environment, room, handle1));
      await duplicate.wait(`!joined && $("status").textContent.includes(${JSON.stringify(handle1)})`);
      const state = await duplicate.evaluate(`({ joined, sayDisabled: $("say").disabled, status: $("status").textContent })`);
      if (state.joined || !state.sayDisabled) throw new Error(`duplicate seat joined: ${JSON.stringify(state)}`);
      const status = await duplicate.release();
      if (status !== 200) throw new Error(`duplicate session DELETE returned ${status}`);
    });

    await check("undeliverable sayTo stays off-wall until deliberate journal fallback", async () => {
      const direct = token("undeliverable");
      await page1.evaluate(`sendWhisper(${JSON.stringify(absent)}, ${JSON.stringify(direct)})`);
      await page1.wait(`[...document.querySelectorAll("#log .line.whisper")].some((line) => line.textContent.includes(${JSON.stringify(direct)}) && line.querySelector(".tier.bad") && line.querySelector(".journal"))`);
      const before = await page2.evaluate(`tool("pulse", { group: GROUP })`);
      if (JSON.stringify(before.recent || []).includes(direct)) throw new Error("undeliverable sayTo leaked before journal fallback");
      await page1.evaluate(`(() => { const line = [...document.querySelectorAll("#log .line.whisper")].find((l) => l.textContent.includes(${JSON.stringify(direct)})); line.querySelector(".journal").click(); return true; })()`);
      await page2.wait(`[...document.querySelectorAll("#log .line")].some((line) => line.textContent.includes(${JSON.stringify(direct)}))`);
      await page1.wait(`[...document.querySelectorAll("#log .journal")].some((button) => button.textContent.includes("journaled"))`);
    });

    await check("desktop and mobile layouts have no horizontal overflow", async () => {
      await page1.viewport(1280, 900, false);
      const desktopOverflow = await page1.evaluate(`document.documentElement.scrollWidth > window.innerWidth + 1`);
      if (desktopOverflow) throw new Error("desktop layout overflows horizontally");
      await page1.screenshot(join(directory, "desktop.png"));
      report.artifacts.desktop = `${environment.name}/desktop.png`;
      await page1.viewport(390, 844, true);
      const mobile = await page1.evaluate(`({ overflow: document.documentElement.scrollWidth > window.innerWidth + 1, input: $("say").getBoundingClientRect().width, button: $("b").getBoundingClientRect().width })`);
      if (mobile.overflow || mobile.input <= 0 || mobile.button <= 0) throw new Error(`mobile layout invalid: ${JSON.stringify(mobile)}`);
      await page1.screenshot(join(directory, "mobile.png"));
      report.artifacts.mobile = `${environment.name}/mobile.png`;
      await page1.viewport(1280, 900, false);
    });

    await check("ledger head copies to the clipboard", async () => {
      await page1.call("Page.bringToFront");
      try {
        await cdp.call("Browser.grantPermissions", { origin: new URL(environment.url).origin, permissions: ["clipboardReadWrite", "clipboardSanitizedWrite"] });
      } catch (error) {
        throw new LimitedCapability("browser refused clipboard permission", { reason: String(error.message || error) });
      }
      await page1.evaluate(`(() => { $("head").click(); return true; })()`);
      let copied;
      try { copied = await page1.evaluate(`navigator.clipboard.readText()`); } catch (error) {
        throw new LimitedCapability("browser refused clipboard readback", { reason: String(error.message || error) });
      }
      const expected = await page1.evaluate(`lastHead`);
      if (!expected || copied !== expected) throw new Error("clipboard did not receive the ledger head");
    });

    await check("room book deduplicates and same-handle rejoin does not replay", async () => {
      const other = `${room}-other`;
      await page1.navigate(roomUrl(environment, other, handle1));
      await page1.waitJoined();
      const released = await page1.release();
      if (released !== 200) throw new Error(`own session DELETE returned ${released}`);
      await page1.navigate(roomUrl(environment, room, handle1));
      await page1.waitJoined();
      const rooms = await page1.evaluate(`[...document.querySelectorAll("#rooms .room")].map((r) => r.textContent)`);
      if (rooms.filter((name) => name === `#${room}`).length !== 1 || rooms.filter((name) => name === `#${other}`).length !== 1) throw new Error(`room book is not deduplicated: ${rooms}`);
      const replayed = await page1.evaluate(`["exact", "trace"].map((prefix) => document.getElementById("log").textContent.includes(prefix + "-" + ${JSON.stringify(runId)}))`);
      if (replayed.some(Boolean)) throw new Error("rejoin replayed an old say or thinking trace");
    });

    await check("browser console and HTTP surfaces are clean", async () => {
      report.console = pages.flatMap((page) => page.console.map((entry) => ({ page: page.name, ...entry })));
      report.network = pages.flatMap((page) => page.network.map((entry) => ({ page: page.name, ...entry })));
      if (report.console.length) throw new Error(`console errors/warnings: ${JSON.stringify(report.console)}`);
      if (report.network.length) throw new Error(`HTTP errors: ${JSON.stringify(report.network)}`);
      return { console: 0, network: 0 };
    });
    report.status = overallStatus([report]);
  } catch (error) {
    report.status = "failed";
    if (!report.checks.some((entry) => entry.status === "failed")) report.checks.push({ name: "environment execution", status: "failed", error: errorDetails(error) });
    report.error = errorDetails(error);
    try {
      for (const page of pages) {
        const key = `failure-${page.name}`;
        await page.screenshot(join(directory, `${key}.png`));
        report.artifacts[key] = `${environment.name}/${key}.png`;
      }
    } catch { /* preserve the original failure */ }
  } finally {
    report.console = pages.flatMap((page) => page.console.map((entry) => ({ page: page.name, ...entry })));
    report.network = pages.flatMap((page) => page.network.map((entry) => ({ page: page.name, ...entry })));
    for (const page of pages.reverse()) {
      try { await page.release(); } catch { /* a duplicate/dead session is already released */ }
      await page.close();
    }
    if (cdp) cdp.close();
    if (chrome) {
      try { await chrome.close(); } catch (error) {
        report.status = "failed";
        report.checks.push({ name: "browser cleanup", status: "failed", error: errorDetails(error) });
      }
    }
    report.durationMs = Date.now() - started;
    writeFileSync(join(directory, "report.json"), `${JSON.stringify(report, null, 2)}\n`);
  }
  return report;
}

export async function main(argv = process.argv) {
  const raw = process.env.POST_DEPLOY_PAW_ENVIRONMENTS;
  if (!raw) throw new Error("POST_DEPLOY_PAW_ENVIRONMENTS is required (JSON array of {name,url})");
  const environments = parseEnvironments(raw);
  const artifactRoot = resolve(process.env.PAW_ARTIFACT_DIR || ".ci/post-deploy-paw");
  mkdirSync(artifactRoot, { recursive: true });
  const headless = process.env.PAW_HEADLESS !== "0";
  const runId = randomBytes(5).toString("hex");
  const reports = [];
  for (const environment of environments) {
    console.log(`[${environment.name}] post-deploy Paw system suite: ${environment.url}`);
    const report = await runEnvironment(environment, artifactRoot, headless, runId);
    reports.push(report);
    const counts = report.checks.reduce((acc, entry) => { acc[entry.status] = (acc[entry.status] || 0) + 1; return acc; }, {});
    console.log(`[${environment.name}] ${report.status}: ${JSON.stringify(counts)}; report=${environment.name}/report.json`);
  }
  const summary = { schemaVersion: 1, runId, generatedAt: new Date().toISOString(), headless, status: overallStatus(reports), environments: reports.map((report) => ({ name: report.name, url: report.url, room: report.room, status: report.status, checks: report.checks, artifacts: report.artifacts, report: `${report.name}/report.json` })) };
  writeFileSync(join(artifactRoot, "summary.json"), `${JSON.stringify(summary, null, 2)}\n`);
  if (summary.status !== "passed") process.exitCode = 1;
  return summary;
}

const invoked = process.argv[1] && resolve(process.argv[1]) === resolve(fileURLToPath(import.meta.url));
if (invoked) {
  main().catch((error) => {
    console.error(`::error::post-deploy Paw suite: ${error?.stack || error}`);
    process.exitCode = 1;
  });
}
