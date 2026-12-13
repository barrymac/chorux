#!/usr/bin/env node
/* Paw layout matrix: desktop / tablet / mobile overflow + console/network
 * diagnostics in real (headful) Chrome over CDP, zero dependencies.
 *
 * Independent of post-deploy-paw.mjs so the post-deploy suite stays untouched.
 * Isolation discipline:
 *   - own profile dir, own debugging port, own process group; never attaches
 *     to any other browser (e.g. a chrome-devtools-mcp session);
 *   - one isolated room per environment (PAW_LAYOUT_ROOM), unique viewer
 *     handles derived from a per-run id; seed content is posted through the
 *     page's own MCP session only, so no separate seat is ever claimed.
 *
 * Usage:
 *   DISPLAY=:0 PAW_LAYOUT_ROOMS='[{"name":"dev","url":"http://...","room":"paw-demo-..."}]' \
 *   PAW_ARTIFACT_DIR=... node ci/paw-layout-matrix.mjs
 */
import { spawn } from "node:child_process";
import { randomBytes } from "node:crypto";
import { accessSync, constants, mkdirSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { delimiter, isAbsolute, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";

const DEFAULT_TIMEOUT = 20_000;
const SEED_TEXT = "layout-matrix-seed";

export const VIEWPORTS = [
  { name: "desktop", width: 1280, height: 900, mobile: false },
  { name: "tablet", width: 834, height: 1112, mobile: true },
  { name: "mobile", width: 390, height: 844, mobile: true },
];

const REGIONS = {
  header: "header",
  wall: "#log",
  rail: "#side",
  rooms: "#rooms",
  occupants: "#occ",
  whispers: "#buddies",
  links: "#links",
  compose: "#f",
  mentionChip: "#to",
  groupChip: "#thr",
  nameField: "#who",
  sayInput: "#say",
  sendButton: "#b",
  status: "#status",
  address: "#addr",
};

export function parseTargets(raw) {
  let value;
  try { value = JSON.parse(raw || ""); } catch { throw new Error("PAW_LAYOUT_ROOMS must be valid JSON"); }
  if (!Array.isArray(value) || value.length === 0) throw new Error("PAW_LAYOUT_ROOMS must be a non-empty array");
  const names = new Set();
  return value.map((entry, index) => {
    if (!entry || typeof entry !== "object" || Array.isArray(entry)) throw new Error(`target ${index} must be an object`);
    const { name, url, room } = entry;
    if (typeof name !== "string" || !/^[A-Za-z0-9][A-Za-z0-9_-]{0,31}$/.test(name)) throw new Error(`target ${index} has an invalid name`);
    if (names.has(name)) throw new Error(`duplicate target name: ${name}`);
    names.add(name);
    let parsed;
    try { parsed = new URL(url); } catch { throw new Error(`target ${name} has an invalid URL`); }
    if (!["http:", "https:"].includes(parsed.protocol) || parsed.hash) throw new Error(`target ${name} URL must be HTTP(S) without a fragment`);
    if (typeof room !== "string" || !/^[A-Za-z0-9][A-Za-z0-9._:-]{2,63}$/.test(room)) throw new Error(`target ${name} needs an explicit room (isolated, never an agent room)`);
    return { name, url: parsed.href, room };
  });
}

/* Pure classifier for one viewport sample (kept pure for unit tests). */
export function classifyViewport(sample) {
  const problems = [];
  const doc = sample.document;
  if (doc.scrollWidth > doc.innerWidth + 1) problems.push(`document scrollWidth ${doc.scrollWidth} > innerWidth ${doc.innerWidth}`);
  if (doc.bodyScrollWidth > doc.innerWidth + 1) problems.push(`body scrollWidth ${doc.bodyScrollWidth} > innerWidth ${doc.innerWidth}`);
  const present = {};
  for (const [key, region] of Object.entries(sample.regions)) {
    if (!region.present) continue;
    present[key] = { width: Math.round(region.width), height: Math.round(region.height) };
    /* display:contents wrappers (#rooms, #occ) own no box by design: they are
     * presence containers, judged by their children, never by geometry. */
    if (region.contentsLayout) { present[key].contentsLayout = true; continue; }
    if (!region.usable) problems.push(`${key} not usable: ${region.reason || "no box"}`);
    if (region.insideRail) present[key].insideRail = true; /* clipped+scrolled by its rail ribbon: recorded, not a document overflow */
    else if (!region.horizontallyInsideDocument) problems.push(`${key} spills outside the document: x=${Math.round(region.left)} w=${Math.round(region.width)}`);
    if (region.isFormControl) { present[key].valueScrolls = region.scrollWidth > region.clientWidth + 1; /* inputs scroll their value by design; recorded, not clipped UI */ }
    else if (region.scrollsHorizontallySelf) { /* sanctioned: rails scroll horizontally by design */ }
    else if (region.scrollWidth > region.clientWidth + 1) problems.push(`${key} clips content: scrollWidth ${region.scrollWidth} > clientWidth ${region.clientWidth}`);
    if (region.scrollsHorizontallySelf && region.kind === "rail") present[key].scrollsHorizontally = true;
  }
  for (const [key, rect] of Object.entries(sample.rects)) {
    if (!rect.present) problems.push(`${key} missing`);
  }
  for (const offender of sample.offenders) problems.push(`overflowing element ${offender.selector} (${Math.round(offender.width)}px at x=${Math.round(offender.left)})`);
  if (sample.viewportBinding) {
    const b = sample.viewportBinding;
    if (!b.bound) problems.push(`viewport did not bind: layout viewport ${b.layoutWidth}x${b.layoutHeight} != requested ${b.requestedWidth}x${b.requestedHeight} (window clamped the emulated layout viewport; layout measurements are not valid at this width)`);
    else if (b.widthMatches === false) problems.push(`viewport did not bind: media queries do not see the requested width ${b.requestedWidth}`);
    /* window.innerWidth under multi-tab emulation can read stale while the
     * layout viewport is correctly bound; it is recorded as a diagnostic
     * (sample.viewportBinding.innerWidth), never as the binding proof. */
  }
  return { status: problems.length ? "failed" : "passed", problems, present };
}

function errorDetails(error) { return { name: error?.name || "Error", message: String(error?.message || error), stack: error?.stack || "" }; }

function findExecutable(configured) {
  const names = configured ? [configured] : ["google-chrome", "chromium", "chromium-browser"];
  for (const name of names) {
    const candidates = name.includes("/") || isAbsolute(name) ? [name] : (process.env.PATH || "").split(delimiter).map((dir) => join(dir, name));
    for (const candidate of candidates) {
      try { accessSync(candidate, constants.X_OK); return resolve(candidate); } catch { /* next */ }
    }
  }
  throw new Error(`Chrome/Chromium not found (CHROME_BIN=${configured || "unset"})`);
}

export function launchPlan({ executable, profile, width = 640, height = 480, headless = false, display }) {
  const args = [
    `--user-data-dir=${profile}`, "--remote-debugging-port=0", "--remote-allow-origins=*",
    "--no-first-run", "--no-default-browser-check", "--disable-dev-shm-usage",
    /* the window must be allowed to shrink below every emulated width: Chrome
     * clamps IgnoreDeviceMetricsOverrides' layout viewport to the window's
     * minimum, so a wide window silently reports innerWidth > requested. */
    `--window-size=${width},${height}`, "--window-position=40,40", "--new-window",
    "--disable-features=CalculateNativeWinOcclusion", "about:blank",
  ];
  if (headless) args.push("--headless=new");
  if (typeof process.getuid === "function" && process.getuid() === 0) args.push("--no-sandbox");
  const env = { ...process.env };
  if (!headless && display) env.DISPLAY = display;
  return { executable, args, env };
}

async function launchChrome({ headless, display }) {
  const plan = launchPlan({ executable: findExecutable(process.env.CHROME_BIN), profile: mkdtempSync(join(tmpdir(), "paw-layout-matrix-chrome-")), headless, display });
  const child = spawn(plan.executable, plan.args, { stdio: ["ignore", "ignore", "pipe"], detached: true, env: plan.env });
  let stderr = "";
  let wsUrl;
  const ready = new Promise((resolveReady, rejectReady) => {
    const timer = setTimeout(() => rejectReady(new Error(`Chrome did not expose CDP within 30s: ${stderr}`)), 30_000);
    child.stderr.on("data", (chunk) => {
      stderr += chunk.toString();
      const match = stderr.match(/DevTools listening on (ws:\/\/\S+)/);
      if (match && !wsUrl) { wsUrl = match[1]; clearTimeout(timer); resolveReady(wsUrl); }
    });
    child.once("error", (error) => { clearTimeout(timer); rejectReady(error); });
    child.once("exit", (code) => { if (!wsUrl) { clearTimeout(timer); rejectReady(new Error(`Chrome exited (${code}): ${stderr}`)); } });
  });
  const profile = plan.args[0].replace("--user-data-dir=", "");
  try {
    const browserWs = await ready;
    return {
      browserWs, pid: child.pid, display: plan.env.DISPLAY || null,
      async close() {
        const exited = child.exitCode === null && child.signalCode === null ? new Promise((r) => child.once("exit", r)) : Promise.resolve();
        try { process.kill(-child.pid, "SIGKILL"); } catch { if (child.exitCode === null) child.kill("SIGKILL"); }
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
    await new Promise((res, rej) => {
      const timer = setTimeout(() => rej(new Error("CDP WebSocket open timed out")), 10_000);
      ws.addEventListener("open", () => { clearTimeout(timer); res(); }, { once: true });
      ws.addEventListener("error", () => { clearTimeout(timer); rej(new Error("CDP WebSocket failed")); }, { once: true });
    });
    return new Cdp(ws);
  }
  constructor(ws) {
    this.ws = ws; this.nextId = 0; this.pending = new Map(); this.listeners = new Set();
    ws.addEventListener("message", (event) => {
      const message = JSON.parse(event.data);
      if (message.id) {
        const pending = this.pending.get(message.id);
        if (!pending) return;
        this.pending.delete(message.id); clearTimeout(pending.timer);
        if (message.error) pending.reject(new Error(`${pending.method}: ${message.error.message} ${message.error.data || ""}`));
        else pending.resolve(message.result || {});
      } else if (message.method) for (const listener of [...this.listeners]) listener(message);
    });
    ws.addEventListener("close", () => {
      for (const pending of this.pending.values()) { clearTimeout(pending.timer); pending.reject(new Error("CDP connection closed")); }
      this.pending.clear();
    });
  }
  call(method, params = {}, sessionId = undefined, timeout = 30_000) {
    const id = ++this.nextId;
    return new Promise((res, rej) => {
      const timer = setTimeout(() => { this.pending.delete(id); rej(new Error(`${method} timed out`)); }, timeout);
      this.pending.set(id, { resolve: res, reject: rej, timer, method });
      this.ws.send(JSON.stringify({ id, method, params, ...(sessionId ? { sessionId } : {}) }));
    });
  }
  waitEvent(method, predicate = () => true, sessionId = undefined, timeout = DEFAULT_TIMEOUT) {
    return new Promise((res, rej) => {
      const listener = (message) => {
        if (message.method !== method || (sessionId && message.sessionId !== sessionId)) return;
        let matched = false;
        try { matched = predicate(message.params); } catch { return; }
        if (!matched) return;
        clearTimeout(timer); this.listeners.delete(listener); res(message.params);
      };
      const timer = setTimeout(() => { this.listeners.delete(listener); rej(new Error(`timed out waiting for CDP ${method}`)); }, timeout);
      this.listeners.add(listener);
    });
  }
  close() { this.ws.close(); }
}

class PawPage {
  constructor(cdp, targetId, sessionId, name) {
    this.cdp = cdp; this.targetId = targetId; this.sessionId = sessionId; this.name = name;
    this.console = []; this.network = [];
    this.listener = (message) => {
      if (message.sessionId !== sessionId) return;
      const p = message.params;
      if (message.method === "Runtime.consoleAPICalled" && ["error", "warning", "assert"].includes(p.type)) {
        this.console.push({ type: p.type, text: p.args.map((arg) => arg.value ?? arg.description ?? "").join(" "), at: Date.now() });
      }
      if (message.method === "Runtime.exceptionThrown") {
        this.console.push({ type: "exception", text: p.exceptionDetails?.exception?.description || p.exceptionDetails?.text || "exception", at: Date.now() });
      }
      if (message.method === "Network.loadingFailed") {
        this.network.push({ kind: "loadingFailed", errorText: p.errorText, canceled: !!p.canceled, type: p.type, url: this.requests?.get(p.requestId) || null, at: Date.now() });
      }
      if (message.method === "Network.requestWillBeSent") {
        (this.requests ??= new Map()).set(p.requestId, p.request.url);
      }
      if (message.method === "Network.responseReceived" && p.response.status >= 400) {
        this.network.push({ kind: "httpError", status: p.response.status, url: p.response.url, type: p.type, at: Date.now() });
      }
    };
    cdp.listeners.add(this.listener);
  }
  static async create(cdp, name, ownWindow = false) {
    /* Helper pages get their own window: a second tab steals active-tab status
     * and can leave the viewer's emulated viewport half-bound (observed:
     * window.innerWidth going stale while media queries stayed at 390). */
    const { targetId } = await cdp.call("Target.createTarget", { url: "about:blank", ...(ownWindow ? { newWindow: true } : {}) });
    const { sessionId } = await cdp.call("Target.attachToTarget", { targetId, flatten: true });
    const page = new PawPage(cdp, targetId, sessionId, name);
    await page.call("Page.enable"); await page.call("Runtime.enable"); await page.call("Network.enable");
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
    const source = `(async () => {
      const test = () => { try { return Boolean(${expression}); } catch { return false; } };
      if (test()) return true;
      return await new Promise((res, rej) => {
        const timer = setTimeout(() => { observer.disconnect(); rej(new Error("DOM wait timed out: " + ${JSON.stringify(expression)})); }, ${timeout});
        const observer = new MutationObserver(() => { if (!test()) return; clearTimeout(timer); observer.disconnect(); res(true); });
        observer.observe(document.documentElement, { subtree: true, childList: true, attributes: true, characterData: true });
      });
    })()`;
    return this.evaluate(source, timeout + 5_000);
  }
  async viewport(width, height, mobile) {
    /* Bind, verify, retry: a clamped override silently reports wrong layout.
     * Settle on the window resize event with a bounded cap (rAF never fires in
     * background tabs — that hang is real); prove the bind through the CSS
     * layout viewport (root clientWidth/clientHeight) plus an exact-width media
     * query — the two things layout actually depends on. window.innerWidth is
     * recorded as a diagnostic only: under multi-tab emulation it can go
     * stale while the layout viewport is correctly bound. */
    const settle = () => this.evaluate(`new Promise((res) => {
      const done = () => { clearTimeout(timer); res(); };
      const timer = setTimeout(done, 2500);
      addEventListener("resize", done, { once: true });
    })`);
    await this.call("Emulation.setDeviceMetricsOverride", { width, height, deviceScaleFactor: 1, mobile });
    await settle();
    let r = await this.measure(width, height);
    if (!r.bound) {
      await this.call("Emulation.setDeviceMetricsOverride", { width, height, deviceScaleFactor: 1, mobile });
      await settle();
      r = await this.measure(width, height);
    }
    return r;
  }
  async measure(width, height) {
    return this.evaluate(`(() => {
      const root = document.documentElement;
      return { layoutWidth: root.clientWidth, layoutHeight: root.clientHeight,
        innerWidth: window.innerWidth, innerHeight: window.innerHeight,
        bound: Math.abs(root.clientWidth - ${width}) <= 1 && Math.abs(root.clientHeight - ${height}) <= 2,
        widthMatches: matchMedia("(min-width: ${width}px) and (max-width: ${width}px)").matches };
    })()`);
  }
  async screenshot(path) {
    const shot = await this.evaluate(`new Promise((r) => requestAnimationFrame(() => requestAnimationFrame(r)))`);
    void shot;
    const { data } = await this.call("Page.captureScreenshot", { format: "png", captureBeyondViewport: false });
    writeFileSync(path, Buffer.from(data, "base64"));
    return data.length;
  }
  async release() {
    return this.evaluate(`(async () => { joined = false; if (!session) return 0; const old = session; session = null; const r = await fetch("/mcp", { method: "DELETE", headers: { "mcp-session-id": old } }); return r.status; })()`);
  }
  async close() {
    this.cdp.listeners.delete(this.listener);
    await this.cdp.call("Target.closeTarget", { targetId: this.targetId }).catch(() => {});
  }
}

function roomUrl(target, handle) {
  const url = new URL(target.url);
  url.search = `?g=${encodeURIComponent(target.room)}&as=${encodeURIComponent(handle)}`;
  return url.href;
}

/* In-page probe: geometry for every region plus a scan for elements whose
 * children spill past their own padding box horizontally (without owning a
 * horizontal scroll area). */
const PROBE_FN = `(() => {
  const S = { header: "header", wall: "#log", rail: "#side", rooms: "#rooms", occupants: "#occ", whispers: "#buddies",
    links: "#links", compose: "#f", mentionChip: "#to", groupChip: "#thr", nameField: "#who", sayInput: "#say",
    sendButton: "#b", status: "#status", address: "#addr" };
  const label = (el) => el.id ? "#" + el.id : "header";
  const box = (el) => { const r = el.getBoundingClientRect(); return { width: r.width, height: r.height, left: r.left, top: r.top }; };
  const inDoc = (r) => r.left >= -1 && r.left + r.width <= window.innerWidth + 1;
  const regions = {};
  for (const [key, selector] of Object.entries(S)) {
    const el = document.querySelector(selector);
    if (!el) { regions[key] = { present: false }; continue; }
    const rect = box(el);
    const cs = getComputedStyle(el);
    const visible = cs.display !== "none" && cs.visibility !== "hidden" && !el.hidden && scopeVisible(el);
    const scrollsX = ["auto", "scroll"].includes(cs.overflowX);
    regions[key] = { present: true, ...rect, kind: key === "rail" ? "rail" : "other", contentsLayout: cs.display === "contents",
      insideRail: clippedByAncestor(el), isFormControl: el.tagName === "INPUT" || el.tagName === "TEXTAREA",
      visible, withinViewport: rect.width > 0 && rect.left >= 0 && rect.left + rect.width <= window.innerWidth + 1,
      horizontallyInsideDocument: inDoc(rect), clientWidth: el.clientWidth, scrollWidth: el.scrollWidth,
      scrollsHorizontallySelf: scrollsX, usable: visible && rect.width > 0 && rect.height > 0,
      reason: visible ? "" : "hidden" };
  }
  function scopeVisible(el) { for (let n = el; n && n !== document.documentElement; n = n.parentElement) {
    const s = getComputedStyle(n); if (s.display === "none" || s.visibility === "hidden" || n.hidden) return false; } return true; }
  const rects = {
    wall: { present: !!$("log"), ...($("log") ? box($("log")) : {}) },
    side: { present: !!$("side"), ...($("side") ? box($("side")) : {}) },
    compose: { present: !!$("f"), ...($("f") ? box($("f")) : {}) },
    send: { present: !!$("b") && $("b").getBoundingClientRect().width > 0, ...($("b") ? box($("b")) : {}) },
  };
  function clippedByAncestor(el) { /* true when a clipping ancestor (rail ribbons) owns the overflow */
    for (let n = el.parentElement; n && n !== document.body; n = n.parentElement) {
      const ox = getComputedStyle(n).overflowX;
      if (ox === "auto" || ox === "scroll" || ox === "hidden" || ox === "clip") return true;
    }
    return false;
  }
  const offenders = [];
  for (const el of document.body.querySelectorAll("*")) {
    const cs = getComputedStyle(el);
    if (cs.display === "none" || cs.visibility === "hidden") continue;
    if (cs.overflowX !== "visible") continue;
    if (clippedByAncestor(el)) continue; /* a rail ribbon clips and scrolls its children by design */
    if (el.classList.contains("pill") || el.classList.contains("chip") || el.tagName === "INPUT" || el.tagName === "BUTTON") continue;
    const r = el.getBoundingClientRect();
    if (r.width === 0) continue;
    if (r.right > window.innerWidth + 1 || r.left < -1) offenders.push({ selector: label(el), tag: el.tagName.toLowerCase(), left: r.left, width: r.width });
    if (offenders.length > 20) break;
  }
  const doc = document.documentElement;
  return { document: { innerWidth: window.innerWidth, innerHeight: window.innerHeight, scrollWidth: doc.scrollWidth,
      bodyScrollWidth: document.body.scrollWidth, scrollHeight: doc.scrollHeight },
    regions, rects, offenders,
    evidence: {
      rooms: [...document.querySelectorAll("#rooms .room")].map((e) => e.textContent),
      occupants: [...document.querySelectorAll("#occ .occ")].map((e) => e.textContent),
      buddies: [...document.querySelectorAll("#buddies .buddy")].map((e) => e.textContent),
      links: [...document.querySelectorAll("#links .pill")].map((e) => e.textContent),
      wallLines: document.querySelectorAll("#log .line").length,
      markerPills: document.querySelectorAll("#log .pill.lnk").length,
      formatChips: [...document.querySelectorAll("#log .chip")].map((e) => e.textContent),
      traces: document.querySelectorAll("#log .thought .trace").length,
      whisperLines: document.querySelectorAll("#log .line.whisper").length,
      tierBadges: [...document.querySelectorAll("#log .tier")].map((e) => e.textContent.trim()),
      mentionChip: $("to").hidden ? null : $("to").textContent,
      groupChip: $("thr").hidden ? null : $("thr").textContent,
      status: $("status").textContent,
    } };
})()`;

async function runTarget(target, artifactRoot, runId, headless, display) {
  const started = Date.now();
  const dir = join(artifactRoot, target.name);
  mkdirSync(dir, { recursive: true });
  const handle = `vwr${runId}${target.name}`.slice(0, 24);
  const whisperHandle = `vwh${runId}${target.name}`.slice(0, 24);
  const marker = `layout:${runId}`;
  const report = {
    name: target.name, url: target.url, room: target.room, headless,
    handles: { viewer: handle, whisperRecipient: whisperHandle }, marker,
    status: "running", viewports: [], console: [], network: [], artifacts: {}, assumptions: [],
  };
  let chrome; let cdp; const pages = [];
  try {
    chrome = await launchChrome({ headless, display });
    report.browser = { mode: headless ? "headless" : "headful", display: chrome.display, pid: chrome.pid, userDataDir: "isolated temporary profile", remoteDebuggingPort: "ephemeral (0)" };
    cdp = await Cdp.connect(chrome.browserWs);
    const page = await PawPage.create(cdp, "viewer");
    pages.push(page);
    await page.navigate(roomUrl(target, handle));
    await page.wait(`typeof joined !== "undefined" && joined && !$("say").disabled`, 30_000);
    await page.wait(`$("head").textContent !== "…"`, 30_000);

    /* Seed the wall with one richly-marked say through the page's own session,
     * then wait for it to come back off the stream and render. */
    const seedText = `${SEED_TEXT} @${handle} @all [[${marker}]] long-token-without-breaks-${"x".repeat(120)}`;
    await page.evaluate(`tool("say", { group: GROUP, handle: $("who").value.trim(), text: ${JSON.stringify(seedText)}, formats: ["claim#work-graph", "link#atom-format-with-a-long-volunteered-name"], thinkingTrace: ${JSON.stringify(`trace-${runId}: a deliberately long thinking trace line that keeps going well past a narrow phone measure so the trace block has to wrap instead of pushing the wall sideways`)} })`);
    await page.wait(`[...document.querySelectorAll("#log .line")].some((l) => l.textContent.includes(${JSON.stringify(SEED_TEXT)}))`, 30_000);
    await page.wait(`document.querySelectorAll("#log .thought .trace").length > 0`, 30_000);

    /* Whisper surface: a second viewer joins, the first opens the mention chip,
     * flips it to whisper mode and whispers; wait for the buddy counter to move. */
    const recipient = await PawPage.create(cdp, "whisper-recipient", true);
    pages.push(recipient);
    await recipient.navigate(roomUrl(target, whisperHandle));
    await recipient.wait(`typeof joined !== "undefined" && joined`, 30_000);
    await page.wait(`[...document.querySelectorAll("#occ .occ")].some((e) => e.textContent.includes(${JSON.stringify(whisperHandle)}))`, 30_000);
    await page.evaluate(`(() => { $("to").hidden = false; setTo(${JSON.stringify(whisperHandle)}, true); return true; })()`);
    await page.evaluate(`(() => { $("say").value = ${JSON.stringify(`whisper-${runId} hello from the layout matrix`)}; $("f").requestSubmit(); return true; })()`);
    const whisperSettled = await page.wait(`[...document.querySelectorAll("#buddies .buddy")].some((e) => e.textContent.includes(${JSON.stringify(whisperHandle)}) && /\\d+ whispered/.test(e.textContent))`, 30_000).then(() => true).catch(() => false);
    if (!whisperSettled) report.assumptions.push("whisper buddy counter did not update within 30s; whisper UI judged on its rendered chips/lines");

    /* Grouping chip: tap the seeded marker pill, wait for the group chip. */
    await page.evaluate(`(() => { const pill = [...document.querySelectorAll("#log .pill.lnk")].find((p) => p.textContent.includes(${JSON.stringify(marker)})); if (!pill) return false; pill.click(); return true; })()`);
    await page.wait(`!$("thr").hidden && $("thr").textContent.includes(${JSON.stringify(marker)})`, 20_000);

    for (const viewport of VIEWPORTS) {
      const bound = await page.viewport(viewport.width, viewport.height, viewport.mobile);
      const sample = await page.evaluate(PROBE_FN);
      sample.viewportBinding = { requestedWidth: viewport.width, requestedHeight: viewport.height, ...bound };
      const verdict = classifyViewport(sample);
      const file = `${target.name}/${viewport.name}.png`;
      const bytes = await page.screenshot(join(artifactRoot, file));
      report.artifacts[viewport.name] = { file, bytes };
      report.viewports.push({ viewport, devicePixelRatio: 1, status: verdict.status, problems: verdict.problems, present: verdict.present, viewportBinding: sample.viewportBinding, document: sample.document, regions: sample.regions, offenders: sample.offenders, evidence: sample.evidence, screenshot: file });
      writeFileSync(join(dir, "viewport-report.json"), `${JSON.stringify(report, null, 2)}\n`);
    }
    await page.call("Emulation.clearDeviceMetricsOverride");

    report.console = pages.flatMap((p) => p.console.map((entry) => ({ page: p.name, ...entry })));
    report.network = pages.flatMap((p) => p.network.map((entry) => ({ page: p.name, ...entry })));
    const failedViews = report.viewports.filter((v) => v.status !== "passed");
    report.status = failedViews.length ? "failed" : (report.console.some((c) => c.type === "exception" || c.type === "error") ? "failed" : "passed");
    report.diagnosticSummary = {
      consoleErrors: report.console.filter((c) => c.type === "error").length,
      consoleExceptions: report.console.filter((c) => c.type === "exception").length,
      consoleWarnings: report.console.filter((c) => c.type === "warning").length,
      networkFailures: report.network.length,
    };
  } catch (error) {
    report.status = "failed";
    report.error = errorDetails(error);
    try { if (cdp) { const page = pages[0] || await PawPage.create(cdp, "failure"); pages.push(page); await page.screenshot(join(artifactRoot, `${target.name}/failure.png`)); report.artifacts.failure = `${target.name}/failure.png`; } } catch { /* keep the first error */ }
  } finally {
    if (cdp) { report.console = pages.flatMap((p) => p.console.map((entry) => ({ page: p.name, ...entry }))); report.network = pages.flatMap((p) => p.network.map((entry) => ({ page: p.name, ...entry }))); }
    for (const page of pages.reverse()) { try { await page.release(); } catch { /* already released */ } await page.close(); }
    if (cdp) cdp.close();
    if (chrome) { try { await chrome.close(); } catch (error) { report.status = "failed"; report.cleanupError = errorDetails(error); } }
    report.durationMs = Date.now() - started;
    writeFileSync(join(dir, "report.json"), `${JSON.stringify(report, null, 2)}\n`);
  }
  return report;
}

export async function main() {
  const targets = parseTargets(process.env.PAW_LAYOUT_ROOMS);
  const artifactRoot = resolve(process.env.PAW_ARTIFACT_DIR || ".ci/paw-layout-matrix");
  mkdirSync(artifactRoot, { recursive: true });
  const headless = process.env.PAW_HEADLESS === "1";
  const display = process.env.PAW_DISPLAY || process.env.DISPLAY || ":0";
  const runId = randomBytes(4).toString("hex");
  const reports = [];
  for (const target of targets) {
    console.log(`[${target.name}] layout matrix ${headless ? "headless" : `headful on ${display}`}: ${target.url} room=${target.room}`);
    const report = await runTarget(target, artifactRoot, runId, headless, display);
    const summary = report.viewports.map((v) => `${v.viewport.name}=${v.status}`).join(" ");
    console.log(`[${target.name}] ${report.status}: ${summary} console=${JSON.stringify(report.diagnosticSummary || {})}`);
    reports.push(report);
  }
  const summary = {
    schemaVersion: 1, runId, generatedAt: new Date().toISOString(), headless,
    viewports: VIEWPORTS,
    status: reports.some((r) => r.status !== "passed") ? "failed" : "passed",
    environments: reports.map((r) => ({
      name: r.name, url: r.url, room: r.room, status: r.status, error: r.error,
      viewports: r.viewports.map((v) => ({ name: v.viewport.name, width: v.viewport.width, height: v.viewport.height, mobile: v.viewport.mobile, status: v.status, problems: v.problems, screenshot: v.screenshot, document: v.document })),
      diagnostics: r.diagnosticSummary, console: r.console, network: r.network, report: `${r.name}/report.json`,
    })),
  };
  writeFileSync(join(artifactRoot, "summary.json"), `${JSON.stringify(summary, null, 2)}\n`);
  if (summary.status !== "passed") process.exitCode = 1;
  return summary;
}

const invoked = process.argv[1] && resolve(process.argv[1]) === resolve(fileURLToPath(import.meta.url));
if (invoked) {
  main().catch((error) => { console.error(`::error::paw layout matrix: ${error?.stack || error}`); process.exitCode = 1; });
}
