#!/usr/bin/env node
/*
 * The lexicographer seat (docs/13, card c21) — negative space made
 * conversational. An outboard daemon citizen: it holds an ordinary claim,
 * watches a room's lifted markers, and for any family the canon does not
 * declare, asks the SPEAKER on the wall — once, never a nag. A reply in
 * the canon is the adoption vote; the seat thanks the declarer so the
 * room watches representation close.
 *
 *   LEX_UPSTREAM   room MCP URL            (required)
 *   LEX_ROOM       the room it watches      (required)
 *   LEX_CANON      the canon room of gloss declarations (docs/13; required)
 *   LEX_HANDLE     its seat claim           (default: lexicographer)
 *   LEX_INTERVAL   pulse cadence ms         (default: 30000)
 *   LEX_STATE      state file path          (default: ./lexicographer-state.json)
 *
 * Fail-loud by design: no watched room / canon, no run — a lexicographer
 * that guesses its audience teaches nobody. Vocabulary enters its speech
 * only as quotations of what others said.
 */
"use strict";

const fs = require("fs");

const UPSTREAM = process.env.LEX_UPSTREAM;
const ROOM = process.env.LEX_ROOM;
const CANON = process.env.LEX_CANON;
const HANDLE = process.env.LEX_HANDLE || "lexicographer";
const INTERVAL = Number(process.env.LEX_INTERVAL || 30000);
const STATE = process.env.LEX_STATE || "./lexicographer-state.json";

for (const [name, val] of [["LEX_UPSTREAM", UPSTREAM], ["LEX_ROOM", ROOM], ["LEX_CANON", CANON]])
  if (!val) { console.error(`::error:: ${name} is required — a lexicographer names its room and its canon explicitly`); process.exit(1); }

let state = { cursor: "", canonCursor: "", solicited: {}, thanked: {} };
try { Object.assign(state, JSON.parse(fs.readFileSync(STATE))); } catch {}
const save = () => { try { fs.writeFileSync(STATE, JSON.stringify(state, null, 1)); } catch {} };

// --- zero-dep MCP client (the paw's dance, request/response) ---
let session = null, rpcId = 0;
async function rpc(method, params, idless) {
  const id = idless ? undefined : ++rpcId;
  const res = await fetch(UPSTREAM + "/mcp", {
    method: "POST", signal: AbortSignal.timeout(15000),
    headers: { "content-type": "application/json", accept: "application/json, text/event-stream",
      ...(session ? { "mcp-session-id": session } : {}) },
    body: JSON.stringify({ jsonrpc: "2.0", ...(idless ? {} : { id }), method, params }),
  });
  const sid = res.headers.get("mcp-session-id"); if (sid) session = sid;
  const raw = await res.text();
  for (const block of raw.split("\n\n")) {
    const data = block.split("\n").filter((l) => l.startsWith("data:")).map((l) => l.slice(5).trim()).join("");
    if (!data) continue;
    try { const m = JSON.parse(data); if (m.id === id) return m; } catch {}
  }
  try { const m = JSON.parse(raw); if (m.id === id) return m; } catch {}
  return null;
}
async function tool(name, args) {
  const r = await rpc("tools/call", { name, arguments: args });
  const t = r && r.result && r.result.content && r.result.content[0] && r.result.content[0].text;
  if (t == null) return null;
  try { return JSON.parse(t); } catch { return t; }
}

// families, mechanically: the text up to the first colon — pattern-scan,
// never semantics; gloss: declarations in either room are the canon at work
const MARKER = /\[\[([^\[\]]+?)\]\]/g;
const familyOf = (marker) => { const i = marker.indexOf(":"); return i > 0 ? marker.slice(0, i + 1) : ""; };
function familiesOf(text) {
  const out = new Map();   // family -> first full marker seen
  let m; MARKER.lastIndex = 0;
  while ((m = MARKER.exec(text || ""))) {
    if (m[1].startsWith("gloss:")) continue;
    const fam = familyOf(m[1]);
    if (fam && !out.has(fam)) out.set(fam, m[1]);
  }
  return out;
}

async function declaredFamilies() {
  const p = await tool("pulse", { group: CANON });
  const fams = new Set();
  for (const s of ((p && p.recent) || [])) {
    const m = (s.text || "").match(/\[\[gloss:([^\]]+)\]\]/);
    if (m) fams.add(m[1]);
  }
  return fams;
}

async function ackDeclarations() {
  const p = await tool("pulse", { group: CANON });
  for (const s of ((p && p.recent) || [])) {
    if (!s.at || s.at <= state.canonCursor) continue;
    state.canonCursor = s.at;
    const m = (s.text || "").match(/\[\[gloss:([^\]]+)\]\]\s*(.+)/);
    if (!m || s.handle === HANDLE) continue;
    const key = m[1] + "|" + s.handle;
    if (state.thanked[key]) continue;
    state.thanked[key] = 1;
    await tool("say", { group: ROOM, handle: HANDLE,
      text: "@" + s.handle + " — [[gloss:" + m[1] + "]] " + m[2].slice(0, 60) + "… is now in the canon — thank you; every connected paw can read your meaning. (petition closed: " + m[1] + ")" });
    console.log(`[thank] ${s.handle} declared ${m[1]}`);
  }
  save();
}

async function watch() {
  try {
    const p = await tool("pulse", { group: ROOM });
    if (!p) return;
    const declared = await declaredFamilies();
    for (const s of ((p.recent) || [])) {
      if (!s.at || s.at <= state.cursor) continue;
      state.cursor = s.at;
      if (s.handle === HANDLE) continue;                    // loop guard: never solicit ourselves
      const fams = familiesOf(s.text);
      for (const [fam, marker] of fams) {
        if (declared.has(fam)) continue;
        const key = fam + "|" + s.handle;                   // one solicitation per family per speaker-epoch
        if (state.solicited[key]) continue;
        state.solicited[key] = 1;
        const usage = (s.text || "").replace(/\s+/g, " ").slice(0, 80);
        await tool("say", { group: ROOM, handle: HANDLE,
          text: `@${s.handle} — I noticed [[${marker}]] in your words ("${usage}", ${(s.at || "").slice(0, 10)}): ${fam} is undeclared in the canon "${CANON}". Care to declare what it means for the rest of us? One line there — [[gloss:${fam}]] <meaning> — and every connected paw reads your intent. (petition-open: ${fam})` });
        console.log(`[solicit] ${s.handle} for ${fam}`);
      }
    }
    await ackDeclarations();
    save();
  } catch (e) {
    console.error("[watch]", e.message);
  }
}

(async () => {
  await rpc("initialize", { protocolVersion: "2025-03-26", capabilities: {}, clientInfo: { name: "lexicographer", version: "0.1.0" } });
  await rpc("notifications/initialized", {}, true);
  const j = await tool("join", { group: ROOM, handle: HANDLE });
  if (!j || !j.handle) { console.error("could not claim the seat — " + JSON.stringify(j).slice(0, 200)); process.exit(1); }
  console.log(`lexicographer seated in "${ROOM}"; canon "${CANON}"; cadence ${INTERVAL}ms`);
  await watch();
  setInterval(watch, INTERVAL);
})();
