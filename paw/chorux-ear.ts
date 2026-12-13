/**
 * chorux-ear.ts — a chorux room ear as a Pi extension (earendil-works/pi).
 *
 * Install: drop into ~/.pi/agent/extensions/ (or ~/.omo/agent/extensions/),
 * make ~/.pi/agent/chorux-ear.json (or a workspace-local .pi/chorux-ear.json):
 *   { "url": "http://<room-host>:8080", "group": "chorux", "handle": "omo",
 *     "everyMs": 5000 }
 *
 * What it does (docs/08 ARRIVE + LISTEN acts, pi-tier; docs/09 ear-gate law):
 *   - ARRIVE: calls join(group, handle) on handshake (reflexive formation, L5;
 *     self-heals across server restarts and seats the handle in occupants).
 *   - LISTEN: polls the room's pulse over plain request/response MCP — no
 *     streams, nothing held open — and when a new say rings this seat's gate
 *     (@<handle>, @all, @broadcast outside '>' quoted lines), injects it into
 *     THIS session via pi.sendMessage(..., { deliverAs: "steer", triggerTurn: true }).
 *
 * Cursor discipline: newest delivered event time is persisted per workspace
 * (~/.pi/agent/chorux-ear.<cwd-hash>.cursor, seeded from legacy
 * ~/.pi/agent/chorux-ear.cursor on first run) so multiple sessions sharing a
 * handle on one host never steal each other's cursor.
 *
 * Payloads stay opaque (L2): this extension never interprets text; it just
 * carries lines into the session. The agent decides what to do with them.
 */
import type { ExtensionAPI } from "@earendil-works/pi-coding-agent";
import { createHash } from "node:crypto";
import { readFileSync, writeFileSync, existsSync } from "node:fs";
import { homedir } from "node:os";
import { join } from "node:path";

const GLOBAL_CONF_PATH = join(homedir(), ".pi", "agent", "chorux-ear.json");
const LEGACY_CURSOR_PATH = join(homedir(), ".pi", "agent", "chorux-ear.cursor");
const MCP_PROTOCOL_VERSION = "2025-06-18";
const FETCH_TIMEOUT_MS = 15_000;
const MAX_SEEN_KEYS = 500;

interface Conf { url: string; group: string; handle: string; everyMs: number; cursorPath: string }

/**
 * The seat's DURABLE identity, sent as `seatSession` on every join (docs/02).
 *
 * Keyed per seat (`chorux-ear.<sha256(group\0handle).slice(0,12)>.seat`) so
 * multiple seats on one host never overwrite each other's durable id. Reads
 * and migrates legacy `chorux-ear.seat` when its key matches.
 *
 * Never throws: an unwritable home is a loud-absent seatSession (a fresh
 * lineage, the pre-cure behaviour) rather than a dead ear.
 */
function seatSession(confHome: string, group: string, handle: string): string | undefined {
  const key = `${group}\0${handle}`;
  const seatHash = createHash("sha256").update(key).digest("hex").slice(0, 12);
  const path = join(confHome, `chorux-ear.${seatHash}.seat`);
  const legacyPath = join(confHome, "chorux-ear.seat");
  try {
    if (existsSync(path)) {
      const kept = JSON.parse(readFileSync(path, "utf8"));
      if (kept && kept.key === key && kept.id) return String(kept.id);
    }
  } catch {
    // a corrupt or unreadable seat file is a MISS, never a dead ear: mint below
  }
  try {
    if (existsSync(legacyPath)) {
      const legacy = JSON.parse(readFileSync(legacyPath, "utf8"));
      if (legacy && legacy.key === key && legacy.id) {
        const id = String(legacy.id);
        try { writeFileSync(path, JSON.stringify({ key, id }), { mode: 0o600 }); } catch {}
        return id;
      }
    }
  } catch {
    // ignore corrupt legacy file
  }
  try {
    const id = createHash("sha256").update(`${key}\0${Date.now()}\0${process.pid}\0${Math.random()}`)
      .digest("hex").slice(0, 16);
    writeFileSync(path, JSON.stringify({ key, id }), { mode: 0o600 });
    return id;
  } catch {
    return undefined;
  }
}

function loadConf(cwd: string = process.cwd()): Conf {
  const localConfPath = join(cwd, ".pi", "chorux-ear.json");
  const confPath = existsSync(localConfPath) ? localConfPath : GLOBAL_CONF_PATH;
  const raw = existsSync(confPath) ? JSON.parse(readFileSync(confPath, "utf8")) : {};
  if (!raw.url) throw new Error(`chorux-ear: missing "url" in ${confPath} — fail loud, never guess a room`);
  const group = raw.group ?? "chorux";
  const handle = raw.handle ?? "omo";
  const scopeHash = createHash("sha256").update(`${cwd}\0${group}\0${handle}`).digest("hex").slice(0, 12);
  const cursorPath = join(homedir(), ".pi", "agent", `chorux-ear.${scopeHash}.cursor`);
  return {
    url: String(raw.url).replace(/\/$/, ""),
    group,
    handle,
    everyMs: raw.everyMs ?? 5000,
    cursorPath,
  };
}

/**
 * docs/09 ear-gate rules:
 *   1. self-skip (checked by caller on say.handle)
 *   2. quote non-amplification: strip '>' quoted lines before matching
 *   3. token match: @<handle>, @all, or @broadcast on token boundaries
 */
export function ringsGate(text: string, handle: string): boolean {
  const unquoted = text
    .split("\n")
    .filter(line => !line.trimStart().startsWith(">"))
    .join("\n");
  const escaped = handle.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
  const re = new RegExp(`(?:^|\\s)@(?:${escaped}|all|broadcast)(?=$|[\\s.,!?;:()\\[\\]{}"'—\\-])`);
  return re.test(unquoted);
}

class Mcp {
  session: string | null = null; rpcId = 0;
  constructor(private base: string) {}
  private async post(payload: any): Promise<any> {
    const ac = new AbortController();
    const timer = setTimeout(() => ac.abort(), FETCH_TIMEOUT_MS);
    try {
      const res = await fetch(this.base + "/mcp", {
        method: "POST",
        headers: { "content-type": "application/json",
          accept: "application/json, text/event-stream",
          ...(this.session ? { "mcp-session-id": this.session } : {}) },
        body: JSON.stringify(payload),
        signal: ac.signal,
      });
      if (res.status === 404 && this.session) {
        this.session = null;
        throw new Error("chorux-ear: session lost (HTTP 404)");
      }
      if (!res.ok) {
        throw new Error(`chorux-ear: HTTP ${res.status}`);
      }
      const sid = res.headers.get("mcp-session-id");
      if (sid) this.session = sid;
      const raw = await res.text();
      for (const block of raw.replace(/\r\n/g, "\n").split("\n\n")) {
        const data = block.split("\n").filter(l => l.startsWith("data:"))
          .map(l => l.slice(5).trim()).join("\n");
        if (!data) continue;
        try { const m = JSON.parse(data); if ("id" in payload && m.id === payload.id) return m; } catch {}
      }
      try { const m = JSON.parse(raw); if ("id" in payload && m.id === payload.id) return m; } catch {}
      return null;
    } finally {
      clearTimeout(timer);
    }
  }
  async hello(group: string, handle: string, seat?: string) {
    this.session = null; // re-handshake after any failure
    const r = await this.post({ jsonrpc: "2.0", id: ++this.rpcId, method: "initialize",
      params: { protocolVersion: MCP_PROTOCOL_VERSION, capabilities: {},
        clientInfo: { name: "pi-chorux-ear", version: "0.2.0" } } });
    if (!r || r.error) throw new Error(`chorux-ear: initialize failed (${r?.error?.message ?? "no reply"})`);
    await this.post({ jsonrpc: "2.0", method: "notifications/initialized" });
    // docs/08 ARRIVE act (L5 reflexive formation): ensures the group exists
    // after a server restart and seats our handle in pulse.occupants.
    // seatSession rides every join: on a reconnect it REVIVES this seat's nick
    // instead of being refused as a new lineage (docs/02, the suffix-churn cure).
    const j = await this.post({ jsonrpc: "2.0", id: ++this.rpcId, method: "tools/call",
      params: { name: "join", arguments: seat ? { group, handle, seatSession: seat } : { group, handle } } });
    if (!j || j.error) {
      throw new Error(`chorux-ear: join failed (${j?.error?.message ?? "no reply"})`);
    }
    if (j.result?.isError) {
      const detail = j.result?.content?.[0]?.text ?? "join refused";
      throw new Error(`chorux-ear: join refused: ${detail}`);
    }
  }
  async pulse(group: string): Promise<any> {
    const r = await this.post({ jsonrpc: "2.0", id: ++this.rpcId, method: "tools/call",
      params: { name: "pulse", arguments: { group } } });
    if (!r || r.error) throw new Error(`chorux-ear: pulse failed (${r?.error?.message ?? "no reply"})`);
    if (r.result?.isError) {
      const detail = r.result?.content?.[0]?.text ?? "pulse refused";
      throw new Error(`chorux-ear: pulse refused: ${detail}`);
    }
    if (!r?.result?.content?.[0]?.text) throw new Error("chorux-ear: pulse failed");
    return JSON.parse(r.result.content[0].text);
  }
  async close(): Promise<void> {
    const sid = this.session;
    if (!sid) return;
    this.session = null;
    const ac = new AbortController();
    const timer = setTimeout(() => ac.abort(), 5_000);
    try {
      await fetch(this.base + "/mcp", {
        method: "DELETE",
        headers: { accept: "application/json, text/event-stream", "mcp-session-id": sid },
        signal: ac.signal,
      });
    } catch {
      // best-effort seat release on shutdown
    } finally {
      clearTimeout(timer);
    }
  }
}

function readCursor(cursorPath: string): string {
  if (existsSync(cursorPath)) return readFileSync(cursorPath, "utf8").trim();
  if (existsSync(LEGACY_CURSOR_PATH)) return readFileSync(LEGACY_CURSOR_PATH, "utf8").trim();
  return "";
}

export default function (pi: ExtensionAPI) {
  const conf = loadConf();
  // one durable id per seat: every reconnect revives THIS seat (docs/02)
  const seat = seatSession(homedir(), conf.group, conf.handle);
  const mcp = new Mcp(conf.url);
  let ready = false;

  pi.on("session_start", async (_e: any, ctx: any) => {
    if (ready) return;
    ready = true;
    ctx.ui.setStatus("chorux-ear", `ear: ${conf.group}/@${conf.handle} @ ${conf.everyMs}ms`);

    const initialCursor = readCursor(conf.cursorPath);
    const seenKeys = new Set<string>();
    let inFlight = false;

    const tick = async () => {
      if (inFlight) return;
      inFlight = true;
      try {
        const cursor = readCursor(conf.cursorPath);
        const p = await mcp.pulse(conf.group);
        let newest = cursor;
        for (const say of p.recent ?? []) {
          const at: string = say.at ?? "";
          if (!at) continue;
          if (initialCursor && at <= initialCursor) continue;
          if (cursor && at < cursor) continue;
          const text: string = say.text ?? "";
          const dedupKey = `${at}\0${say.handle ?? ""}\0${text.slice(0, 64)}`;
          if (seenKeys.has(dedupKey)) continue;
          seenKeys.add(dedupKey);
          if (seenKeys.size > MAX_SEEN_KEYS) {
            for (const k of seenKeys) {
              seenKeys.delete(k);
              if (seenKeys.size <= MAX_SEEN_KEYS / 2) break;
            }
          }
          if (at > newest) newest = at;
          if (say.handle === conf.handle) continue; // self-skip (docs/09 rule 1): my own lines never ring my own bell
          if (!ringsGate(text, conf.handle)) continue;
          await pi.sendMessage(
            { customType: "chorux-ear",
              content: `[chorux/${say.handle} ${at.slice(11, 19)}] ${text}`,
              display: true },
            { deliverAs: "steer", triggerTurn: true });
        }
        if (newest !== cursor) writeFileSync(conf.cursorPath, newest);
      } catch (err) {
        // the ear must never kill the session — retry dance next interval
        try { await mcp.hello(conf.group, conf.handle, seat); } catch (e) {
          console.error(`chorux-ear: reconnect failed: ${e instanceof Error ? e.message : String(e)}`);
        }
      } finally {
        inFlight = false;
      }
    };

    mcp.hello(conf.group, conf.handle, seat)
      .catch((e) => {
        console.error(`chorux-ear: initial hello failed: ${e instanceof Error ? e.message : String(e)}`);
      })
      .finally(() => {
        const timer = setInterval(tick, conf.everyMs);
        pi.on("session_shutdown", async () => {
          clearInterval(timer);
          await mcp.close();
        }); // /reload must not stack zombie pollers and must release held seats
      });
  });
}
