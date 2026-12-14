/*
 * @chorux/vocab — zero-dependency client-side vocabulary, marker, Layer-0 v1.1
 * microformat parser, and Layer-1 state-spine / 2x2 gate reconciliation library.
 *
 * Design law (docs/01, docs/12, docs/13): payloads stay opaque in the room
 * daemon (L2). Every convention here is strictly client-side decoration over
 * ordinary Chorux `say` / `occupant` records — never a core rule, never an
 * interlingua toll gate.
 */

export const VERDICT_STATES = Object.freeze([
  "pass",
  "fail",
  "inconclusive",
  "unattested",
  "go",
  "conditional",
  "blocked",
  "defect",
  "refused",
]);

export const PASSING_VERDICTS = Object.freeze(["pass", "go", "conditional"]);

export const L0_ID = /^[a-z0-9-]+$/;

export const L0_ISO =
  /^\d{4}-\d{2}-\d{2}(T\d{2}:\d{2}(:\d{2}(\.\d{1,9})?)?(Z|[+-]\d{2}:\d{2})?)?$/;

export const CLASS_GLYPH = Object.freeze({
  paw: "🐾",
  human: "🐾",
  agent: "🧠",
  orch: "⚙️",
});

export const GENERIC_MARKER_GLOSS =
  "a lifted marker the room carries without parsing (L14) — meaning lives with whoever wrote it; tap to group the wall by it";

/**
 * Extract the family prefix (`"family:"`) from a marker like `"thr:abc"` or `"card:123"`.
 * Returns `""` when the marker has no colon prefix.
 */
export function familyOf(marker) {
  if (typeof marker !== "string") return "";
  const i = marker.indexOf(":");
  return i > 0 ? marker.slice(0, i + 1) : "";
}

/**
 * Parse a glossary declaration say (`[[gloss:<family>]] <definition>`) from a
 * vocabulary canon room (docs/13). Returns `{ family, gloss, author, at }` or `null`.
 */
export function parseGlossSay(say) {
  if (!say || typeof say.text !== "string") return null;
  const m = say.text.match(/\[\[gloss:([^\]]+)\]\]\s*(.+)/);
  if (!m) return null;
  return {
    family: m[1],
    gloss: m[2].trim(),
    author: say.handle || "",
    at: say.at || "",
  };
}

/**
 * Apply one say to a `Map<string, GlossEntry[]>` glossary.
 * Per-author declarations supersede earlier ones by the same author; contested
 * families preserve all authors' declarations for attributed display.
 */
export function applyGlossSay(glossary, say) {
  const decl = parseGlossSay(say);
  if (!decl) return false;
  const entry = { gloss: decl.gloss, author: decl.author, at: decl.at };
  const list = glossary.get(decl.family) || [];
  const same = list.findIndex((d) => d.author === entry.author);
  if (same >= 0) list[same] = entry;
  else list.push(entry);
  glossary.set(decl.family, list);
  return true;
}

/**
 * Build a glossary `Map<string, GlossEntry[]>` from a vocabulary room's recent says.
 */
export function buildGlossary(says) {
  const glossary = new Map();
  for (const s of Array.isArray(says) ? says : []) {
    applyGlossSay(glossary, s);
  }
  return glossary;
}

/**
 * Build the attributed tooltip title for a lifted marker using an optional glossary Map.
 */
export function glossTitle(marker, glossary) {
  let t = GENERIC_MARKER_GLOSS;
  const entries = glossary && typeof glossary.get === "function"
    ? glossary.get(familyOf(marker)) || []
    : [];
  for (const d of entries) {
    t += `\n"${d.gloss}" — as declared by @${d.author}, ${(d.at || "").slice(0, 10)}`;
  }
  return t;
}

/**
 * Deterministic HSL hue (0..359) for any format/marker family string.
 * No hardcoded registry required.
 */
export function hueOf(family) {
  let h = 0;
  for (const c of String(family || "")) {
    h = (h * 31 + c.charCodeAt(0)) >>> 0;
  }
  return h % 360;
}

/**
 * Tokenize raw say text into plain text, `[[marker]]`, and `@mention` segments.
 * Preserves whitespace verbatim. Broadcast mentions (`@all`, `@broadcast`) and
 * self-mentions (`me`) are classified via `role`.
 */
export function tokenizeText(text, me = "") {
  const src = String(text || "");
  const re = /\[\[([^\[\]]+?)\]\]|(^|\s)@([A-Za-z0-9_\/-]+)/g;
  const tokens = [];
  let last = 0;
  let m;
  while ((m = re.exec(src))) {
    if (m.index > last) {
      tokens.push({ type: "text", value: src.slice(last, m.index) });
    }
    if (m[1] != null) {
      tokens.push({
        type: "marker",
        marker: m[1],
        family: familyOf(m[1]),
        raw: `[[${m[1]}]]`,
      });
    } else {
      if (m[2]) tokens.push({ type: "text", value: m[2] });
      const handle = m[3];
      const role =
        handle === "all" || handle === "broadcast"
          ? "broadcast"
          : me && handle === me
            ? "self"
            : "peer";
      tokens.push({ type: "mention", handle, role, raw: `@${handle}` });
    }
    last = re.lastIndex;
  }
  if (last < src.length) {
    tokens.push({ type: "text", value: src.slice(last) });
  }
  return tokens;
}

/**
 * Resolve an occupant's agent class badge (`{ name, glyph }` or `null`) from
 * `occupant.formats` (`class#<name>`), falling back to recent `says` by the same
 * handle and finally `occupant.agentKind` (`unclassified` stays `null`).
 */
export function classOf(occupant, says = []) {
  if (!occupant) return null;
  const labelled = (list) =>
    (list || []).find((f) => typeof f === "string" && f.startsWith("class#") && f.length > 6);
  let f = labelled(occupant.formats);
  if (!f && Array.isArray(says)) {
    for (let i = says.length - 1; i >= 0 && !f; i--) {
      const s = says[i];
      if (s && s.handle === occupant.handle) f = labelled(s.formats);
    }
  }
  if (f) {
    const name = f.slice(6);
    return { name, glyph: CLASS_GLYPH[name] || "▫️" };
  }
  if (occupant.agentKind === "unclassified") return null;
  if (occupant.agentKind) {
    return {
      name: occupant.agentKind,
      glyph: occupant.agentKind === "service-agent" ? "⚙️" : "🧠",
    };
  }
  return null;
}

/**
 * Parse a Layer-0 v1.1 `gate#<id>:<open|closed>:<since-iso>` label.
 * Colons inside the ISO-8601 timestamp are preserved intact.
 */
export function parseGateLabel(label) {
  if (typeof label !== "string" || !label.startsWith("gate#")) return null;
  const rest = label.slice(5);
  const c1 = rest.indexOf(":");
  if (c1 <= 0) return null;
  const c2 = rest.indexOf(":", c1 + 1);
  if (c2 <= c1 + 1) return null;
  const id = rest.slice(0, c1);
  const state = rest.slice(c1 + 1, c2);
  const since = rest.slice(c2 + 1);
  if (!L0_ID.test(id)) return null;
  if (state !== "open" && state !== "closed") return null;
  if (!L0_ISO.test(since)) return null;
  const sinceMs = Date.parse(since);
  if (!Number.isFinite(sinceMs)) return null;
  return { id, state, since, sinceMs };
}

/**
 * Parse a `formats[]` array according to the Layer-0 v1.1 grammar (docs/12).
 * Singular fields use last-valid-label-wins; malformed `gate#` tokens are
 * collected loudly in `unparseableGates` rather than silently dropped.
 */
export function parseLayer0Formats(formats) {
  const out = {
    receipt: null,
    subject: null,
    verdict: null,
    gate: null,
    caps: [],
    blockedBy: [],
    lineage: null,
    unparseableGates: [],
  };
  for (const f of Array.isArray(formats) ? formats : []) {
    if (typeof f !== "string") continue;
    let m;
    if ((m = f.match(/^receipt#([a-z0-9]{6,16})$/))) {
      out.receipt = m[1];
    } else if ((m = f.match(/^subject#([a-z0-9-]+)$/))) {
      out.subject = m[1];
    } else if ((m = f.match(/^verdict#(.+)$/))) {
      if (VERDICT_STATES.includes(m[1])) out.verdict = m[1];
    } else if (f.startsWith("gate#")) {
      const g = parseGateLabel(f);
      if (g) out.gate = g;
      else out.unparseableGates.push(f);
    } else if ((m = f.match(/^cap#([a-z0-9-]+)$/))) {
      if (!out.caps.includes(m[1])) out.caps.push(m[1]);
    } else if ((m = f.match(/^blocked-by#([a-z0-9-]+)$/))) {
      if (!out.blockedBy.includes(m[1])) out.blockedBy.push(m[1]);
    } else if ((m = f.match(/^LINEAGE=(\S+)$/))) {
      out.lineage = m[1];
    }
  }
  return out;
}

/**
 * Reconcile the Layer-1 gate × verdict 2×2 matrix (docs/12):
 * - `closed` + passing verdict (`pass`/`go`/`conditional`) -> `"SATISFIED"`
 * - `closed` + any other or missing verdict -> `"UNPROVEN"`
 * - `open` + (`verdict === "blocked"` or non-empty `blockedBy`) -> `"BLOCKED"`
 * - `open` otherwise -> `"PENDING"`
 * - anything else -> `"UNPARSEABLE"`
 */
export function reconcileGateStatus(gateState, verdict, blockedBy) {
  if (gateState === "closed") {
    return PASSING_VERDICTS.includes(verdict) ? "SATISFIED" : "UNPROVEN";
  }
  if (gateState === "open") {
    if (verdict === "blocked" || (Array.isArray(blockedBy) && blockedBy.length > 0)) {
      return "BLOCKED";
    }
    return "PENDING";
  }
  return "UNPARSEABLE";
}

/**
 * Humanize a non-negative duration in milliseconds (`"42s"`, `"5m"`, `"3h 12m"`, `"2d 4h"`).
 */
export function ageTextOf(ms) {
  const s = Math.max(0, Math.floor(ms / 1000));
  if (s < 60) return s + "s";
  const m = Math.floor(s / 60);
  if (m < 60) return m + "m";
  const h = Math.floor(m / 60);
  if (h < 24) return h + "h " + (m % 60) + "m";
  return Math.floor(h / 24) + "d " + (h % 24) + "h";
}

/**
 * Return a copy of `says` sorted oldest-first by ISO `at`, filtering entries without a `handle`.
 */
export function saysOldestFirst(says) {
  return (says || [])
    .filter((s) => s && s.handle)
    .slice()
    .sort((a, b) => String(a.at || "").localeCompare(String(b.at || "")));
}

/**
 * Reduce a room's says to `subject -> newest receipt-anchored state` with production-time age.
 */
export function reconcileStateSpine(says, nowMs = Date.now()) {
  const now = typeof nowMs === "number" ? nowMs : Date.now();
  const spine = {};
  for (const s of saysOldestFirst(says)) {
    const p = parseLayer0Formats(s.formats);
    if (!p.subject || !p.receipt) continue;
    const atMs = Date.parse(s.at || "");
    const aged = Number.isFinite(atMs);
    spine[p.subject] = {
      subject: p.subject,
      receipt: p.receipt,
      verdict: p.verdict,
      handle: s.handle,
      at: s.at || "",
      ageMs: aged ? Math.max(0, now - atMs) : null,
      ageText: aged ? ageTextOf(now - atMs) : "unknown",
    };
  }
  return spine;
}

/**
 * Reduce a room's says to `gateId -> reconciled aged gate record`.
 * Malformed `gate#` labels surface loudly under `"unparseable:<raw>"` with `status: "UNPARSEABLE"`.
 */
export function reduceAgedGates(says, nowMs = Date.now()) {
  const now = typeof nowMs === "number" ? nowMs : Date.now();
  const gates = {};
  for (const s of saysOldestFirst(says)) {
    const p = parseLayer0Formats(s.formats);
    for (const raw of p.unparseableGates) {
      gates["unparseable:" + raw] = {
        id: raw,
        raw,
        state: "unparseable",
        status: "UNPARSEABLE",
        since: null,
        sinceMs: null,
        verdict: p.verdict || null,
        blockedBy: [],
        handle: s.handle,
        at: s.at || "",
        ageMs: null,
        ageText: "unparseable",
      };
    }
    if (!p.gate) continue;
    const g = p.gate;
    const rec = gates[g.id] || { id: g.id, blockedBy: [] };
    rec.state = g.state;
    rec.since = g.since;
    rec.verdict = p.verdict || null;
    rec.handle = s.handle;
    rec.at = s.at || "";
    if (g.state === "closed") {
      rec.blockedBy = [];
    } else {
      for (const c of p.blockedBy) {
        if (!rec.blockedBy.includes(c)) rec.blockedBy.push(c);
      }
    }
    rec.ageMs = Math.max(0, now - g.sinceMs);
    rec.ageText = ageTextOf(now - g.sinceMs);
    rec.status = reconcileGateStatus(rec.state, rec.verdict, rec.blockedBy);
    gates[g.id] = rec;
  }
  return gates;
}

/**
 * Group room occupants by volunteered `LINEAGE=` (fallback: handle) with
 * aggregated capabilities, latest receipt, and proof-of-activity status:
 * `"exists-but-wrote-nothing"` | `"active"` | `"wrote-and-still-blocked"`.
 */
export function summarizeSeatActivity(occupants, says) {
  const ordered = saysOldestFirst(says);
  const byHandle = new Map();
  for (const s of ordered) {
    if (!byHandle.has(s.handle)) byHandle.set(s.handle, []);
    byHandle.get(s.handle).push(s);
  }
  const capsOf = (formats, into) => {
    for (const c of parseLayer0Formats(formats).caps) {
      if (!into.includes(c)) into.push(c);
    }
    return into;
  };
  const latestReceipt = (list) => {
    let r = null;
    for (const s of list) {
      const p = parseLayer0Formats(s.formats);
      if (p.receipt) r = { receipt: p.receipt, handle: s.handle, at: s.at || "" };
    }
    return r;
  };
  const statusOf = (list) => {
    if (!list.length) return "exists-but-wrote-nothing";
    for (const s of list) {
      const p = parseLayer0Formats(s.formats);
      if (p.verdict === "blocked" || p.blockedBy.length) return "wrote-and-still-blocked";
    }
    return "active";
  };
  const lineageOfSeat = (o, mine) => {
    const own = parseLayer0Formats(o.formats).lineage;
    if (own) return own;
    for (let i = mine.length - 1; i >= 0; i--) {
      const l = parseLayer0Formats(mine[i].formats).lineage;
      if (l) return l;
    }
    return null;
  };
  const groups = new Map();
  for (const o of occupants || []) {
    if (!o || !o.handle) continue;
    const mine = byHandle.get(o.handle) || [];
    const lineage = lineageOfSeat(o, mine);
    const key = lineage || o.handle;
    const member = {
      handle: o.handle,
      status: statusOf(mine),
      caps: capsOf(o.formats, []),
      receipt: latestReceipt(mine),
    };
    for (const s of mine) capsOf(s.formats, member.caps);
    let g = groups.get(key);
    if (!g) {
      g = {
        key,
        lineage,
        handles: [],
        caps: [],
        receipt: null,
        status: "exists-but-wrote-nothing",
        members: [],
      };
      groups.set(key, g);
    }
    g.handles.push(o.handle);
    g.members.push(member);
    for (const c of member.caps) if (!g.caps.includes(c)) g.caps.push(c);
    if (member.receipt && (!g.receipt || String(member.receipt.at) >= String(g.receipt.at))) {
      g.receipt = member.receipt;
    }
    if (member.status === "wrote-and-still-blocked") g.status = "wrote-and-still-blocked";
    else if (member.status === "active" && g.status === "exists-but-wrote-nothing") {
      g.status = "active";
    }
  }
  return Array.from(groups.values());
}

/**
 * Semantic display tone for a Layer-0 verdict (`"good"` | `"bad"` | `"warn"`).
 */
export function verdictTone(v) {
  if (v === "pass" || v === "go") return "good";
  if (v === "fail" || v === "defect" || v === "refused" || v === "blocked") return "bad";
  return "warn";
}

/**
 * Extract a Layer-0 v1.1 chip lookup descriptor (`{ kind, value, label }`) or `null`
 * if `label` is outside the grammar.
 */
export function l0ChipOf(label) {
  if (typeof label !== "string") return null;
  const p = parseLayer0Formats([label]);
  if (label.startsWith("receipt#") && p.receipt) return { kind: "receipt", value: p.receipt, label };
  if (label.startsWith("subject#") && p.subject) return { kind: "subject", value: p.subject, label };
  if (label.startsWith("verdict#") && p.verdict) return { kind: "verdict", value: p.verdict, label };
  if (label.startsWith("gate#") && p.gate) {
    return { kind: "gate", value: p.gate.id, label: "gate#" + p.gate.id };
  }
  if (label.startsWith("LINEAGE=") && p.lineage) return { kind: "LINEAGE", value: p.lineage, label };
  return null;
}

/**
 * Resolve the volunteered `LINEAGE=` for a handle across occupants and recent says.
 */
export function lineageOfHandle(handle, occupants = [], says = []) {
  for (const o of occupants || []) {
    if (o && o.handle === handle) {
      const l = parseLayer0Formats(o.formats).lineage;
      if (l) return l;
    }
  }
  for (let i = (says || []).length - 1; i >= 0; i--) {
    const s = says[i];
    if (s && s.handle === handle) {
      const l = parseLayer0Formats(s.formats).lineage;
      if (l) return l;
    }
  }
  return null;
}

/**
 * Test whether `say` matches a Layer-0 format filter (`{ kind, value }`).
 */
export function sayMatchesFilter(say, filter, occupants = [], says = []) {
  if (!filter) return true;
  const p = parseLayer0Formats(say && say.formats);
  switch (filter.kind) {
    case "receipt":
      return p.receipt === filter.value;
    case "subject":
      return p.subject === filter.value;
    case "verdict":
      return p.verdict === filter.value;
    case "gate":
      return !!p.gate && p.gate.id === filter.value;
    case "LINEAGE":
      return (
        p.lineage === filter.value ||
        lineageOfHandle(say && say.handle, occupants, says) === filter.value
      );
    default:
      return true;
  }
}

/**
 * Match a wall-text `sayTo` acknowledgement (`@<me> ... <probeId>`) against a
 * list/set/object of outstanding probe IDs.
 */
export function ackOf(say, me, probeIds) {
  if (!say || !me || say.handle === me || !(say.text || "").includes("@" + me)) return "";
  const ids = Array.isArray(probeIds)
    ? probeIds
    : probeIds instanceof Set
      ? Array.from(probeIds)
      : probeIds && typeof probeIds === "object"
        ? Object.keys(probeIds)
        : [];
  return ids.find((id) => say.text.includes(id)) || "";
}
