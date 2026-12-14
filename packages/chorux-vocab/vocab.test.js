import test from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";
import vm from "node:vm";
import { fileURLToPath } from "node:url";

import * as vocab from "./index.js";

const __dirname = path.dirname(fileURLToPath(import.meta.url));

test("glossary: parses [[gloss:family]] declarations, supersedes per-author, keeps contested authors", () => {
  const g = vocab.buildGlossary([
    { handle: "alice", at: "2026-12-01T10:00:00Z", text: "[[gloss:thr:]] conversation thread" },
    { handle: "bob", at: "2026-12-01T11:00:00Z", text: "[[gloss:thr:]] workstream thread" },
    { handle: "alice", at: "2026-12-02T12:00:00Z", text: "[[gloss:thr:]] updated thread gloss" },
    { handle: "carol", at: "2026-12-02T13:00:00Z", text: "not a gloss line" },
  ]);

  assert.equal(vocab.familyOf("thr:42"), "thr:");
  assert.equal(vocab.familyOf("plain"), "");
  assert.equal(g.get("thr:").length, 2);
  assert.equal(g.get("thr:")[0].gloss, "updated thread gloss");
  assert.equal(g.get("thr:")[1].author, "bob");

  const title = vocab.glossTitle("thr:42", g);
  assert.match(title, /"updated thread gloss" — as declared by @alice, 2026-12-02/);
  assert.match(title, /"workstream thread" — as declared by @bob, 2026-12-01/);
});

test("tokenizeText: splits plain text, [[markers]], and @mentions with broadcast/self roles", () => {
  const toks = vocab.tokenizeText(
    "Hey @alice and @all check [[thr:9]] + @bob/ses_123!",
    "alice",
  );
  assert.deepEqual(toks, [
    { type: "text", value: "Hey" },
    { type: "text", value: " " },
    { type: "mention", handle: "alice", role: "self", raw: "@alice" },
    { type: "text", value: " and" },
    { type: "text", value: " " },
    { type: "mention", handle: "all", role: "broadcast", raw: "@all" },
    { type: "text", value: " check " },
    { type: "marker", marker: "thr:9", family: "thr:", raw: "[[thr:9]]" },
    { type: "text", value: " +" },
    { type: "text", value: " " },
    { type: "mention", handle: "bob/ses_123", role: "peer", raw: "@bob/ses_123" },
    { type: "text", value: "!" },
  ]);
});

test("hueOf & classOf: deterministic hues and class badge fallback order", () => {
  assert.equal(vocab.hueOf("verdict"), vocab.hueOf("verdict"));
  assert.ok(vocab.hueOf("verdict") >= 0 && vocab.hueOf("verdict") < 360);

  assert.deepEqual(
    vocab.classOf({ handle: "h1", formats: ["class#human"], agentKind: "session-agent" }),
    { name: "human", glyph: "🐾" },
  );
  assert.deepEqual(
    vocab.classOf(
      { handle: "a1", formats: [], agentKind: "unclassified" },
      [{ handle: "a1", formats: ["class#orch"] }],
    ),
    { name: "orch", glyph: "⚙️" },
  );
  assert.equal(
    vocab.classOf({ handle: "u1", formats: [], agentKind: "unclassified" }),
    null,
  );
  assert.deepEqual(
    vocab.classOf({ handle: "s1", formats: [], agentKind: "service-agent" }),
    { name: "service-agent", glyph: "⚙️" },
  );
});

test("Layer-0 v1.1 parsing & 2x2 gate x verdict reconciliation + loud UNPARSEABLE", () => {
  const parsed = vocab.parseLayer0Formats([
    "receipt#abc12345",
    "subject#core-ha",
    "verdict#pass",
    "verdict#invented-word",
    "gate#g-release:closed:2026-12-10T10:00:00Z",
    "gate#bad-gate:open:2026-12-10T10:00:00Zcap#oops",
    "cap#rust",
    "blocked-by#ci",
    "LINEAGE=team-core",
  ]);
  assert.equal(parsed.receipt, "abc12345");
  assert.equal(parsed.subject, "core-ha");
  assert.equal(parsed.verdict, "pass");
  assert.equal(parsed.gate.id, "g-release");
  assert.equal(parsed.gate.state, "closed");
  assert.deepEqual(parsed.caps, ["rust"]);
  assert.deepEqual(parsed.blockedBy, ["ci"]);
  assert.equal(parsed.lineage, "team-core");
  assert.deepEqual(parsed.unparseableGates, [
    "gate#bad-gate:open:2026-12-10T10:00:00Zcap#oops",
  ]);

  assert.equal(vocab.reconcileGateStatus("closed", "pass", []), "SATISFIED");
  assert.equal(vocab.reconcileGateStatus("closed", "go", []), "SATISFIED");
  assert.equal(vocab.reconcileGateStatus("closed", "conditional", []), "SATISFIED");
  assert.equal(vocab.reconcileGateStatus("closed", "fail", []), "UNPROVEN");
  assert.equal(vocab.reconcileGateStatus("closed", null, []), "UNPROVEN");
  assert.equal(vocab.reconcileGateStatus("open", "blocked", []), "BLOCKED");
  assert.equal(vocab.reconcileGateStatus("open", null, ["ci"]), "BLOCKED");
  assert.equal(vocab.reconcileGateStatus("open", null, []), "PENDING");
  assert.equal(vocab.reconcileGateStatus("weird", null, []), "UNPARSEABLE");
});

test("reconcileStateSpine, reduceAgedGates, summarizeSeatActivity, filters, and ackOf", () => {
  const now = Date.parse("2026-12-13T12:00:00Z");
  const says = [
    {
      handle: "builder-1",
      at: "2026-12-13T10:00:00Z",
      formats: [
        "LINEAGE=team-a",
        "cap#rust",
        "subject#ear",
        "receipt#1111aaaa",
        "verdict#conditional",
        "gate#g1:open:2026-12-13T09:00:00Z",
        "blocked-by#review",
      ],
    },
    {
      handle: "builder-1",
      at: "2026-12-13T11:30:00Z",
      formats: [
        "subject#ear",
        "receipt#2222bbbb",
        "verdict#pass",
        "gate#g1:closed:2026-12-13T09:00:00Z",
      ],
    },
    {
      handle: "peer",
      at: "2026-12-13T11:45:00Z",
      text: "@me ack prb999",
      formats: [],
    },
  ];
  const occupants = [
    { handle: "builder-1", formats: ["LINEAGE=team-a", "cap#kotlin"] },
    { handle: "lurker-1", formats: [] },
  ];

  const spine = vocab.reconcileStateSpine(says, now);
  assert.equal(spine.ear.receipt, "2222bbbb");
  assert.equal(spine.ear.verdict, "pass");
  assert.equal(spine.ear.ageText, "30m");

  const gates = vocab.reduceAgedGates(says, now);
  assert.equal(gates.g1.status, "SATISFIED");
  assert.deepEqual(gates.g1.blockedBy, []);
  assert.equal(gates.g1.ageText, "3h 0m");

  const activity = vocab.summarizeSeatActivity(occupants, says);
  const teamA = activity.find((g) => g.key === "team-a");
  assert.equal(teamA.status, "wrote-and-still-blocked");
  assert.deepEqual(teamA.caps.sort(), ["kotlin", "rust"]);
  assert.equal(teamA.receipt.receipt, "2222bbbb");

  const lurker = activity.find((g) => g.key === "lurker-1");
  assert.equal(lurker.status, "exists-but-wrote-nothing");

  assert.equal(
    vocab.sayMatchesFilter(says[1], { kind: "LINEAGE", value: "team-a" }, occupants, says),
    true,
  );
  assert.equal(vocab.ackOf(says[2], "me", { prb999: true }), "prb999");
});

test("parity: @chorux/vocab matches paw/paw.html pure functions identically", () => {
  const pawHtmlPath = path.resolve(__dirname, "../../paw/paw.html");
  if (!fs.existsSync(pawHtmlPath)) return; // standalone install outside monorepo

  const html = fs.readFileSync(pawHtmlPath, "utf8");
  const open = html.indexOf("<script");
  const start = html.indexOf(">", open) + 1;
  const close = html.lastIndexOf("</script>");
  const body =
    html.slice(start, close) +
    "\nmodule.exports = { parseLayer0Formats, reconcileGateStatus, reconcileStateSpine, reduceAgedGates, summarizeSeatActivity, hueOf, l0ChipOf };\n";

  const noop = () => {};
  const fakeEl = () => ({
    style: {},
    className: "",
    textContent: "",
    title: "",
    hidden: false,
    value: "",
    children: [],
    append: noop,
    appendChild: noop,
    replaceChildren: noop,
    addEventListener: noop,
    setAttribute: noop,
    remove: noop,
    focus: noop,
    select: noop,
    classList: { add: noop, remove: noop, toggle: noop },
    dataset: {},
    querySelector: () => fakeEl(),
    querySelectorAll: () => [],
  });
  const sandbox = {
    module: { exports: {} },
    location: { search: "", hash: "", origin: "http://127.0.0.1", pathname: "/" },
    localStorage: { getItem: () => null, setItem: noop },
    document: {
      getElementById: fakeEl,
      createElement: fakeEl,
      createTextNode: (t) => t,
      addEventListener: noop,
    },
    addEventListener: noop,
    setInterval: () => 0,
    setTimeout: () => 0,
    clearTimeout: noop,
    fetch: () => Promise.resolve({ ok: false, json: async () => ({}) }),
    crypto: globalThis.crypto,
    EventSource: function () { return { close: noop, addEventListener: noop }; },
    navigator: { clipboard: { writeText: () => Promise.resolve() } },
    URLSearchParams,
    Map,
    Set,
    Date,
    Math,
    Object,
    Array,
    Number,
    String,
    RegExp,
    JSON,
    console,
  };
  vm.runInNewContext(body, sandbox);
  const paw = sandbox.module.exports;

  const sampleFormats = [
    "receipt#deadbeef",
    "subject#sync",
    "verdict#conditional",
    "gate#g-1:closed:2026-12-10T01:02:03Z",
    "gate#broken:open:not-iso",
    "cap#rust",
    "blocked-by#ops",
    "LINEAGE=alpha",
  ];
  const plain = (v) => JSON.parse(JSON.stringify(v));
  assert.deepEqual(
    plain(vocab.parseLayer0Formats(sampleFormats)),
    plain(paw.parseLayer0Formats(sampleFormats)),
  );
  for (const st of ["open", "closed", "bad"]) {
    for (const v of [null, "pass", "go", "conditional", "fail", "blocked"]) {
      assert.equal(
        vocab.reconcileGateStatus(st, v, []),
        paw.reconcileGateStatus(st, v, []),
      );
      assert.equal(
        vocab.reconcileGateStatus(st, v, ["x"]),
        paw.reconcileGateStatus(st, v, ["x"]),
      );
    }
  }
  for (const fam of ["verdict", "subject", "gate", "thr:", "custom-family"]) {
    assert.equal(vocab.hueOf(fam), paw.hueOf(fam));
  }
  for (const lbl of sampleFormats) {
    assert.deepEqual(plain(vocab.l0ChipOf(lbl)), plain(paw.l0ChipOf(lbl)));
  }
});
