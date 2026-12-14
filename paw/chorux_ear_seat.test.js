#!/usr/bin/env node
/*
 * The in-harness extension's revival guard (zero deps, node:test):
 *
 *   node --test paw/chorux_ear_seat.test.js
 *
 * Pins:
 *  - a join carries a seatSession and checks join refusals;
 *  - the id is STABLE across a reconnect;
 *  - it is stable across a restart of the extension (read from per-seat file);
 *  - a second seat on the same host mints its OWN id AND does NOT clobber seat A's file;
 *  - a corrupt seat file yields a fresh id, never a crash;
 *  - tick has an in-flight lock and fetch timeout, and session_shutdown sends DELETE /mcp.
 */
"use strict";

const test = require("node:test");
const assert = require("node:assert");
const { createHash } = require("node:crypto");
const fs = require("node:fs");
const os = require("node:os");
const path = require("node:path");
const { execFileSync } = require("node:child_process");

const SRC = path.join(__dirname, "chorux-ear.ts");

/** Strip the TS that plain node cannot parse, keeping the logic byte-identical. */
function loadableSource() {
  return fs.readFileSync(SRC, "utf8")
    .replace(/^import type .*$/m, "")
    .replace(/interface Conf \{[^}]*\}/g, "")
    .replace(/(\w+)\s*:\s*(string|number|boolean)(\s*=)?/g, "$1$3")
    .replace(/\)\s*:\s*(string \| undefined|void|Promise<any>|Promise<void>|any)\s*\{/g, ") {")
    .replace(/as any/g, "");
}

/** Run a snippet against the real seatSession() extracted from the extension. */
function seatSessionFrom(dir, group, handle) {
  const fn = loadableSource().match(/function seatSession\([\s\S]*?\n\}/)[0];
  const prelude = [
    'const { createHash } = require("node:crypto");',
    'const { readFileSync, writeFileSync, existsSync } = require("node:fs");',
    'const { join } = require("node:path");',
    fn,
  ].join("\n");
  const script = `${prelude}\nprocess.stdout.write(String(seatSession(${JSON.stringify(dir)}, ${JSON.stringify(group)}, ${JSON.stringify(handle)})));`;
  return execFileSync(process.execPath, ["-e", script], { encoding: "utf8" });
}

function seatFileFor(home, group, handle) {
  const seatHash = createHash("sha256").update(`${group}\0${handle}`).digest("hex").slice(0, 12);
  return path.join(home, `chorux-ear.${seatHash}.seat`);
}

function tmpHome(t) {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "chorux-ear-seat-"));
  t.after(() => fs.rmSync(dir, { recursive: true, force: true }));
  return dir;
}

test("a join carries a seatSession and checks refusals — the extension's ARRIVE act is revivable", () => {
  const src = fs.readFileSync(SRC, "utf8");
  const hello = src.match(/async hello\([\s\S]*?\n  \}/)[0];
  assert.match(hello, /seatSession: seat/,
    "hello() must stamp seatSession on its join — without it every reconnect is a new lineage");
  assert.match(hello, /j\.result\?\.isError/,
    "hello() must check join refusals rather than ignoring isError");
  assert.match(src, /method:\s*"DELETE"/,
    "extension must send DELETE /mcp on shutdown to release seats");
  assert.match(src, /if \(inFlight\) return;/,
    "tick must guard against overlapping in-flight polls");
  assert.match(src, /AbortController/,
    "Mcp.post must enforce a fetch timeout");
});

test("the id is stable across a reconnect — a fresh id per hello is the churn", (t) => {
  const home = tmpHome(t);
  const first = seatSessionFrom(home, "epic-teams", "ci-fixer");
  const second = seatSessionFrom(home, "epic-teams", "ci-fixer");
  assert.ok(first.length > 0, "a seat id must be minted");
  assert.strictEqual(second, first, "a reconnect must revive the SAME seat, never mint a suffix");
});

test("the id survives a restart — it is read from disk, not from process state", (t) => {
  const home = tmpHome(t);
  const first = seatSessionFrom(home, "epic-teams", "ci-fixer");
  assert.ok(fs.existsSync(seatFileFor(home, "epic-teams", "ci-fixer")),
    "the per-seat file is the durable carrier");
  const again = seatSessionFrom(home, "epic-teams", "ci-fixer");
  assert.strictEqual(again, first);
});

test("a second seat on the same host mints its OWN id and never clobbers the first seat", (t) => {
  const home = tmpHome(t);
  const a1 = seatSessionFrom(home, "epic-teams", "seat-a");
  const b1 = seatSessionFrom(home, "epic-teams", "seat-b");
  assert.notStrictEqual(b1, a1, "two seats sharing one id would revive each other's nick");
  const a2 = seatSessionFrom(home, "epic-teams", "seat-a");
  const b2 = seatSessionFrom(home, "epic-teams", "seat-b");
  assert.strictEqual(a2, a1, "creating seat-b must NOT overwrite seat-a's durable id");
  assert.strictEqual(b2, b1, "re-reading seat-a must NOT overwrite seat-b's durable id");
});

test("a corrupt seat file yields a fresh id rather than a crash", (t) => {
  const home = tmpHome(t);
  fs.writeFileSync(seatFileFor(home, "epic-teams", "ci-fixer"), "{not json");
  const id = seatSessionFrom(home, "epic-teams", "ci-fixer");
  assert.ok(id.length > 0 && id !== "undefined", "the ear must never die over its own state file");
});
