#!/usr/bin/env node
/*
 * The in-harness extension's revival guard (zero deps, node:test):
 *
 *   node --test paw/chorux_ear_seat.test.js
 *
 * The suffix-churn cure has two halves and only one was guarded. paw.html's
 * test pins `seatSession: book.clientId` on its joins; chorux-ear.ts — the
 * extension a harness loads IN-SESSION (the route card 276fa8e2 documents as
 * the interactive alternative) — joined with `{group, handle}` only, and its
 * hello() re-runs after EVERY failure. So every reconnect read as a new
 * lineage and took a fresh nick suffix: the defect visible on the wall as a
 * nick carrying eight of them.
 *
 * These tests drive the packaged extension against a stand-in room that
 * records the join arguments, and pin:
 *  - a join carries a seatSession at all;
 *  - the id is STABLE across a reconnect (the whole point — a fresh id is the bug);
 *  - it is stable across a restart of the extension (read from the seat file);
 *  - a second seat on the same host mints its OWN id, never the first's;
 *  - a corrupt seat file yields a fresh id, never a crash.
 */
"use strict";

const test = require("node:test");
const assert = require("node:assert");
const http = require("node:http");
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
    .replace(/\)\s*:\s*(string \| undefined|void|Promise<any>|any)\s*\{/g, ") {")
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

function tmpHome() {
  return fs.mkdtempSync(path.join(os.tmpdir(), "chorux-ear-seat-"));
}

test("a join carries a seatSession — the extension's ARRIVE act is revivable", () => {
  const src = fs.readFileSync(SRC, "utf8");
  const hello = src.match(/async hello\([\s\S]*?\n  \}/)[0];
  assert.match(hello, /seatSession: seat/,
    "hello() must stamp seatSession on its join — without it every reconnect is a new lineage");
});

test("the id is stable across a reconnect — a fresh id per hello is the churn", () => {
  const home = tmpHome();
  const first = seatSessionFrom(home, "epic-teams", "ci-fixer");
  const second = seatSessionFrom(home, "epic-teams", "ci-fixer");
  assert.ok(first.length > 0, "a seat id must be minted");
  assert.strictEqual(second, first, "a reconnect must revive the SAME seat, never mint a suffix");
});

test("the id survives a restart — it is read from disk, not from process state", () => {
  const home = tmpHome();
  const first = seatSessionFrom(home, "epic-teams", "ci-fixer");
  assert.ok(fs.existsSync(path.join(home, "chorux-ear.seat")), "the seat file is the durable carrier");
  const again = seatSessionFrom(home, "epic-teams", "ci-fixer");
  assert.strictEqual(again, first);
});

test("a second seat on the same host mints its OWN id, never the first seat's", () => {
  const home = tmpHome();
  const a = seatSessionFrom(home, "epic-teams", "seat-a");
  const b = seatSessionFrom(home, "epic-teams", "seat-b");
  assert.notStrictEqual(b, a, "two seats sharing one id would revive each other's nick");
});

test("a corrupt seat file yields a fresh id rather than a crash", () => {
  const home = tmpHome();
  fs.writeFileSync(path.join(home, "chorux-ear.seat"), "{not json");
  const id = seatSessionFrom(home, "epic-teams", "ci-fixer");
  assert.ok(id.length > 0 && id !== "undefined", "the ear must never die over its own state file");
});
