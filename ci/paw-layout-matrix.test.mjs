import test from "node:test";
import assert from "node:assert/strict";
import { classifyViewport, VIEWPORTS, parseTargets } from "./paw-layout-matrix.mjs";

/* Negative control: a clamped emulated viewport MUST fail loudly, never pass as layout truth. */
test("clamped viewport fails loudly with a named binding problem", () => {
  const verdict = classifyViewport({ document: { innerWidth: 583, innerHeight: 1290, scrollWidth: 583, bodyScrollWidth: 583, scrollHeight: 1262 },
    regions: {}, rects: {}, offenders: [],
    viewportBinding: { requestedWidth: 390, requestedHeight: 844, layoutWidth: 583, layoutHeight: 1290, innerWidth: 583, innerHeight: 1290, bound: false, widthMatches: false } });
  assert.equal(verdict.status, "failed");
  assert.ok(verdict.problems.some(p => p.startsWith("viewport did not bind: layout viewport 583x1290 != requested 390x844")), verdict.problems.join("; "));
});

/* A layout viewport bound but invisible to media queries is still a failed bind. */
test("bound layout width that media queries cannot see fails loudly", () => {
  const verdict = classifyViewport({ document: { innerWidth: 390, innerHeight: 844, scrollWidth: 390, bodyScrollWidth: 390, scrollHeight: 800 },
    regions: {}, rects: {}, offenders: [],
    viewportBinding: { requestedWidth: 390, requestedHeight: 844, layoutWidth: 390, layoutHeight: 844, innerWidth: 390, innerHeight: 844, bound: true, widthMatches: false } });
  assert.equal(verdict.status, "failed");
  assert.ok(verdict.problems.some(p => p.includes("media queries do not see the requested width")), verdict.problems.join("; "));
});

/* Regression guard: under multi-tab emulation window.innerWidth can read stale
 * while the layout viewport is correctly bound — the binding proof must be
 * the CSS layout viewport + media query, never window.innerWidth. */
test("stale innerWidth with bound layout viewport passes and is recorded", () => {
  const verdict = classifyViewport({ document: { innerWidth: 596, innerHeight: 1290, scrollWidth: 596, bodyScrollWidth: 596, scrollHeight: 1290 },
    regions: {}, rects: {}, offenders: [],
    viewportBinding: { requestedWidth: 390, requestedHeight: 844, layoutWidth: 390, layoutHeight: 844, innerWidth: 596, innerHeight: 1290, bound: true, widthMatches: true } });
  assert.equal(verdict.status, "passed");
});

test("bound viewport with clean sample passes", () => {
  const verdict = classifyViewport({ document: { innerWidth: 390, innerHeight: 844, scrollWidth: 390, bodyScrollWidth: 390, scrollHeight: 800 },
    regions: {}, rects: {}, offenders: [],
    viewportBinding: { requestedWidth: 390, requestedHeight: 844, layoutWidth: 390, layoutHeight: 844, innerWidth: 390, innerHeight: 844, bound: true, widthMatches: true } });
  assert.equal(verdict.status, "passed");
});

/* display:contents wrappers (#rooms, #occ) own no box by design: presence, never geometry. */
test("display:contents region is judged by presence, not geometry", () => {
  const verdict = classifyViewport({ document: { innerWidth: 1280, innerHeight: 900, scrollWidth: 1280, bodyScrollWidth: 1280, scrollHeight: 900 },
    regions: { rooms: { present: true, width: 0, height: 0, usable: false, contentsLayout: true } }, rects: {}, offenders: [], viewportBinding: null });
  assert.equal(verdict.status, "passed");
  assert.equal(verdict.present.rooms.contentsLayout, true);
});

/* Rail-ribbon children are clipped+scrolled by design: recorded, never counted as document overflow. */
test("rail-clipped region is recorded, not failed", () => {
  const verdict = classifyViewport({ document: { innerWidth: 834, innerHeight: 1112, scrollWidth: 834, bodyScrollWidth: 834, scrollHeight: 1112 },
    regions: { whispers: { present: true, width: 288, height: 24, left: 1058, top: 90, usable: true, insideRail: true, horizontallyInsideDocument: false, scrollWidth: 288, clientWidth: 288, scrollsHorizontallySelf: false } },
    rects: {}, offenders: [], viewportBinding: { requestedWidth: 834, requestedHeight: 1112, layoutWidth: 834, layoutHeight: 1112, innerWidth: 834, innerHeight: 1112, bound: true, widthMatches: true } });
  assert.equal(verdict.status, "passed");
  assert.equal(verdict.present.whispers.insideRail, true);
});

/* Form inputs scroll their value by design; the fact is recorded, not a clipped-UI failure. */
test("input value scroll is recorded, not failed", () => {
  const verdict = classifyViewport({ document: { innerWidth: 1280, innerHeight: 900, scrollWidth: 1280, bodyScrollWidth: 1280, scrollHeight: 900 },
    regions: { nameField: { present: true, width: 142, height: 20, left: 40, top: 40, usable: true, horizontallyInsideDocument: true, isFormControl: true, scrollWidth: 159, clientWidth: 142, scrollsHorizontallySelf: false } },
    rects: {}, offenders: [], viewportBinding: { requestedWidth: 1280, requestedHeight: 900, layoutWidth: 1280, layoutHeight: 900, innerWidth: 1280, innerHeight: 900, bound: true, widthMatches: true } });
  assert.equal(verdict.status, "passed");
  assert.equal(verdict.present.nameField.valueScrolls, true);
});

/* Genuine defects still fail: document overflow, unclipped spill, missing region, unclipped clip. */
test("genuine overflow still fails", () => {
  const verdict = classifyViewport({ document: { innerWidth: 390, innerHeight: 844, scrollWidth: 596, bodyScrollWidth: 596, scrollHeight: 844 },
    regions: { wall: { present: true, width: 400, height: 500, left: 24, top: 80, usable: true, horizontallyInsideDocument: false, scrollWidth: 400, clientWidth: 400, scrollsHorizontallySelf: false },
      side: { present: true, width: 300, height: 500, left: 24, top: 80, usable: true, horizontallyInsideDocument: true, scrollWidth: 320, clientWidth: 300, scrollsHorizontallySelf: false } },
    rects: { send: { present: false } }, offenders: [{ selector: "header", tag: "header", left: 400, width: 300 }],
    viewportBinding: { requestedWidth: 390, requestedHeight: 844, layoutWidth: 390, layoutHeight: 844, innerWidth: 390, innerHeight: 844, bound: true, widthMatches: true } });
  assert.equal(verdict.status, "failed");
  for (const frag of ["document scrollWidth 596", "wall spills outside", "side clips content", "send missing", "overflowing element header"]) {
    assert.ok(verdict.problems.some(p => p.includes(frag)), `missing: ${frag} in ${verdict.problems.join("; ")}`);
  }
});

test("viewport matrix covers desktop, tablet, mobile with mobile flag", () => {
  const names = VIEWPORTS.map(v => v.name).sort();
  assert.deepEqual(names, ["desktop", "mobile", "tablet"]);
  const mobile = VIEWPORTS.find(v => v.name === "mobile");
  assert.equal(mobile.mobile, true);
  assert.ok(mobile.width < 520, "mobile width must be sub-520 to exercise the narrow ribbon rules");
});

test("targets must be explicit: empty or malformed room lists are refused", () => {
  assert.throws(() => parseTargets(JSON.stringify([{ name: "dev", url: "http://x/", room: "" }])), /room/i);
  assert.throws(() => parseTargets("[]"), /PAW_LAYOUT_ROOMS/i);
  assert.throws(() => parseTargets(JSON.stringify([{ name: "dev", url: "http://x/", room: "bad room!" }])), /room/i);
});
