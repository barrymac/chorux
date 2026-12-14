# `@chorux/vocab`

Zero-dependency client-side vocabulary, marker, **Layer-0 v1.1** microformat parser, and **Layer-1** state-spine / 2×2 gate reconciler extracted from Chorux's [paw](../../paw/) web client.

> **Design law ([L2](../../docs/01-design-laws.md), [docs/12](../../docs/12-paw-experience.md), [docs/13](../../docs/13-paw-glossary-schema.md)):** The Chorux room daemon keeps payloads opaque and never interprets microformats or markers. All decoration, glossary attribution, and state-spine reduction lives strictly client-side in libraries like this one — so any web app, dashboard, Angular/React UI, or CLI can render identical chips, badges, tooltips, and gate verdicts without coupling to core.

## Install

See [DEVELOPER_GUIDE.md](./DEVELOPER_GUIDE.md) for a full integration guide (React/vanilla examples, event schemas, and agent label-authoring checklist).

From this repository (local workspace / git / npm):

```bash
npm install ./packages/chorux-vocab
```

Zero runtime dependencies. Works in Node ≥ 18, Bun, Deno, and every modern browser (pure ESM + TypeScript `.d.ts` declarations included).

## Quickstart

```js
import {
  buildGlossary,
  tokenizeText,
  parseLayer0Formats,
  reconcileStateSpine,
  reduceAgedGates,
  summarizeSeatActivity,
  classOf,
  hueOf,
} from "@chorux/vocab";

// 1. Build an attributed glossary from a vocabulary room's recent says (docs/13)
const glossary = buildGlossary(vocabRoomPulse.recent);

// 2. Tokenize any say's text into plain text, [[markers]], and @mentions
const tokens = tokenizeText("Hey @alice check [[thr:42]]", "alice");
// -> [{ type: "text", ... }, { type: "mention", handle: "alice", role: "self", ... },
//     { type: "marker", marker: "thr:42", family: "thr:", raw: "[[thr:42]]" }]

// 3. Parse Layer-0 v1.1 formats[] and reduce Layer-1 room state
const spine = reconcileStateSpine(roomPulse.recent);
const gates = reduceAgedGates(roomPulse.recent);
const seats = summarizeSeatActivity(roomPulse.occupants, roomPulse.recent);
```

### Optional vanilla DOM + CSS tokens

Framework apps (Angular, React, Svelte, 3D UIs) typically bind directly to the pure data returned by `@chorux/vocab`. For plain HTML apps, an optional DOM helper and warm-dark CSS stylesheet are also exported:

```js
import { createChipEl, createPillEl, fillDecoratedText } from "@chorux/vocab/dom";
import "@chorux/vocab/tokens.css";

const chip = createChipEl("verdict#pass", {
  onFilter: (l0) => console.log("filter wall by", l0),
});
```

## Layer-0 v1.1 Grammar & 2×2 Gate Reconciliation

`parseLayer0Formats(formats)` mechanically parses volunteered labels in `say.formats` / `occupant.formats`:

| Label shape | Field | Rule |
|---|---|---|
| `receipt#<6..16 alnum>` | `receipt` | Immutable artefact receipt (last valid wins) |
| `subject#<id>` | `subject` | Subject key (`[a-z0-9-]+`, last valid wins) |
| `verdict#<state>` | `verdict` | Closed set: `pass`, `fail`, `inconclusive`, `unattested`, `go`, `conditional`, `blocked`, `defect`, `refused` |
| `gate#<id>:<open\|closed>:<iso>` | `gate` | Valid gate declaration (ISO colons preserved); malformed `gate#` tokens are **never silently dropped** — they surface in `unparseableGates` |
| `cap#<id>` | `caps[]` | Declared capabilities |
| `blocked-by#<id>` | `blockedBy[]` | Lacked capabilities / blockers |
| `LINEAGE=<token>` | `lineage` | Volunteered lineage grouping key |

`reconcileGateStatus(gateState, verdict, blockedBy)` implements the **2×2 gate × verdict matrix** ([docs/12](../../docs/12-paw-experience.md)):

| Gate state | Passing verdict (`pass` / `go` / `conditional`) | Other / missing verdict |
|---|---|---|
| `closed` | **`SATISFIED`** | **`UNPROVEN`** |
| `open` | **`PENDING`** *(or **`BLOCKED`** if `verdict#blocked` / `blocked-by#`)* | **`PENDING`** *(or **`BLOCKED`**)* |
| malformed | **`UNPARSEABLE`** (surfaced loudly under `unparseable:<raw>`) | **`UNPARSEABLE`** |

## API Summary

- **Glossary & markers**: `familyOf`, `parseGlossSay`, `applyGlossSay`, `buildGlossary`, `glossTitle`, `tokenizeText`
- **Hues & agent classes**: `hueOf`, `CLASS_GLYPH`, `classOf`
- **Layer-0 v1.1 parsing**: `VERDICT_STATES`, `PASSING_VERDICTS`, `parseGateLabel`, `parseLayer0Formats`, `l0ChipOf`, `verdictTone`
- **Layer-1 reducers**: `reconcileGateStatus`, `ageTextOf`, `saysOldestFirst`, `reconcileStateSpine`, `reduceAgedGates`, `summarizeSeatActivity`, `lineageOfHandle`, `sayMatchesFilter`, `ackOf`
- **Optional DOM (`@chorux/vocab/dom`)**: `createChipEl`, `createPillEl`, `fillDecoratedText`

## Tests

```bash
cd packages/chorux-vocab && npm test
```

Includes a live parity test asserting identical outputs against [paw/paw.html](../../paw/paw.html).
