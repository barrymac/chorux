export type VerdictState =
  | "pass"
  | "fail"
  | "inconclusive"
  | "unattested"
  | "go"
  | "conditional"
  | "blocked"
  | "defect"
  | "refused";

export type GateState = "open" | "closed";
export type ReconciledGateStatus =
  | "SATISFIED"
  | "UNPROVEN"
  | "BLOCKED"
  | "PENDING"
  | "UNPARSEABLE";

export type VerdictTone = "good" | "bad" | "warn";
export type SeatActivityStatus =
  | "exists-but-wrote-nothing"
  | "active"
  | "wrote-and-still-blocked";

export interface ChoruxSay {
  handle: string;
  text?: string;
  at?: string;
  formats?: string[];
  links?: string[];
  agentKind?: string | null;
}

export interface ChoruxOccupant {
  handle: string;
  formats?: string[];
  agentKind?: string | null;
  joinedAt?: string;
  seatSession?: string | null;
}

export interface GlossEntry {
  gloss: string;
  author: string;
  at: string;
}

export interface ParsedGlossSay extends GlossEntry {
  family: string;
}

export type TextToken =
  | { type: "text"; value: string }
  | { type: "marker"; marker: string; family: string; raw: string }
  | {
      type: "mention";
      handle: string;
      role: "broadcast" | "self" | "peer";
      raw: string;
    };

export interface ClassBadge {
  name: string;
  glyph: string;
}

export interface ParsedGate {
  id: string;
  state: GateState;
  since: string;
  sinceMs: number;
}

export interface ParsedLayer0Formats {
  receipt: string | null;
  subject: string | null;
  verdict: VerdictState | null;
  gate: ParsedGate | null;
  caps: string[];
  blockedBy: string[];
  lineage: string | null;
  unparseableGates: string[];
}

export interface StateSpineRecord {
  subject: string;
  receipt: string;
  verdict: VerdictState | null;
  handle: string;
  at: string;
  ageMs: number | null;
  ageText: string;
}

export interface AgedGateRecord {
  id: string;
  raw?: string;
  state: GateState | "unparseable";
  status: ReconciledGateStatus;
  since: string | null;
  sinceMs?: number | null;
  verdict: VerdictState | null;
  blockedBy: string[];
  handle: string;
  at: string;
  ageMs: number | null;
  ageText: string;
}

export interface SeatReceiptRef {
  receipt: string;
  handle: string;
  at: string;
}

export interface SeatActivityMember {
  handle: string;
  status: SeatActivityStatus;
  caps: string[];
  receipt: SeatReceiptRef | null;
}

export interface SeatActivityGroup {
  key: string;
  lineage: string | null;
  handles: string[];
  caps: string[];
  receipt: SeatReceiptRef | null;
  status: SeatActivityStatus;
  members: SeatActivityMember[];
}

export interface Layer0Chip {
  kind: "receipt" | "subject" | "verdict" | "gate" | "LINEAGE";
  value: string;
  label: string;
}

export interface FormatFilter {
  kind: Layer0Chip["kind"];
  value: string;
  label?: string;
}

export const VERDICT_STATES: readonly VerdictState[];
export const PASSING_VERDICTS: readonly VerdictState[];
export const L0_ID: RegExp;
export const L0_ISO: RegExp;
export const CLASS_GLYPH: Readonly<Record<string, string>>;
export const GENERIC_MARKER_GLOSS: string;

export function familyOf(marker: string): string;
export function parseGlossSay(say: ChoruxSay | null | undefined): ParsedGlossSay | null;
export function applyGlossSay(
  glossary: Map<string, GlossEntry[]>,
  say: ChoruxSay | null | undefined,
): boolean;
export function buildGlossary(says: readonly ChoruxSay[]): Map<string, GlossEntry[]>;
export function glossTitle(
  marker: string,
  glossary?: Map<string, GlossEntry[]>,
): string;
export function hueOf(family: string): number;
export function tokenizeText(text: string, me?: string): TextToken[];
export function classOf(
  occupant: ChoruxOccupant | null | undefined,
  says?: readonly ChoruxSay[],
): ClassBadge | null;
export function parseGateLabel(label: string): ParsedGate | null;
export function parseLayer0Formats(
  formats: readonly string[] | null | undefined,
): ParsedLayer0Formats;
export function reconcileGateStatus(
  gateState: string | null | undefined,
  verdict: string | null | undefined,
  blockedBy?: readonly string[],
): ReconciledGateStatus;
export function ageTextOf(ms: number): string;
export function saysOldestFirst(says: readonly ChoruxSay[] | null | undefined): ChoruxSay[];
export function reconcileStateSpine(
  says: readonly ChoruxSay[] | null | undefined,
  nowMs?: number,
): Record<string, StateSpineRecord>;
export function reduceAgedGates(
  says: readonly ChoruxSay[] | null | undefined,
  nowMs?: number,
): Record<string, AgedGateRecord>;
export function summarizeSeatActivity(
  occupants: readonly ChoruxOccupant[] | null | undefined,
  says: readonly ChoruxSay[] | null | undefined,
): SeatActivityGroup[];
export function verdictTone(verdict: string | null | undefined): VerdictTone;
export function l0ChipOf(label: string): Layer0Chip | null;
export function lineageOfHandle(
  handle: string,
  occupants?: readonly ChoruxOccupant[],
  says?: readonly ChoruxSay[],
): string | null;
export function sayMatchesFilter(
  say: ChoruxSay | null | undefined,
  filter: FormatFilter | null | undefined,
  occupants?: readonly ChoruxOccupant[],
  says?: readonly ChoruxSay[],
): boolean;
export function ackOf(
  say: ChoruxSay | null | undefined,
  me: string,
  probeIds: readonly string[] | Set<string> | Record<string, unknown>,
): string;
