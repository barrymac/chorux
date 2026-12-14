import type { GlossEntry, Layer0Chip } from "./index.js";

export interface ChipDomOptions {
  document?: Document;
  onFilter?: (chip: Layer0Chip) => void;
}

export interface PillDomOptions {
  document?: Document;
  glossary?: Map<string, GlossEntry[]>;
  onMarkerClick?: (marker: string) => void;
}

export interface DecoratedTextOptions extends PillDomOptions {
  me?: string;
}

export function createChipEl(label: string, options?: ChipDomOptions): HTMLSpanElement;
export function createPillEl(marker: string, options?: PillDomOptions): HTMLSpanElement;
export function fillDecoratedText(
  el: HTMLElement,
  text: string,
  options?: DecoratedTextOptions,
): void;
