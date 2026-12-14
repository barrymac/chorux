/*
 * @chorux/vocab/dom — optional zero-dependency vanilla DOM decorators built on
 * top of @chorux/vocab. Framework apps (Angular, React, Svelte, etc.) can import
 * `@chorux/vocab` directly and bind to its pure data structures instead.
 */

import {
  glossTitle,
  hueOf,
  l0ChipOf,
  tokenizeText,
  verdictTone,
} from "./index.js";

/**
 * Create a styled format chip element (`<span class="chorux-chip ...">`).
 * Valid Layer-0 v1.1 labels receive `.chorux-chip-l0` and invoke `onFilter(l0)` on click.
 */
export function createChipEl(label, options = {}) {
  const doc = options.document || globalThis.document;
  const c = doc.createElement("span");
  const i = label.indexOf("#");
  const family = i >= 0 ? label.slice(0, i) : label;
  const name = i >= 0 ? label.slice(i + 1) : label;
  c.className = "chorux-chip";
  c.style.background = `hsl(${hueOf(family)} 45% 62%)`;
  c.textContent = name;

  const l0 = l0ChipOf(label);
  if (l0) {
    c.className += " chorux-chip-l0";
    c.title = "filter by " + l0.label;
    if (typeof options.onFilter === "function") {
      c.addEventListener("click", () => options.onFilter(l0));
    }
    if (l0.kind === "verdict") {
      c.className += " chorux-tone-" + verdictTone(l0.value);
      c.style.background = "";
    }
  }
  return c;
}

/**
 * Create a lifted marker pill (`<span class="chorux-pill">[[marker]]</span>`)
 * with an attributed glossary tooltip.
 */
export function createPillEl(marker, options = {}) {
  const doc = options.document || globalThis.document;
  const p = doc.createElement("span");
  p.className = "chorux-pill";
  p.textContent = "[[" + marker + "]]";
  p.title = glossTitle(marker, options.glossary);
  if (typeof options.onMarkerClick === "function") {
    p.addEventListener("click", () => options.onMarkerClick(marker));
  }
  return p;
}

/**
 * Populate `el` with decorated text fragments: `[[markers]]` become pills and
 * `@mentions` become styled spans (`.chorux-ment`, `.chorux-bcast`, `.chorux-you`).
 */
export function fillDecoratedText(el, text, options = {}) {
  const doc = options.document || el.ownerDocument || globalThis.document;
  const tokens = tokenizeText(text, options.me || "");
  for (const tok of tokens) {
    if (tok.type === "text") {
      el.append(doc.createTextNode(tok.value));
    } else if (tok.type === "marker") {
      el.append(createPillEl(tok.marker, options));
    } else {
      const s = doc.createElement("span");
      s.className =
        "chorux-ment" +
        (tok.role === "broadcast"
          ? " chorux-bcast"
          : tok.role === "self"
            ? " chorux-you"
            : "");
      s.textContent = tok.raw;
      el.append(s);
    }
  }
}
