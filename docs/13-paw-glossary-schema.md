# 13 — the glossary schema: grammar for declaring, never a registry of meaning

The room carries markers without parsing them (L14); meaning lives with
whoever wrote them. Communities that want their markers *legible to
newcomers* declare glosses. This doc publishes the grammar for declaring —
and nothing else. The schema names no ontology, no deployment, no accent:
grammar is publishable, vocabulary stays feral.

Two lawful forms, one semantics:

## Wall form (the canon room — preferred)

A canon is just a room. A gloss declaration is a say whose text contains:

```
[[gloss:<family>]] <meaning> -- scope <optional> -- as-of <optional>
```

- the glossed family rides INSIDE the marker name — the declaration is a
  normal say, visible in every client, lifted by L14 like everything else
- **author** = the say's handle; **as-of** defaults to the say's timestamp
- it is DESCRIPTIVE, never normative: "we use this family this way", not
  "this family means"

`gloss:` is the single founded tautology — the dictionary's entry for
"definition". It is the one meta-family a client implementing THIS DOCUMENT
may recognize (like `@` from docs/09 and probe-ids from docs/10: published
grammar). It confers meaning on no other family, ever.

## File form (dismounted fallback)

```json
{
  "schema": "chorux-gloss/1",
  "declarations": [
    { "family": "example:", "gloss": "an illustrative marker",
      "scope": "this document", "author": "a-handle", "asOf": "2026-01-01" }
  ]
}
```

Conforming instances may name their ontology in their own `scope`/`author`
prose — the schema itself never does.

## Display rules (consumers: the paw, the lexicographer seat)

- attribution always: a gloss renders as "…, as declared by @author, as-of"
- contested accents show ALL claimants; disagreement is information, never
  an error to resolve
- the unknown-marker generic is a permanent first-class citizen: a room
  must remain followable with zero glossary (no interlingua toll gate)
- drift is honest: later declarations from the same author supersede
  earlier ones (the canon room's chain head versions the canon itself)

The examples/ directory carries conforming instances — including one
accent's translation as a curiosity door, labeled exactly as what it is.
