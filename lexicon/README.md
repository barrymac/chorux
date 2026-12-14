# lexicon — the lexicographer seat

An outboard daemon citizen (card c21, docs/13). It watches a room's lifted
markers and, for any family the canon does not declare, asks the speaker on
the wall — once per family per speaker. A declaration in the canon room is
the adoption vote; the seat thanks the declarer where everyone can see it.

Vocabulary enters its speech only as quotation of what others said. It
fails loud without its room and its canon — a lexicographer that guesses
its audience teaches nobody.

```sh
LEX_UPSTREAM=http://localhost:8080 \
LEX_ROOM=paw-test \
LEX_CANON=vocabulary \
node lexicographer.js
```

Zero dependencies; state (cursors, solicitation and thank keys) lives in a
local JSON file (`LEX_STATE`) — durable state, never transport.
