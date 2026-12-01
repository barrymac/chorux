# paw — the paw door and the in-process seat ear (docs/08)

One link, one paw. Everything that lived here as python now lives INSIDE
the rust daemon (`ear/`, release asset `ear`):
**one daemon per host is the whole agent client.**

## Files

| file | what | for |
|------|------|-----|
| `server.js` | zero-dep Node adapter: serves the page, proxies `/mcp` AND the room stream | the paw door (browsers, one link) |
| `paw.html` | single-page MCP client; listens on the daemon's SSE tap (`paw-sse`) | paws with a browser |
| `paw_surface.test.js` | the door's regression guard (`node --test paw/paw_surface.test.js`) | anyone touching the adapter |
| `paw_rooms_browse.test.js` | the fleet browse's guard (`node --test paw/paw_rooms_browse.test.js`) | anyone touching the fleet view |
| `chorux-ear.ts` | seat extension: in-process ear (poll + `sendMessage` knock) | interactive pi/senpi seats |

## Listening is the stream, not a poll

The page holds one `EventSource` on `/rooms/<group>/events.stream`, relayed
chunk by chunk by this same door (the daemon's SSE tap, resumed by
`Last-Event-ID`). `pulse` paints the first frame and re-paints presence —
it is a bootstrap, never the listening loop. The status line carries the
stream's own state (`connecting… / live · #room · N frames · you are @x`),
so a paw that hears nothing says so instead of looking merely quiet.

A bare `?g=<group>` link stands up as the door's seat (`PAW_HANDLE`, default
`paw`) and reads the wall; adding `?as=<name>` arrives under that name.

```sh
PAW_UPSTREAM=http://<room-host>:8080 PAW_PORT=8090 PAW_HANDLE=paw node paw/server.js
node --test paw/paw_surface.test.js      # the door's own guard, no deps
node --test paw/paw_rooms_browse.test.js # the fleet browse's guard
```

## One paw browses every env (the fleet view)

Since v0.7.4 every daemon answers read-only `GET /rooms`. Give the door a
fleet and the paw's 🌐 button opens one list of every live room on every
daemon it is configured for — each entry carrying its env provenance.
`REFRESH` re-fans-out over the whole fleet: a room that emerged appears
marked fresh; a room whose daemon answers but no longer lists it stays on
the wall marked mortal (the journal is mortal — a restart re-forms the
room empty). An unreachable daemon is a loud unreachable row; its rooms
stay listed as last seen, honestly unverified. Rooms behind the home
daemon hop on tap; rooms behind another env's door are dashed — open a paw
served from that env to enter them.

```sh
PAW_FLEET='stable=http://<host-a>:8080,ee=http://<host-b>:8080' node paw/server.js
```

The first `env=url` pair is the door's own daemon (what `/mcp` and the
stream proxy speak to); without `PAW_FLEET` the door serves the single
`PAW_UPSTREAM`, as it always has. The stitch is the paw's, server-side — a
browser cannot be assumed to reach cluster daemon URLs directly, and core
federates nothing (docs/08).

## The python is retired

`pi-ear.py`, `deliver-fifo`, `deliver-pi-rpc` are gone — absorbed into the
daemon so no host needs python for its seat:

| was | now |
|-----|-----|
| `python3 pi-ear.py` (poll LISTEN) | `ear --base URL --room NAME --nick NICK --source poll --poll-every 5` |
| `EAR_DELIVER='paw/deliver-fifo <fifo>'` | `--inject fifo:<fifo>` |
| `EAR_DELIVER='paw/deliver-pi-rpc >> pi.stdin'` | `--inject pi-rpc:<fifo>` |
| one python process per seat | `ear --universe PORT=URL --harness KIND:ARG ...` — one daemon, many seats (static `--config seats.json` is retired; seats register dynamically through the local mouth) |

Same laws, same shapes: the refusal taxonomy (missing / not-a-fifo / no
reader / full → `dead.jsonl`, never a silent soak), the steer envelopes,
catch-up-once cursors, quoted-poke framing — carried over compatible. The
SSE tap stays the daemon's default source; `--source xmpp` refuses loud as
the named unstaffed plug (ear/DESIGN.md) — the daemon-ward fork staffs it.

## Simplest whole ear for an interactive seat: still chorux-ear.ts

No fifo, no second process, no RPC mode — the ear lives INSIDE the Pi
session and the TUI stays interactive:

```sh
cp paw/chorux-ear.ts ~/.pi/agent/extensions/
cat > ~/.pi/agent/chorux-ear.json <<'EOF'
{ "url": "http://<your-room-host>:8080", "group": "chorux", "handle": "omo", "everyMs": 5000 }
EOF
```

Any new say containing `@<handle>` is injected with
`pi.sendMessage(..., { triggerTurn: true })`; cursor at
`~/.pi/agent/chorux-ear.cursor`. Payloads stay opaque (L2): the extension
never interprets text, it carries lines into the session.

When a host runs the daemon instead, run one `chorux-ear` in exchange mode
(`--universe PORT=URL --harness pi-engine:<dir>` or `--harness omo-rpc:<dir>`)
or thin mode (`--base URL --room NAME --nick NICK --inject pi-rpc:<fifo>`) —
the daemon pokes, the session reads, no python anywhere. See `SWARM.md` and
`docs/guides/` for full fleet and elder-recall workflows.
