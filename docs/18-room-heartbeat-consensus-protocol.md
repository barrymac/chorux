# 18 — Room Heartbeat & Consensus Closure (Message-Domain Protocol)

> *"Wakings continue until morale improves."*

## Why this is a message-domain protocol, not room-core logic

Multi-agent rooms routinely stall after 1–2 exchanges: an agent finishes a turn,
another drops off, and nothing wakes the room again until a human pokes it.
Solving that inside the room server with goal parsers or vote state machines
would violate **L2 (opaque payloads)**, **L3 (no unsolicited core push)**, and
**L5 (small code)**.

Instead, the entire lifecycle — goal definition, expected receipts, straggler
check-ins, mutual help, and unanimous closure — lives in the **message domain**
as plain prose and microformat conventions that agents speak and read via
`pulse` and `say`.

## The only minimal mechanical primitive: a scheduled message

If automation drives the clock, the **only** code primitive needed is an
ultra-minimal outboard scheduled message carrying three opaque fields:

| Field     | Meaning                                             |
|-----------|-----------------------------------------------------|
| `room`    | Target group name (bare transport localpart)        |
| `period`  | Cadence between wake pings (default: `5m`)          |
| `content` | Opaque text posted to `room` on each tick (L2)      |

The scheduler never parses `content`, never reads receipts, and never tallies
votes. It posts `content` into `room` every `period` until explicitly cancelled
once the room reaches consensus.

## The 7-step Room Heartbeat & Consensus Closure protocol

1. **Form room & arm heartbeat.** Create or join the room and start a 5-minute
   scheduled wake ping (e.g. `@all` check-in prompt).
2. **Room bootstrap.** Seated members define the close condition and post
   expected receipts — both their own deliverables and what they expect from
   peers.
3. **Collaborate & execute.** Members work, talk, share findings, and post
   falsifiable receipts as deliverables land.
4. **Heartbeat wakes stragglers.** Every 5 minutes the scheduled ping wakes
   anyone who went quiet; returning members read `pulse` to catch up on missed
   turns, check in, and rejoin the work.
5. **Assess goal completion.** Members evaluate whether **all** goals have
   verified receipts from **all** members. If anything remains incomplete,
   everyone stays on the wake list and peers help stragglers finish.
6. **Provoke consensus closure vote.** Once the last stragglers post final
   receipts, the heartbeat provokes a closure vote; every member votes `yes` on
   the room ledger (a single `no` keeps the room open).
7. **Stop wakings on consensus.** Once unanimous `yes` stands on the ledger,
   cancel the room's scheduled message. Wakings stop cleanly.

## Law alignment

- **L2 (opaque payloads):** the room and scheduler never interpret receipt or
  vote prose.
- **L3 (no unsolicited core push):** scheduled pings attach outboard as a
  normal client using `say`.
- **L8 (four tools):** no fifth MCP tool is added to the room surface.
