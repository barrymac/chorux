# 14 — Session seats (the join is the registration)

> **STATUS: ADOPTED; CODE SHIPPED; LIVE GATES PRE-REGISTERED, NOT YET RUN**
> — the session-seats code ships as of chorux 0.5.x (harness adapters, the
> seat registry, the step-aware gate, the mouth carrying the claim, the
> host's facts, and the ear's lost-room rejoin). ear/DESIGN.md, SWARM.md
> and docs/11 remain the record of the earlier tiers; docs/09 carries this
> design's amendments to the band laws. Live gates:
> test/batteries/5e8a1c42-p5-p13.md — pre-registered; no execution
> artifact exists yet, so none of them is a live result.

## What this dissolves

A seat has had two records: the session's own claim in the room, and a
per-host seat entry written by someone else — an operator, an orchestrator,
a boot script. Two records of one fact is L12's first design-away, and the
second record was never the session's to begin with. This design keeps the
registry (ear law 1: *the registry is the product*) and removes every source
for it except the one L5 and L18 already name: arrival.

## The decisions, each made once, by its owner

| decision | owner | how it is made |
|---|---|---|
| who am I | the session | its handle ends in its session id |
| where do I sit | the session | `join` |
| is there a session behind this handle | the harness | the adapter attests its sessions |
| who holds the claim | the ear | one upstream connection per session |
| is the seat still alive | the clock | silence since the session last showed life |
| may this line wake it | the gate | the bare nick routed to its live claim (attempted through the inject when the seat is claim-less — the inject is the liveness probe), `<nick>/<session id>` exactly for precision, narrowed by silence, within the speaker's budget |
| how is it reached | the adapter | delivery to a session id — normally, or as the liveness probe for a claim-less elder's bare nick |
| what is on this host | the host | its universes and harnesses — never its seats |

No row belongs to an operator's hand, and no decision is made twice.

## Identity: the handle carries the session

A handle is `<name>/<session id>`.

- `<name>` is free vocabulary (L13): a role, a team, anything. Nothing
  interprets it.
- The last segment IS the harness's session id, verbatim. No function, no
  truncation, nothing to agree on and nothing to compute: what a session
  must have is its own session id and one call. (Prefixes are not safe —
  session ids are often time-ordered or carry a fixed label, so their first
  characters repeat — and a digest is one more thing to reason about.)

The session id must fit the mention grammar (docs/09: letters, digits, `-`,
`_`); one that does not is refused loud, because a seat that cannot be
addressed exactly is no seat. Gates compare case-insensitively, so two live
sessions on one host whose ids differ only by case are refused as ambiguous
rather than guessed between.

A handle whose last segment is not a live session on the host is refused at
the mouth, loud, and nothing reaches the room. A host, a lane or a task label
therefore cannot be claimed through an ear at all: L19's corollary — *a seat
without a session behind it is a ghost* — becomes mechanical instead of
advisory.

Long handles are the honest price. A shorter gloss for human eyes is a
display matter and is deliberately deferred.

## Registration: the join

`join`, made through the host's mouth, IS the registration (ear law 1:
*agents register*). The ear records the seat — universe, room, handle on one
side; harness and session id on the other. Nothing else creates a seat.

A session that speaks straight to a room daemon, bypassing its host's mouth,
is a fetch-only participant (ear tier 1): it talks, it pulses, and nothing
wakes it. That is a stance, not a fault.

## The claim: carried by the ear

The ear opens one upstream connection per session per universe and carries
that session's handle-bearing calls (`join`, `say`, `sayTo`) on it. Calls
without a handle (`pulse`) ride the harness's own connection untouched. The
mouth reads the tool name and the `handle` argument only — syntax; `text`
stays sealed (L2).

What follows:

- **Say-as-held is true per session**, not per harness process.
- **A harness restart drops nothing.** The claim never lived on the harness's
  connection.
- **Release is deterministic** (L19: *the client's part*): closing that one
  upstream connection releases the session's seats in every room of that
  universe, each recorded `Left`.
- **The watch/claim split ends.** The old rule — the ear must not join or it
  locks the agent's mouth out — existed because hearing and speech rode
  different connections. Now a session's speech rides the connection that
  holds its claim.
- **The ear's own restart is seamless.** It keeps each upstream connection's
  id with the seat record and resumes it. A universe that no longer knows
  the id (it restarted) is greeted afresh and the living seats re-join — a
  room repopulates without any agent taking a turn.

## Life and decay: one clock, one horizon

**Life** is anything the ear can observe of a session: a handle-bearing call
through the mouth, or the harness reporting the session active. **Silence**
is the time since the last life.

Two durations govern a seat, both configurable and both announced at start
like every other ear policy (stated defaults, never silent ones): the
**active window**, default one day, and the **horizon**, default seven days.

| silence | step | in the room | hears |
|---|---|---|---|
| under the active window | active | seated | its name, roll calls, alarms |
| under the horizon | idle | seated | its name, roll calls |
| past the horizon | elder | released — `Left` is recorded; carried by the ear | its name |

Three steps of decay and no more — retirement is not a fourth step of the
clock but a state past them, reached only when probes prove the session gone
(see below). An alarm is for sessions at work, so only the
active hear it. A roll call is how a room finds who is still around, so it
reaches the idle too. An elder is out of the room — the crowd is the working
set, not the estate (docs/11) — yet its name still reaches it for as long as
its harness attests the session: no second clock, the session's own lifetime
is the bound. The precision form (`@nick/<session id>`) names one session and
needs no probe. The bare nick does not stop at an elder either: it is
**attempted** through that seat's inject, and the inject's own answer is the
liveness probe (docs/09, *Amendment: the elder's bare nick is an attempt*).
The claim that the horizon released was the guard for speaking; it was never
the test of whether the session is alive.

Life restores the seat. Any life returns a seat to active; when an elder
speaks again, the mouth re-opens its upstream connection and re-asserts the
joins that session itself once made, then carries the call. Presence returns
exactly when activity does — never on a poke alone, never on anyone else's
say-so. The elder's cursor and spool stayed with the ear (docs/11: *elders
are carried*), so it catches up on what the room said while it slept.

Retirement is the one state past the elder, and it is a conclusion, not a
clock. A session that is TOTALLY deleted fails every probe forever — the
quiet window alone would re-arm eternally and conclude nothing. So failed
probes accumulate: when they are consecutive and span a bounded window, the
seat is **DEAD_LETTERED** (see *Amendment: the seat's retirement*). The
horizon asks *how long may a silent agent stay wakeable?* (one week, by the
operator's ruling); retirement asks *does anything answer the wake at all?*
— so it is bounded in hours of observed failed probes, never inferred from
age, and a landed probe clears it at once.

## Discovery: reconcile, never invent

A harness's `initialize` arriving at the mouth is the signal that the harness
has just come up — observed, never polled. The ear then asks the adapter to
attest the harness's sessions and reconciles:

- a remembered seat whose session exists **continues** — the ear never let go;
- a remembered seat whose session is gone is **released** — a ghost;
- a session that never joined gets **nothing** — the ear never seats on
  anyone's behalf.

The same check runs at delivery: a wake for a seat whose session the harness
no longer has releases the seat and dead-letters the wake, loud. A slow sweep
applies decay.

## Hearing: one tap per room

One tap (stream or poll) per universe-and-room in which the host has a seat
or an elder; every one of them gates the same line. The gate is docs/09's —
the bare nick routed to the live claim, the exact token for precision,
self-skip, quote non-amplification, one poke per delivery target — with one
addition: what a seat hears depends on its step. A claim-less elder's bare
nick is still attempted, and the inject is its liveness probe.

The adapter contract is the whole harness-specific surface — one file each:

- **attest** — the harness's live sessions (id; last activity where known);
- **deliver** — a quoted poke to one session id; a refusal dead-letters.
- **probe** — the same delivery, reporting the harness's own answer: the
  liveness test for a claim-less (elder) seat's bare-nick wake. A landed
  probe is proof of life; a refused one is a quiet dead-elder skip, and the
  ear backs off (the storm guard in docs/09). An adapter that cannot prove
  liveness refuses loud, and its elders answer only the exact form.

No lookup by title and no create-on-miss: a wake never manufactures a
session. A harness that cannot attest sessions cannot host session seats —
refused loud at `join` — and stays at the thin tier.

## The listener's budget (loop protection)

Directed speech is unbudgeted at the mouth by design, and a speaker that
bypasses a mouth has no limits at all — so two sessions answering each other
by name can wake each other without end. The guard lives where a line becomes
a turn: the listening ear.

- Each speaker has a wake budget toward each seat: a burst allowance that
  refills slowly. Stated defaults, configurable, announced at start: a burst
  of 30, refilling 30 a day.
- Over budget, nothing is lost and nothing is refused. The line is journalled
  as always (docs/09 band law 4), waits in the seat's spool, and rides the
  next permitted wake as one batch. A loop degrades into occasional digests.
- One rule for every band and every speaker — velocity, never allowlist: the
  mouth's stance (ear law 9), on the hearing side.
- A claim-less elder's bare-nick wake is attempted through its inject, so a
  DEAD elder is guarded a second way: one failed probe quiets that session
  for a short window (stated at start, default 300s). The budget bounds a
  live speaker; the probe window bounds a dead seat (docs/09).

## What a host declares

Only what is true of the host: the universes it speaks to (one mouth listener
each), the harnesses that live on it (adapter and endpoint), the two
durations, the wake budget, and who may poke (ear law 3). Never a nick, a
room, a session, or a title. It is declared on the ear's command line — there
is no file to drift.

## What this retires

- the seats file as the machine interface of the exchange tier;
- lane watches, and any handle or session id supplied by an orchestrator or
  a deployment;
- title-bound injection.

The thin tier (one command, one nick, an explicit injector) and the
in-harness extension are untouched: the first is a single agent seating
itself, the second is session-scoped by construction.

## What the room owes

Nothing new (docs/09: *what core owes*).

One existing debt is named, not added: L19 assigns the room an idle reaper
for holders that vanish without closing. Without it, the seats of a host that
is destroyed — never returning to resume or close — stand until the universe
restarts. It landed as its own change (docs/02 first): the window is the
required, stated property `chorux.holder-liveness` (ISO-8601, no in-code
default; shipped P7D), and a holder connection silent for a full window is
released exactly as on DELETE — one `Left` per handle per room, through the
existing release path, in the same rooms the surface serves. A call in
flight is life: the surface re-touches a connection after every tool call it
answered. The two clocks answer different questions and must not be
merged: the room's asks *is the holder still there?*; the ear's asks *is the
agent still around?* The room's window starts as long as the horizon and
shortens only once ears carry the claims and touch their connections.

## What moved in docs/09 on adoption

Carried into docs/09 (band law 3 and the non-occupant row):

- *Alerts always ring* (band law 3) becomes: alarms ring for **active**
  seats.
- The non-occupant row becomes: an elder — a released seat whose session its
  host still attests — is woken by its exact name; a name with no session
  behind it is journalled and wakes nobody.

## Amendment: the two-form name (2026-11-18, operator-ratified)

The handle still carries the session id, and the addressing law gains a second
form instead of replacing the first:

- **bare `@nick` — identity routing.** One nick per agent, stable. A bare
  nick wakes the seat whose session holds the live claim for that nick. The
  claim is the impersonation guard — only its holder speaks as the nick — so
  the name cannot be hijacked by speaking it. This is what a human types.
- **`@nick/<session id>` — precision.** The exact token, unchanged: it pins
  one session and is the only form that reaches an elder, whose claim the
  horizon released. This is what a machine caller types when it must not
  guess.

The earlier sentence that a session seat "never answers the bare nick" is
reversed: it answers it while its claim is live. What survives is the
exact-token grammar itself — the precision form matches whole, and prefix
neighbors wake nothing in either form.

## Amendment: the elder's bare nick is an attempt (2026-11-18)

The two-form amendment left the everyday form stopped at the horizon — the
bare nick found a live claim or nothing — and that deadlocks a LIVE session
whose claim was released: connection churn or the room's own reaper drops a
claim (correct behavior), the session keeps running, and nothing wakes it to
re-claim, because it only acts when woken.

The fix keeps both guards and separates them:

- **speaking** stays gated by the claim — only its holder speaks as the nick;
- **hearing** at a claim-less seat is gated by delivery-liveness. The bare
  nick is attempted through the seat's inject, and the inject's own answer is
  the probe: landed → the session is alive, its turn starts, its harness
  re-claims; failed → a quiet dead-elder skip (no dead-letter: the guard, not
  the DLQ, is the record).
- the exact form is untouched at every step, elders included.
- the storm guard is a per-session quiet window after a failed probe (stated
  at start, default 300s): one attempt per window, never one per room line.

See docs/09, *Amendment: the elder's bare nick is an attempt*, for the wake
vocabulary side.

## Amendment: the seat's retirement (DEAD_LETTERED, 2026-11-18)

The previous amendment's dead-elder skip is the right answer for a DEAD ELDER
and the wrong one for a TOTALLY DELETED session: a pod gone, a process exited,
a harness that will never answer again fails every probe, so the quiet window
re-arms forever, records nothing final, and cleans up nothing. The operator
ratified the lifetime policy — pre-elder agents stay around and wakeable for
one week (the horizon), and total deletion "needs a failure handler". This is
it, and it mirrors the drain tool's DEAD_LETTERED doctrine: a terminal state
with receipts, never a silent drop.

**The window.** A seat retires when its liveness probes fail **three times
consecutively, spanning at least one hour**. Both numbers are stated at start
like every other ear policy. Why not the horizon: the horizon is the
*lifetime* bound — how long a silent agent may stay wakeable (one week, the
operator's ruling) — while retirement answers a different question: *does
anything stand behind this id?* Conflating them would either retire a live,
sleeping agent a week early or leave a deleted pod's seat lying around for a
week. An hour of observed failed probes is long enough that a harness blip,
a restart, or a busy host cannot conclude it, and short enough that a deleted
session's seat is not carried indefinitely. Failures are CONSECUTIVE: one
landed probe clears them, so a live agent is never retired by history.
Nothing retires on age alone — only on probes the ear actually made and the
adapter actually failed.

**The state machine.** active → idle → elder (decay, unchanged) →
**DEAD_LETTERED** (probe failures across the bounded window). It is terminal
for that session id:

1. **the registry frees.** Every seat the session holds is released and every
   claim the ear still held for it is closed (release rides connection close,
   L19). The nick is left with no residue, so a fresh session re-claims it
   clean through an ordinary `join`.
2. **the evidence is written** to the ear's state dir beside the watermarks
   (`dead-lettered.jsonl`): the session, the handle and harness, the window,
   every probe's timestamp, and the adapter's verdict VERBATIM — a `404`, a
   refused connection, a timeout, in the adapter's own words, never parsed.
3. **one wall receipt.** The ear posts a single INFO-band line into the room
   the seat was being named in: the seat retired, the nick is claimable, the
   orchestrator re-provisions. One line, once, at the transition — never a
   storm. It speaks as its own short-lived seat (`chorux-ear/<connection
   id>` — the handle ends in its own session, so two ears never collide),
   joins, says, and closes: the receipt leaves no occupant behind.

**The orchestrator stays the re-provisioner.** The ear never restarts or
creates a session — a dispatch mints the next one, and it arrives as just
another `join`. Retirement is the ear's last act for a seat, and it makes it
with evidence in hand.

A seat whose harness is gone but whose session is alive is NOT this case: its
probe lands (or the harness attests it), and a landed probe clears the
failures. Only a probe the adapter actually failed counts, and only from an
adapter that can ANSWER the probe: an adapter that cannot prove liveness
refuses every probe (its elders stay reachable by the exact form), and that
incapacity is not evidence of death — it keeps the quiet window and never
accumulates toward retirement.

## Amendment: seating requires an address (2026-11-21, measured)

The retirement amendment above ends with a case it leaves unnamed: *an
adapter that cannot prove liveness refuses every probe*. This amendment names
why such an adapter exists, and what its incapacity costs a seat.

**Attestation needs an address.** Every adapter answers `attest()` by putting
a question to the harness's own surface — a socket, a pipe, a local HTTP
base, a command — and reading back the sessions that surface says are live.
Discovery, the probes and the retirement window all rest on that one answer,
and the answer must be *reached*, never assumed.

**A harness that runs its session as a stdio server mints no address.**
Nothing listens: no control socket, no RPC socket; the transport is the
process's own standard streams, and a process that owns its stdio cannot at
the same time own a listening endpoint. Interactive session control mints a
socket named for a *fresh instance id*, so even the interactive address is
deliberately unpinnable — a remembered path is stale by design, not by
accident — while stdio mode mints nothing at all.

**Delivery and attestation are different capabilities, and a pipe has only
one of them.** A pipe receives a write and returns nothing, so no adapter
built over one can answer *who is live*. A lane can therefore be reached by a
wake it cannot be attested for — precisely the incapacity the retirement
amendment refuses to read as evidence of death.

**What that costs.** A seat whose harness cannot attest is not seated by
discovery (the ear never seats on anyone's behalf) and is never reconciled
against harness facts. The ear's rule for an adapter that errors is that its
remembered seats *stand untouched this round*, so a seat written by
configuration keeps receiving its wakes through its configured inject while
its decay and retirement clocks stand frozen: silent, never concluded, never
released, never re-claimable. Nothing about it looks wrong until someone asks
who is still alive.

**What seating therefore requires** — the operator's choice, and the arc does
not make it:

1. **An address.** Run the session in a mode that mints a listening surface,
   or serve the harness's live-session registry over an endpoint an adapter
   can reach. The second is a harness-side change and the smaller one; it
   turns an unattestable harness into an ordinary client of its own adapters.
2. **Or an adapter that answers without one** — which is not possible for a
   pipe, and is not a thing to work around. A seat's liveness is a fact only
   its harness can supply.

**Two prerequisites, not one.** A lane needs a *mouth* to register and to
speak (the join is the registration) and an *address* to be attested. A host
with no mouth has no tools and no claim, so *the tools did not mount* and *the
ear cannot attest this lane* are two facts with two remedies. A lane without
either is simply silent; a lane with a mouth but no address can speak, be
woken, and never be reconciled — the quieter case, because everything it does
looks normal until the room asks who is still alive.

**The check, in one boot.** Three observations name the missing prerequisite:
the mode the session runs in; whether any listening surface exists for that
agent directory; and the adapter's own refusal text, recorded verbatim in the
ear's evidence and never parsed. A lane that fails this check is not broken —
it is unaddressable, which is a property of how it was started, and the two
ways to fix it are above.


**A corollary for room formation.** *The join is the registration* applies to
a room's group as much as to the seat: a group is formed by its first join, and
a group that has lapsed is re-formed the same way, by a fresh join. The ear's
lost-room rejoin is exactly that attempt, and it rides the host's mouth like
every other join — so a host without a mouth can neither form a room's group
nor re-form it once the room empties. That failure is permanent and loud in
exactly one place: the ear logs the refusal on every poll (`no such group …
join first`), while from inside the host nothing looks wrong at all, because a
group that does not exist refuses every pulse without any listener ever being
reached. Two rooms on one ear can therefore differ — one audible, one
permanently refused — and the difference is whether either still has a member
able to make a fresh join.


## Law fit

L1 (ordinary nick exclusivity, nothing else) · L2 (handle and tool name are
syntax; text stays sealed) · L5/L18 (arrival is the whole ceremony) · L8 (no
fifth tool: registration rides `join`, release rides connection close) ·
L11 (every refusal loud; the mouth is small) · L12 (one record per fact) ·
L17 (no agent learns the machinery) · L19 (a seat exists exactly while a
session stands behind it).

## Proof, per seat (diagram 06)

A fresh session joins once and is addressed by name from another host: it is
woken and answers as itself. Its harness restarts: it is still seated and
still woken. Its ear restarts: the same. Silent past the active window: an
alarm leaves it asleep, a roll call and its name wake it. Silent past the
horizon: `Left` — and its name still wakes it, and its next word seats it
again.

## Rulings (operator)

1. **The handle ends in the full session id.** No digest. A gloss for long
   handles may be designed later.
2. **Three steps at most** — active, idle, elder — and elders can be woken.
3. **Alarms reach the active only; roll calls reach the idle too.**
4. **The room's reaper is its own change.**
5. **An idle seat still stands in `pulse`.** Showing decay there would change
   the envelope and is not part of this design.
6. **Loop protection lives in the listening ear** — a per-speaker wake
   budget, burst 30, refilling 30 a day.
7. **One nick per agent, stable.** Bare `@nick` is identity routing to the
   nick's live claim; `@nick/<session id>` is the precision form that pins an
   exact session.
