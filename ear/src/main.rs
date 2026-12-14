//! chorux-ear — the poke daemon and multi-seat agent client (ear/DESIGN.md).
//!
//! ONE daemon per host seats MANY agents (DESIGN law 1): each seat holds a
//! resilient connection to a chorux room — the SSE tap (default) or the
//! poll tier absorbed from paw/pi-ear.py — gates on wake tokens (@own-handle,
//! @broadcast, @all, @swarm-alert, extras; a `--session` seat answers
//! @nick/<session8> exactly), and pokes the local agent with the room line
//! QUOTED (provenance in, instructions out: the room is read, it never holds
//! the pen) via the spool and/or its --inject adapters (hook, fifo, pi-rpc,
//! absorbed from paw/deliver-fifo + paw/deliver-pi-rpc).
//!
//! Wake bands (docs/09, ear/DESIGN.md): `@swarm-alert` is the ALERT band —
//! it flushes the wake line immediately; INFO wakes coalesce over a short
//! window into ONE delivery quoting every line verbatim. Cross-watch dedup
//! by event identity means one mind seated in many rooms never gets the
//! same line poked twice at the SAME delivery target (different agents are
//! never robbed — dedup keys on who the wake will be delivered TO).
//!
//! Resilience law: reconnect after dropouts — exponential backoff with cap,
//! a stale-stream watchdog (no bytes ⇒ dead ⇒ reconnect), and persisted
//! Last-Event-ID so even a process restart resumes losslessly while the
//! server's replay ring still remembers. A `:gap` from the server is logged
//! loud and lands in the spool — silence is never replayed as completeness.

use std::collections::HashMap;
use std::io::Write;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use fs2::FileExt;
use futures_util::StreamExt;
use pico_args::Arguments;
use tokio::sync::mpsc;

mod adapters;
mod budget;
mod build_info;
mod drift;
mod gate;
mod host;
mod liveness;
mod mouth;
mod poll;
mod say;
mod seats;
mod session;
#[cfg(test)]
mod testnet;

#[cfg(test)]
mod multi_role_pod_tests;

const WATCHDOG: Duration = Duration::from_secs(90);
/// The slow sweep (docs/14): decay applies while the daemon runs, so a silent
/// seat walks active -> idle -> elder without anyone polling it.
const SWEEP_EVERY: Duration = Duration::from_secs(60);
/// docs/14's stated durations for a session seat, announced at start: the
/// active window is one day, the horizon seven. They become configurable
/// from the host's own declaration when the CLI carries it; until then these
/// are the stated defaults the design names, never a hidden one.
const ACTIVE_WINDOW: Duration = Duration::from_secs(86_400);
const HORIZON: Duration = Duration::from_secs(604_800);
const BACKOFF_INIT: Duration = Duration::from_secs(1);
const BACKOFF_CAP: Duration = Duration::from_secs(30);
const STABLE_AFTER: Duration = Duration::from_secs(30);
/// The wake gate's stated defaults (docs/14: the active window, the horizon,
/// and the listener's budget). They are STATED — announced at start, never
/// silent. Host-facts wiring (E5a) turns them into command-line facts later.
const WAKE_BURST: u32 = 30;
const WAKE_REFILL_PER_DAY: u32 = 30;
/// INFO-band wakes batch for this long before ONE coalesced poke lands
/// (docs/09: routine wakes MAY coalesce; alerts flush instantly, dragging
/// any pending INFO wakes with them — aggregating, never suppressing).
const COALESCE_WINDOW: Duration = Duration::from_millis(2000);
/// Cross-watch dedup horizon per delivery target (plural seating: one mind
/// in many rooms). FIFO-evicted; missed identity only costs an extra poke,
/// never a silence.
const DEDUP_CAP: usize = 256;
/// Per-event dedup window (card 8e2f5a67): the same utterance — same speaker,
/// same bytes — seen twice within this window is ONE room line re-journaled
/// or re-offered, not a second event, so it wakes each matched seat once.
/// The window is comfortably above the measured re-journal gap (13s) and far
/// under a human re-fire (the census convention repeats at quarter-hour
/// scale); outside it, an identical line is a NEW utterance and pokes again.
const DEDUP_WINDOW_MS: u64 = 60_000;
/// A dead elder's quiet window (docs/09: the storm guard). A claim-less seat
/// is woken by a bare nick through its inject — the inject IS the liveness
/// probe — so a failed probe quiets that session for this long: one attempt
/// per window, never one per room line. A landed probe clears it at once.
const ELDER_PROBE_BACKOFF: Duration = Duration::from_secs(300);
/// The bounded retirement window (docs/14: *the seat's retirement*): three
/// consecutive failed probes spanning at least one hour conclude that no
/// session stands behind the seat, and it transitions to terminal
/// DEAD_LETTERED. The span is deliberately far under the seven-day lifetime:
/// the horizon asks *how long may a silent agent stay wakeable?*; this asks
/// *does anything answer the wake at all?* — and only observed failed probes
/// count, never age alone. A live-but-quiet agent is untouched by it: its
/// probe lands, and a landed probe clears the failures.
const RETIRE_FAILURES: usize = 3;
const RETIRE_SPAN: Duration = Duration::from_secs(3_600);
/// The ear's own name on the wall, for the one-line retirement receipt. The
/// handle it joins under ends in its connection's session id (docs/14: *the
/// handle carries the session*), so two ears never collide on it.
const EAR_RECEIPT_NICK: &str = "chorux-ear";

#[derive(Clone, Copy, Debug, PartialEq)]
enum Source {
    Sse,
    Poll,
}

fn parse_source(s: &str) -> Result<Source, String> {
    match s {
        "sse" => Ok(Source::Sse),
        "poll" => Ok(Source::Poll),
        "xmpp" => Err(
            "source 'xmpp': the XMPP seat source is not staffed yet — the daemon-ward \
             fork rides it next (ear/DESIGN.md plug points); refusing loud, not guessing \
             a transport"
                .into(),
        ),
        other => Err(format!("source '{other}': want sse|poll")),
    }
}

#[derive(Clone)]
struct Config {
    base: String,
    room: String,
    nick: String,
    /// Session seat first 8 chars of the MCP session id —
    /// `None` = a lane seat. A session seat answers the bare `@nick` (identity
    /// routing to its live claim) and `@nick/<session8>` exactly (the precision
    /// form) — docs/09's two-form law.
    session: Option<String>,
    state: PathBuf,
    also: Vec<String>,
    topics: Vec<String>,
    source: Source,
    poll_every: u64,
    injects: Vec<Arc<dyn adapters::HarnessAdapter>>,
}

/// The hearing half's stated facts: where one seat's wake gate gets its two
/// durations and its budget. `declared` records whether the host's own
/// command line named them (docs/14: *what a host declares*) or whether they
/// are the thin tier's stated defaults — the announce line says which, because
/// a stated default and a declared fact must never look alike.
#[derive(Clone, Copy, Debug)]
struct HearingFacts {
    active_window: Duration,
    horizon: Duration,
    wake_burst: u32,
    wake_refill_per_day: u32,
    declared: bool,
}

impl Config {
    /// docs/09: the seat's exact wake token — a lane seat's token is its bare
    /// nick; a session seat's is `<nick>/<session8>`. The bare nick also
    /// reaches a session seat while its claim is live (identity routing); the
    /// exact token is the precision form that pins one session.
    pub(crate) fn handle(&self) -> String {
        match &self.session {
            Some(tok) => format!("{}/{}", self.nick, tok),
            None => self.nick.clone(),
        }
    }
}

/// The mouth half (DESIGN law 9): repeat `--mouth PORT=URL` per upstream —
/// one localhost listener per room daemon agents speak through. The host's
/// own `--universe` declares the same fact with the same parser (docs/14:
/// *what a host declares*); there is one reading and one announce line.
///
/// THE SEATS FILE IS RETIRED (docs/14: *what this retires*). The exchange
/// tier no longer reads one: a seat exists only as a session joins it through
/// the mouth. The thin tier (one paste, one nick, one injector) never used
/// one and is untouched.

fn usage() -> ! {
    eprintln!(
        "chorux-ear — an ear for a sleeping agent (chorux room -> gated quoted poke)\n\
         \n\
         usage: chorux-ear --base URL --room NAME --nick NICK [options]\n\
                chorux-ear --universe PORT=URL --harness KIND:ARG --active-window D --horizon D --wake-burst N --wake-refill N\n\
                chorux-ear say --base URL --room NAME --handle NICK [--seat-session ID] [--text TEXT]\n\
         \n\
           say            the STATELESS mouth: post ONE room line and exit (message\n\
                          from --text or stdin). It claims its seat on the same\n\
                          connection that speaks (say-as-held), then ends the\n\
                          connection, releasing the claim. No state dir, no\n\
                          daemon, no velocity memory carried between runs — the\n\
                          caller's schedule is the rate limit. Pass\n\
                          --seat-session so a repeating caller (a cronjob under\n\
                          one nick) is recognized by the plane as its own\n\
                          lineage. Exit is 0 only when the room accepted the say.\n\
         \n\
           --base URL     chorux server, e.g. http://host:8080\n\
           --room NAME    the room to listen in\n\
           --nick NICK    your handle in the room; lines mentioning @NICK wake you\n\
           --session ID   seat a session, not the lane: the seat answers the bare\n\
                           @NICK (identity routing to its live claim; at a\n\
                           claim-less elder the bare nick is still attempted\n\
                           through the seat's inject — the inject is the\n\
                           liveness probe) and exactly @NICK/<first 8 of ID>\n\
                           (the precision form — docs/09's two-form law);\n\
                           delivery cursors key per seat, so a restart resumes\n\
                           this seat's stream, never a sibling's\n\
           --universe PORT=URL  a universe this host speaks to (repeatable; the\n\
                           mouth's own PORT=URL form: one fact, one reading,\n\
                           one announce line)\n\
           --harness KIND:ARG  a harness that lives on this host (repeatable; the\n\
                           adapter registry's own spec form). It attests its\n\
                           sessions and receives pokes by session id\n\
           --active-window D   silence under this keeps a seat active (e.g. 1d)\n\
           --horizon D         silence past this releases the seat (e.g. 7d)\n\
           --wake-burst N      a speaker's burst allowance toward one seat\n\
           --wake-refill N     ... refilling N per day (slow refill)\n\
         \n\
           every fact above is required once any of them is declared, and an\n\
           unparseable or incoherent set (an active window longer than the\n\
           horizon) refuses loud at start — no silent defaults, ever. The\n\
           exchange tier declares no seats: a seat exists only as a session\n\
           joins it through the mouth.\n\
           --also TOKEN   extra wake token (repeatable; @broadcast, @all and the
                            ALERT-band @swarm-alert always wake — alerts flush the
                            wake line instantly, routine wakes coalesce briefly)\n\
           --sub TOPIC    subscribe to opaque event format topic (repeatable;\n\
                            actively wakes on matching `formats` labels without @mention)\n\
           --source WHAT  sse (default; the stream tap) or poll (pi-ear's tier:\n\
                          request/response MCP only — tunnels, five-volt hardware)\n\
           --poll-every S poll cadence seconds (default 5; poll source only)\n\
           the drift law (card 892ac106, both sources): the gated rooms follow\n\
                          the seat's live claims on the plane's namespace roster —\n\
                          a room move is followed within one 60s sweep, the\n\
                          configured room stays gated as the floor, a group silent\n\
                          past 1d rings the loud dead-group line and one drift\n\
                          poke, receipts name group + handle + last event hourly\n\
                          (stated defaults, announced at start)\n\
           --inject SPEC  last mile, repeatable: <kind>:<arg>. Kinds today:\n\
                          fifo:<path> (raw event JSON line, deliver-fifo's\n\
                          refusal law), pi-rpc:<path> (deliver-pi-rpc steer\n\
                          envelopes), hook:<cmd>, opencode-serve:<url>\n\
                          (POST /api/session/<id>/prompt with OPENCODE_SERVER_PASSWORD\n\
                          auth; seats are addressed by session id — never\n\
                          resolved-or-created by title),\n\
                          omo-rpc:<shards-root>|<token8> (the omo/senpi runtime's\n\
                          per-session RPC shard sockets; two-way launch-key\n\
                          auth, no create path — a gone session dead-letters;\n\
                          key records from <shards-root>/../keys or\n\
                          SENPI_RPC_KEY_ROOT),\n\
                          antigravity:<agy-bin> (Google Antigravity CLI:\n\
                          attests via `agy conversations list` and delivers\n\
                          wakes by conversation id via `agy --conversation <id> -p`) — a new\n\
                          harness is one adapter\n\
                          file + one registry line (ear/src/adapters/)\n\
         \n\
         every wake ALSO appends one JSON line to <state>/spool.jsonl;\n\
         adapter refusals are dead-lettered loud to <state>/dead.jsonl —\n\
         never silently dropped. wake up: read the spool, or let your runner's own\n\
         injection ride --inject."
    );
    std::process::exit(2)
}

/// The SUBCOMMAND position (card bbdfe829): `chorux-ear say …` is one line
/// said and one process ended, not a daemon. It is dispatched from the raw
/// argv before any seat/mouth parsing, so a `say` can never be mistaken for a
/// `--base` seat and the daemon's flag space stays untouched (a bare leading
/// token was never legal there — every daemon invocation starts with `--`).
fn subcommand(argv: &[String]) -> Option<&str> {
    argv.get(1).map(String::as_str).filter(|a| !a.starts_with('-'))
}

/// `chorux-ear say` — the stateless mouth (say.rs). Its exit code is the
/// caller's receipt: 0 only when the room accepted the line.
async fn run_say(rest: &[String]) -> ! {
    let args = match say::parse_say_args(rest) {
        Ok(a) => a,
        Err(e) => {
            eprintln!("chorux-ear: {e}");
            std::process::exit(2);
        }
    };
    let text = if args.text.is_empty() {
        match say::read_text(true) {
            Ok(t) => t,
            Err(e) => {
                eprintln!("chorux-ear: {e}");
                std::process::exit(2);
            }
        }
    } else {
        args.text.clone()
    };
    match say::post(
        &args.base,
        &args.room,
        &args.handle,
        args.seat_session.as_deref(),
        &text,
    )
    .await
    {
        Ok(_) => {
            eprintln!(
                "chorux-ear: said in '{room}' as @{handle} on {base}",
                room = args.room,
                handle = args.handle,
                base = args.base
            );
            std::process::exit(0);
        }
        Err(e) => {
            eprintln!("chorux-ear: {e}");
            std::process::exit(1);
        }
    }
}

fn need<T>(r: Result<Option<T>, pico_args::Error>) -> T {
    r.ok().flatten().unwrap_or_else(|| usage())
}

fn want<T>(r: Result<Option<T>, pico_args::Error>) -> Option<T> {
    r.ok().flatten()
}

fn parse_args() -> (Vec<Config>, Vec<mouth::MouthSpec>, Option<Box<host::HostFacts>>) {
    let argv: Vec<String> = std::env::args().collect();
    if gives_its_version(&argv) {
        println!("chorux-ear {}", build_info::VERSION);
        std::process::exit(0);
    }
    parse_argv(&argv)
}

/// `--version` answers before any parsing, so it can never consume or
/// reinterpret a seat flag.
fn gives_its_version(argv: &[String]) -> bool {
    argv.iter().any(|a| a == "--version")
}

/// The command line, parsed from an EXPLICIT argv so it can be TESTED. The
/// flag-consumption bug these tests pin — pico_args' `contains` eats the flag
/// it probes, so the thin tier could never read its own `--base` — was
/// invisible precisely because this read the process environment and no test
/// could see it.
fn parse_argv(argv: &[String]) -> (Vec<Config>, Vec<mouth::MouthSpec>, Option<Box<host::HostFacts>>) {
    let tail: Vec<std::ffi::OsString> = argv
        .iter()
        .skip(1)
        .map(std::ffi::OsString::from)
        .collect();
    let mut args = Arguments::from_vec(tail);
    let mut mouths: Vec<mouth::MouthSpec> = Vec::new();
    // The host's facts, when the host declares any of them. A declared
    // universe IS the mouth: one fact, one reading, one announce line — the
    // retired `--mouth` spelling is not accepted, so there is never a second
    // shape of this fact to reconcile.
    let facts = if declares_host_facts(argv) {
        let facts = die_or(host::parse_facts(argv));
        for spec in &facts.universes {
            if !mouths
                .iter()
                .any(|m| m.port == spec.port && m.upstream == spec.upstream)
            {
                mouths.push(spec.clone());
            }
        }
        // Drain the host-fact flags from `args` so `args.finish()` below can
        // reject any unknown/typo'd CLI arguments loudly (AGENTS.md law 4).
        while want::<String>(args.opt_value_from_str("--universe")).is_some() {}
        while want::<String>(args.opt_value_from_str("--home-seat")).is_some() {}
        while want::<String>(args.opt_value_from_str("--harness")).is_some() {}
        let _ = want::<String>(args.opt_value_from_str("--active-window"));
        let _ = want::<String>(args.opt_value_from_str("--horizon"));
        let _ = want::<String>(args.opt_value_from_str("--wake-burst"));
        let _ = want::<String>(args.opt_value_from_str("--wake-refill"));
        Some(Box::new(facts))
    } else {
        None
    };
    // The THIN tier (docs/14: one command, one nick, an explicit injector)
    // declares no facts and keeps its stated defaults, untouched.
    // Detected from the raw argv, NOT via pico_args' `contains`: that call
    // consumes the flag token it looks for (leaving its value behind), so a
    // `contains` probe would eat `--base` before the thin tier's parser could
    // read it. One reading of the command line, and the parser gets it whole.
    let has_seat_flags = argv.iter().any(|a| {
        matches!(
            a.as_str(),
            "--base" | "--room" | "--nick" | "--invite"
        )
    });
    // THE SEATS FILE IS RETIRED (docs/14: *what this retires* — the seats
    // file as the machine interface of the exchange tier). A statically
    // pinned seat dead-letters the mentions of every session that churns
    // underneath it; the machinery that replaced it resolves the LIVE
    // session at delivery time and re-seats from the seats journal at boot.
    // Anything that still asks for static pinning is refused loud with the
    // named error — never a silent no-op. Probed from the raw argv for the
    // same reason as has_seat_flags: pico_args' `contains` would eat the
    // flag's value before any reader below could see it.
    let config_path: Option<String> = argv
        .windows(2)
        .find(|w| w[0] == "--config")
        .map(|w| w[1].clone());
    if let Some(path) = config_path {
        die(retired_static_pin_error(&path));
    }
    let seats = if has_seat_flags {
        let seats = vec![parse_cli_seat(&mut args)];
        refuse_own_mouth_bases(&seats, &mouths);
        seats
    } else {
        let _ = want::<PathBuf>(args.opt_value_from_str("--state"));
        Vec::new()
    };
    die_or(reject_unknown_args(args));
    (seats, mouths, facts)
}

/// Fail loud on any unrecognized CLI flag or stray positional argument
/// (AGENTS.md rule 4: no silent ignores of typo'd flags).
fn reject_unknown_args(args: Arguments) -> Result<(), String> {
    let rest = args.finish();
    if rest.is_empty() {
        return Ok(());
    }
    let joined: Vec<String> = rest
        .iter()
        .map(|s| s.to_string_lossy().into_owned())
        .collect();
    Err(format!(
        "unknown or unexpected CLI argument(s): {} — refusing rather than silently ignoring",
        joined.join(" ")
    ))
}

/// The host's facts are declared or they are not: nothing half-declared is
/// guessed at. A missing or unreadable one refuses loud inside the parser.
fn declares_host_facts(argv: &[String]) -> bool {
    argv.iter().any(|a| {
        matches!(
            a.as_str(),
            "--universe"
                | "--harness"
                | "--active-window"
                | "--horizon"
                | "--wake-burst"
                | "--wake-refill"
        )
    })
}

/// THE SEATS FILE IS RETIRED (docs/14: *what this retires*). `--config`
/// was the static seat-pin path: a seat whose socket path was hand-copied
/// into the file dead-lettered every mention once the session behind it
/// churned (card c7a37cc7's defect — wakes landed in dead.jsonl for sessions
/// whose sockets had moved). The registry survives as the seats JOURNAL —
/// written by the joins the sessions themselves make through the mouth,
/// replayed at boot. Anything that still asks for static pinning gets the
/// named error below, loud, with the cure; never a silent no-op and never a
/// guessed seat.
pub(crate) const STATIC_SEAT_PIN_RETIRED: &str = "static-seat-pin-retired";

/// The refusal a `--config` invocation dies with: the named error, the law,
/// and the cure. A pure builder so the retirement itself is testable — the
/// die() beside it is one line and needs no test of its own.
fn retired_static_pin_error(path: &str) -> String {
    format!(
        "{STATIC_SEAT_PIN_RETIRED}: --config {path} — the seats file is retired (docs/14: a seat \
         exists only as a session joins it through the mouth). A statically pinned seat \
         dead-letters the mentions of every session that churns underneath it. Declare the \
         host's facts instead (--universe, --harness, --active-window, --horizon, --wake-burst, \
         --wake-refill) and let every agent's session join through this ear's mouth: the seat, \
         the wake gate, and the lineage follow the join"
    )
}

/// A loud exit for the config loaders: the refusal names the file and the
/// cause, never a silent skip.
fn die(msg: String) -> ! {
    eprintln!("chorux-ear: {msg}");
    std::process::exit(2)
}

fn parse_cli_seat(args: &mut Arguments) -> Config {
    let invite: Option<String> = want(args.opt_value_from_str("--invite"));
    let (base, room, nick, session, mut also, mut topics) = match invite {
        Some(blob) => parse_invite(&blob),
        None => {
            let b: String = need(args.opt_value_from_str("--base"));
            let r: String = need(args.opt_value_from_str("--room"));
            let n: String = need(args.opt_value_from_str("--nick"));
            let s: Option<String> = want(args.opt_value_from_str("--session"));
            (b, r, n, s, Vec::new(), Vec::new())
        }
    };
    let state: Option<PathBuf> = want(args.opt_value_from_str("--state"));
    while let Some(t) = want(args.opt_value_from_str::<_, String>("--also")) {
        also.push(t.to_lowercase());
    }
    while let Some(t) = want(args.opt_value_from_str::<_, String>("--sub")) {
        if let Some(norm) = gate::normalize_topic(&t) {
            topics.push(norm);
        }
    }
    let source_str: Option<String> = want(args.opt_value_from_str("--source"));
    let poll_every: Option<u64> = want(args.opt_value_from_str("--poll-every"));

    let source = die_or(parse_source(source_str.as_deref().unwrap_or("sse")));
    let session = session.map(|s| die_or(session_token(&s)));
    let mut injects: Vec<Arc<dyn adapters::HarnessAdapter>> = Vec::new();
    while let Some(spec) = want(args.opt_value_from_str::<_, String>("--inject")) {
        injects.push(Arc::from(
            die_or(adapters::build(&spec)) as Box<dyn adapters::HarnessAdapter>,
        ));
    }
    let state = state.unwrap_or_else(|| {
        let home = std::env::var("HOME").unwrap_or_else(|_| ".".into());
        PathBuf::from(home).join(".local/state/chorux-ear")
    });
    Config {
        base: base.trim_end_matches('/').to_string(),
        room,
        nick: nick.to_lowercase(),
        session,
        state,
        also,
        topics,
        source,
        poll_every: poll_every.unwrap_or(5),
        injects,
    }
}

fn die_or<T>(r: Result<T, String>) -> T {
    match r {
        Ok(v) => v,
        Err(e) => {
            eprintln!("chorux-ear: {e}");
            std::process::exit(2);
        }
    }
}

/// A seat's base must reach a room server — or a door that proxies one. A
/// base that resolves to THIS ear's own mouth listener can never hear: the
/// mouth carries speech only and answers every GET with 405, so the seat's
/// tap would fail each reconnect forever and the seat would sit silently
/// deaf behind a healthy-looking daemon. Fail loud: such a seat is refused
/// at startup, named, with the cure.
fn own_mouth_seat_errors(seats: &[Config], mouths: &[mouth::MouthSpec]) -> Vec<String> {
    let mut out = Vec::new();
    for cfg in seats {
        let Some(authority) = base_authority(&cfg.base) else {
            continue; // a base without URL shape is named by the tap's own connect error
        };
        if let Some(port) = mouths
            .iter()
            .map(|m| m.port)
            .find(|port| authority_is_own_mouth(authority, *port))
        {
            out.push(format!(
                "seat '@{}' in room '{}': base '{}' is this ear's own mouth on 127.0.0.1:{port} — the mouth carries speech only (GET events.stream answers 405), so this seat would never hear a line. Point the seat's base at the room server or a gateway door, never at this host's own mouth",
                cfg.handle(),
                cfg.room,
                cfg.base
            ));
        }
    }
    out
}

/// The authority (host:port) of a base URL, syntax only.
fn base_authority(base: &str) -> Option<&str> {
    let rest = base.split_once("://")?.1;
    let end = rest.find(['/', '?', '#']).unwrap_or(rest.len());
    Some(&rest[..end])
}

/// The mouth binds one loopback port per listener; a seat base whose host is
/// a loopback literal on that port IS that listener.
fn authority_is_own_mouth(authority: &str, mouth_port: u16) -> bool {
    let Some((host, port)) = authority.rsplit_once(':') else {
        return false;
    };
    let Ok(port) = port.parse::<u16>() else {
        return false;
    };
    (host == "127.0.0.1" || host == "localhost") && port == mouth_port
}

/// The startup refusal: the daemon does not half-run a seat it can prove is
/// deaf — a config the system cannot resolve is refused, never carried as a
/// silent default.
fn refuse_own_mouth_bases(seats: &[Config], mouths: &[mouth::MouthSpec]) {
    let errs = own_mouth_seat_errors(seats, mouths);
    if !errs.is_empty() {
        die(errs.join("\n"));
    }
}

#[tokio::main]
async fn main() {
    let argv: Vec<String> = std::env::args().collect();
    if let Some(cmd) = subcommand(&argv) {
        match cmd {
            "say" => run_say(&argv[2..]).await,
            other => {
                eprintln!("chorux-ear: unknown subcommand '{other}' — refusing rather than guessing\n");
                usage();
            }
        }
    }
    let (seats, mouths, facts) = parse_args();
    if seats.is_empty() && mouths.is_empty() {
        usage();
    }
    // The host's facts, announced in ONE line when the host declares them
    // (docs/14: every effective value stated at start, never silent). The thin
    // tier declares none and keeps the stated defaults it always had.
    if let Some(f) = &facts {
        eprintln!("{}", host::announce(f));
    }
    let (active_window, horizon, wake_burst, wake_refill) = match &facts {
        Some(f) => (
            f.active_window,
            f.horizon,
            f.wake_burst,
            f.wake_refill_per_day,
        ),
        None => (ACTIVE_WINDOW, HORIZON, WAKE_BURST, WAKE_REFILL_PER_DAY),
    };
    let hearing = HearingFacts {
        active_window,
        horizon,
        wake_burst,
        wake_refill_per_day: wake_refill,
        declared: facts.is_some(),
    };
    let dedup = std::sync::Arc::new(std::sync::Mutex::new(DedupRings::default()));
    let mut handles = Vec::new();

    // the mouth half (DESIGN law 9): localhost listeners that front ONE
    // upstream each, gating broadcast vocabulary by band+velocity. Budget
    // state is daemon-wide: a cross-post seen through ANY listener is one
    // dedup. A bind failure is a startup refusal, never a silent downgrade.
    // The host's harnesses and the claim machinery exist whether or not a
    // mouth is bound: the mouth writes this registry as sessions join, and the
    // taps read the same one — one registry, one truth (L12).
    // The daemon state dir (the volume): `--state` or the default. The seats
    // journal — the durable record of every membership a session claimed
    // through this ear (the roster law's volume cache) — lives there, and
    // the boot re-seats from it. The thin tier (no mouth, no host facts)
    // claims nothing through a mouth and remembers nothing.
    let daemon_state: Option<PathBuf> = if mouths.is_empty() && facts.is_none() {
        None
    } else {
        let mut args = Arguments::from_env();
        let state: Option<PathBuf> = want(args.opt_value_from_str("--state"));
        let dir = state.unwrap_or_else(|| {
            let home = std::env::var("HOME").unwrap_or_else(|_| ".".into());
            PathBuf::from(home).join(".local/state/chorux-ear")
        });
        if let Err(e) = std::fs::create_dir_all(&dir) {
            eprintln!("chorux-ear: state dir {}: {e}", dir.display());
            std::process::exit(1);
        }
        Some(dir)
    };
    // Exchange-mode exclusive seat.lock: prevents two exchange daemons sharing
    // one `--state` dir from double-delivering wakes or interleaving journal writes.
    let _exchange_lock = if let Some(ref dir) = daemon_state {
        match acquire_state_lock(dir, "exchange") {
            Ok(f) => Some(f),
            Err(e) => {
                eprintln!("chorux-ear: {e}");
                std::process::exit(1);
            }
        }
    } else {
        None
    };
    let seats_journal = daemon_state.as_ref().map(|d| d.join("seats-journal.jsonl"));
    let (host_adapters, claims) = build_claims(&facts, &seats, active_window, horizon, seats_journal);

    if !mouths.is_empty() {
        let policy = mouth::BudgetPolicy::from_env();
        let wake_cap = max_broadcast_wake_chars();
        eprintln!(
            "chorux-ear: broadcast-policy mouth-broadcast-chars={} mouth-room-say-chars={} wake-preview-chars={} alert-rate={}s/{}h",
            policy
                .max_broadcast_chars()
                .map(|n| n.to_string())
                .unwrap_or_else(|| "unlimited".to_string()),
            policy
                .max_room_say_chars()
                .map(|n| n.to_string())
                .unwrap_or_else(|| "unlimited".to_string()),
            wake_cap
                .map(|n| n.to_string())
                .unwrap_or_else(|| "unlimited".to_string()),
            policy.alert_spacing_secs(),
            policy.alert_per_window(),
        );
        let state = mouth::MouthState::new(policy, claims.clone());
        for spec in &mouths {
            match mouth::bind_mouth(spec, state.clone()).await {
                Ok((port, task)) => {
                    eprintln!(
                        "chorux-ear: mouth on 127.0.0.1:{port} -> {} (@all 60s/{}/h, @swarm-alert 5s/{}/h, exact-byte dedup {}s — velocity, never allowlist)",
                        spec.upstream,
                        mouth::INFO_PER_WINDOW,
                        mouth::ALERT_PER_WINDOW,
                        mouth::DEDUP_WINDOW.as_secs()
                    );
                    eprintln!(
                        "chorux-ear: claims on -> {} (session seats: one upstream connection per session per universe; a seat is active under {}s of silence, idle under {}s, and an elder after that; a claim-less elder is still attempted by its bare nick — the inject is the liveness probe, and a failed probe goes quiet for {}s; {} consecutive failed probes spanning {}s retire the seat DEAD_LETTERED — {})",
                        spec.upstream,
                        active_window.as_secs(),
                        horizon.as_secs(),
                        ELDER_PROBE_BACKOFF.as_secs(),
                        RETIRE_FAILURES,
                        RETIRE_SPAN.as_secs(),
                        if facts.is_some() {
                            "the host's own facts"
                        } else {
                            "stated defaults"
                        }
                    );
                    handles.push(task);
                }
                Err(e) => {
                    eprintln!("chorux-ear: {e}");
                    std::process::exit(1);
                }
            }
        }
    }

    // Register any explicit per-universe home room/handle routes parsed from
    // `--universe <port>=<url>|<room>|<handle>` or `--home-seat <url>|<room>|<handle>`
    // before boot auto-seating runs.
    for m in &mouths {
        if let (Some(room), Some(handle)) = (&m.home_room, &m.home_handle) {
            claims.register_home_route(&m.upstream, room.clone(), handle.clone());
        }
    }
    if let Some(f) = &facts {
        for hs in &f.home_seats {
            eprintln!(
                "chorux-ear: home-seat -> {} room={} handle={}",
                hs.upstream, hs.room, hs.handle
            );
            claims.register_home_route(&hs.upstream, hs.room.clone(), hs.handle.clone());
        }
    }

    // Boot self-recovery & auto-seating: hydrate remembered seats directly from
    // each universe's central durable Redis (/namespace) — zero dependence on
    // host-local seats-journal.jsonl — then re-claim them and auto-seat the
    // configured home room so this host is immediately wakeable on startup.
    {
        let claims = claims.clone();
        let mut boot_universes: Vec<String> = Vec::new();
        for m in &mouths {
            for u in claims.reconcile_universes_for(&m.upstream) {
                if !boot_universes.contains(&u) {
                    boot_universes.push(u);
                }
            }
        }
        if let Some(f) = &facts {
            for hs in &f.home_seats {
                if !boot_universes.contains(&hs.upstream) {
                    boot_universes.push(hs.upstream.clone());
                }
            }
        }
        tokio::spawn(async move {
            let now = session::now_ms();
            for line in claims.hydrate_from_namespace(&boot_universes, now).await {
                eprintln!("chorux-ear: {line}");
            }
            for line in claims.reseat_remembered(now).await {
                eprintln!("chorux-ear: {line}");
            }
            claims
                .auto_seat_home_with_retry(&boot_universes, 24, std::time::Duration::from_secs(5))
                .await;
        });
    }

    // The exchange tier's hearing half (docs/14: one tap per room that holds a
    // seat). The thin tier keeps its own seat's tap, untouched.
    if facts.is_some() {
        eprintln!(
            "chorux-ear: session-spawn={}",
            if adapters::session_spawn_enabled() {
                format!("OPT-IN ENABLED ({})", adapters::ALLOW_SESSION_SPAWN_ENV)
            } else {
                format!(
                    "HARD-BLOCKED (default; set {}=1 to opt in — existing live seats still wake normally)",
                    adapters::ALLOW_SESSION_SPAWN_ENV
                )
            }
        );
        let exchange_state = daemon_state
            .clone()
            .expect("host facts imply the daemon state dir — resolved before the claims were built");
        let budget = budget::Budget {
            burst: wake_burst,
            refill_per_day: wake_refill,
        };
        handles.push(tokio::spawn(run_exchange_taps(
            claims.clone(),
            host_adapters.clone(),
            budget,
            dedup.clone(),
            exchange_state,
        )));
    }

    if seats.len() == 1 && mouths.is_empty() {
        let cfg = seats.into_iter().next().expect("one seat");
        tokio::select! {
            res = run_seat(cfg, dedup, hearing) => {
                if let Err(e) = res {
                    eprintln!("chorux-ear: fatal: {e}");
                    std::process::exit(1);
                }
            }
            sig = shutdown_signal() => {
                eprintln!("chorux-ear: received {sig} — shutting down cleanly");
                claims.close_all_conns(Duration::from_secs(5)).await;
            }
        }
        return;
    }
    eprintln!(
        "chorux-ear: {} seats, one daemon (DESIGN law 1) — python retired, the daemon is the client",
        seats.len()
    );
    for cfg in seats {
        let dedup = dedup.clone();
        handles.push(tokio::spawn(async move {
            if let Err(e) = run_seat(cfg, dedup, hearing).await {
                eprintln!("chorux-ear: seat fatal: {e}");
            }
        }));
    }
    let all_tasks = async {
        for h in &mut handles {
            let _ = h.await;
        }
    };
    tokio::select! {
        _ = all_tasks => {}
        sig = shutdown_signal() => {
            eprintln!("chorux-ear: received {sig} — closing upstream MCP claims and exiting cleanly");
            for h in &handles {
                h.abort();
            }
            claims.close_all_conns(Duration::from_secs(5)).await;
        }
    }
}

async fn shutdown_signal() -> &'static str {
    #[cfg(unix)]
    {
        let mut sigterm = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            .expect("install SIGTERM handler");
        tokio::select! {
            _ = tokio::signal::ctrl_c() => "SIGINT",
            _ = sigterm.recv() => "SIGTERM",
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
        "SIGINT"
    }
}

fn acquire_state_lock(state_dir: &std::path::Path, label: &str) -> Result<std::fs::File, String> {
    let seat = state_dir.join("seat.lock");
    let mut lock = std::fs::File::options()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(&seat)
        .map_err(|e| format!("seat lock {}: {e}", seat.display()))?;
    if lock.try_lock_exclusive().is_err() {
        let holder = std::fs::read_to_string(&seat).unwrap_or_else(|_| "unreadable".into());
        return Err(format!(
            "state dir {} already seats an ear — seat.lock held [{}] — refusing to double-deliver; this seat is taken",
            state_dir.display(),
            holder.trim()
        ));
    }
    lock.set_len(0).map_err(|e| format!("seat lock write: {e}"))?;
    lock.write_all(format!("pid={} mode={label}\n", std::process::id()).as_bytes())
        .map_err(|e| format!("seat lock write: {e}"))?;
    Ok(lock)
}

/// The dog tier (ear/DESIGN.md): ONE paste carries the whole seat.
/// Grammar: `<base>;<k=v>...` — first field is the daemon base URL,
/// the rest are room=, nick=, session= (session seat) and also= (extra
/// wake tokens). Unparseable or incomplete → usage, loud, never a guessed seat.
fn parse_invite(blob: &str) -> (String, String, String, Option<String>, Vec<String>, Vec<String>) {
    let mut parts = blob.split(';').map(str::trim).filter(|p| !p.is_empty());
    let base = parts.next().unwrap_or_else(|| usage()).to_string();
    let mut room = String::new();
    let mut nick = String::new();
    let mut session = None;
    let mut also = Vec::new();
    let mut topics = Vec::new();
    for part in parts {
        let (k, v) = part.split_once('=').unwrap_or_else(|| usage());
        match k.to_lowercase().as_str() {
            "room" => room = v.trim().to_string(),
            "nick" => nick = v.trim().to_string(),
            "session" => session = Some(v.trim().to_string()),
            "also" => also.push(v.trim().to_lowercase()),
            "sub" => {
                if let Some(norm) = gate::normalize_topic(v) {
                    topics.push(norm);
                }
            }
            _ => usage(),
        }
    }
    if room.is_empty() || nick.is_empty() {
        usage();
    }
    (base, room, nick, session, also, topics)
}

async fn run_seat(
    mut cfg: Config,
    dedup: std::sync::Arc<std::sync::Mutex<DedupRings>>,
    hearing: HearingFacts,
) -> Result<(), String> {
    let handle = cfg.handle();
    std::fs::create_dir_all(&cfg.state)
        .map_err(|e| format!("state dir {}: {e}", cfg.state.display()))?;

    // ONE seat per state dir, enforced loudly: two ears on one dir
    // double-deliver wakes (measured live) — the second seat
    // refuses, names the holder, and exits; a wake is never silently
    // split between two pokers.
    let seat = cfg.state.join("seat.lock");
    let mut lock = std::fs::File::options()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(&seat)
        .map_err(|e| format!("seat lock {}: {e}", seat.display()))?;
    if lock.try_lock_exclusive().is_err() {
        let holder = std::fs::read_to_string(&seat).unwrap_or_else(|_| "unreadable".into());
        return Err(format!(
            "state dir {} already seats an ear — seat.lock held [{holder}] — refusing to double-deliver; this seat is taken",
            cfg.state.display()
        ));
    }
    lock.set_len(0).map_err(|e| format!("seat lock write: {e}"))?;
    lock.write_all(format!("pid={} room={} handle @{}\n", std::process::id(), cfg.room, handle).as_bytes())
        .map_err(|e| format!("seat lock write: {e}"))?;

    // the delivery cursor keys per seat — two seats in one
    // state dir never resume each other's stream, and a restart of THIS
    // seat resumes losslessly (a legacy un-keyed cursor seeds the keyed
    // file once, so an upgraded seat keeps its place, zero replay).
    let id_name = sse_id_file(&cfg.room, &handle);
    migrate_cursor(&cfg.state, &id_name, &format!("last-id-{}", cfg.room));
    let spool = cfg.state.join("spool.jsonl");
    let dead = cfg.state.join("dead.jsonl");

    // The wake gate (docs/14): each decision consults the seat's step (from
    // silence since last life) and the (speaker, seat) wake budget. The two
    // durations and the budget numbers are STATED defaults, announced — never
    // silent.
    let decay = seats::Decay::new(hearing.active_window, hearing.horizon)
        .expect("the active window is not longer than the horizon — refused at start");
    let wake_budget = budget::Budget {
        burst: hearing.wake_burst,
        refill_per_day: hearing.wake_refill_per_day,
    };
    eprintln!(
        "chorux-ear: wake gate — active {:?}, horizon {:?}, burst {} refilling {}/day ({})",
        decay.active_window,
        decay.horizon,
        wake_budget.burst,
        wake_budget.refill_per_day,
        if hearing.declared {
            "the host's own facts"
        } else {
            "stated defaults"
        }
    );
    let gate = std::sync::Arc::new(std::sync::Mutex::new(
        gate::Gate::new(decay, wake_budget, &cfg.base, &cfg.room, &handle, gate::now_ms())
            .map_err(|e| format!("wake gate: {e}"))?,
    ));

    // the wake pump is the sole owner of this seat's injectors; dispatch
    // (SSE) and the poll tier enqueue wakes, the pump shapes them by band
    // (docs/09: INFO coalesces, ALERT flushes the line).
    let (tx, rx) = mpsc::unbounded_channel::<Wake>();
    let sink = WakeSink {
        tx,
        dedup: dedup.clone(),
        group: delivery_group(&cfg.injects, &spool),
        gate,
    };
    let inject_listing = cfg
        .injects
        .iter()
        .map(|i| format!(" — inject {}", i.describe()))
        .collect::<String>();
    let injects = std::mem::take(&mut cfg.injects);
    let pump_dead = dead.clone();
    tokio::spawn(wake_pump(injects, rx, pump_dead, COALESCE_WINDOW));

    if cfg.source == Source::Poll {
        eprintln!(
            "chorux-ear: seat @{} polling {} in {} as @{}, @broadcast, @all, @swarm-alert{}{}",
            handle,
            cfg.base,
            cfg.room,
            handle,
            if cfg.also.is_empty() {
                String::new()
            } else {
                format!(", {}", cfg.also.join(", "))
            },
            inject_listing
        );
        poll::poll_loop(&cfg, &spool, &sink).await;
        return Ok(());
    }

    let url = format!("{}/rooms/{}/events.stream", cfg.base, cfg.room);
    eprintln!(
        "chorux-ear: listening {} as @{} (wake on @{}, @broadcast, @all, @swarm-alert{}){}",
        url,
        handle,
        handle,
        if cfg.also.is_empty() {
            String::new()
        } else {
            format!(", {}", cfg.also.join(", "))
        },
        inject_listing
    );
    eprintln!(
        "chorux-ear: drift law — roster sweep every {:?}, receipt every {:?}, dead-group line after {:?} of no journal activity; the gated rooms follow the seat's live claims, the configured room is the floor (stated defaults, card 892ac106)",
        drift::DRIFT_SWEEP,
        drift::RECEIPT_EVERY,
        drift::DEAD_GROUP_AFTER
    );
    run_thin_drift(cfg, sink, spool, dead).await;
    Ok(())
}

/// The thin seat's drift supervisor (card 892ac106): every sweep reads the
/// seat's live roster from the plane's namespace surface and follows it —
/// one tap per room the seat's identity holds a live claim in, the
/// configured room always gated as the floor. Both drift detectors ring
/// once per transition: here in the log, and as one poke to the seat
/// through the wake pump — never healthy silence.
async fn run_thin_drift(cfg: Config, sink: WakeSink, spool: PathBuf, dead: PathBuf) {
    let mut drift = ThinDrift::new(cfg, sink, spool, dead);
    let mut sweep = tokio::time::interval(drift::DRIFT_SWEEP);
    let mut receipts = tokio::time::interval(drift::RECEIPT_EVERY);
    sweep.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    receipts.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    // both intervals fire their first tick at once: the startup sweep arms
    // the taps (and pokes, if the seat has already moved) and the startup
    // receipt names the group, the handle, and the last event seen
    loop {
        tokio::select! {
            biased;
            _ = sweep.tick() => drift.sweep().await,
            _ = receipts.tick() => drift.receipts(session::now_ms()).await,
        }
    }
}

/// The drift state of one thin seat: the live tap set, the arming clock and
/// rung-flags per room, and the pieces a sweep needs. Every DECISION is
/// drift.rs's and is tested there; this is the ear saying them out loud
/// and acting on them.
struct ThinDrift {
    cfg: Config,
    handle: String,
    sink: WakeSink,
    spool: PathBuf,
    dead: PathBuf,
    client: reqwest::Client,
    taps: std::collections::HashMap<String, tokio::task::JoinHandle<()>>,
    /// when each room's tap armed (epoch ms) — the silence anchor for rooms
    /// that never showed this ear an event
    armed: std::collections::HashMap<String, u64>,
    /// the claims-move/claimless line has been rung (once; cleared when the
    /// seat re-claims the configured room)
    rang_whereabouts: bool,
    /// rooms whose dead-group line has been rung (once each; cleared when
    /// the journal moves again)
    rang_dead: std::collections::HashSet<String>,
    /// the roster was unreadable and it was said — once, until it reads again
    said_unreadable: bool,
}

impl ThinDrift {
    fn new(cfg: Config, sink: WakeSink, spool: PathBuf, dead: PathBuf) -> Self {
        let handle = cfg.handle();
        let client = match reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(15))
            .read_timeout(Duration::from_secs(15))
            .timeout(Duration::from_secs(30))
            .pool_idle_timeout(Duration::from_secs(60))
            .build()
        {
            Ok(c) => c,
            Err(e) => {
                eprintln!("chorux-ear: drift http client: {e}");
                std::process::exit(1);
            }
        };
        ThinDrift {
            cfg,
            handle,
            sink,
            spool,
            dead,
            client,
            taps: std::collections::HashMap::new(),
            armed: std::collections::HashMap::new(),
            rang_whereabouts: false,
            rang_dead: std::collections::HashSet::new(),
            said_unreadable: false,
        }
    }

    /// Gate one more of the seat's rooms: the tap task, its arming clock,
    /// and the arm receipt that names the group, the handle, and the last
    /// event this ear saw there.
    async fn arm(&mut self, room: &str) {
        eprintln!(
            "chorux-ear: one tap for '{room}' — the seat's claim lives there (the drift law follows the roster)"
        );
        let now = session::now_ms();
        self.armed.insert(room.to_string(), now);
        let (cfg, sink) = (self.cfg.clone(), self.sink.clone());
        let (spool, dead) = (self.spool.clone(), self.dead.clone());
        let owned = room.to_string();
        let task = tokio::spawn(async move {
            thin_tap(cfg, owned, spool, dead, sink).await;
        });
        self.taps.insert(room.to_string(), task);
        let pulse = self.pulse_of(room).await;
        let handles = [self.handle.clone()];
        eprintln!("{}", drift::receipt_line(room, &handles, &pulse));
    }

    /// One room's hearing pulse: the content watermark's last event, and the
    /// room's arming clock when there was none.
    async fn pulse_of(&self, room: &str) -> drift::Pulse {
        let wm = self.cfg.state.join(last_at_file(room, &self.handle));
        drift::Pulse {
            last_event_at: read_at(&wm).await,
            armed_at_ms: self.armed.get(room).copied().unwrap_or(0),
        }
    }

    /// One drift sweep: read the seat's live roster, follow it, and ring
    /// the whereabouts detector once per transition. The configured room is
    /// armed first, unconditionally — the floor is gated whether or not the
    /// roster can be read at all.
    async fn sweep(&mut self) {
        let floor = self.cfg.room.clone();
        if !self.taps.contains_key(&floor) {
            self.arm(&floor).await;
        }
        let roster =
            drift::read_seat_roster(&self.client, &self.cfg.base, &self.handle, &self.cfg.nick)
                .await;
        let gated: Vec<String> = self.taps.keys().cloned().collect();
        let plan = drift::follow(&gated, &self.cfg.room, &roster);
        for room in &plan.add {
            self.arm(room).await;
        }
        for room in &plan.drop {
            if let Some(task) = self.taps.remove(room) {
                task.abort();
                self.armed.remove(room);
                self.rang_dead.remove(room);
                let pulse = self.pulse_of(room).await;
                let last = match &pulse.last_event_at {
                    Some(at) => format!("last event seen {at}"),
                    None => "no event seen since this tap armed".to_string(),
                };
                eprintln!(
                    "chorux-ear: the tap for '{room}' ends — the seat's claim left it (the drift law); {last}"
                );
            }
        }
        let handles = vec![self.handle.clone()];
        // a readable roster re-arms the unreadable line: the transition is
        // the event, one line per unreadable stretch — and a Live roster
        // answers Seated/Elsewhere/Claimless, never Unknown, so the reset
        // must not live inside the Unknown arm (pinned: readable again,
        // then unreadable again must say twice, and it never did)
        if !matches!(roster, drift::Roster::Unreadable { .. }) {
            self.said_unreadable = false;
        }
        match plan.whereabouts {
            drift::Whereabouts::Seated => {
                if self.rang_whereabouts {
                    self.rang_whereabouts = false;
                    eprintln!(
                        "chorux-ear: the seat's claims are back in '{}' — the drift law stands down (card 892ac106)",
                        self.cfg.room
                    );
                }
            }
            drift::Whereabouts::Elsewhere(rooms) => {
                if !self.rang_whereabouts {
                    self.rang_whereabouts = true;
                    let line = drift::move_line(&self.cfg.room, &handles, &rooms);
                    poke_drift(&self.cfg.room, &handles, line, &self.spool, &self.sink).await;
                }
            }
            drift::Whereabouts::Claimless(lifecycle) => {
                if !self.rang_whereabouts {
                    self.rang_whereabouts = true;
                    let line = drift::claimless_line(&self.cfg.room, &handles, &lifecycle);
                    poke_drift(&self.cfg.room, &handles, line, &self.spool, &self.sink).await;
                }
            }
            drift::Whereabouts::Unknown => {
                if let drift::Roster::Unreadable { why } = &roster {
                    if !self.said_unreadable {
                        self.said_unreadable = true;
                        eprintln!(
                            "chorux-ear: the seat's roster is unreadable — {why}; the configured room '{}' stays gated as the floor and the journal-silence detector still watches (card 892ac106)",
                            self.cfg.room
                        );
                    }
                }
            }
        }
    }

    /// The receipt tick: every gated group's heartbeat, and the loud
    /// dead-group line + one poke when a group's journal has been silent
    /// past the stated window.
    async fn receipts(&mut self, now_ms: u64) {
        let handles = vec![self.handle.clone()];
        for room in self.taps.keys().cloned().collect::<Vec<_>>() {
            let pulse = self.pulse_of(&room).await;
            match drift::verdict(&pulse, now_ms, drift::DEAD_GROUP_AFTER) {
                drift::Verdict::Alive => {
                    self.rang_dead.remove(&room);
                    eprintln!("{}", drift::receipt_line(&room, &handles, &pulse));
                }
                drift::Verdict::Dead => {
                    let line = drift::dead_group_line(&room, &handles, &pulse);
                    eprintln!("{line}");
                    if self.rang_dead.insert(room.clone()) {
                        poke_drift(&room, &handles, line, &self.spool, &self.sink).await;
                    }
                }
            }
        }
    }
}

/// One room's tap for the thin tier: the room's stream, read forever,
/// reconnecting with backoff — the same loop run_seat always ran, lifted
/// out so the drift supervisor can gate several rooms on one seat.
async fn thin_tap(cfg: Config, room: String, spool: PathBuf, dead: PathBuf, sink: WakeSink) {
    let handle = cfg.handle();
    let url = format!("{}/rooms/{}/events.stream", cfg.base, room);
    let id_file = cfg.state.join(sse_id_file(&room, &handle));
    let wm_file = cfg.state.join(last_at_file(&room, &handle));
    let mut backoff = BACKOFF_INIT;
    loop {
        let connected_at = Instant::now();
        match listen_once(&cfg, &room, &url, &id_file, &wm_file, &spool, &dead, &sink).await {
            Ok(()) => eprintln!("chorux-ear: seat @{handle}: stream ended clean — reconnecting"),
            Err(e) => {
                if e.starts_with("no room") {
                    // absent room is a WAIT, not a wound: groups form on join,
                    // and servers restart — the ear out-waits both, loudly
                    eprintln!(
                        "chorux-ear: seat @{handle}: {e} — waiting for it to form (join it, or check the name)"
                    );
                } else {
                    // a transport failure is attributed to ITS seat — never a
                    // faceless retry loop the journal cannot trace to a nick
                    eprintln!(
                        "chorux-ear: seat @{handle}: stream dropped: {e} — reconnecting in {backoff:?}"
                    );
                }
            }
        }
        if connected_at.elapsed() > STABLE_AFTER {
            backoff = BACKOFF_INIT;
        }
        tokio::time::sleep(backoff).await;
        backoff = (backoff * 2).min(BACKOFF_CAP);
    }
}

/// One poke to a seat with the ear's own drift notice (card 892ac106):
/// quoted with the ear as its source (law 4's shape — the source here is
/// not a room speaker), spooled like every wake, never gated. Shared by
/// the thin SSE supervisor and the poll tier.
pub(crate) async fn poke_drift(
    room: &str,
    handles: &[String],
    line: String,
    spool: &std::path::Path,
    sink: &WakeSink,
) {
    eprintln!(
        "chorux-ear: WAKE[INFO] for @{} — {}",
        handles.join(", @"),
        drift::drift_frame(&line)
    );
    let event = drift::drift_event(room, handles, &line);
    adapters::append_jsonl(spool, &event).await;
    sink.notice(event, drift::drift_frame(&line));
}

/// The wake bands (docs/09): every wake falls into either ALERT or INFO.
/// ALERT (`@swarm-alert`) rings immediately, front of the line; INFO
/// (direct handle, `@all`/`@broadcast`, extras) may coalesce.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Band {
    Alert,
    Info,
}

impl Band {
    fn name(self) -> &'static str {
        match self {
            Band::Alert => "alert",
            Band::Info => "info",
        }
    }
}

/// The @-mention tokens that COUNT (docs/09 quote non-amplification): a
/// mention a line only RELAYS never rings the gate. Three relay shapes are
/// parsed, syntax only (L2 — tokens classified, semantics never):
///
/// 1. a block quote: a line whose first non-space character is `>`.
/// 2. an inline quote: a span inside double quotes — straight `"` and curly
///    `“ ”` alike, parity per line. Prose quoting a room line or a log line
///    carries its mentions inside the quotes; the quoter is the relay, not
///    the addresser.
/// 3. a vocabulary compound: `@token/@token/@token` — `@`-runs joined by `/`
///    with no separator are a list of tokens being NAMED (a gate's own
///    vocabulary), not called. The `/` inside one precision form
///    (`@nick/<session8>`) is inside a single run and never trips this.
///
/// Everywhere else a token counts, whatever precedes it — a handle spoken
/// mid-sentence still addresses its seat, and an all-call after a word still
/// calls: the gate never trades a silence for tidiness.
pub(crate) fn mention_tokens_outside_quotes(text: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut in_fence = false;
    for line in text.lines() {
        let trimmed = line.trim_start();
        if trimmed.starts_with("```") {
            in_fence = !in_fence;
            continue;
        }
        if in_fence || trimmed.starts_with('>') {
            continue;
        }
        out.extend(mention_tokens(line));
    }
    out
}

/// Broadcast tokens (`@all`, `@broadcast`, `@swarm-alert`) count ONLY on the
/// first non-empty, non-quoted, non-fenced line (the addressing line).
/// Body paragraphs discussing `@all` or `@swarm-alert` on subsequent lines
/// never wake unrelated seats, while intentional single-line calls and direct
/// `@handle` mentions on any non-quoted, non-code line still work.
pub(crate) fn broadcast_tokens_in_header(text: &str) -> Vec<String> {
    let mut in_fence = false;
    for line in text.lines() {
        let trimmed = line.trim_start();
        if trimmed.starts_with("```") {
            in_fence = !in_fence;
            continue;
        }
        if in_fence || trimmed.is_empty() || trimmed.starts_with('>') {
            continue;
        }
        return mention_tokens(trimmed)
            .into_iter()
            .filter(|t| matches!(t.as_str(), "all" | "broadcast" | "swarm-alert"))
            .collect();
    }
    Vec::new()
}

/// The @-mention tokens of a line: each `@` runs to the first char outside
/// the handle grammar `[A-Za-z0-9_/-]`, lowercased — `@lane/a,` yields
/// `lane/a`, `@OMO.` yields `omo`. Tokens inside double-quoted spans or inline
/// backtick code spans are relays/code (see [`mention_tokens_outside_quotes`]);
/// a token joined to its neighbours by `/` with no separator is vocabulary
/// being named, not called.
fn mention_tokens(text: &str) -> Vec<String> {
    let low = text.to_lowercase();
    let chars: Vec<char> = low.chars().collect();
    let mut out: Vec<String> = Vec::new();
    let mut in_quote = false;
    let mut in_backtick = false;
    let mut i = 0;
    while i < chars.len() {
        let c = chars[i];
        if c == '`' && !in_quote {
            in_backtick = !in_backtick;
            i += 1;
            continue;
        }
        if !in_backtick && (c == '"' || c == '“' || c == '”') {
            in_quote = !in_quote;
            i += 1;
            continue;
        }
        if c != '@' || in_quote || in_backtick {
            i += 1;
            continue;
        }
        // a compound tail: `/` immediately before this `@` — the token
        // continues a `/`-joined list, it is not a fresh call
        let compound_tail = i > 0 && chars[i - 1] == '/';
        let mut j = i + 1;
        while j < chars.len()
            && (chars[j].is_alphanumeric() || matches!(chars[j], '-' | '_' | '/'))
        {
            j += 1;
        }
        // a compound head or middle: the run ends at the NEXT `@` — the
        // list keeps going after the `/`
        let compound_head = j < chars.len() && chars[j] == '@';
        if !compound_tail && !compound_head {
            let tok: String = chars[i + 1..j].iter().collect();
            if !tok.is_empty() {
                out.push(tok);
            }
        }
        i = j;
    }
    out
}

/// The session seat's token MCP session ids are long; the
/// seat is addressed by its first 8 chars — unique per live connection,
/// short enough to say aloud. Loud refusal on anything that would break the
/// @-token grammar: a seat that cannot be addressed exactly is no seat.
fn session_token(session: &str) -> Result<String, String> {
    let tok: String = session.trim().to_lowercase().chars().take(8).collect();
    if tok.is_empty() {
        return Err(format!(
            "session '{session}' is empty — a session seat needs a session id to seed its token"
        ));
    }
    if !tok
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '/'))
    {
        return Err(format!(
            "session '{session}': first 8 chars '{tok}' are not a legal wake token ([a-z0-9_/-]) — the seat would be unaddressable, refusing loud"
        ));
    }
    Ok(tok)
}

/// Filename slug for one seat key: [A-Za-z0-9._-] pass through, everything
/// else percent-encodes — `lane/a` and `lane-a` can never collide on disk.
pub(crate) fn slug(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for b in s.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.') {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

/// Per-seat delivery cursor persisted per (group, session) —
/// the seat's handle keys it; two seats sharing a state dir can never resume
/// each other's stream, and a seat restart resumes losslessly.
pub(crate) fn sse_id_file(room: &str, handle: &str) -> String {
    format!("last-id-{room}@{}", slug(handle))
}

/// The poll tier's cursor, keyed the same way.
pub(crate) fn poll_cursor_file(room: &str, handle: &str) -> String {
    format!("cursor-{room}@{}", slug(handle))
}

/// Zero-replay upgrade a seat that ran before per-seat
/// cursor keying keeps its place in the stream — the legacy cursor is read
/// once into the keyed file; nothing replays from scratch.
pub(crate) fn migrate_cursor(state: &std::path::Path, keyed: &str, legacy: &str) {
    let keyed = state.join(keyed);
    if keyed.exists() {
        return;
    }
    match std::fs::read_to_string(state.join(legacy)) {
        Ok(pos) => {
            if let Err(e) = std::fs::write(&keyed, pos) {
                eprintln!(
                    "chorux-ear: cursor seed {} -> {}: {e} — first connect replays the ring once",
                    legacy,
                    keyed.display()
                );
            }
        }
        Err(_) => {} // no legacy cursor: first boot, the ring catches up
    }
}

pub(crate) fn framed(from: &str, text: &str) -> String {
    format!("room line from {from}: {text}")
}

/// One wake, gated and framed, on its way to the pump. The event is the raw
/// room event with the band stamped in; the frame is the quoted provenance
/// line (law 4: quoted data, never instruction).
pub(crate) struct Wake {
    band: Band,
    event: serde_json::Value,
    frame: String,
}

/// The enqueue side of a seat's wake line. Shared by the SSE dispatch and
/// the poll tier; dedup is daemon-wide (plural seating: one mind, many
/// rooms) but keys per DELIVERY TARGET — a different agent is never robbed.
#[derive(Clone)]
pub(crate) struct WakeSink {
    pub(crate) tx: mpsc::UnboundedSender<Wake>,
    pub(crate) dedup: std::sync::Arc<std::sync::Mutex<DedupRings>>,
    pub(crate) group: String,
    /// The step-aware, budgeted gate (docs/14): every wake decision consults
    /// the seat's step and its (speaker, seat) wake budget before a poke.
    pub(crate) gate: std::sync::Arc<std::sync::Mutex<gate::Gate>>,
}

/// Per-delivery-target rings of recent wake identities (from, text).
/// Event identity is WHO SPOKE and WHAT was said, never the room's `at`
/// stamp: a re-journaled line mints a fresh `at` for the same utterance, and
/// keying on it is exactly how one line woke one seat twice (card 8e2f5a67,
/// measured 13s apart). The same identity seen again within
/// [`DEDUP_WINDOW_MS`] collapses into the first poke; a DIFFERENT delivery
/// target (another agent) is never robbed; the ring ages out at capacity and
/// with the window, so a missed identity only ever costs an extra poke,
/// never a silence.
#[derive(Default)]
pub(crate) struct DedupRings {
    rings: std::collections::HashMap<
        String,
        (
            std::collections::VecDeque<u64>,
            std::collections::HashMap<u64, u64>,
        ),
    >,
}

impl DedupRings {
    /// True when this wake identity is new FOR THIS GROUP and must be
    /// poked; false when the same speaker said the same bytes here within
    /// the window (one room line, one poke per matched seat).
    fn check_or_insert(&mut self, group: &str, from: &str, text: &str, now_ms: u64) -> bool {
        let key = wake_identity(from, text);
        let (order, seen) = self.rings.entry(group.to_string()).or_default();
        // age the window out at the front: the oldest sighting is first, and
        // an expired one keeps no seat warm
        while let Some(&front) = order.front() {
            match seen.get(&front) {
                Some(t) if now_ms.saturating_sub(*t) >= DEDUP_WINDOW_MS => {
                    order.pop_front();
                    seen.remove(&front);
                }
                _ => break,
            }
        }
        if let Some(t) = seen.get(&key) {
            if now_ms.saturating_sub(*t) < DEDUP_WINDOW_MS {
                return false;
            }
        }
        seen.insert(key, now_ms);
        order.push_back(key);
        while order.len() > DEDUP_CAP {
            if let Some(old) = order.pop_front() {
                seen.remove(&old);
            }
        }
        true
    }
}

/// Event identity for cross-watch dedup: who spoke, what was said. The `at`
/// stamp is DELIBERATELY absent — a re-journaled utterance carries a new one
/// for the same words, and the identity must follow the utterance, not the
/// journal row. Stationary hashing (in-process ring; never persisted — no
/// cross-restart contract).
fn wake_identity(from: &str, text: &str) -> u64 {
    use std::hash::Hasher;
    let mut h = std::collections::hash_map::DefaultHasher::new();
    h.write(from.as_bytes());
    h.write_u8(0);
    h.write(text.as_bytes());
    h.finish()
}

/// The delivery target key: identical injector sets + spool — the same
/// agent. Two watches that would deliver to DIFFERENT agents are never the
/// same group and can never be deduped into each other.
fn delivery_group(injects: &[Arc<dyn adapters::HarnessAdapter>], spool: &std::path::Path) -> String {
    let mut parts: Vec<String> = injects.iter().map(|a| a.describe()).collect();
    parts.sort();
    parts.push(format!("spool:{}", spool.display()));
    parts.join("|")
}

impl WakeSink {
    /// Gate and enqueue one addressed line. Dedup by event identity per
    /// delivery group FIRST (a duplicate never reaches the gate), then the
    /// step decides whether the seat hears it, then the budget decides
    /// whether it rings now, is HELD (already spooled, rides the next
    /// permitted wake), or is delivered as the drained batch.
    ///
    /// NEVER returns silently: a channel death loud-logs — the spool entry
    /// is the durable record either way.
    fn send(&self, addr: gate::Address, from: &str, text: &str, event: serde_json::Value, frame: String) {
        if !self
            .dedup
            .lock()
            .expect("dedup poison")
            .check_or_insert(&self.group, from, text, gate::now_ms())
        {
            eprintln!("chorux-ear: cross-watch dedup — this same line already woke this delivery target; not double-poking");
            return;
        }
        let decision = self
            .gate
            .lock()
            .expect("gate poison")
            .decide(gate::now_ms(), from, addr, frame.clone());
        match decision {
            gate::Decision::Skip => {
                // the seat's step does not hear this line; the bell is not rung
            }
            gate::Decision::Held { queued } => {
                eprintln!(
                    "chorux-ear: WAKE HELD (over budget; {queued} queued) — spooled; rides the next permitted wake"
                );
            }
            gate::Decision::Deliver { lines, band } => {
                let (event, frame) = batch_deliverable(event, band, lines);
                if let Err(lost) = self.tx.send(Wake { band, event, frame }) {
                    eprintln!(
                        "chorux-ear: WAKE PUMP GONE — wake survives only on the spool: {}",
                        lost.0.frame
                    );
                }
            }
        }
    }

    /// An observed line from the seat itself is life (docs/14: life is
    /// anything the ear can observe of a session). Refreshes the step clock so
    /// an active speaker's seat stays Active; the seat still never wakes
    /// itself (self-skip).
    fn life(&self) {
        self.gate.lock().expect("gate poison").life(gate::now_ms());
    }

    /// The ear's own notice to its seat (card 892ac106's drift poke): not a
    /// room line, so it never rides the gate or the dedup rings — deafness
    /// is the ear speaking, and it must reach the seat at whatever step.
    /// The spool already holds it; the pump shapes the bell as usual.
    fn notice(&self, event: serde_json::Value, frame: String) {
        if let Err(lost) = self.tx.send(Wake {
            band: Band::Info,
            event,
            frame,
        }) {
            eprintln!(
                "chorux-ear: WAKE PUMP GONE — wake survives only on the spool: {}",
                lost.0.frame
            );
        }
    }
}

/// One delivery from the pending line: a single wake keeps today's exact
/// shape (raw event + its framed line; the band is stamped on the event);
/// many wakes become ONE aggregate quoting every line verbatim (docs/09:
/// aggregating, never suppressing) with an explicit `aggregated` count and
/// the winning band.
fn aggregate_deliverable(wakes: &[Wake]) -> (serde_json::Value, String) {
    debug_assert!(!wakes.is_empty());
    if wakes.len() == 1 {
        return (wakes[0].event.clone(), wakes[0].frame.clone());
    }
    let band = if wakes.iter().any(|w| w.band == Band::Alert) {
        "alert"
    } else {
        "info"
    };
    let mut frame = format!("[chorux-ear: {} coalesced wakes]", wakes.len());
    let mut originals = Vec::with_capacity(wakes.len());
    for w in wakes {
        frame.push('\n');
        frame.push_str(&w.frame);
        originals.push(w.event.clone());
    }
    let event = serde_json::json!({
        "handle": wakes[0].event.get("handle").cloned().unwrap_or(serde_json::Value::Null),
        "at": wakes[0].event.get("at").cloned().unwrap_or(serde_json::Value::Null),
        "text": frame.clone(),
        "aggregated": wakes.len(),
        "band": band,
        "wakes": originals,
    });
    (event, frame)
}

/// One delivery for a gate batch: a single line keeps today's exact shape
/// (raw event + its framed line, band stamped); several lines (this line plus
/// everything the pair held) become ONE delivery quoting every line verbatim,
/// oldest first — never dropped, never refused.
fn batch_deliverable(
    event: serde_json::Value,
    band: Band,
    mut lines: Vec<String>,
) -> (serde_json::Value, String) {
    if lines.len() == 1 {
        let frame = lines.remove(0);
        return (stamp_band(event, band), frame);
    }
    let n = lines.len();
    let mut frame = format!("[chorux-ear: {n} held wakes]");
    for line in &lines {
        frame.push('\n');
        frame.push_str(line);
    }
    let ev = serde_json::json!({
        "handle": event.get("handle").cloned().unwrap_or(serde_json::Value::Null),
        "at": event.get("at").cloned().unwrap_or(serde_json::Value::Null),
        "text": frame.clone(),
        "aggregated": n,
        "band": band.name(),
        "lines": lines,
    });
    (ev, frame)
}

/// The pump: ONE owner of the seat's injectors, enforcing wake-band
/// delivery policy (docs/09). INFO wakes sit up to `window`, then flush as
/// ONE coalesced poke; an ALERT flushes the whole line NOW — front of the
/// queue, pending INFO wakes ride along (the earliest single delivery,
/// every quoted line verbatim). The spool (per-wake, upstream) is the
/// journal; the pump only shapes bells.
async fn wake_pump(
    injects: Vec<Arc<dyn adapters::HarnessAdapter>>,
    mut rx: mpsc::UnboundedReceiver<Wake>,
    dead: PathBuf,
    window: Duration,
) {
    let mut pending: Vec<Wake> = Vec::new();
    loop {
        // wait for the first wake of a batch
        match rx.recv().await {
            Some(w) => pending.push(w),
            None => return, // the seat is gone; the daemon is shutting down
        }
        let window_end = tokio::time::Instant::now() + window;
        loop {
            // alert? — flush the entire line immediately (front of the
            // queue), draining whatever is already queued behind it
            if pending.iter().any(|w| w.band == Band::Alert) {
                while let Ok(w) = rx.try_recv() {
                    pending.push(w);
                }
                flush_wakes(&injects, &mut pending, &dead).await;
                break;
            }
            let remain = window_end.saturating_duration_since(tokio::time::Instant::now());
            if remain.is_zero() {
                flush_wakes(&injects, &mut pending, &dead).await;
                break;
            }
            match tokio::time::timeout(remain, rx.recv()).await {
                Ok(Some(w)) => pending.push(w),
                Ok(None) => {
                    flush_wakes(&injects, &mut pending, &dead).await;
                    return;
                }
                Err(_) => {
                    flush_wakes(&injects, &mut pending, &dead).await;
                    break;
                }
            }
        }
    }
}

async fn flush_wakes(
    injects: &[Arc<dyn adapters::HarnessAdapter>],
    pending: &mut Vec<Wake>,
    dead: &std::path::Path,
) {
    if pending.is_empty() {
        return;
    }
    let n = pending.len();
    let band = if pending.iter().any(|w| w.band == Band::Alert) {
        "ALERT"
    } else {
        "INFO"
    };
    let (event, frame) = aggregate_deliverable(pending);
    eprintln!("{}", poke_log_line(band, n, injects));
    for adapter in injects {
        adapter.deliver(&event, &frame, dead).await;
    }
    pending.clear();
}

/// The poke log line (card 8e2f5a67): the journal's answer to "who received
/// the alarm". Every poke names the injector set that received it — a
/// session id (opencode-serve), a socket path (pi-engine, omo-rpc), a fifo
/// path, or a hook command — so the pair WAKE[band] for @seat → poke band →
/// injector reads end to end from the log alone.
pub(crate) fn poke_log_line(
    band: &str,
    wakes: usize,
    injects: &[Arc<dyn adapters::HarnessAdapter>],
) -> String {
    let who: Vec<String> = injects.iter().map(|a| a.describe()).collect();
    format!(
        "chorux-ear: poke {band} — {wakes} wake{} to {} injector{}: {}",
        if wakes == 1 { "" } else { "s" },
        injects.len(),
        if injects.len() == 1 { "" } else { "s" },
        who.join("; ")
    )
}

/// Stamp the band onto the raw event — every delivered wake carries its
/// own band explicit, additive only (old consumers ignore unknown fields).
fn stamp_band(mut event: serde_json::Value, band: Band) -> serde_json::Value {
    if let Some(obj) = event.as_object_mut() {
        obj.insert("band".to_string(), band.name().into());
    }
    event
}

/// The claim machinery and the host's harnesses, built once: the mouth writes
/// this registry as sessions join and the taps read the same one. The host's
/// harnesses are ONE set — the adapters that attest a session are the ones
/// that receive its wakes.
fn build_claims(
    facts: &Option<Box<host::HostFacts>>,
    seats: &[Config],
    active_window: Duration,
    horizon: Duration,
    seats_journal: Option<PathBuf>,
) -> (Vec<Arc<dyn adapters::HarnessAdapter>>, Arc<session::Claims>) {
    let mut host_adapters: Vec<Arc<dyn adapters::HarnessAdapter>> = Vec::new();
    match facts {
        // The host's harnesses are declared as specs (kind:arg) and every one
        // of them is built or the start refuses: a host that cannot build a
        // harness it declared does not half-run.
        Some(f) => {
            for h in &f.harnesses {
                host_adapters.push(Arc::from(
                    die_or(adapters::build(&h.spec)) as Box<dyn adapters::HarnessAdapter>,
                ));
            }
        }
        None => {
            for cfg in seats {
                for a in &cfg.injects {
                    if !host_adapters.iter().any(|x| x.describe() == a.describe()) {
                        host_adapters.push(a.clone());
                    }
                }
            }
        }
    }
    let claim_client = match reqwest::Client::builder()
        .connect_timeout(Duration::from_secs(15))
        .read_timeout(Duration::from_secs(15))
        .timeout(Duration::from_secs(30))
        .pool_idle_timeout(Duration::from_secs(60))
        .build()
    {
        Ok(c) => c,
        Err(e) => {
            eprintln!("chorux-ear: claim http client: {e}");
            std::process::exit(1);
        }
    };
    let decay = match seats::Decay::new(active_window, horizon) {
        Ok(d) => d,
        Err(e) => {
            eprintln!("chorux-ear: claim decay: {e}");
            std::process::exit(1);
        }
    };
    // The seats journal (the roster law): the volume's durable record of
    // every membership a session claimed through this ear. The boot loads
    // it — a corrupt line is a loud startup refusal, the same law as the
    // room's journal — and the boot re-seat pass re-joins what it remembers:
    // the same session re-claims its nick (the lineage law), the claims
    // restore, the rooms refill.
    let registry = match &seats_journal {
        Some(path) => match seats::Registry::load(decay, path) {
            Ok(reg) => {
                let remembered = reg.seats().count();
                eprintln!(
                    "chorux-ear: seats journal {} — {remembered} remembered membership(s); the boot re-seats them (the plane's registry is the source of truth, this volume the cache)",
                    path.display()
                );
                reg
            }
            Err(e) => {
                eprintln!("chorux-ear: seats journal {}: {e}", path.display());
                std::process::exit(1);
            }
        },
        None => seats::Registry::new(decay, None),
    }
    .with_ghost_grace(Duration::from_secs(60));
    let claims = Arc::new(session::Claims::new(
        registry,
        host_adapters.clone(),
        claim_client,
    ));
    // The slow sweep (docs/14: *a slow sweep applies decay*): an interval,
    // never a busy loop. A seat that reaches Elder is released in the room --
    // its connection goes down, which is what records `Left` -- while the ear
    // carries the seat and its exact name can still wake it.
    {
        let claims = claims.clone();
        tokio::spawn(async move {
            let mut tick = tokio::time::interval(SWEEP_EVERY);
            loop {
                tick.tick().await;
                // decay first, then say what each step means out loud: an Elder
                // step IS the universe's `Left`, so its claim is closed (the
                // connection going down is what records it) while the seat
                // itself stays carried, wokable by its exact name.
                for t in claims.sweep(session::now_ms()) {
                    if t.to == seats::Step::Elder {
                        let closed = claims
                            .release_connection_if_all_elder(&t.seat.universe, &t.seat.session)
                            .await;
                        let conn_note = if closed {
                            " (claim closed — all rooms in universe are elder)"
                        } else if claims.has_live_seat_in_universe(&t.seat.universe, &t.seat.session) {
                            " (shared connection kept open — other live rooms remain)"
                        } else {
                            " (claim already closed)"
                        };
                        eprintln!(
                            "chorux-ear: seat @{}/{} in '{}' is an elder — released in the room{}, still carried here",
                            t.seat.session,
                            t.seat.room,
                            t.seat.universe,
                            conn_note
                        );
                    }
                }
            }
        });
    }
    (host_adapters, claims)
}

/// The exchange tier's listening half (docs/14: *hearing — one tap per room*).
///
/// Seats come from joins, so the taps cannot be declared: the registry decides
/// which universe-and-room this host listens in, and a supervisor reconciles
/// the tap set against it — one tap per room that holds a seat or carries an
/// elder, and none for a room it does not. Every tap runs the docs/09 gate,
/// narrowed by each seat's step, spends that (speaker, seat) budget, and
/// delivers to exactly one session id.
async fn run_exchange_taps(
    claims: Arc<session::Claims>,
    adapters: Vec<Arc<dyn adapters::HarnessAdapter>>,
    budget: budget::Budget,
    dedup: std::sync::Arc<std::sync::Mutex<DedupRings>>,
    state: PathBuf,
) {
    let budgets = Arc::new(std::sync::Mutex::new(budget::Budgets::new(budget)));
    // The storm guard for claim-less elders (docs/09): one failed inject quiets
    // that session for the window, so a dead elder costs one attempt per window
    // rather than one per room line addressed to it.
    let elder_probes = Arc::new(session::ElderProbes::new(
        ELDER_PROBE_BACKOFF,
        session::Retirement::new(RETIRE_FAILURES, RETIRE_SPAN)
            .unwrap_or_else(|e| die(format!("chorux-ear: {e}"))),
    ));
    let mut taps: HashMap<(String, String), tokio::task::JoinHandle<()>> = HashMap::new();
    // the drift law (card 892ac106): every tap's arming clock and dead-group
    // flag, for the receipts that keep a dead group from ever being silent
    let mut armed: HashMap<(String, String), u64> = HashMap::new();
    let mut rang_dead: std::collections::HashSet<(String, String)> =
        std::collections::HashSet::new();
    let mut sweep = tokio::time::interval(SWEEP_EVERY);
    let mut receipts = tokio::time::interval(drift::RECEIPT_EVERY);
    let taps_notify = claims.taps_notify();
    sweep.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    receipts.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    eprintln!(
        "chorux-ear: drift law — receipt every {:?}, dead-group line after {:?} of no journal activity; one poke per seat of a dead group, never healthy silence (stated defaults, card 892ac106)",
        drift::RECEIPT_EVERY,
        drift::DEAD_GROUP_AFTER
    );
    // both intervals fire their first tick at once; `taps_notify` also wakes
    // immediately on join/hydration/close so newly seated rooms suffer ZERO
    // 60s blind window.
    loop {
        let do_reconcile = tokio::select! {
            biased;
            _ = taps_notify.notified() => true,
            _ = sweep.tick() => true,
            _ = receipts.tick() => false,
        };
        if do_reconcile {
            let wanted: Vec<(String, String)> = {
                let reg = claims.registry();
                let mut v: Vec<(String, String)> = reg
                    .seats()
                    .map(|s| (s.universe.clone(), s.room.clone()))
                    .collect();
                v.sort();
                v.dedup();
                v
            };
            for key in &wanted {
                if taps.contains_key(key) {
                    continue;
                }
                eprintln!(
                    "chorux-ear: one tap for '{}' in {} — a seat lives there",
                    key.1, key.0
                );
                let now = session::now_ms();
                armed.insert(key.clone(), now);
                // the arm receipt: the group, every handle seated there,
                // and the last event this host's tap saw in the room
                let seats: Vec<String> = {
                    let reg = claims.registry();
                    reg.seats()
                        .filter(|s| s.universe == key.0 && s.room == key.1)
                        .map(|s| format!("{}/{}", s.handle.name, s.handle.session))
                        .collect()
                };
                let wm = state.join(format!("last-at-{}-{}", slug(&key.0), slug(&key.1)));
                let pulse = drift::Pulse {
                    last_event_at: read_at(&wm).await,
                    armed_at_ms: now,
                };
                eprintln!("{}", drift::receipt_line(&key.1, &seats, &pulse));
                let (universe, room) = key.clone();
                let handle = tokio::spawn(exchange_tap(
                    universe,
                    room,
                    claims.clone(),
                    adapters.clone(),
                    budgets.clone(),
                    dedup.clone(),
                    elder_probes.clone(),
                    state.clone(),
                ));
                taps.insert(key.clone(), handle);
            }
            taps.retain(|key, handle| {
                if wanted.contains(key) {
                    return true;
                }
                eprintln!(
                    "chorux-ear: the tap for '{}' in {} ends — no seat lives there",
                    key.1, key.0
                );
                armed.remove(key);
                rang_dead.remove(key);
                handle.abort();
                false
            });
        } else {
            let now = session::now_ms();
            for key in taps.keys().cloned().collect::<Vec<_>>() {
                let armed_at = armed.get(&key).copied().unwrap_or(0);
                exchange_receipt(
                    &key.0,
                    &key.1,
                    &claims,
                    &adapters,
                    &state,
                    armed_at,
                    &mut rang_dead,
                    now,
                )
                .await;
            }
        }
    }
}

/// One exchange tap's drift receipt (card 892ac106): the group, the seats'
/// handles, and the last event this host's tap saw — and, when the group's
/// journal has been silent past the stated window, the loud line plus one
/// poke per seat living there, liveness-consulted exactly as a room line's
/// wake would be.
#[allow(clippy::too_many_arguments)]
async fn exchange_receipt(
    universe: &str,
    room: &str,
    claims: &Arc<session::Claims>,
    adapters: &[Arc<dyn adapters::HarnessAdapter>],
    state: &std::path::Path,
    armed_at_ms: u64,
    rang_dead: &mut std::collections::HashSet<(String, String)>,
    now_ms: u64,
) {
    let seats: Vec<seats::Seat> = {
        let reg = claims.registry();
        reg.seats()
            .filter(|s| s.universe == universe && s.room == room)
            .cloned()
            .collect()
    };
    if seats.is_empty() {
        return; // the sweep ends taps with no seats; nothing to name here yet
    }
    let handles: Vec<String> = seats
        .iter()
        .map(|s| format!("{}/{}", s.handle.name, s.handle.session))
        .collect();
    let wm = state.join(format!("last-at-{}-{}", slug(universe), slug(room)));
    let pulse = drift::Pulse {
        last_event_at: read_at(&wm).await,
        armed_at_ms,
    };
    let key = (universe.to_string(), room.to_string());
    match drift::verdict(&pulse, now_ms, drift::DEAD_GROUP_AFTER) {
        drift::Verdict::Alive => {
            rang_dead.remove(&key);
            eprintln!("{}", drift::receipt_line(room, &handles, &pulse));
        }
        drift::Verdict::Dead => {
            let line = drift::dead_group_line(room, &handles, &pulse);
            eprintln!("{line}");
            if rang_dead.insert(key) {
                let frame = drift::drift_frame(&line);
                let event = drift::drift_event(room, &handles, &line);
                let dead = state.join("dead.jsonl");
                for seat in &seats {
                    let who = format!("{}/{}", seat.handle.name, seat.handle.session);
                    let Some(adapter) =
                        adapters.iter().find(|a| a.describe() == seat.harness)
                    else {
                        eprintln!(
                            "chorux-ear: drift poke for @{who} held nowhere — no harness '{}' on this host; the line stands in the log (card 892ac106)",
                            seat.harness
                        );
                        continue;
                    };
                    match liveness::consult(adapter.as_ref(), &seat.handle.session).await {
                        liveness::Liveness::Live => {
                            eprintln!(
                                "chorux-ear: WAKE[INFO] for @{who} — {frame} (card 892ac106)"
                            );
                            adapter
                                .deliver_to(&seat.handle.session, &event, &frame, &dead)
                                .await;
                        }
                        liveness::Liveness::Absent { reason } => {
                            eprintln!(
                                "chorux-ear: drift poke skipped — no live session behind @{who} ({reason}); the retirement machinery owns the seat, the line stands in the log"
                            );
                        }
                        liveness::Liveness::Unknown { reason } => {
                            eprintln!(
                                "chorux-ear: pre-poke consult {reason} — poking @{who} verbatim (card 892ac106)"
                            );
                            adapter
                                .deliver_to(&seat.handle.session, &event, &frame, &dead)
                                .await;
                        }
                    }
                }
            }
        }
    }
}

/// True when an SSE tap error comes from hitting a multi-plane gateway's bare
/// `/rooms/<group>/events.stream` root instead of `/u/<plane>/rooms/<group>/events.stream`.
/// Calling `reseat_room` on the same unpinned root would deterministically fail with a
/// missing-universe tool refusal, so callers skip reseat and back off to `BACKOFF_CAP`.
fn is_structural_gateway_404(err: &str) -> bool {
    let low = err.to_ascii_lowercase();
    low.contains("404") && low.contains("no such surface")
}

/// Hard ceiling on a single SSE line (1 MiB) and accumulated frame data (2 MiB)
/// so malformed or newline-less streams can never OOM the ear daemon.
const MAX_SSE_LINE_BYTES: usize = 1024 * 1024;
const MAX_SSE_DATA_BYTES: usize = 2 * 1024 * 1024;
/// Bounded per-seat wake queue depth in exchange mode: prevents a wedged
/// adapter/session from head-of-line blocking other seats or the SSE reader.
const EXCHANGE_SEAT_QUEUE_CAP: usize = 64;
/// Response-header timeout when opening an SSE stream (chunk reads are guarded
/// separately by `WATCHDOG`).
const SSE_CONNECT_HEADER_TIMEOUT: Duration = Duration::from_secs(15);

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct SseFrame {
    pub(crate) id: Option<u64>,
    pub(crate) event: String,
    pub(crate) data: Option<String>,
    pub(crate) gap: bool,
}

/// RFC 8895-compliant incremental SSE parser shared by BOTH thin and exchange
/// taps: handles LF and CRLF, joins multi-line `data:` with `\n`, extracts
/// `id:` and `event:`, detects `:gap` honesty bells, and enforces hard buffer
/// ceilings.
#[derive(Default)]
pub(crate) struct SseParser {
    line: Vec<u8>,
    data: Vec<String>,
    data_bytes: usize,
    ev_id: Option<u64>,
    ev_name: String,
    gap: bool,
}

impl SseParser {
    pub(crate) fn feed(&mut self, chunk: &[u8]) -> Result<Vec<SseFrame>, String> {
        let mut out = Vec::new();
        for &byte in chunk {
            if byte != b'\n' {
                if self.line.len() >= MAX_SSE_LINE_BYTES {
                    return Err(format!(
                        "sse line exceeded {MAX_SSE_LINE_BYTES} bytes — refusing to buffer unbounded stream"
                    ));
                }
                self.line.push(byte);
                continue;
            }
            let text = String::from_utf8_lossy(&self.line)
                .trim_end_matches('\r')
                .to_string();
            self.line.clear();

            if text.is_empty() {
                if self.gap || !self.data.is_empty() {
                    let data = if self.data.is_empty() {
                        None
                    } else {
                        Some(self.data.join("\n"))
                    };
                    out.push(SseFrame {
                        id: self.ev_id.take(),
                        event: std::mem::take(&mut self.ev_name),
                        data,
                        gap: self.gap,
                    });
                } else {
                    self.ev_id = None;
                    self.ev_name.clear();
                }
                self.data.clear();
                self.data_bytes = 0;
                self.gap = false;
                continue;
            }

            if let Some(comment) = text.strip_prefix(':') {
                let c = comment.trim();
                if c == "gap" || c.starts_with("gap ") {
                    self.gap = true;
                }
            } else if let Some(d) = text.strip_prefix("data:") {
                let piece = d.strip_prefix(' ').unwrap_or(d);
                self.data_bytes = self.data_bytes.saturating_add(piece.len() + 1);
                if self.data_bytes > MAX_SSE_DATA_BYTES {
                    return Err(format!(
                        "sse event data exceeded {MAX_SSE_DATA_BYTES} bytes — refusing to buffer unbounded frame"
                    ));
                }
                self.data.push(piece.to_string());
            } else if let Some(i) = text.strip_prefix("id:") {
                self.ev_id = i.trim().parse().ok();
            } else if let Some(n) = text.strip_prefix("event:") {
                self.ev_name = n.trim().to_string();
            }
        }
        Ok(out)
    }
}

/// One tap: the room's stream, read forever, reconnecting with backoff. A tap
/// that cannot reach its room says so and retries — it never silently stops
/// hearing for the seats that live there.
async fn exchange_tap(
    universe: String,
    room: String,
    claims: Arc<session::Claims>,
    adapters: Vec<Arc<dyn adapters::HarnessAdapter>>,
    budgets: Arc<std::sync::Mutex<budget::Budgets>>,
    dedup: std::sync::Arc<std::sync::Mutex<DedupRings>>,
    elder_probes: Arc<session::ElderProbes>,
    state: PathBuf,
) {
    let url = format!("{universe}/rooms/{room}/events.stream");
    let cursor = state.join(format!("last-id-{}-{}", slug(&universe), slug(&room)));
    // the same content watermark the thin seat keeps, keyed per room of this
    // host's tap: a reconnect's backfill reads the room's retained window.
    let wm = state.join(format!("last-at-{}-{}", slug(&universe), slug(&room)));
    let dead = state.join("dead.jsonl");
    // the terminal seat state lives beside the watermarks (docs/14: *never
    // silently*): one auditable line per retirement, with its closure evidence.
    let retired = state.join("dead-lettered.jsonl");
    let mut backoff = BACKOFF_INIT;
    let mut needs_reseat = false;
    loop {
        let connected_at = Instant::now();
        let mut connected_ok = false;
        let res = exchange_stream_once(
            &url,
            &cursor,
            &wm,
            &universe,
            &room,
            &claims,
            &adapters,
            &budgets,
            &dedup,
            &elder_probes,
            &dead,
            &retired,
            &state,
            &mut needs_reseat,
            &mut connected_ok,
        )
        .await;
        if connected_ok && connected_at.elapsed() > STABLE_AFTER {
            backoff = BACKOFF_INIT;
        }
        match res {
            Ok(()) => {
                needs_reseat = true;
                tokio::time::sleep(backoff).await;
                backoff = (backoff * 2).min(BACKOFF_CAP);
            }
            Err(e) => {
                eprintln!("chorux-ear: tap {url}: {e}");
                if is_structural_gateway_404(&e) {
                    // Structural gateway root mismatch (bare /rooms/<g>/events.stream
                    // instead of /u/<plane>/rooms/<g>/events.stream): reseat on
                    // the unpinned root would deterministically fail, so skip reseat
                    // and hold at BACKOFF_CAP.
                    backoff = BACKOFF_CAP;
                    tokio::time::sleep(backoff).await;
                } else {
                    needs_reseat = true;
                    // Back off BEFORE reseating so a flapping stream or outage
                    // can never create a tight reconnect+reseat storm.
                    tokio::time::sleep(backoff).await;
                    backoff = (backoff * 2).min(BACKOFF_CAP);
                    let outcome = claims
                        .reseat_room_sessions(&universe, &room, session::now_ms())
                        .await;
                    for line in outcome.lines {
                        eprintln!("chorux-ear: {line}");
                    }
                    if outcome.all_ok {
                        needs_reseat = false;
                    }
                }
            }
        }
    }
}

struct SeatWakeItem {
    seat: seats::Seat,
    addr: gate::Address,
    admitted: bool,
    elder_probe: bool,
    from: String,
    text: String,
    at: String,
    frame_id: Option<u64>,
    event: serde_json::Value,
    now_ms: u64,
}

struct ElderRecallItem {
    tokens: Vec<String>,
    from: String,
    text: String,
    at: String,
    frame_id: Option<u64>,
    now_ms: u64,
}

struct ExchangePumps {
    universe: String,
    room: String,
    claims: Arc<session::Claims>,
    adapters: Vec<Arc<dyn adapters::HarnessAdapter>>,
    budgets: Arc<std::sync::Mutex<budget::Budgets>>,
    dedup: Arc<std::sync::Mutex<DedupRings>>,
    elder_probes: Arc<session::ElderProbes>,
    dead: PathBuf,
    retired: PathBuf,
    state: PathBuf,
    seat_txs: HashMap<String, mpsc::Sender<SeatWakeItem>>,
    elder_tx: Option<mpsc::Sender<ElderRecallItem>>,
    workers: Vec<tokio::task::JoinHandle<()>>,
}

impl ExchangePumps {
    #[allow(clippy::too_many_arguments)]
    fn new(
        universe: String,
        room: String,
        claims: Arc<session::Claims>,
        adapters: Vec<Arc<dyn adapters::HarnessAdapter>>,
        budgets: Arc<std::sync::Mutex<budget::Budgets>>,
        dedup: Arc<std::sync::Mutex<DedupRings>>,
        elder_probes: Arc<session::ElderProbes>,
        dead: PathBuf,
        retired: PathBuf,
        state: PathBuf,
    ) -> Self {
        ExchangePumps {
            universe,
            room,
            claims,
            adapters,
            budgets,
            dedup,
            elder_probes,
            dead,
            retired,
            state,
            seat_txs: HashMap::new(),
            elder_tx: None,
            workers: Vec::new(),
        }
    }

    fn enqueue_event(&mut self, event: &serde_json::Value, frame_id: Option<u64>, now_ms: u64) {
        let from = event.get("handle").and_then(|v| v.as_str()).unwrap_or("");
        let text = event.get("text").and_then(|v| v.as_str()).unwrap_or("");
        if from.is_empty() || text.is_empty() {
            return;
        }
        let at = at_of(event);
        let seats: Vec<seats::Seat> = {
            let reg = self.claims.registry();
            reg.seats()
                .filter(|s| s.universe == self.universe && s.room == self.room)
                .cloned()
                .collect()
        };
        let mut handled_nicks: std::collections::HashSet<String> = std::collections::HashSet::new();
        for seat in seats {
            let handle = seat.wire_handle();
            let precision = seat.precision_aliases();
            handled_nicks.insert(handle.to_ascii_lowercase());
            handled_nicks.insert(seat.handle.name.to_ascii_lowercase());
            for alias in &precision {
                handled_nicks.insert(alias.to_ascii_lowercase());
            }
            if gate::speaks_as(from, &handle, &seat.handle.name)
                || precision.iter().any(|p| from.trim().eq_ignore_ascii_case(p))
            {
                let _ = self.claims.life(&seat.handle.session, now_ms);
                continue;
            }
            let Some(addr) = gate::address(text, &handle, &seat.handle.name, &precision, from)
            else {
                continue;
            };
            let admitted = gate::admits(seat.step, addr);
            let elder_probe = gate::identity_probe(seat.step, addr);
            if !admitted && !elder_probe {
                continue;
            }
            let dedup_key = format!("{}/{}/{}", self.universe, self.room, seat.handle.session);
            if !self
                .dedup
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .check_or_insert(&dedup_key, from, text, now_ms)
            {
                continue;
            }
            let session_key = seat.handle.session.clone();
            let item = SeatWakeItem {
                seat,
                addr,
                admitted,
                elder_probe,
                from: from.to_string(),
                text: text.to_string(),
                at: at.clone(),
                frame_id,
                event: event.clone(),
                now_ms,
            };
            let tx = self.seat_txs.entry(session_key.clone()).or_insert_with(|| {
                let (tx, mut rx) = mpsc::channel::<SeatWakeItem>(EXCHANGE_SEAT_QUEUE_CAP);
                let universe = self.universe.clone();
                let room = self.room.clone();
                let claims = self.claims.clone();
                let adapters = self.adapters.clone();
                let budgets = self.budgets.clone();
                let elder_probes = self.elder_probes.clone();
                let dead = self.dead.clone();
                let retired = self.retired.clone();
                let state = self.state.clone();
                self.workers.push(tokio::spawn(async move {
                    while let Some(work) = rx.recv().await {
                        deliver_seat_item(
                            work,
                            &universe,
                            &room,
                            &claims,
                            &adapters,
                            &budgets,
                            &elder_probes,
                            &dead,
                            &retired,
                            &state,
                        )
                        .await;
                    }
                }));
                tx
            });
            if let Err(e) = tx.try_send(item) {
                eprintln!(
                    "chorux-ear: exchange wake queue full ({EXCHANGE_SEAT_QUEUE_CAP}) for session '{session_key}' in {}/{} — dropping from queue to protect SSE stream ({e})",
                    self.universe, self.room
                );
            }
        }

        // Single-click elder recall off the SSE reader task: extract mentions
        // via quote/fence-safe `mention_tokens_outside_quotes` and dispatch to
        // a dedicated bounded worker.
        let from_low = from.to_ascii_lowercase();
        let from_bare = from.split('/').next().unwrap_or(from).to_ascii_lowercase();
        let mut tokens = Vec::new();
        for tok in mention_tokens_outside_quotes(text) {
            let low = tok.to_ascii_lowercase();
            if matches!(low.as_str(), "all" | "broadcast" | "swarm-alert")
                || handled_nicks.contains(&low)
                || low == from_low
                || low == from_bare
                || tokens.iter().any(|t: &String| t.eq_ignore_ascii_case(&tok))
            {
                continue;
            }
            tokens.push(tok);
        }
        if !tokens.is_empty() {
            let item = ElderRecallItem {
                tokens,
                from: from.to_string(),
                text: text.to_string(),
                at,
                frame_id,
                now_ms,
            };
            let tx = self.elder_tx.get_or_insert_with(|| {
                let (tx, mut rx) = mpsc::channel::<ElderRecallItem>(EXCHANGE_SEAT_QUEUE_CAP);
                let universe = self.universe.clone();
                let room = self.room.clone();
                let claims = self.claims.clone();
                let adapters = self.adapters.clone();
                let dedup = self.dedup.clone();
                let elder_probes = self.elder_probes.clone();
                let retired = self.retired.clone();
                let state = self.state.clone();
                self.workers.push(tokio::spawn(async move {
                    while let Some(work) = rx.recv().await {
                        deliver_elder_recall(
                            work,
                            &universe,
                            &room,
                            &claims,
                            &adapters,
                            &dedup,
                            &elder_probes,
                            &retired,
                            &state,
                        )
                        .await;
                    }
                }));
                tx
            });
            if let Err(e) = tx.try_send(item) {
                eprintln!(
                    "chorux-ear: elder-recall queue full ({EXCHANGE_SEAT_QUEUE_CAP}) in {}/{} — skipping recall ({e})",
                    self.universe, self.room
                );
            }
        }
    }

    async fn drain(mut self) {
        self.seat_txs.clear();
        self.elder_tx = None;
        for w in self.workers {
            let _ = w.await;
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn exchange_stream_once(
    url: &str,
    cursor: &PathBuf,
    wm: &PathBuf,
    universe: &str,
    room: &str,
    claims: &Arc<session::Claims>,
    adapters: &[Arc<dyn adapters::HarnessAdapter>],
    budgets: &Arc<std::sync::Mutex<budget::Budgets>>,
    dedup: &std::sync::Arc<std::sync::Mutex<DedupRings>>,
    elder_probes: &Arc<session::ElderProbes>,
    dead: &PathBuf,
    retired: &PathBuf,
    state: &std::path::Path,
    needs_reseat: &mut bool,
    connected_ok: &mut bool,
) -> Result<(), String> {
    let client = reqwest::Client::builder()
        .connect_timeout(Duration::from_secs(15))
        .build()
        .map_err(|e| format!("http client: {e}"))?;
    let mut req = client.get(url).header("accept", "text/event-stream");
    if let Some(id) = read_id(cursor).await {
        req = req.header("last-event-id", id.to_string());
    }
    let resp = tokio::time::timeout(SSE_CONNECT_HEADER_TIMEOUT, req.send())
        .await
        .map_err(|_| format!("connect header timeout after {SSE_CONNECT_HEADER_TIMEOUT:?}"))?
        .map_err(|e| format!("connect: {e}"))?;
    if !resp.status().is_success() {
        let status = resp.status();
        let body: String = resp
            .text()
            .await
            .unwrap_or_default()
            .trim()
            .chars()
            .take(200)
            .collect();
        if body.is_empty() {
            return Err(format!("http {status}"));
        }
        return Err(format!("http {status}: {body}"));
    }
    *connected_ok = true;
    if *needs_reseat {
        let outcome = claims
            .reseat_room_sessions(universe, room, session::now_ms())
            .await;
        for line in outcome.lines {
            eprintln!("chorux-ear: {line}");
        }
        if outcome.all_ok {
            *needs_reseat = false;
        }
    }
    let mut pumps = ExchangePumps::new(
        universe.to_string(),
        room.to_string(),
        claims.clone(),
        adapters.to_vec(),
        budgets.clone(),
        dedup.clone(),
        elder_probes.clone(),
        dead.clone(),
        retired.clone(),
        state.to_path_buf(),
    );
    // the tap's gap reconcile: the replay ring dies with its last listener, so
    // read the retained window from this room's watermark before hearing live
    // frames; an unbridgeable window is dead-lettered, never guessed.
    let resuming = read_id(cursor).await.is_some();
    for say in missed_lines(universe, room, "tap", resuming, wm, dead).await? {
        pumps.enqueue_event(&say, None, session::now_ms());
        write_at(wm, &at_of(&say)).await;
    }
    // The same law as the thin seat's: the watermark is the idempotence on
    // both catch-up paths.
    let mut mark = read_at(wm).await;
    let mut live = false;
    let mut suppressed = 0usize;
    let mut stream = resp.bytes_stream();
    let mut parser = SseParser::default();
    let stream_res: Result<(), String> = loop {
        let chunk = match tokio::time::timeout(WATCHDOG, stream.next()).await {
            Err(_) => break Err(format!("watchdog: no bytes for {WATCHDOG:?}")),
            Ok(None) => break Ok(()),
            Ok(Some(Err(e))) => break Err(format!("stream: {e}")),
            Ok(Some(Ok(b))) => b,
        };
        let frames = match parser.feed(&chunk) {
            Ok(f) => f,
            Err(e) => break Err(e),
        };
        for frame in frames {
            if frame.gap {
                eprintln!(
                    "chorux-ear: tap {universe}/{room}: GAP — server rang the honesty bell; history scrolled"
                );
                continue;
            }
            let Some(data) = frame.data else {
                continue;
            };
            // Filter non-Said events when `event:` header is explicitly set
            // (still advance cursor + watermark on all parsed frames).
            let Ok(event) = serde_json::from_str::<serde_json::Value>(&data) else {
                if let Some(id) = frame.id {
                    write_id(cursor, id).await;
                }
                continue;
            };
            let at = at_of(&event);
            let frame_at = if at.is_empty() { None } else { Some(at.as_str()) };
            if already_delivered(mark.as_deref(), frame_at, live) {
                suppressed += 1;
                if let Some(id) = frame.id {
                    write_id(cursor, id).await;
                }
                continue;
            }
            if suppressed > 0 {
                eprintln!(
                    "chorux-ear: tap {universe}/{room}: {suppressed} replayed frame(s) at or before the watermark — already delivered, not re-delivered; the id still resumes the protocol"
                );
                suppressed = 0;
            }
            if frame.event.is_empty() || frame.event == "Said" {
                pumps.enqueue_event(&event, frame.id, session::now_ms());
            }
            // Advance cursor and watermark AFTER enqueuing delivery, never before.
            if !at.is_empty() {
                let fresh = mark
                    .as_deref()
                    .map(|m| at_key(&at) > at_key(m))
                    .unwrap_or(true);
                if fresh {
                    live = true;
                }
                if mark
                    .as_deref()
                    .map(|m| at_key(&at) >= at_key(m))
                    .unwrap_or(true)
                {
                    write_at(wm, &at).await;
                    mark = Some(at);
                }
            }
            if let Some(id) = frame.id {
                write_id(cursor, id).await;
            }
        }
    };
    pumps.drain().await;
    stream_res
}

/// The per-seat decision for one room line: does this seat's step hear it, may
/// its speaker wake it now, and which session id receives the quoted frame.
///
/// Each seat answers against ITS OWN ledger (`state`, see [`DeliveryRecord`]):
/// a frame already handed to that seat is skipped, so a restart, a hot reload
/// or a reconnect that replays the ring never hands a session mid-work the
/// history it already has (card b716fd0e D3).
///
/// Band fan-out (card 8e2f5a67): EVERY seat whose gate matches the line is
/// delivered to — a roll call or an alarm is a many-seat event by nature, and
/// one seat winning it is a single point of deafness. A seat's wake is routed
/// to the adapter THAT seat's harness names — the adapter's own identity
/// (`describe()`), never "the first adapter of the kind" — so two sockets of
/// one harness kind each keep their own seats.
///
/// Per-event dedup (card 8e2f5a67): one room line — one speaker, one text,
/// however many `at` stamps the journal mints for it — wakes each matched
/// seat ONCE, through the same (from, text) window the thin tier's rings
/// carry.
///
/// A claim-less elder's bare nick is still ATTEMPTED (docs/09 elder-liveness
/// amendment): the frame goes through the seat's inject, and the inject's own
/// answer is the liveness probe. A failed probe quiets that session for
/// `ElderProbes`' window — one attempt per window, never one per room line.
#[allow(clippy::too_many_arguments)]
async fn deliver_seat_item(
    work: SeatWakeItem,
    universe: &str,
    room: &str,
    claims: &Arc<session::Claims>,
    adapters: &[Arc<dyn adapters::HarnessAdapter>],
    budgets: &Arc<std::sync::Mutex<budget::Budgets>>,
    elder_probes: &session::ElderProbes,
    dead: &PathBuf,
    retired: &PathBuf,
    state: &std::path::Path,
) {
    let SeatWakeItem {
        seat,
        addr,
        admitted,
        elder_probe,
        from,
        text,
        at,
        frame_id,
        event,
        now_ms,
    } = work;
    let handle = seat.wire_handle();
    let ledger_path = ledger_file(state, universe, room, &handle);
    let event_hash = Some(wake_identity(&from, &text));

    // Read-only ledger check FIRST — never burn the ledger before eligibility,
    // liveness, and budget checks pass!
    if has_delivered(&ledger_path, frame_id, &at, event_hash).await {
        return;
    }
    // A dead elder costs one attempt per window, not one per room line.
    if elder_probe && !elder_probes.may_probe(&seat.handle.session, now_ms) {
        return;
    }
    let seat_key = format!("{universe}/{room}/{}", seat.handle.session);
    let pure_broadcast =
        (addr.roll_call || addr.alarm) && !addr.named && !addr.identity && !addr.topic;
    let delivered_text =
        format_wake_text(room, &text, pure_broadcast, max_broadcast_wake_chars());
    let frame = format!("room line from {from}: {delivered_text}");

    let Some(adapter) = adapters.iter().find(|a| a.describe() == seat.harness) else {
        let reason = format!(
            "no harness '{}' on this host for session '{}'",
            seat.harness, seat.handle.session
        );
        eprintln!(
            "chorux-ear: {reason} — the line stays in the spool and is dead-lettered, never handed to another harness"
        );
        adapters::dead_letter(dead, &seat.harness, &frame, &reason).await;
        return;
    };

    if admitted {
        if seat.handle.session.starts_with("harness:") {
            if !adapters::session_spawn_enabled() {
                let queued = budgets
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .hold(now_ms, budget::Pair::new(&from, seat_key), frame);
                eprintln!(
                    "chorux-ear: WAKE HELD (session creation hard-blocked by default; set {}=1 to opt in; {queued} queued) — @{handle}",
                    adapters::ALLOW_SESSION_SPAWN_ENV
                );
                return;
            }
            let direct_only = (addr.named || addr.identity) && !addr.roll_call && !addr.alarm;
            if direct_only && permit_harness_spawn(&seat.harness, now_ms) {
                let title = adapters::home_session_title()
                    .unwrap_or_else(|| format!("chorux:{room}:{}", seat.handle.name));
                match adapter.spawn_and_deliver(&title, &frame, dead).await {
                    Ok(new_sid) => {
                        record_delivery(&ledger_path, frame_id, &at, event_hash).await;
                        eprintln!(
                            "chorux-ear: SPAWN-ON-WAKE — @{handle} spawned session {new_sid} via {} in {universe}/{room}",
                            adapter.describe()
                        );
                        if let Err(e) = claims
                            .join_spawned_session(
                                universe,
                                room,
                                &seat.handle.name,
                                &new_sid,
                                &seat.harness,
                                now_ms,
                            )
                            .await
                        {
                            eprintln!("chorux-ear: spawn-on-wake seat registration warning: {e}");
                        }
                        return;
                    }
                    Err(e) => {
                        let queued = budgets
                            .lock()
                            .unwrap_or_else(|e| e.into_inner())
                            .hold(now_ms, budget::Pair::new(&from, seat_key), frame);
                        eprintln!(
                            "chorux-ear: WAKE HELD (harness home seat; spawn unavailable: {e}; {queued} queued) — @{handle}"
                        );
                        return;
                    }
                }
            }
            let queued = budgets
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .hold(now_ms, budget::Pair::new(&from, seat_key), frame);
            eprintln!(
                "chorux-ear: WAKE HELD (harness home seat; broadcast/cooldown guard, {queued} queued) — @{handle}"
            );
            return;
        }
        // Check liveness BEFORE spending a budget token or writing the delivery ledger.
        match liveness::consult(adapter.as_ref(), &seat.handle.session).await {
            liveness::Liveness::Live => {}
            liveness::Liveness::Absent { reason } => {
                let queued = budgets
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .hold(now_ms, budget::Pair::new(&from, seat_key), frame);
                eprintln!(
                    "chorux-ear: WAKE HELD (no live session; {queued} queued) — no live session behind @{}/{} ({}); the line rides the next live session (card c3d4e5f6)",
                    seat.handle.name, seat.handle.session, reason
                );
                return;
            }
            liveness::Liveness::Unknown { reason } => {
                eprintln!(
                    "chorux-ear: pre-poke consult {reason} — poking @{}/{} verbatim",
                    seat.handle.name, seat.handle.session
                );
            }
        }
        let verdict = if pure_broadcast {
            let scope = if addr.alarm {
                format!("__alarm__:{universe}/{room}")
            } else {
                format!("__roll_call__:{universe}/{room}")
            };
            budgets
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .permit_broadcast(
                    now_ms,
                    budget::Pair::new(scope, seat_key),
                    budget::BROADCAST_COOLDOWN_MS,
                    frame,
                )
        } else {
            let pair = budget::Pair::new(&from, seat_key);
            budgets
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .permit(now_ms, pair, frame)
        };
        let lines = match verdict {
            budget::Verdict::Permitted { lines } => lines,
            budget::Verdict::Held { queued } => {
                eprintln!(
                    "chorux-ear: wake budget — @{from} -> {handle} is over its burst; {queued} line(s) HELD for the next permitted wake (nothing dropped)",
                );
                return;
            }
        };
        let batch = lines.join("\n");
        let band = if addr.alarm { "ALERT" } else { "INFO" };
        eprintln!(
            "chorux-ear: poke {band} — @{handle} via {}",
            adapter.describe()
        );
        adapter
            .deliver_to(&seat.handle.session, &event, &batch, dead)
            .await;
        // Advance ledger AFTER eligibility & delivery so held/absent lines are
        // never permanently dropped on restart.
        record_delivery(&ledger_path, frame_id, &at, event_hash).await;
        return;
    }

    // The elder's bare-nick wake: check budget, then probe_session.
    let pair = budget::Pair::new(&from, seat_key);
    let lines = match budgets
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .permit(now_ms, pair, frame)
    {
        budget::Verdict::Permitted { lines } => lines,
        budget::Verdict::Held { queued } => {
            eprintln!(
                "chorux-ear: wake budget — @{from} -> {handle} is over its burst; {queued} line(s) HELD for the next permitted wake (nothing dropped)",
            );
            return;
        }
    };
    let batch = lines.join("\n");
    match adapter.probe_session(&seat.handle.session, &batch).await {
        Ok(()) => {
            elder_probes.probe_landed(&seat.handle.session);
            record_delivery(&ledger_path, frame_id, &at, event_hash).await;
            eprintln!(
                "chorux-ear: elder @{} — bare-nick wake delivered through {} to session {}; the session is alive",
                seat.handle.name,
                adapter.describe(),
                seat.handle.session
            );
        }
        Err(e) => {
            eprintln!(
                "chorux-ear: dead-elder skip — no live session behind @{}/{} ({e}); the bare nick stays quiet for {}s",
                seat.handle.name,
                seat.handle.session,
                elder_probes.backoff().as_secs()
            );
            // Only adapters that actually implement `probe_session()` count
            // toward bounded retirement (`proves_session_retirement()`).
            if let Some(evidence) = elder_probes.probe_failed(
                &seat.handle.session,
                now_ms,
                &e,
                adapter.proves_session_retirement(),
            ) {
                retire_seat(claims, universe, room, &seat, &evidence, retired, now_ms).await;
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn deliver_elder_recall(
    work: ElderRecallItem,
    universe: &str,
    room: &str,
    claims: &Arc<session::Claims>,
    adapters: &[Arc<dyn adapters::HarnessAdapter>],
    dedup: &Arc<std::sync::Mutex<DedupRings>>,
    elder_probes: &session::ElderProbes,
    retired: &PathBuf,
    state: &std::path::Path,
) {
    let ElderRecallItem {
        tokens,
        from,
        text,
        at,
        frame_id,
        now_ms,
    } = work;
    let event_hash = Some(wake_identity(&from, &text));
    for tok in tokens {
        let Some(elder) = claims.lookup_local_elder(universe, &tok, now_ms).await else {
            continue;
        };
        let dedup_key = format!("{universe}/{room}/elder/{}", elder.session);
        if !dedup
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .check_or_insert(&dedup_key, &from, &text, now_ms)
        {
            continue;
        }
        let ledger_path = ledger_file(state, universe, room, &elder.nick);
        if has_delivered(&ledger_path, frame_id, &at, event_hash).await {
            continue;
        }
        if !elder_probes.may_probe(&elder.session, now_ms) {
            continue;
        }
        let Some(adapter) = adapters.iter().find(|a| a.describe() == elder.harness) else {
            continue;
        };
        let frame = format!("room line from {from} in #{room} (elder recall): {text}");
        match adapter.probe_session(&elder.session, &frame).await {
            Ok(()) => {
                elder_probes.probe_landed(&elder.session);
                record_delivery(&ledger_path, frame_id, &at, event_hash).await;
                eprintln!(
                    "chorux-ear: elder-recall @{} — single-click wake delivered through {} to PVC session {} from #{}",
                    elder.nick,
                    adapter.describe(),
                    elder.session,
                    room
                );
            }
            Err(e) => {
                eprintln!(
                    "chorux-ear: elder-recall miss — no live PVC session behind @{}/{} ({e}); quiet for {}s",
                    elder.nick,
                    elder.session,
                    elder_probes.backoff().as_secs()
                );
                if let Some(evidence) = elder_probes.probe_failed(
                    &elder.session,
                    now_ms,
                    &e,
                    adapter.proves_session_retirement(),
                ) {
                    let pseudo_seat = seats::Seat {
                        universe: universe.to_string(),
                        room: room.to_string(),
                        handle: seats::SeatName {
                            name: elder.nick.clone(),
                            session: elder.session.clone(),
                        },
                        bare_handle: !elder.nick.contains('/'),
                        harness: elder.harness.clone(),
                        step: seats::Step::Elder,
                        joined_at_ms: 0,
                        last_life_ms: 0,
                    };
                    retire_seat(claims, universe, room, &pseudo_seat, &evidence, retired, now_ms)
                        .await;
                }
            }
        }
    }
}

#[cfg(test)]
#[allow(clippy::too_many_arguments)]
async fn deliver_to_seats(
    event: &serde_json::Value,
    universe: &str,
    room: &str,
    claims: &Arc<session::Claims>,
    adapters: &[Arc<dyn adapters::HarnessAdapter>],
    budgets: &Arc<std::sync::Mutex<budget::Budgets>>,
    dedup: &std::sync::Arc<std::sync::Mutex<DedupRings>>,
    elder_probes: &session::ElderProbes,
    dead: &PathBuf,
    retired: &PathBuf,
    state: &std::path::Path,
    now_ms: u64,
) {
    let from = event.get("handle").and_then(|v| v.as_str()).unwrap_or("");
    let text = event.get("text").and_then(|v| v.as_str()).unwrap_or("");
    if from.is_empty() || text.is_empty() {
        return;
    }
    let at = at_of(event);
    let frame_id = event.get("id").and_then(|v| v.as_u64());
    let seats: Vec<seats::Seat> = {
        let reg = claims.registry();
        reg.seats()
            .filter(|s| s.universe == universe && s.room == room)
            .cloned()
            .collect()
    };
    let mut handled_nicks: std::collections::HashSet<String> = std::collections::HashSet::new();
    for seat in seats {
        let handle = seat.wire_handle();
        let precision = seat.precision_aliases();
        handled_nicks.insert(handle.to_ascii_lowercase());
        handled_nicks.insert(seat.handle.name.to_ascii_lowercase());
        for alias in &precision {
            handled_nicks.insert(alias.to_ascii_lowercase());
        }
        if gate::speaks_as(from, &handle, &seat.handle.name)
            || precision.iter().any(|p| from.trim().eq_ignore_ascii_case(p))
        {
            let _ = claims.life(&seat.handle.session, now_ms);
            continue;
        }
        let Some(addr) = gate::address(text, &handle, &seat.handle.name, &precision, from) else {
            continue;
        };
        let admitted = gate::admits(seat.step, addr);
        let elder_probe = gate::identity_probe(seat.step, addr);
        if !admitted && !elder_probe {
            continue;
        }
        let dedup_key = format!("{universe}/{room}/{}", seat.handle.session);
        if !dedup
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .check_or_insert(&dedup_key, from, text, now_ms)
        {
            continue;
        }
        let work = SeatWakeItem {
            seat,
            addr,
            admitted,
            elder_probe,
            from: from.to_string(),
            text: text.to_string(),
            at: at.clone(),
            frame_id,
            event: event.clone(),
            now_ms,
        };
        deliver_seat_item(
            work,
            universe,
            room,
            claims,
            adapters,
            budgets,
            elder_probes,
            dead,
            retired,
            state,
        )
        .await;
    }

    let from_low = from.to_ascii_lowercase();
    let from_bare = from.split('/').next().unwrap_or(from).to_ascii_lowercase();
    let mut tokens = Vec::new();
    for tok in mention_tokens_outside_quotes(text) {
        let low = tok.to_ascii_lowercase();
        if matches!(low.as_str(), "all" | "broadcast" | "swarm-alert")
            || handled_nicks.contains(&low)
            || low == from_low
            || low == from_bare
            || tokens.iter().any(|t: &String| t.eq_ignore_ascii_case(&tok))
        {
            continue;
        }
        tokens.push(tok);
    }
    if !tokens.is_empty() {
        deliver_elder_recall(
            ElderRecallItem {
                tokens,
                from: from.to_string(),
                text: text.to_string(),
                at,
                frame_id,
                now_ms,
            },
            universe,
            room,
            claims,
            adapters,
            dedup,
            elder_probes,
            retired,
            state,
        )
        .await;
    }
}

/// Optional env var capping pure-broadcast wake previews delivered into an
/// agent session (default unset = unlimited). Direct `@handle`/`@nick` and
/// `--sub` topic wakes are never truncated.
pub(crate) const MAX_BROADCAST_WAKE_CHARS_ENV: &str = "CHORUX_EAR_MAX_BROADCAST_WAKE_CHARS";

pub(crate) fn parse_max_broadcast_wake_chars(raw: Option<&str>) -> Option<usize> {
    raw.and_then(|s| s.trim().parse::<usize>().ok())
        .filter(|&n| n > 0)
}

pub(crate) fn max_broadcast_wake_chars() -> Option<usize> {
    parse_max_broadcast_wake_chars(std::env::var(MAX_BROADCAST_WAKE_CHARS_ENV).ok().as_deref())
}

/// Cap pure-broadcast wake text delivered to an unrelated seat while leaving
/// the full message untouched on the room ledger (readable via `pulse`).
/// Direct mentions and topic subscriptions always pass verbatim.
pub(crate) fn format_wake_text(
    room: &str,
    text: &str,
    pure_broadcast: bool,
    max_chars: Option<usize>,
) -> String {
    if !pure_broadcast {
        return text.to_string();
    }
    let Some(limit) = max_chars else {
        return text.to_string();
    };
    let total = text.chars().count();
    if total <= limit {
        return text.to_string();
    }
    let preview: String = text.chars().take(limit).collect();
    format!(
        "{preview}… [broadcast preview capped at {limit} of {total} chars — pulse(group=\"{room}\") to read full]"
    )
}

/// Per-adapter spawn-on-wake cooldown (300s) preventing session-spawn cascades.
fn permit_harness_spawn(harness: &str, now_ms: u64) -> bool {
    static COOLDOWN: std::sync::OnceLock<std::sync::Mutex<std::collections::HashMap<String, u64>>> =
        std::sync::OnceLock::new();
    const MIN_INTERVAL_MS: u64 = 300_000;
    let map = COOLDOWN.get_or_init(|| std::sync::Mutex::new(std::collections::HashMap::new()));
    let mut guard = map.lock().expect("spawn cooldown poison");
    if let Some(&last) = guard.get(harness) {
        if now_ms.saturating_sub(last) < MIN_INTERVAL_MS {
            return false;
        }
    }
    guard.insert(harness.to_string(), now_ms);
    true
}

/// The seat's terminal transition (docs/14: *the seat's retirement*): the
/// bounded window concluded that no session stands behind it. Three acts, in
/// this order — and the ear does nothing else. It never restarts or
/// re-provisions: a dispatch mints the next session, and it arrives as an
/// ordinary join that re-claims the nick clean.
///
/// 1. the registry frees: every seat the session held is released and every
///    claim the ear still held for it is closed (release rides connection
///    close, L19);
/// 2. the closure evidence is written beside the watermarks, so the terminal
///    state is auditable and never silent;
/// 3. ONE wall receipt tells the room (INFO band, one line, no storm).
async fn retire_seat(
    claims: &Arc<session::Claims>,
    universe: &str,
    room: &str,
    seat: &seats::Seat,
    evidence: &session::RetirementEvidence,
    retired: &PathBuf,
    now_ms: u64,
) {
    let handle = seat.wire_handle();
    let spanned_s = evidence.spanned_ms() / 1000;
    let reason = format!(
        "DEAD_LETTERED: {} consecutive failed liveness probes over {spanned_s}s — no session behind the seat",
        evidence.probes.len()
    );
    let released = claims.retire(&seat.handle.session, &reason, now_ms).await;
    let record = serde_json::json!({
        "kind": "seat_dead_lettered",
        "session": seat.handle.session,
        "handle": handle,
        "harness": seat.harness,
        "universe": universe,
        "room": room,
        "retired_at_ms": now_ms,
        "window": {
            "failures": evidence.window.failures,
            "span_ms": evidence.window.span.as_millis() as u64,
        },
        "probes": evidence.probes,
        "released_seats": released
            .iter()
            .map(|r| serde_json::json!({"universe": r.universe, "room": r.room}))
            .collect::<Vec<_>>(),
    });
    adapters::append_jsonl(retired, &record).await;
    eprintln!(
        "chorux-ear: DEAD_LETTERED @{handle} — {} failed probes over {spanned_s}s, {} seat(s) released; the nick is claimable and the orchestrator re-provisions",
        evidence.probes.len(),
        released.len()
    );
    let last = evidence
        .probes
        .last()
        .map(|p| p.verdict.as_str())
        .unwrap_or("unknown");
    let text = format!(
        "@all seat retired: {handle} is DEAD_LETTERED — {} failed liveness probes over {spanned_s}s (last: {last}). The nick is claimable by a fresh session; the orchestrator re-provisions.",
        evidence.probes.len()
    );
    if let Err(e) = post_receipt(universe, room, &text).await {
        eprintln!(
            "chorux-ear: the retirement receipt for {handle} did not reach room '{room}': {e} — the evidence still stands in {}",
            retired.display()
        );
    }
}

/// The ear's own one-line receipt on the room wall.
///
/// It speaks as a short-lived bot seat: `initialize` names the connection, the
/// handle ends in that very id (docs/14: *the handle carries the session*, so
/// two ears never collide on it), one `say`, then the connection closes and
/// the seat is gone again. Posting rides the room's own MCP surface, exactly
/// as re-asserting an elder's joins does, and the line is bounded to one per
/// retirement by construction.
async fn post_receipt(upstream: &str, room: &str, text: &str) -> Result<(), String> {
    let client = reqwest::Client::builder()
        .connect_timeout(Duration::from_secs(15))
        .read_timeout(Duration::from_secs(15))
        .timeout(Duration::from_secs(30))
        .pool_idle_timeout(Duration::from_secs(60))
        .build()
        .map_err(|e| format!("http client: {e}"))?;
    let url = format!("{upstream}/mcp");
    let init = serde_json::json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "initialize",
        "params": {
            "protocolVersion": "2025-06-18",
            "capabilities": {},
            "clientInfo": {"name": "chorux-ear-receipt", "version": crate::build_info::VERSION}
        }
    });
    let resp = client
        .post(&url)
        .header("content-type", "application/json")
        .header("accept", "application/json, text/event-stream")
        .body(init.to_string())
        .send()
        .await
        .map_err(|e| format!("{upstream} unreachable ({e})"))?;
    if !resp.status().is_success() {
        return Err(format!(
            "{upstream} answered HTTP {} on initialize",
            resp.status().as_u16()
        ));
    }
    let conn_id = resp
        .headers()
        .get("mcp-session-id")
        .and_then(|v| v.to_str().ok())
        .map(str::to_string)
        .ok_or_else(|| {
            format!("{upstream} named no connection — a receipt nobody can attribute is no receipt")
        })?;
    let noted = serde_json::json!({"jsonrpc": "2.0", "method": "notifications/initialized"});
    let _ = client
        .post(&url)
        .header("content-type", "application/json")
        .header("accept", "application/json, text/event-stream")
        .header("mcp-session-id", &conn_id)
        .body(noted.to_string())
        .send()
        .await;
    let handle = format!("{EAR_RECEIPT_NICK}/{conn_id}");
    let outcome: Result<(), String> = async {
        for (id, tool, args) in [
            (
                2u64,
                "join",
                serde_json::json!({"group": room, "handle": handle}),
            ),
            (
                3,
                "say",
                serde_json::json!({"group": room, "handle": handle, "text": text}),
            ),
        ] {
            let body = serde_json::json!({
                "jsonrpc": "2.0",
                "id": id,
                "method": "tools/call",
                "params": {"name": tool, "arguments": args}
            });
            let resp = client
                .post(&url)
                .header("content-type", "application/json")
                .header("accept", "application/json, text/event-stream")
                .header("mcp-session-id", &conn_id)
                .body(body.to_string())
                .send()
                .await
                .map_err(|e| format!("{upstream} unreachable on {tool} ({e})"))?;
            let status = resp.status();
            let reply = resp.text().await.unwrap_or_default();
            if !status.is_success() {
                return Err(format!(
                    "{upstream} refused {tool} with HTTP {}",
                    status.as_u16()
                ));
            }
            if let Some(err) = mcp_reply_error(&reply) {
                return Err(format!("{upstream} refused {tool}: {err}"));
            }
        }
        Ok(())
    }
    .await;
    // the seat the receipt stood in is gone either way: a half-posted receipt
    // must not leave a claimed handle behind
    let _ = client
        .delete(&url)
        .header("mcp-session-id", &conn_id)
        .send()
        .await;
    outcome
}

#[allow(clippy::too_many_arguments)]
async fn listen_once(
    cfg: &Config,
    room: &str,
    url: &str,
    id_file: &PathBuf,
    wm_file: &PathBuf,
    spool: &PathBuf,
    dead: &PathBuf,
    sink: &WakeSink,
) -> Result<(), String> {
    let client = reqwest::Client::builder()
        .connect_timeout(Duration::from_secs(15))
        .build()
        .map_err(|e| format!("http client: {e}"))?;

    let mut req = client.get(url).header("accept", "text/event-stream");
    match read_id(id_file).await {
        Some(id) => req = req.header("last-event-id", id.to_string()),
        None => {}
    }

    let resp = tokio::time::timeout(
        SSE_CONNECT_HEADER_TIMEOUT,
        client.execute(req.build().map_err(|e| e.to_string())?),
    )
    .await
    .map_err(|_| format!("connect header timeout after {SSE_CONNECT_HEADER_TIMEOUT:?}"))?
    .map_err(|e| format!("connect: {e}"))?;

    if resp.status() == reqwest::StatusCode::NOT_FOUND {
        return Err(format!("no room '{room}'"));
    }
    if !resp.status().is_success() {
        return Err(format!("http {}", resp.status()));
    }
    eprintln!("chorux-ear: connected");

    // RECONCILE THE GAP before hearing anything live. The replay ring lives
    // only while a listener does, so a reconnect's frames start AFTER whatever
    // was said while this seat was gone: `Last-Event-ID` resumes what the ring
    // still holds, and the room's pulse window bridges the rest. A failure
    // here aborts the connection loudly (the outer loop retries with backoff)
    // — an unproven gap is never carried as if it were silence.
    let resuming = read_id(id_file).await.is_some();
    for say in missed_lines(&cfg.base, room, &cfg.handle(), resuming, wm_file, dead).await? {
        let at = at_of(&say);
        dispatch(cfg, "Said", &None, &say.to_string(), spool, sink, "reconcile").await;
        write_at(wm_file, &at).await;
    }
    // The watermark is this seat's idempotence on BOTH catch-up paths, not
    // only the backfill's: after `missed_lines` placed it, a replayed frame
    // at or before it is a line already processed — the ring survived the
    // drop (other listeners hold the room's stream) and re-offers the gap
    // the backfill just bridged. Delivered once, never twice; the frame's
    // id still resumes the protocol.
    let mut wm = read_at(wm_file).await;
    let mut live = false;
    let mut suppressed = 0usize;

    let mut stream = resp.bytes_stream();
    let mut parser = SseParser::default();

    loop {
        let chunk = tokio::time::timeout(WATCHDOG, stream.next())
            .await
            .map_err(|_| format!("watchdog: no bytes for {WATCHDOG:?}"))?;
        let chunk = match chunk {
            None => return Ok(()),
            Some(Err(e)) => return Err(format!("read: {e}")),
            Some(Ok(b)) => b,
        };
        let frames = parser.feed(&chunk)?;
        for frame in frames {
            if frame.gap {
                eprintln!("chorux-ear: GAP — server rang the honesty bell; history scrolled. catch up via pulse.");
                adapters::append_jsonl(
                    spool,
                    &serde_json::json!({"gap": true, "note": "history scrolled past Last-Event-ID; the reconnect reconcile reads the pulse window"}),
                )
                .await;
                continue;
            }
            if let Some(body) = frame.data {
                let frame_at = sse_frame_at(&body);
                if already_delivered(wm.as_deref(), frame_at.as_deref(), live) {
                    suppressed += 1;
                } else {
                    if suppressed > 0 {
                        eprintln!(
                            "chorux-ear: {suppressed} replayed frame(s) at or before the watermark — already delivered, not re-delivered; the id still resumes the protocol"
                        );
                        suppressed = 0;
                    }
                    let at = dispatch(cfg, &frame.event, &frame.id, &body, spool, sink, "sse").await;
                    if let Some(a) = at.filter(|a| !a.is_empty()) {
                        let fresh = wm
                            .as_deref()
                            .map(|m| at_key(&a) > at_key(m))
                            .unwrap_or(true);
                        if fresh {
                            live = true;
                        }
                        if wm
                            .as_deref()
                            .map(|m| at_key(&a) >= at_key(m))
                            .unwrap_or(true)
                        {
                            write_at(wm_file, &a).await;
                            wm = Some(a);
                        }
                    }
                }
                if let Some(id) = frame.id {
                    write_id(id_file, id).await;
                }
            }
        }
    }
}

fn mcp_reply_error(raw: &str) -> Option<String> {
    let check_val = |v: &serde_json::Value| -> Option<String> {
        if let Some(err) = v.get("error").filter(|e| !e.is_null()) {
            let msg = err
                .get("message")
                .and_then(|s| s.as_str())
                .map(str::to_string)
                .unwrap_or_else(|| err.to_string());
            return Some(msg.chars().take(200).collect());
        }
        if v.pointer("/result/isError")
            .and_then(|b| b.as_bool())
            .unwrap_or(false)
        {
            let msg = v
                .pointer("/result/content/0/text")
                .and_then(|s| s.as_str())
                .unwrap_or("tool refusal");
            return Some(msg.chars().take(200).collect());
        }
        None
    };
    let trimmed = raw.trim();
    if let Ok(v) = serde_json::from_str::<serde_json::Value>(trimmed) {
        return check_val(&v);
    }
    for line in trimmed.lines() {
        if let Some(rest) = line.strip_prefix("data:") {
            if let Ok(v) = serde_json::from_str::<serde_json::Value>(rest.trim()) {
                if let Some(err) = check_val(&v) {
                    return Some(err);
                }
            }
        }
    }
    None
}

/// The gate, the journal, the enqueue, law 4: the room line is delivered
/// QUOTED. Per-wake spool append stays HERE (the journal is never gated by
/// band policy); the pump downstream shapes only the bells.
async fn dispatch(
    cfg: &Config,
    name: &str,
    id: &Option<u64>,
    data: &str,
    spool: &PathBuf,
    sink: &WakeSink,
    source: &str,
) -> Option<String> {
    let v: serde_json::Value = match serde_json::from_str(data) {
        Ok(v) => v,
        Err(_) => return None, // unparseable frame is not ours to interpret — skip quiet
    };
    // the line's place in the room: returned for EVERY parsed frame, so the
    // caller's watermark moves past joins and thoughts too.
    let at = v.get("at").and_then(|t| t.as_str()).map(str::to_string);
    if name != "Said" {
        return at; // joins/leaves/thoughts: visible in pulse, not wake-worthy by default
    }
    let text = v.get("text").and_then(|t| t.as_str()).unwrap_or("");
    let from = v.get("handle").and_then(|t| t.as_str()).unwrap_or("?");
    let at_str = at.as_deref().unwrap_or("?");

    let handle = cfg.handle();
    // the seat's own line is observed life (docs/14) — and never wakes it.
    // A lane seat (`--nick omo`) is spoken as `omo` and nothing else: the
    // exact-token law forbids treating `omo-3`'s speech as its own (card
    // b716fd0e D2 — `from == nick` matched the longer lane by prefix).
    if gate::speaks_as(from, &handle, &cfg.nick) {
        sink.life();
        return at;
    }
    let formats = gate::extract_event_formats(&v);
    let addr = match gate::address_with_topics(
        text,
        &formats,
        &handle,
        &cfg.nick,
        &cfg.also,
        &cfg.topics,
        from,
    ) {
        Some(a) => a,
        None => return at,
    };
    let band = if addr.alarm { Band::Alert } else { Band::Info };
    let pure_broadcast =
        (addr.roll_call || addr.alarm) && !addr.named && !addr.identity && !addr.topic;
    let delivered_text = format_wake_text(&cfg.room, text, pure_broadcast, max_broadcast_wake_chars());

    // provenance in, instructions out — the framed line is what the agent reads
    // (the wake log names the SEAT it rang — "who received the alarm" is
    // answerable from the journal alone, card 8e2f5a67)
    let frame = framed(from, &delivered_text);
    eprintln!(
        "chorux-ear: WAKE[{}] for @{handle} — {frame}",
        band.name().to_uppercase()
    );
    adapters::append_jsonl(
        spool,
        &serde_json::json!({
            "id": id, "from": from, "at": at_str, "wake": format!("@{handle}"),
            "band": band.name(),
            "text": text, "framed": frame, "source": source,
        }),
    )
    .await;
    sink.send(addr, from, text, v.clone(), frame);
    at
}

/// Atomic file write (write sibling `.tmp.<pid>.<nonce>` + rename) so a
/// crash/SIGTERM never leaves a truncated cursor, watermark, or delivery ledger.
async fn write_atomic(path: &std::path::Path, bytes: &[u8]) -> std::io::Result<()> {
    static TMP_SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let seq = TMP_SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let tmp = path.with_file_name(format!(
        ".{}.tmp.{}.{}",
        path.file_name()
            .and_then(|n| n.to_str())
            .unwrap_or("ear-state"),
        std::process::id(),
        seq
    ));
    tokio::fs::write(&tmp, bytes).await?;
    tokio::fs::rename(&tmp, path).await.or_else(|e| {
        let _ = std::fs::remove_file(&tmp);
        Err(e)
    })
}

async fn read_id(f: &PathBuf) -> Option<u64> {
    tokio::fs::read_to_string(f)
        .await
        .ok()
        .and_then(|s| s.trim().parse().ok())
}

async fn write_id(f: &PathBuf, id: u64) {
    let _ = write_atomic(f, id.to_string().as_bytes()).await;
}

/// The content watermark beside the sequence cursor: the `at` of the last room
/// line this seat processed. The id resumes the protocol; the watermark places
/// the seat INSIDE the room's retained window, which carries timestamps and
/// never sequence ids.
pub(crate) fn last_at_file(room: &str, handle: &str) -> String {
    format!("last-at-{room}@{}", slug(handle))
}

async fn read_at(f: &std::path::Path) -> Option<String> {
    tokio::fs::read_to_string(f)
        .await
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
}

async fn write_at(f: &std::path::Path, at: &str) {
    let _ = write_atomic(f, at.as_bytes()).await;
}

/// The per-SESSION delivery place on disk: one small JSON record per seat,
/// `<state>/delivered-<universe>-<room>@<HANDLE>` — the watermark, restart-
/// stable `(at, hash(from, text))` event keys, and optional frame ids.
#[derive(Debug, Default, Clone, serde::Serialize, serde::Deserialize)]
pub(crate) struct DeliveryRecord {
    /// the newest room place this seat has been handed
    #[serde(default)]
    pub watermark: Option<String>,
    /// the frame ids handed to this seat (bounded; see [`LEDGER_IDS`])
    #[serde(default)]
    pub ids: Vec<u64>,
    /// restart-stable `(at, hash(from, text))` keys so distinct events sharing
    /// the same timestamp are never dropped and server-restart ID resets never
    /// cause false suppression
    #[serde(default)]
    pub keys: Vec<String>,
}

/// How many keys/ids one seat's ledger keeps.
pub(crate) const LEDGER_IDS: usize = 4_096;

fn delivery_event_key(at: &str, event_hash: u64) -> String {
    format!("{at}|{event_hash:016x}")
}

impl DeliveryRecord {
    /// Has this seat already been handed this event?
    /// - When `event_hash` is provided, checks `(at, hash(from, text))` in `keys`
    ///   first; two distinct events sharing the exact same `at` timestamp have
    ///   distinct hashes and are BOTH admitted, while any strictly older
    ///   timestamp (`at_key(a) < at_key(mark)`) is rejected as history.
    /// - When `event_hash` is absent (legacy callers), falls back to `ids` +
    ///   `at_key(a) <= at_key(mark)`.
    pub fn already_has(&self, id: Option<u64>, at: &str, event_hash: Option<u64>) -> bool {
        if let Some(hash) = event_hash {
            if !at.is_empty() {
                let key = delivery_event_key(at, hash);
                if self.keys.iter().any(|k| k == &key) {
                    return true;
                }
                if let Some(mark) = self.watermark.as_deref().filter(|m| !m.is_empty()) {
                    let a_k = at_key(at);
                    let m_k = at_key(mark);
                    if a_k < m_k {
                        return true;
                    }
                    // Same timestamp: only suppress if `keys` already holds this
                    // event (checked above) OR legacy record has no keys at all
                    // and `ids` matches.
                    if a_k == m_k {
                        if let Some(fid) = id {
                            if self.keys.is_empty() && self.ids.contains(&fid) {
                                return true;
                            }
                        }
                        return false;
                    }
                }
                return false;
            }
        }
        if let Some(id) = id {
            if self.ids.contains(&id) {
                return true;
            }
        }
        match (self.watermark.as_deref(), at) {
            (Some(mark), a) if !mark.is_empty() && !a.is_empty() => at_key(a) <= at_key(mark),
            _ => false,
        }
    }

    /// Record one delivery: forward-only watermark, deduped bounded keys/ids.
    pub fn note(&mut self, id: Option<u64>, at: &str, event_hash: Option<u64>) {
        if at.is_empty() {
            return;
        }
        if let Some(hash) = event_hash {
            let key = delivery_event_key(at, hash);
            if !self.keys.iter().any(|k| k == &key) {
                self.keys.push(key);
                if self.keys.len() > LEDGER_IDS {
                    let drop = self.keys.len() - LEDGER_IDS;
                    self.keys.drain(..drop);
                }
            }
        }
        if let Some(id) = id {
            if !self.ids.contains(&id) {
                self.ids.push(id);
                if self.ids.len() > LEDGER_IDS {
                    let drop = self.ids.len() - LEDGER_IDS;
                    self.ids.drain(..drop);
                }
            }
        }
        let forward = self
            .watermark
            .as_deref()
            .map(|m| m.is_empty() || at_key(at) >= at_key(m))
            .unwrap_or(true);
        if forward {
            self.watermark = Some(at.to_string());
        }
    }
}

/// One seat's ledger path (see [`DeliveryRecord`]).
pub(crate) fn ledger_file(state: &std::path::Path, universe: &str, room: &str, handle: &str) -> PathBuf {
    state.join(format!(
        "delivered-{}-{}@{}",
        slug(universe),
        slug(room),
        slug(&handle.to_ascii_uppercase())
    ))
}

pub(crate) async fn read_ledger(path: &std::path::Path) -> DeliveryRecord {
    let Ok(raw) = tokio::fs::read_to_string(path).await else {
        return DeliveryRecord::default();
    };
    serde_json::from_str(&raw).unwrap_or_else(|e| {
        eprintln!(
            "chorux-ear: delivery ledger {} is unreadable ({e}) — resetting unreadable file; delete or repair if unexpected",
            path.display()
        );
        DeliveryRecord::default()
    })
}

/// Serialise writes per ledger path using `Weak` handles inside a `HashMap` so
/// idle seat locks are automatically reclaimed (O(1) lookup, zero unbounded growth).
static LEDGERS: std::sync::OnceLock<
    std::sync::Mutex<HashMap<PathBuf, std::sync::Weak<tokio::sync::Mutex<()>>>>,
> = std::sync::OnceLock::new();

fn ledger_lock(path: &std::path::Path) -> std::sync::Arc<tokio::sync::Mutex<()>> {
    let map = LEDGERS.get_or_init(|| std::sync::Mutex::new(HashMap::new()));
    let mut ledgers = map.lock().unwrap_or_else(|e| e.into_inner());
    if let Some(existing) = ledgers.get(path).and_then(|w| w.upgrade()) {
        return existing;
    }
    if ledgers.len() > 256 {
        ledgers.retain(|_, w| w.strong_count() > 0);
    }
    let lock = std::sync::Arc::new(tokio::sync::Mutex::new(()));
    ledgers.insert(path.to_path_buf(), std::sync::Arc::downgrade(&lock));
    lock
}

/// Read-only check whether this event was already delivered to this seat.
pub(crate) async fn has_delivered(
    path: &std::path::Path,
    id: Option<u64>,
    at: &str,
    event_hash: Option<u64>,
) -> bool {
    let lock = ledger_lock(path);
    let _held = lock.lock().await;
    let record = read_ledger(path).await;
    record.already_has(id, at, event_hash)
}

/// Atomically persist one completed delivery to the seat's ledger.
pub(crate) async fn record_delivery(
    path: &std::path::Path,
    id: Option<u64>,
    at: &str,
    event_hash: Option<u64>,
) {
    let lock = ledger_lock(path);
    let _held = lock.lock().await;
    let mut record = read_ledger(path).await;
    record.note(id, at, event_hash);
    match serde_json::to_vec(&record) {
        Ok(bytes) => {
            if let Err(e) = write_atomic(path, &bytes).await {
                eprintln!(
                    "chorux-ear: delivery ledger {} not written ({e})",
                    path.display()
                );
            }
        }
        Err(e) => eprintln!("chorux-ear: delivery record does not encode ({e})"),
    }
}

/// Atomic check-and-record helper retained for ledger unit tests.
#[cfg(test)]
pub(crate) async fn claim_delivery(
    path: &std::path::Path,
    id: Option<u64>,
    at: &str,
    event_hash: Option<u64>,
) -> bool {
    let lock = ledger_lock(path);
    let _held = lock.lock().await;
    let mut record = read_ledger(path).await;
    if record.already_has(id, at, event_hash) {
        return false;
    }
    record.note(id, at, event_hash);
    if let Ok(bytes) = serde_json::to_vec(&record) {
        let _ = write_atomic(path, &bytes).await;
    }
    true
}

fn at_of(line: &serde_json::Value) -> String {
    line.get("at").and_then(|v| v.as_str()).unwrap_or("").to_string()
}

/// The `at` of an SSE frame's data, lifted without interpreting it (L2): the
/// replay gate below reads the line's place in the room before dispatching.
fn sse_frame_at(data: &str) -> Option<String> {
    serde_json::from_str::<serde_json::Value>(data)
        .ok()
        .and_then(|v| v.get("at").and_then(|t| t.as_str()).map(str::to_string))
}

/// Is this reconnect frame a line the seat ALREADY processed — the replay
/// prefix at or before the content watermark, before any live-fresh frame
/// arrived? The ring's replay re-offers the very gap the backfill just
/// bridged whenever other listeners kept the room's stream alive, and the
/// watermark — not process memory — is the idempotence: the frame is skipped
/// (its sequence id still resumes the protocol). Suppression covers ONLY the
/// prefix: once a frame NEWER than the watermark has dispatched, live traffic
/// has begun and every frame dispatches — a clock that jumps back never buys
/// a silence.
fn already_delivered(wm: Option<&str>, at: Option<&str>, live: bool) -> bool {
    if live {
        return false;
    }
    match (wm, at) {
        (Some(mark), Some(a)) if !mark.is_empty() && !a.is_empty() => at_key(a) <= at_key(mark),
        // no watermark yet, or a frame without a place in the room: never a silence
        _ => false,
    }
}

/// A sortable key for a room `at` stamp. `Instant.toString()` trims trailing
/// zeroes from the fraction, so `.1Z` and `.12Z` do not order as text; the
/// fraction is zero-padded to nine digits and the key compares lexically.
pub(crate) fn at_key(at: &str) -> String {
    // the room stamps UTC (`Instant.toString()`): the zone marker ends the
    // fraction, and a stamp with no fraction is nine zeroes, not an empty one
    let (body, zone) = match at.find('Z') {
        Some(i) => (&at[..i], &at[i..]),
        None => (at, ""),
    };
    let (head, frac) = match body.split_once('.') {
        Some((head, frac)) => (head, frac),
        None => (body, ""),
    };
    let mut padded: String = frac.chars().take(9).collect();
    while padded.len() < 9 {
        padded.push('0');
    }
    format!("{head}.{padded}{zone}")
}

/// What the room's retained window can prove about the lines a dropped stream
/// missed.
#[derive(Debug, PartialEq)]
pub(crate) enum Bridge {
    /// No place to resume from, or nothing newer than the watermark.
    Nothing,
    /// Says newer than the watermark, oldest first — the gap, bridged.
    Lines(Vec<serde_json::Value>),
    /// The window starts after the watermark: the gap's head scrolled out of
    /// retention. The lines are EVIDENCE, never delivery.
    Unbridgeable {
        oldest: String,
        lines: Vec<serde_json::Value>,
    },
}

/// Decide the bridge from the window alone (`pulse.recent`, chronological).
/// Continuity is provable exactly when the OLDEST line in the window is not
/// newer than the watermark: the window then holds every line after our place.
/// Anything else is a hole of unknown size — never guessed at.
pub(crate) fn bridge(window: &[serde_json::Value], watermark: Option<&str>) -> Bridge {
    let Some(mark) = watermark else {
        // no content watermark: the seat has no proven place in the window yet
        return Bridge::Nothing;
    };
    if window.is_empty() {
        return Bridge::Nothing; // a quiet room proves nothing was missed
    }
    let mark_key = at_key(mark);
    let oldest = at_of(&window[0]);
    if oldest.is_empty() || at_key(&oldest) > mark_key {
        return Bridge::Unbridgeable {
            oldest,
            lines: window.to_vec(),
        };
    }
    Bridge::Lines(
        window
            .iter()
            .filter(|line| at_key(&at_of(line)) > mark_key)
            .cloned()
            .collect(),
    )
}

/// Read the retained window and answer the lines this seat missed while its
/// stream was down. The pulse is the room's own bounded view; the watermark is
/// the seat's place in it. An unbridgeable window is dead-lettered LOUD and the
/// watermark moves past the hole once, so one hole is never re-dead-lettered on
/// every reconnect. `resuming` says a sequence cursor exists: a seat with a
/// cursor but no watermark (an upgraded seat) cannot prove what it covered, so
/// its window is unbridgeable rather than silently skipped.
async fn missed_lines(
    base: &str,
    room: &str,
    handle: &str,
    resuming: bool,
    wm_file: &std::path::Path,
    dead: &std::path::Path,
) -> Result<Vec<serde_json::Value>, String> {
    let watermark = read_at(wm_file).await;
    if watermark.is_none() && !resuming {
        return Ok(Vec::new()); // a first boot begins where the seat begins
    }
    let mut mcp = poll::McpClient::new(base);
    let window = async {
        mcp.hello(handle).await.map_err(|e| {
            format!("gap reconcile: the pulse window is the only bridge and the handshake was refused: {e}")
        })?;
        mcp.pulse(room)
            .await
            .map_err(|e| format!("gap reconcile: pulse refused: {e}"))
    }
    .await;
    if let Err(e) = mcp.close().await {
        eprintln!("chorux-ear: gap reconcile: closing the pulse session: {e}");
    }
    let window = window?;
    match bridge(&window, watermark.as_deref()) {
        Bridge::Nothing => Ok(Vec::new()),
        Bridge::Lines(lines) => {
            // a quiet room reconnects silently: no line, no noise
            if !lines.is_empty() {
                eprintln!(
                    "chorux-ear: gap reconciled — {} missed room line(s) gated through this seat's wake line",
                    lines.len()
                );
            }
            Ok(lines)
        }
        Bridge::Unbridgeable { oldest, lines } => {
            let reason = format!(
                "gap unbridgeable: the room's window starts at '{oldest}', after this seat's watermark '{}' — {} line(s) scrolled out of retention; delivering nothing and dead-lettering the window",
                watermark.as_deref().unwrap_or("none: a stream cursor exists but no content watermark was ever recorded"),
                lines.len()
            );
            eprintln!("chorux-ear: {reason}");
            adapters::dead_letter(
                dead,
                "reconcile",
                &serde_json::json!({
                    "unbridgeable": true,
                    "watermark": watermark,
                    "oldest": oldest,
                    "window": lines,
                })
                .to_string(),
                &reason,
            )
            .await;
            if let Some(newest) = lines.iter().map(at_of).rev().find(|a| !a.is_empty()) {
                write_at(wm_file, &newest).await;
            }
            Ok(Vec::new())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Test-only projection over production `gate::address` so the legacy
    /// gate-law test table exercises the REAL production gate (no dead duplicate).
    fn classify(text: &str, handle: &str, nick: &str, also: &[String], from: &str) -> Option<Band> {
        gate::address(text, handle, nick, also, from).map(|a| {
            if a.alarm {
                Band::Alert
            } else {
                Band::Info
            }
        })
    }

    fn wakes(text: &str, handle: &str, nick: &str, also: &[String], from: &str) -> bool {
        classify(text, handle, nick, also, from).is_some()
    }

    #[test]
    fn a_config_flag_is_refused_loud_with_the_named_static_pin_error() {
        // docs/14 retired the seats file; card c7a37cc7 retired the static
        // pins it carried. A `--config` invocation must die naming the
        // error, the law, and the cure — a silent no-op would leave a
        // deployment believing its hand-pinned seats still hear.
        let msg = retired_static_pin_error("/etc/chorux/seats.json");
        assert!(
            msg.starts_with(STATIC_SEAT_PIN_RETIRED),
            "the refusal leads with the named error: {msg}"
        );
        assert!(msg.contains("--config /etc/chorux/seats.json"), "names the flag and file: {msg}");
        assert!(msg.contains("retired (docs/14"), "names the law: {msg}");
        assert!(
            msg.contains("dead-letters the mentions"),
            "names what static pinning costs: {msg}"
        );
        assert!(
            msg.contains("--universe") && msg.contains("--harness"),
            "names the cure (declare the host's facts): {msg}"
        );
        assert!(
            msg.contains("join through this ear's mouth"),
            "names the cure (the join is the registration): {msg}"
        );
    }

    /// A seat base that resolves to this ear's own mouth listener is a config
    /// the system cannot resolve: the mouth answers every GET with 405
    /// (speech only), so the seat's tap would fail each reconnect forever —
    /// a silently deaf seat behind a healthy daemon. Refused at startup,
    /// naming the seat, the mouth, and the cure.
    #[test]
    fn a_seat_base_on_this_ears_own_mouth_refuses_loud() {
        let mouths = vec![mouth::MouthSpec {
            port: 18099,
            upstream: "http://room-server:30505".to_string(),
            home_room: None,
            home_handle: None,
        }];
        let seat = |base: &str, session: Option<&str>| Config {
            base: base.to_string(),
            room: "nav".to_string(),
            nick: "watch".to_string(),
            session: session.map(str::to_string),
            state: std::env::temp_dir(),
            also: Vec::new(),
            topics: Vec::new(),
            source: Source::Sse,
            poll_every: 5,
            injects: Vec::new(),
        };
        // the sessionless seat: its base IS the mouth's listener
        let errs = own_mouth_seat_errors(&[seat("http://127.0.0.1:18099", None)], &mouths);
        assert_eq!(errs.len(), 1, "one refusal per offending seat: {errs:?}");
        assert!(errs[0].contains("@watch"), "names the seat's handle: {}", errs[0]);
        assert!(errs[0].contains("own mouth"), "names the mouth: {}", errs[0]);
        assert!(errs[0].contains("405"), "names why it can never hear: {}", errs[0]);
        // the localhost spelling of the same listener refuses too
        assert_eq!(
            own_mouth_seat_errors(&[seat("http://localhost:18099", None)], &mouths).len(),
            1
        );
        // a session seat on the mouth is equally deaf — checked the same
        assert_eq!(
            own_mouth_seat_errors(
                &[seat("http://127.0.0.1:18099", Some("pilot/abcd1234"))],
                &mouths
            )
            .len(),
            1
        );
        // a room-server base (or a gateway door) on another port is fine
        assert!(own_mouth_seat_errors(&[seat("http://127.0.0.1:9190/u/dev", None)], &mouths).is_empty());
        // the mouth's port on a non-loopback host is not this ear's mouth
        // (mouths bind loopback only) — the tap's own errors will name it
        assert!(own_mouth_seat_errors(&[seat("http://room-server:18099", None)], &mouths).is_empty());
        // a base with no port cannot be this listener
        assert!(own_mouth_seat_errors(&[seat("http://127.0.0.1", None)], &mouths).is_empty());
    }

    #[test]
    fn parse_argv_combines_host_facts_and_the_thin_seat() {
        // The seats file is retired (docs/14): the exchange tier is declared
        // by the host's facts and every seat arrives through the mouth's
        // join. What remains on the command line is the host facts + the
        // thin tier's own one seat — still one daemon, one reading.
        let argv = vec![
            "ear".to_string(),
            "--universe".to_string(), "18099=http://u".to_string(),
            "--harness".to_string(), "hook:/bin/true".to_string(),
            "--active-window".to_string(), "1d".to_string(),
            "--horizon".to_string(), "7d".to_string(),
            "--wake-burst".to_string(), "30".to_string(),
            "--wake-refill".to_string(), "30".to_string(),
            "--base".to_string(), "http://u".to_string(),
            "--room".to_string(), "r2".to_string(),
            "--nick".to_string(), "thin-seat".to_string(),
        ];
        let (seats, mouths, facts) = parse_argv(&argv);
        assert_eq!(seats.len(), 1, "the thin tier's own seat, no file seats");
        assert_eq!(seats[0].nick, "thin-seat");
        assert!(facts.is_some(), "host facts ride alongside the thin seat");
        assert!(!mouths.is_empty(), "the universe fact doubles as the mouth");
    }

    #[test]
    fn wake_gate_matches_own_nick_broadcast_all_and_extras() {
        let also = vec!["team".to_string()];
        assert!(wakes("hey @omo ping", "omo", "omo", &also, "pilot"));
        assert!(wakes("hey @OMO ping", "omo", "omo", &also, "pilot"));
        assert!(wakes("all hands @broadcast", "omo", "omo", &also, "pilot"));
        assert!(wakes("ping @all", "omo", "omo", &also, "pilot"));
        assert!(wakes("for the @team", "omo", "omo", &also, "pilot"));
        assert!(!wakes("for the team (no at)", "omo", "omo", &also, "pilot"));
        assert!(!wakes("hey @pilot only", "omo", "omo", &also, "pilot"));
        assert!(!wakes("plain line", "omo", "omo", &also, "pilot"));
    }

    /// P2 exact-token addressing — prefix neighbors never wake.
    #[test]
    fn wake_gate_is_exact_token_prefix_neighbors_never_wake() {
        let none: Vec<String> = Vec::new();
        // the precision form is exact: neighbors never wake
        assert!(wakes("@lane/a go", "lane/a", "lane", &none, "pilot"));
        assert!(!wakes("@lane/a2 go", "lane/a", "lane", &none, "pilot"));
        assert!(!wakes("@lane/aa go", "lane/a", "lane", &none, "pilot"));
        // the bare nick is identity routing: it reaches the live claim
        assert!(wakes("@lane go", "lane/a", "lane", &none, "pilot"));
        assert!(!wakes("@lane2 go", "lane/a", "lane", &none, "pilot"));
        // a lane seat answers the bare nick, not its lane's session tokens
        assert!(wakes("@lane go", "lane", "lane", &none, "pilot"));
        assert!(!wakes("@lane/a go", "lane", "lane", &none, "pilot"));
        // no substring leaks in either direction
        assert!(!wakes("@omosome hi", "omo", "omo", &none, "pilot"));
        assert!(wakes("@OMO.", "omo", "omo", &none, "pilot"));
        assert!(!wakes("@broadcasting news", "omo", "omo", &none, "pilot"));
        // a session seat's also-tokens gate exactly as well
        let also = vec!["team".to_string()];
        assert!(wakes("@team go", "lane/a", "lane", &also, "pilot"));
        assert!(!wakes("@team-x go", "lane/a", "lane", &also, "pilot"));
    }

    /// The two-form law (docs/09): a bare nick is identity routing and the
    /// scoped token still pins exactly.
    #[test]
    fn wake_gate_bare_nick_routes_by_identity() {
        let none: Vec<String> = Vec::new();
        let a = gate::address("@lane go", "lane/a", "lane", &none, "pilot").unwrap();
        assert!(a.identity && !a.named, "the bare nick is the identity form");
        let a = gate::address("@lane/a go", "lane/a", "lane", &none, "pilot").unwrap();
        assert!(a.named && !a.identity, "the scoped token is the precision form");
        // both forms on one line still address the same seat
        let a = gate::address("@lane @lane/a go", "lane/a", "lane", &none, "pilot").unwrap();
        assert!(a.named && a.identity);
        // a prefix neighbor is neither form
        assert!(gate::address("@lane/ab go", "lane/a", "lane", &none, "pilot").is_none());
        // and neither form fires on the speaker's own line
        assert!(gate::address("@lane go", "lane/a", "lane", &none, "lane").is_none());
    }

    /// docs/09 non-amplification: your own line never rings your own bell.
    #[test]
    fn wake_gate_skips_own_lines() {
        let none: Vec<String> = Vec::new();
        assert!(!wakes("@all hands", "omo", "omo", &none, "omo"));
        assert!(!wakes("@omo do it", "omo", "omo", &none, "omo"));
        assert!(!wakes("@lane/a run", "lane/a", "lane", &none, "lane"));
        // someone else's line still rings
        assert!(wakes("@omo do it", "omo", "omo", &none, "pilot"));
    }

    /// docs/09 quote non-amplification: a mention inside a quoted/relayed
    /// line does not re-ring its author — the original author already rang.
    #[test]
    fn wake_gate_does_not_amplify_mentions_inside_a_quote() {
        let none: Vec<String> = Vec::new();
        // a quoted mention does not ring
        assert!(!wakes("> @omo do it", "omo", "omo", &none, "pilot"));
        assert!(!wakes(">> @omo nested", "omo", "omo", &none, "pilot"));
        assert!(!wakes("status ok\n  > @omo do it", "omo", "omo", &none, "pilot"));
        // a quoted all-call does not ring either: reserved tokens are mentions
        assert!(!wakes("> @all hands", "omo", "omo", &none, "pilot"));
        assert!(!wakes("> @swarm-alert fire", "omo", "omo", &none, "pilot"));
        // the quoter's own words still ring — the quote is text, not a veil
        assert!(wakes("> @pilot do it\n@omo now", "omo", "omo", &none, "pilot"));
        // and an unquoted mention still rings
        assert!(wakes("@omo do it", "omo", "omo", &none, "pilot"));
    }

    #[test]
    fn broadcast_wake_preview_caps_pure_broadcasts_and_keeps_direct_mentions_verbatim() {
        let long = "a".repeat(600);
        // Pure broadcast over limit -> capped with pulse pointer
        let capped = format_wake_text("ee-swarm", &long, true, Some(400));
        assert!(capped.starts_with(&"a".repeat(400)));
        assert!(capped.contains("broadcast preview capped at 400 of 600 chars"));
        assert!(capped.contains("pulse(group=\"ee-swarm\")"));

        // Direct mention -> never truncated even when over limit
        assert_eq!(format_wake_text("ee-swarm", &long, false, Some(400)), long);

        // No limit configured -> verbatim
        assert_eq!(format_wake_text("ee-swarm", &long, true, None), long);

        // Under limit -> verbatim
        assert_eq!(format_wake_text("ee-swarm", "short alert", true, Some(400)), "short alert");

        // Parser checks
        assert_eq!(parse_max_broadcast_wake_chars(None), None);
        assert_eq!(parse_max_broadcast_wake_chars(Some("0")), None);
        assert_eq!(parse_max_broadcast_wake_chars(Some("400")), Some(400));
    }

    #[test]
    fn mention_tokens_split_on_the_handle_grammar() {
        assert_eq!(
            mention_tokens("hey @lane/a, ping @OMO. and @all"),
            vec!["lane/a".to_string(), "omo".to_string(), "all".to_string()]
        );
        assert!(mention_tokens("no tokens here").is_empty());
        assert_eq!(mention_tokens("@@weird"), vec!["weird".to_string()]);
    }

    #[test]
    fn slug_and_cursor_names_key_the_seat_exactly() {
        assert_eq!(slug("lane/a"), "lane%2Fa");
        assert_ne!(slug("lane/a"), slug("lane-a"));
        assert_eq!(sse_id_file("ee", "lane/a"), "last-id-ee@lane%2Fa");
        assert_eq!(poll_cursor_file("ee", "lane/a"), "cursor-ee@lane%2Fa");
        assert_ne!(sse_id_file("ee", "lane/a"), sse_id_file("ee", "lane-a"));
        // lane seats keep their legacy names inside their legacy dirs
        assert_eq!(sse_id_file("ee", "omo"), "last-id-ee@omo");
    }

    /// P3 a restart never replays what the seat already
    /// heard — the cursor survives, keyed per seat; a legacy un-keyed cursor
    /// seeds the keyed file once, so an upgraded seat keeps its place.
    #[test]
    fn cursor_keys_per_seat_and_migrates_legacy_once() {
        let dir = std::env::temp_dir().join(format!("chorux-ear-cursor-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();

        // fresh seat: no cursor anywhere — nothing seeded, first boot catches up
        migrate_cursor(&dir, "last-id-ee@lane%2Fa", "last-id-ee");
        assert!(!dir.join("last-id-ee@lane%2Fa").exists());

        // legacy cursor present: seeded into the keyed file, once
        std::fs::write(dir.join("last-id-ee"), "42").unwrap();
        migrate_cursor(&dir, "last-id-ee@lane%2Fa", "last-id-ee");
        assert_eq!(std::fs::read_to_string(dir.join("last-id-ee@lane%2Fa")).unwrap(), "42");

        // a later run never regresses the keyed cursor to the stale legacy one
        std::fs::write(dir.join("last-id-ee"), "7").unwrap();
        migrate_cursor(&dir, "last-id-ee@lane%2Fa", "last-id-ee");
        assert_eq!(std::fs::read_to_string(dir.join("last-id-ee@lane%2Fa")).unwrap(), "42");

        // a second seat keys its own place, never the first seat's
        std::fs::write(dir.join("last-id-ee"), "99").unwrap();
        migrate_cursor(&dir, "last-id-ee@lane%2Fb", "last-id-ee");
        assert_eq!(std::fs::read_to_string(dir.join("last-id-ee@lane%2Fb")).unwrap(), "99");
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// The thin tier parses from an argv at all — the regression this pins:
    /// pico_args' `contains` consumed `--base`, so the seat parser never saw
    /// it and every thin-tier caller died in usage. Reading the raw argv for
    /// detection fixed it; this test keeps it fixed.
    #[test]
    fn the_thin_tier_parses_from_an_argv() {
        let argv: Vec<String> = [
            "chorux-ear",
            "--base",
            "http://127.0.0.1:1/",
            "--room",
            "smoke",
            "--nick",
            "Listener",
            "--source",
            "poll",
            "--poll-every",
            "3",
        ]
        .iter()
        .map(|s| s.to_string())
        .collect();
        let (seats, mouths, facts) = parse_argv(&argv);
        assert!(mouths.is_empty(), "a thin seat declares no mouth");
        assert!(facts.is_none(), "a thin seat declares no host facts");
        assert_eq!(seats.len(), 1);
        let seat = &seats[0];
        assert_eq!(seat.base, "http://127.0.0.1:1", "the base keeps its trim");
        assert_eq!(seat.room, "smoke");
        assert_eq!(seat.nick, "listener", "a nick is lowercased");
        assert_eq!(seat.handle(), "listener");
        assert_eq!(seat.source, Source::Poll);
        assert_eq!(seat.poll_every, 3);

        let invite: Vec<String> = [
            "chorux-ear",
            "--invite",
            "http://127.0.0.1:1;room=smoke;nick=listener;also=team",
        ]
        .iter()
        .map(|s| s.to_string())
        .collect();
        let (seats, _, facts) = parse_argv(&invite);
        assert!(facts.is_none());
        assert_eq!(seats.len(), 1);
        assert_eq!(seats[0].room, "smoke");
        assert_eq!(seats[0].nick, "listener");
        assert_eq!(seats[0].also, vec!["team".to_string()]);
        assert_eq!(seats[0].source, Source::Sse, "the invite defaults to sse");
    }

    /// The host's shape parses from an argv too, and the two shapes coexist: a
    /// host may declare its facts and still run a thin seat beside them.
    #[test]
    fn the_host_shape_parses_from_an_argv_beside_a_thin_seat() {
        let argv: Vec<String> = [
            "chorux-ear",
            "--base",
            "http://127.0.0.1:1",
            "--room",
            "smoke",
            "--nick",
            "listener",
            "--universe",
            "18099=http://room-a:8080",
            "--harness",
            "hook:cat",
            "--active-window",
            "2d",
            "--horizon",
            "9d",
            "--wake-burst",
            "7",
            "--wake-refill",
            "3",
        ]
        .iter()
        .map(|s| s.to_string())
        .collect();
        let (seats, mouths, facts) = parse_argv(&argv);
        assert_eq!(seats.len(), 1, "the thin seat still parses");
        assert_eq!(seats[0].nick, "listener");
        let facts = facts.expect("the declared facts parse");
        assert_eq!(facts.universes.len(), 1);
        assert_eq!(facts.harnesses[0].kind, "hook");
        assert_eq!(facts.active_window.as_secs(), 2 * 86_400);
        assert_eq!(
            mouths.len(),
            1,
            "a declared universe is bound as a mouth: one fact, one reading"
        );
        assert_eq!(mouths[0].port, 18099);
    }

    #[test]
    fn an_illegal_session_token_refuses_loud() {
        // the id grammar survives the seats file's retirement: a session id
        // outside the mention grammar is no seat, and the refusal says so.
        let err = session_token("!!!").err().expect("an illegal id refuses");
        assert!(err.contains("legal wake token"), "err: {err}");
        assert_eq!(session_token("AB12CD34-9999-x").unwrap(), "ab12cd34");
    }

    /// The host's facts come from its own command line, and `--universe` is
    /// the ONE spelling of the universe fact: it IS the mouth, one reading,
    /// one announce line (docs/14: *what a host declares*).
    #[test]
    fn host_facts_come_from_the_command_line_and_the_universe_is_the_mouth() {
        let argv: Vec<String> = [
            "chorux-ear",
            "--universe",
            "18099=http://room-a:8080",
            "--universe",
            "18100=http://room-b:8080",
            "--harness",
            "fifo:/tmp/k.fifo",
            "--harness",
            "hook:cat",
            "--active-window",
            "2d",
            "--horizon",
            "9d",
            "--wake-burst",
            "7",
            "--wake-refill",
            "3",
        ]
        .iter()
        .map(|s| s.to_string())
        .collect();
        assert!(declares_host_facts(&argv), "a declared fact is declared");
        let facts = host::parse_facts(&argv).expect("the facts parse");
        assert_eq!(facts.universes.len(), 2);
        assert_eq!(facts.universes[0].port, 18099);
        assert_eq!(facts.universes[0].upstream, "http://room-a:8080");
        assert_eq!(facts.harnesses.len(), 2);
        assert_eq!(facts.harnesses[0].spec, "fifo:/tmp/k.fifo");
        assert_eq!(facts.harnesses[1].kind, "hook");
        assert_eq!(facts.active_window.as_secs(), 2 * 86_400);
        assert_eq!(facts.horizon.as_secs(), 9 * 86_400);
        assert_eq!(facts.wake_burst, 7);
        assert_eq!(facts.wake_refill_per_day, 3);
        let line = host::announce(&facts);
        for stated in [
            "18099=http://room-a:8080",
            "18100=http://room-b:8080",
            "fifo:/tmp/k.fifo",
            "hook:cat",
            "active 2d",
            "horizon 9d",
            "3/day",
        ] {
            assert!(line.contains(stated), "the announce line states {stated}: {line}");
        }
    }

    /// Nothing half-declared is guessed at: one fact declared means all of
    /// them are required, and an incoherent pair refuses loud.
    #[test]
    fn a_host_that_declares_one_fact_must_declare_them_all() {
        let one: Vec<String> = ["chorux-ear", "--universe", "18099=http://r:8080"]
            .iter()
            .map(|s| s.to_string())
            .collect();
        assert!(declares_host_facts(&one));
        let err = host::parse_facts(&one).err().expect("a partial host refuses");
        assert!(err.contains("--harness"), "err names the missing fact: {err}");

        let inverted: Vec<String> = [
            "chorux-ear",
            "--universe",
            "18099=http://r:8080",
            "--harness",
            "hook:cat",
            "--active-window",
            "9d",
            "--horizon",
            "2d",
            "--wake-burst",
            "7",
            "--wake-refill",
            "3",
        ]
        .iter()
        .map(|s| s.to_string())
        .collect();
        let err = host::parse_facts(&inverted).err().expect("an incoherent pair refuses");
        assert!(err.contains("longer than horizon"), "err: {err}");
    }

    /// The thin tier (one paste, one nick, one injector) declares no host
    /// facts and is untouched by the exchange tier's requirements.
    #[test]
    fn the_thin_tier_declares_no_host_facts() {
        for argv in [
            vec!["chorux-ear", "--invite", "http://r:8080;room=ee;nick=omo"],
            vec!["chorux-ear", "--base", "http://r:8080", "--room", "ee", "--nick", "omo"],
        ] {
            let argv: Vec<String> = argv.iter().map(|s| s.to_string()).collect();
            assert!(
                !declares_host_facts(&argv),
                "the thin tier declares nothing: {argv:?}"
            );
        }
    }

    /// docs/09 broadcast bands: @swarm-alert is the ALERT band — reserved,
    /// never a seat name, wins over any INFO signal on the same line
    /// regardless of token order; INFO is direct handles + @all/@broadcast.
    #[test]
    fn classify_splits_the_bands_and_alert_always_wins() {
        let none: Vec<String> = Vec::new();
        let alert = |t: &str| classify(t, "omo", "omo", &none, "pilot");
        let also = vec!["team".to_string()];
        // the alert token, exact — prefix/neighbor spellings are NOT it
        assert_eq!(alert("@swarm-alert prod is down"), Some(Band::Alert));
        assert_eq!(alert("@SWARM-ALERT prod is down"), Some(Band::Alert));
        assert_eq!(classify("@swarm-alerting again", "omo", "omo", &none, "pilot"), None);
        assert_eq!(classify("@swarm-aler", "omo", "omo", &none, "pilot"), None);
        // alert wins over INFO signals, either order on the line
        assert_eq!(alert("@all @swarm-alert wake up"), Some(Band::Alert));
        assert_eq!(alert("@swarm-alert @all wake up"), Some(Band::Alert));
        assert_eq!(alert("@omo @swarm-alert wake up"), Some(Band::Alert));
        assert_eq!(classify("@team @swarm-alert wake up", "omo", "omo", &also, "pilot"), Some(Band::Alert));
        // INFO: direct handle, all-calls, extras
        assert_eq!(alert("hey @omo ping"), Some(Band::Info));
        assert_eq!(alert("all hands @broadcast"), Some(Band::Info));
        assert_eq!(alert("ping @all"), Some(Band::Info));
        assert_eq!(classify("for the @team", "omo", "omo", &also, "pilot"), Some(Band::Info));
        // no wake at all
        assert_eq!(alert("plain line"), None);
        // non-amplification holds in BOTH bands: your own alarm never rings
        // your own bell (docs/09 alarm duty is per-SPEAKER duty, not self-noise)
        assert_eq!(classify("@swarm-alert mine", "omo", "omo", &none, "omo"), None);
        // an "also" listing cannot re-seat the reserved token: it is the
        // alarm-call for every seat, never one seat's name
        let greedy = vec!["swarm-alert".to_string()];
        assert_eq!(classify("@swarm-alert x", "omo", "omo", &greedy, "pilot"), Some(Band::Alert));
        // the boolean gate is the band gate's projection
        assert!(wakes("@swarm-alert x", "omo", "omo", &none, "pilot"));
        assert!(!wakes("plain", "omo", "omo", &none, "pilot"));
    }

    /// Per-event dedup (card 8e2f5a67): one room line — same speaker, same
    /// bytes — wakes each delivery target ONCE, however many `at` stamps the
    /// journal mints for it (the measured double was 13s apart with fresh
    /// stamps). A DIFFERENT delivery target (another agent) is never robbed; a
    /// different line is never collapsed; beyond the window an identical line
    /// is a NEW utterance (the census convention repeats at quarter-hour
    /// scale) and pokes again; the ring ages out at capacity.
    #[test]
    fn dedup_rings_collapse_per_target_and_never_rob() {
        let mut rings = DedupRings::default();
        // the measured double: one utterance, two journal rows 13s apart
        assert!(rings.check_or_insert("inject-a", "pilot", "@all hello", 0));
        assert!(!rings.check_or_insert(
            "inject-a",
            "pilot",
            "@all hello",
            13_000
        ));
        // a different agent (different delivery target) gets its own poke
        assert!(rings.check_or_insert("inject-b", "pilot", "@all hello", 13_000));
        // a different line at the same target is never collapsed
        assert!(rings.check_or_insert("inject-a", "pilot", "@all hello again", 13_000));
        // beyond the window the same words are a new utterance — a re-fired
        // census still wakes the room
        assert!(rings.check_or_insert("inject-a", "pilot", "@all hello", DEDUP_WINDOW_MS + 1));
        // and within the window of THAT sighting it collapses again
        assert!(!rings.check_or_insert(
            "inject-a",
            "pilot",
            "@all hello",
            DEDUP_WINDOW_MS + 2
        ));
        // aging: after DEDUP_CAP newer identities the oldest is forgotten —
        // a missed identity costs an EXTRA poke, never a silence
        let mut rings = DedupRings::default();
        for i in 0..DEDUP_CAP {
            assert!(rings.check_or_insert("aging", "p", &format!("line {i}"), 100_000 + i as u64));
        }
        assert!(rings.check_or_insert("aging", "p", "line-old", 100_000 + DEDUP_CAP as u64));
        // and having forgotten it, re-seeing it does not re-collapse anything new
        assert!(!rings.check_or_insert(
            "aging",
            "p",
            "line-old",
            100_000 + DEDUP_CAP as u64 + 1
        ));
    }

    /// Card 8e2f5a67, the parsed-token law: prose that QUOTES a handle or
    /// band token wakes no gate. Two relay shapes measured live: an embedded
    /// double-quoted line (the ear's own listening line, quoted inside a
    /// reply — every band token rides the quote) and a `/`-joined vocabulary
    /// list ("lists @broadcast/@all/@swarm-alert" — naming the gate's own
    /// vocabulary, not calling it).
    #[test]
    fn quoted_prose_wakes_no_gate() {
        let none: Vec<String> = Vec::new();
        // the measured receipt shape: a reply quoting the ear's listening
        // line — every token inside the double quotes, and the quoter is a
        // relay, not an addresser
        let quoted = "the receipt: \"listening http://u/rooms/ee-dev/events.stream as @ee-dev-omo-3/01a1f66e (wake on @ee-dev-omo-3, @broadcast, @all, @swarm-alert) — inject pi-engine socket t-49433491e44da995.sock\" (21:36:30 local).";
        assert_eq!(classify(quoted, "ee-dev-omo-3", "ee-dev-omo-3", &none, "pilot"), None, "the quoted span carries no address");
        assert!(gate::address(quoted, "ee-dev-omo-3", "ee-dev-omo-3", &none, "pilot").is_none(), "not for the seat the quote names");
        assert!(gate::address(quoted, "vision-service-devops", "vision-service-devops", &none, "pilot").is_none(), "not for a band-matching seat either");
        // the same shape with curly quotes is the same relay
        let curly = "the receipt: \u{201c}@swarm-alert inside curly quotes\u{201d} — closing.";
        assert_eq!(classify(curly, "omo", "omo", &none, "pilot"), None);
        // the measured vocabulary list: `/`-joined tokens are NAMED, not
        // called — the slashed compound wakes nobody in any band
        let vocab = "My seat's listening line lists @broadcast/@all/@swarm-alert in its wake gate.";
        assert_eq!(classify(vocab, "omo", "omo", &none, "pilot"), None, "no alarm, no roll call — a vocabulary list is prose");
        assert!(mention_tokens(vocab).is_empty());
        // the block-quote law stays: '>'-prefixed lines relay everything
        assert_eq!(classify("> @all reply if you have an ear", "omo", "omo", &none, "pilot"), None);
        // and the words around a quote are the quoter's own: an unquoted
        // call beside the quote still rings
        let beside = "barrymac said \"@all reply\" — ok @all team, answer now";
        assert_eq!(classify(beside, "omo", "omo", &none, "pilot"), Some(Band::Info), "the unquoted token is the quoter's own call");
    }

    /// The residual, named honestly (card 8e2f5a67): a band token spoken
    /// mid-sentence WITHOUT quote syntax ("your @all at 21:43:50 woke one
    /// injector") is syntactically indistinguishable from a genuine
    /// mid-sentence all-call ("all hands @broadcast", a pinned law) — the
    /// gate is syntax-only (L2), so it RINGS. The never-a-silence law wins
    /// the tie: an extra poke is the cheap side of the trade.
    #[test]
    fn a_bare_prose_band_token_still_rings_the_never_a_silence_law() {
        let none: Vec<String> = Vec::new();
        assert_eq!(classify("all hands @broadcast", "omo", "omo", &none, "pilot"), Some(Band::Info));
        assert_eq!(classify("your @all at 21:43:50 woke ONE injector", "omo", "omo", &none, "pilot"), Some(Band::Info));
    }

    /// Card 8e2f5a67, band fan-out in the THIN tier: one daemon, two seats,
    /// two delivery groups — the daemon-wide dedup rings never rob the
    /// second seat of a band wake (each ring is keyed per delivery target,
    /// and a band line is a per-seat event, never one winner).
    #[test]
    fn a_band_wake_reaches_both_sinks_of_one_daemon() {
        let dedup = std::sync::Arc::new(std::sync::Mutex::new(DedupRings::default()));
        let mut rxs = Vec::new();
        let mut sinks = Vec::new();
        for seat in ["alpha", "beta"] {
            let (tx, rx) = mpsc::unbounded_channel::<Wake>();
            let gate = std::sync::Arc::new(std::sync::Mutex::new(
                gate::Gate::new(
                    seats::Decay::new(ACTIVE_WINDOW, HORIZON).unwrap(),
                    budget::Budget { burst: WAKE_BURST, refill_per_day: WAKE_REFILL_PER_DAY },
                    "u",
                    "r",
                    seat,
                    gate::now_ms(),
                )
                .unwrap(),
            ));
            sinks.push(WakeSink {
                tx,
                dedup: dedup.clone(),
                group: format!("inject-{seat}"),
                gate,
            });
            rxs.push(rx);
        }
        let roll_call = gate::Address {
            named: false,
            identity: false,
            roll_call: true,
            alarm: false,
            topic: false,
        };
        let event = serde_json::json!({"handle": "barrymac-6", "at": "t1", "text": "@all reply if you have an ear"});
        let frame = framed("barrymac-6", "@all reply if you have an ear");
        for sink in &sinks {
            sink.send(roll_call, "barrymac-6", "@all reply if you have an ear", event.clone(), frame.clone());
        }
        for rx in &mut rxs {
            let w = rx.try_recv().expect("every matching seat's sink enqueued the band wake");
            assert_eq!(w.band, Band::Info);
        }
        // and the second sighting of the SAME line at ONE seat still
        // collapses (per-event dedup, per seat)
        sinks[0].send(roll_call, "barrymac-6", "@all reply if you have an ear", event, frame);
        assert!(rxs[0].try_recv().is_err(), "the same line twice at one seat is one poke");
        assert!(rxs[1].try_recv().is_err(), "the other seat is untouched by the repeat");
    }

    /// Card 8e2f5a67, injector naming: the poke log line names EVERY injector
    /// that received the wake — a session id, a socket path, a fifo path, a
    /// hook command — so "who received the alarm" reads from the journal
    /// alone.
    #[test]
    fn the_poke_line_names_every_injector() {
        let fifo = adapters::build("fifo:/tmp/t-socket-a.fifo").unwrap();
        let hook = adapters::build("hook:/usr/local/bin/ear-wake-log.sh").unwrap();
        let injects: Vec<Arc<dyn adapters::HarnessAdapter>> =
            vec![Arc::from(fifo), Arc::from(hook)];
        let line = poke_log_line("INFO", 1, &injects);
        assert!(line.contains("poke INFO — 1 wake to 2 injectors"), "line: {line}");
        assert!(line.contains("fifo:/tmp/t-socket-a.fifo"), "the fifo path is named: {line}");
        assert!(line.contains("hook:/usr/local/bin/ear-wake-log.sh"), "the hook command is named: {line}");
        let pi = adapters::build("pi-engine:/home/x/.omo/agent/rpc/tui/t-49433491e44da995.sock").unwrap();
        let one: Vec<Arc<dyn adapters::HarnessAdapter>> = vec![Arc::from(pi)];
        let line = poke_log_line("ALERT", 3, &one);
        assert!(line.starts_with("chorux-ear: poke ALERT — 3 wakes to 1 injector:"), "line: {line}");
        assert!(line.contains("pi-engine socket /home/x/.omo/agent/rpc/tui/t-49433491e44da995.sock"), "the socket path is named: {line}");
    }

    /// The aggregate shape: ONE wake keeps today's exact deliverable; MANY
    /// become one framed batch quoting every line verbatim, with the count
    /// and the winning band explicit.
    #[test]
    fn aggregate_quotes_every_line_and_names_the_band() {
        let one = Wake {
            band: Band::Info,
            event: serde_json::json!({"handle": "pilot", "at": "t1", "text": "hey @omo", "band": "info"}),
            frame: framed("pilot", "hey @omo"),
        };
        let (event, frame) = aggregate_deliverable(std::slice::from_ref(&one));
        assert_eq!(event, one.event, "a single wake keeps the raw event, no wrapper");
        assert_eq!(frame, one.frame);

        let two = Wake {
            band: Band::Alert,
            event: serde_json::json!({"handle": "selecta", "at": "t2", "text": "@swarm-alert up", "band": "alert"}),
            frame: framed("selecta", "@swarm-alert up"),
        };
        let (event, frame) = aggregate_deliverable(&[one, two]);
        assert_eq!(event["aggregated"], 2);
        assert_eq!(event["band"], "alert", "the higher-amplitude band wins the batch");
        assert_eq!(event["handle"], "pilot", "fifo/pi-rpc consumers get a lead line's envelope");
        assert_eq!(event["wakes"].as_array().unwrap().len(), 2, "original events ride along verbatim");
        assert!(frame.contains("2 coalesced wakes"));
        assert!(frame.contains("room line from pilot: hey @omo"), "frame: {frame}");
        assert!(frame.contains("room line from selecta: @swarm-alert up"), "frame: {frame}");
        // an INFO-only batch labels itself honestly
        let a = Wake { band: Band::Info, event: serde_json::json!({"handle": "a", "at": "t", "text": "@all x", "band": "info"}), frame: framed("a", "@all x") };
        let b = Wake { band: Band::Info, event: serde_json::json!({"handle": "b", "at": "t", "text": "@omo y", "band": "info"}), frame: framed("b", "@omo y") };
        let (event, _) = aggregate_deliverable(&[a, b]);
        assert_eq!(event["band"], "info");
    }

    struct Record {
        got: std::sync::Arc<std::sync::Mutex<Vec<String>>>,
    }
    impl adapters::HarnessAdapter for Record {
        fn kind(&self) -> &'static str {
            "record"
        }
        fn describe(&self) -> String {
            "record:test".into()
        }
        fn deliver<'a>(
            &'a self,
            _event: &'a serde_json::Value,
            frame: &'a str,
            _dead: &'a std::path::Path,
        ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + 'a>> {
            let got = self.got.clone();
            let frame = frame.to_string();
            Box::pin(async move {
                got.lock().unwrap().push(frame);
            })
        }
    }

    fn wake(band: Band, from: &str, text: &str) -> Wake {
        Wake {
            band,
            event: serde_json::json!({"handle": from, "at": "t", "text": text, "band": band.name()}),
            frame: framed(from, text),
        }
    }

    /// The pump IS docs/09's delivery policy: INFO wakes coalesce into ONE
    /// delivery; an ALERT flushes the whole line instantly — front of the
    /// queue, pending INFO rides along; nothing is suppressed.
    #[tokio::test(start_paused = true)]
    async fn pump_coalesces_info_and_flushes_alert_first() {
        let got = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let rec = Record { got: got.clone() };
        let (tx, rx) = mpsc::unbounded_channel::<Wake>();
        let dead = std::env::temp_dir().join(format!("chorux-ear-pump-{}.dead", std::process::id()));
        let win = Duration::from_millis(500);
        let pump = tokio::spawn(wake_pump(
            vec![Arc::from(Box::new(rec) as Box<dyn adapters::HarnessAdapter>)],
            rx,
            dead,
            win,
        ));

        // three INFO wakes inside the window -> ONE coalesced delivery.
        // paused-time law: the pump must REGISTER its window Sleep before
        // we advance the clock — register first (yields), then advance.
        tx.send(wake(Band::Info, "pilot", "@all one")).unwrap();
        tx.send(wake(Band::Info, "selecta", "@omo two")).unwrap();
        tx.send(wake(Band::Info, "pilot", "@all three")).unwrap();
        for _ in 0..3 {
            tokio::task::yield_now().await;
        }
        tokio::time::advance(Duration::from_secs(5)).await;
        for _ in 0..3 {
            tokio::task::yield_now().await;
        }
        let lines = got.lock().unwrap().clone();
        assert_eq!(lines.len(), 1, "INFO wakes coalesce: {lines:?}");
        assert!(lines[0].contains("3 coalesced wakes"), "frame: {}", lines[0]);

        // INFO already queued behind an ALERT: ONE delivery, the window
        // discarded, the INFO riding along at the front of the queue
        tx.send(wake(Band::Info, "pilot", "@all routine")).unwrap();
        tx.send(wake(Band::Alert, "selecta", "@swarm-alert now")).unwrap();
        for _ in 0..4 {
            tokio::task::yield_now().await;
        }
        let lines = got.lock().unwrap().clone();
        assert_eq!(lines.len(), 2, "alert flushes without waiting out the window: {lines:?}");
        assert!(lines[1].contains("2 coalesced wakes"), "frame: {}", lines[1]);
        assert!(lines[1].contains("routine"), "frame: {}", lines[1]);
        assert!(lines[1].contains("@swarm-alert now"), "frame: {}", lines[1]);

        drop(tx);
        pump.await.unwrap();
    }

    /// The dedup sink: identical event identity on the same delivery group
    /// never enqueues twice; the stamp keeps the band on the event.
    #[test]
    fn sink_dedups_before_enqueue_and_stamps_band() {
        let (tx, mut rx) = mpsc::unbounded_channel::<Wake>();
        let dedup = std::sync::Arc::new(std::sync::Mutex::new(DedupRings::default()));
        let gate = std::sync::Arc::new(std::sync::Mutex::new(
            gate::Gate::new(
                seats::Decay::new(ACTIVE_WINDOW, HORIZON).unwrap(),
                budget::Budget {
                    burst: WAKE_BURST,
                    refill_per_day: WAKE_REFILL_PER_DAY,
                },
                "u",
                "r",
                "pilot",
                gate::now_ms(),
            )
            .unwrap(),
        ));
        let sink = WakeSink {
            tx,
            dedup,
            group: "g".into(),
            gate,
        };
        let named = gate::Address {
            named: true,
            identity: false,
            roll_call: false,
            alarm: false,
            topic: false,
        };
        let alarm = gate::Address {
            named: false,
            identity: false,
            roll_call: false,
            alarm: true,
            topic: false,
        };
        let event = serde_json::json!({"handle": "pilot", "at": "t1", "text": "@all hi"});
        sink.send(named, "pilot", "@all hi", event.clone(), framed("pilot", "@all hi"));
        sink.send(named, "pilot", "@all hi", event.clone(), framed("pilot", "@all hi"));
        assert!(rx.try_recv().is_ok(), "first identity enqueues");
        assert!(rx.try_recv().is_err(), "identical repeat is swallowed");
        let event2 = serde_json::json!({"handle": "pilot", "at": "t2", "text": "@swarm-alert now"});
        sink.send(alarm, "pilot", "@swarm-alert now", event2, framed("pilot", "@swarm-alert now"));
        let w = rx.try_recv().expect("new identity enqueues");
        assert_eq!(w.band, Band::Alert);
        assert_eq!(w.event["band"], "alert");
    }
    /// The retirement evidence file for one test: a temp path beside nothing,
    /// cleared first so a rerun cannot read a previous answer.
    fn retired_log(tag: &str) -> PathBuf {
        let p = std::env::temp_dir()
            .join(format!("chorux-retired-{tag}-{}.jsonl", std::process::id()));
        let _ = std::fs::remove_file(&p);
        p
    }

    /// A per-test state directory for the delivery ledgers, cleared first so a
    /// rerun never inherits a previous run's place.
    fn ledger_dir(tag: &str) -> PathBuf {
        let p = std::env::temp_dir().join(format!("chorux-ledger-{tag}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&p);
        std::fs::create_dir_all(&p).expect("ledger dir");
        p
    }

    /// A harness that records what was delivered to which session id, and what
    /// the liveness probe was asked. `probe_lands` models a live session (the
    /// inject lands, the elder wakes) or a dead one (no session behind the id).
    struct RecordingHarness {
        got: std::sync::Arc<std::sync::Mutex<Vec<(String, String)>>>,
        probes: std::sync::Arc<std::sync::Mutex<Vec<(String, String)>>>,
        probe_lands: bool,
    }

    /// The recording harness behind a trait object, with its probe log.
    fn recording(
        got: &std::sync::Arc<std::sync::Mutex<Vec<(String, String)>>>,
        probes: &std::sync::Arc<std::sync::Mutex<Vec<(String, String)>>>,
        probe_lands: bool,
    ) -> std::sync::Arc<dyn adapters::HarnessAdapter> {
        std::sync::Arc::from(Box::new(RecordingHarness {
            got: got.clone(),
            probes: probes.clone(),
            probe_lands,
        }) as Box<dyn adapters::HarnessAdapter>)
    }

    /// A recording harness whose DESCRIBE is its own injector identity — the
    /// shape of two sockets of one harness kind (the fan-out routing test):
    /// same kind, different instance, each keeping its own seats.
    fn recording_named(
        describe: &str,
        got: &std::sync::Arc<std::sync::Mutex<Vec<(String, String)>>>,
        probes: &std::sync::Arc<std::sync::Mutex<Vec<(String, String)>>>,
    ) -> std::sync::Arc<dyn adapters::HarnessAdapter> {
        std::sync::Arc::from(Box::new(NamedHarness {
            describe: describe.to_string(),
            got: got.clone(),
            probes: probes.clone(),
        }) as Box<dyn adapters::HarnessAdapter>)
    }

    struct NamedHarness {
        describe: String,
        got: std::sync::Arc<std::sync::Mutex<Vec<(String, String)>>>,
        probes: std::sync::Arc<std::sync::Mutex<Vec<(String, String)>>>,
    }

    impl adapters::HarnessAdapter for NamedHarness {
        fn kind(&self) -> &'static str {
            "fifo"
        }
        fn describe(&self) -> String {
            self.describe.clone()
        }
        fn deliver<'a>(
            &'a self,
            _event: &'a serde_json::Value,
            _frame: &'a str,
            _dead: &'a std::path::Path,
        ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + 'a>> {
            Box::pin(async {})
        }
        fn deliver_to<'a>(
            &'a self,
            session_id: &'a str,
            _event: &'a serde_json::Value,
            frame: &'a str,
            _dead: &'a std::path::Path,
        ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + 'a>> {
            let got = self.got.clone();
            let session = session_id.to_string();
            let frame = frame.to_string();
            Box::pin(async move {
                got.lock().unwrap().push((session, frame));
            })
        }
        fn probe_session<'a>(
            &'a self,
            session_id: &'a str,
            frame: &'a str,
        ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), String>> + Send + 'a>>
        {
            let probes = self.probes.clone();
            let session = session_id.to_string();
            let frame = frame.to_string();
            Box::pin(async move {
                probes.lock().unwrap().push((session, frame));
                Err("no live session behind it".to_string())
            })
        }
    }

    impl adapters::HarnessAdapter for RecordingHarness {
        fn kind(&self) -> &'static str {
            "fifo"
        }
        fn describe(&self) -> String {
            "fifo:recording".to_string()
        }
        fn deliver<'a>(
            &'a self,
            _event: &'a serde_json::Value,
            _frame: &'a str,
            _dead: &'a std::path::Path,
        ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + 'a>> {
            Box::pin(async {})
        }
        fn deliver_to<'a>(
            &'a self,
            session_id: &'a str,
            _event: &'a serde_json::Value,
            frame: &'a str,
            _dead: &'a std::path::Path,
        ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + 'a>> {
            let got = self.got.clone();
            let session = session_id.to_string();
            let frame = frame.to_string();
            Box::pin(async move {
                got.lock().unwrap().push((session, frame));
            })
        }
        fn probe_session<'a>(
            &'a self,
            session_id: &'a str,
            frame: &'a str,
        ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), String>> + Send + 'a>>
        {
            let probes = self.probes.clone();
            let session = session_id.to_string();
            let frame = frame.to_string();
            let lands = self.probe_lands;
            Box::pin(async move {
                probes.lock().unwrap().push((session.clone(), frame));
                if lands {
                    Ok(())
                } else {
                    Err(format!("no live session behind {session}"))
                }
            })
        }
        fn proves_liveness(&self) -> bool {
            true
        }
        fn proves_session_retirement(&self) -> bool {
            true
        }
    }

    /// The tap's whole decision, per seat: what each STEP hears (docs/14: the
    /// gate narrowed by the seat's step), the (speaker, seat) wake budget, and
    /// delivery to exactly one session id. Silence is produced with a clock
    /// sweep, never a sleep.
    #[tokio::test]
    async fn the_tap_gates_per_seat_step_and_delivers_by_session_id() {
        let dedup = std::sync::Arc::new(std::sync::Mutex::new(DedupRings::default()));
        let got = std::sync::Arc::new(std::sync::Mutex::new(Vec::<(String, String)>::new()));
        let probes = std::sync::Arc::new(std::sync::Mutex::new(Vec::<(String, String)>::new()));
        let adapter = recording(&got, &probes, true);
        let elder_probes = session::ElderProbes::new(
            Duration::from_secs(300),
            session::Retirement::new(3, Duration::from_secs(3_600)).unwrap(),
        );
        let now = u64::MAX / 2;
        let claims = std::sync::Arc::new(session::Claims::new(
            seats::Registry::new(
                seats::Decay::new(Duration::from_millis(10), Duration::from_millis(100)).unwrap(),
                None,
            ),
            vec![adapter.clone()],
            reqwest::Client::new(),
        ));
        claims
            .register_join("http://u", "nav", "fifo:recording", &seats::parse_handle("pilot/abc").unwrap(), 1_000)
            .unwrap();
        claims
            .register_join("http://u", "nav", "fifo:recording", &seats::parse_handle("watch/xyz").unwrap(), 1_000)
            .unwrap();
        // age both, then bring abc back: abc is the ACTIVE seat, xyz the ELDER
        {
            let mut reg = claims.registry();
            reg.sweep(u64::MAX / 2);
            reg.life("abc", u64::MAX / 2).unwrap();
        }
        let budgets = std::sync::Arc::new(std::sync::Mutex::new(budget::Budgets::new(
            budget::Budget {
                burst: 10,
                refill_per_day: 1,
            },
        )));
        let dead = std::env::temp_dir().join(format!("chorux-e5-dead-{}.jsonl", std::process::id()));
        let retired = retired_log("tap");
        let state = ledger_dir("tap");
        let adapters = vec![adapter.clone()];

        // 1) a line naming the active seat reaches exactly that session id
        deliver_to_seats(
            &serde_json::json!({"id": 1, "handle": "speaker", "at": "2026-11-20T10:00:01Z", "text": "hey @pilot/abc"}),
            "http://u",
            "nav",
            &claims,
            &adapters,
            &budgets,
            &dedup,
            &elder_probes,
            &dead,
            &retired,
            &state,
            now,
        )
        .await;
        {
            let got = got.lock().unwrap();
            assert_eq!(got.len(), 1, "one delivery, to one session: {got:?}");
            assert_eq!(got[0].0, "abc", "delivered by session id");
            assert!(
                got[0].1.contains("room line from speaker: hey @pilot/abc"),
                "the quoted frame states the speaker: {}",
                got[0].1
            );
        }
        got.lock().unwrap().clear();

        // 2) an ALARM leaves the elder asleep but reaches the active seat
        // (its own room id and place: a repeat of frame 1 would be a replay)
        deliver_to_seats(
            &serde_json::json!({"id": 2, "handle": "speaker", "at": "2026-11-20T10:00:02Z", "text": "@swarm-alert down"}),
            "http://u",
            "nav",
            &claims,
            &adapters,
            &budgets,
            &dedup,
            &elder_probes,
            &dead,
            &retired,
            &state,
            now,
        )
        .await;
        {
            let got = got.lock().unwrap();
            assert_eq!(got.len(), 1, "only the active hear an alarm: {got:?}");
            assert_eq!(got[0].0, "abc");
        }
        got.lock().unwrap().clear();

        // 3) the elder still answers its exact name
        deliver_to_seats(
            &serde_json::json!({"id": 3, "handle": "speaker", "at": "2026-11-20T10:00:03Z", "text": "roll call @watch/xyz"}),
            "http://u",
            "nav",
            &claims,
            &adapters,
            &budgets,
            &dedup,
            &elder_probes,
            &dead,
            &retired,
            &state,
            now,
        )
        .await;
        {
            let got = got.lock().unwrap();
            assert_eq!(got.len(), 1, "an elder wakes on its exact name: {got:?}");
            assert_eq!(got[0].0, "xyz");
        }
        got.lock().unwrap().clear();

        // 3a) the bare nick routes by identity: it wakes the seat whose claim
        // is live (abc) and never the elder (xyz), whose claim was released
        deliver_to_seats(
            &serde_json::json!({"id": 4, "handle": "speaker", "at": "2026-11-20T10:00:04Z", "text": "hey @pilot"}),
            "http://u",
            "nav",
            &claims,
            &adapters,
            &budgets,
            &dedup,
            &elder_probes,
            &dead,
            &retired,
            &state,
            now,
        )
        .await;
        {
            let got = got.lock().unwrap();
            assert_eq!(got.len(), 1, "the bare nick wakes the claimed seat only: {got:?}");
            assert_eq!(got[0].0, "abc", "identity routing reached the live claim");
        }
        assert!(
            probes.lock().unwrap().is_empty(),
            "a live claim already proves its session: the bare nick is delivered, never probed"
        );
        got.lock().unwrap().clear();

        // 3b) a bare nick whose claim is an elder's is still ATTEMPTED: the
        // probe lands, so the live session hears it — its claim is dead, the
        // session is not (docs/09 elder-liveness amendment).
        deliver_to_seats(
            &serde_json::json!({"id": 5, "handle": "speaker", "at": "2026-11-20T10:00:05Z", "text": "hey @watch"}),
            "http://u",
            "nav",
            &claims,
            &adapters,
            &budgets,
            &dedup,
            &elder_probes,
            &dead,
            &retired,
            &state,
            now,
        )
        .await;
        {
            assert!(
                got.lock().unwrap().is_empty(),
                "the elder is reached by the PROBE, not by a claim delivery"
            );
            let probes = probes.lock().unwrap();
            assert_eq!(probes.len(), 1, "one attempt for the elder: {probes:?}");
            assert_eq!(probes[0].0, "xyz", "the probe targets the elder's session");
            assert!(
                probes[0].1.contains("room line from speaker: hey @watch"),
                "the attempted frame is the quoted line: {}",
                probes[0].1
            );
        }
        probes.lock().unwrap().clear();

        // 4) a mention INSIDE a quote is not a mention (quote non-amplification)
        deliver_to_seats(
            &serde_json::json!({"id": 8, "handle": "speaker", "at": "2026-11-20T10:00:08Z", "text": "> @pilot/abc quoted, not addressed"}),
            "http://u",
            "nav",
            &claims,
            &adapters,
            &budgets,
            &dedup,
            &elder_probes,
            &dead,
            &retired,
            &state,
            now,
        )
        .await;
        assert!(
            got.lock().unwrap().is_empty(),
            "a quoted mention wakes nobody"
        );

        // 5) over budget the line is HELD for that pair, never dropped. One
        // token, spent once: the next line to the same pair waits.
        let tight = std::sync::Arc::new(std::sync::Mutex::new(budget::Budgets::new(
            budget::Budget {
                burst: 1,
                refill_per_day: 1,
            },
        )));
        tight.lock().unwrap().permit(
            u64::MAX / 2,
            budget::Pair::new("speaker", "http://u/nav/abc"),
            "spend the one token",
        );
        deliver_to_seats(
            &serde_json::json!({"id": 10, "handle": "speaker", "at": "2026-11-20T10:00:10Z", "text": "second line @pilot/abc"}),
            "http://u",
            "nav",
            &claims,
            &adapters,
            &tight,
            &dedup,
            &elder_probes,
            &dead,
            &retired,
            &state,
            now,
        )
        .await;
        assert!(
            got.lock().unwrap().is_empty(),
            "an over-budget line is held, not delivered"
        );
        assert_eq!(
            tight
                .lock()
                .unwrap()
                .held_count(&budget::Pair::new("speaker", "http://u/nav/abc")),
            1,
            "the held line waits for the next permitted wake"
        );
    }
    /// Card 8e2f5a67, band fan-out: a wake on the collective bands delivers
    /// to EVERY seat whose gate matches, and each seat's wake reaches ITS OWN
    /// injector — two adapters of one harness KIND (two sockets of one
    /// harness) each keep their own seats; a kind-wide pick would hand every
    /// seat to one socket, the one-injector-wins class. Nick-mentions keep
    /// single-seat delivery (one gate matches — pinned above).
    #[tokio::test]
    async fn a_band_wake_reaches_every_matching_seat_and_each_its_own_injector() {
        // two harnesses of ONE kind, each its own injector (distinct
        // describes, like two pi-engine sockets on one host)
        let got_a = std::sync::Arc::new(std::sync::Mutex::new(Vec::<(String, String)>::new()));
        let got_b = std::sync::Arc::new(std::sync::Mutex::new(Vec::<(String, String)>::new()));
        let probes = std::sync::Arc::new(std::sync::Mutex::new(Vec::<(String, String)>::new()));
        let adapter_a = recording_named("fifo:socket-a", &got_a, &probes);
        let adapter_b = recording_named("fifo:socket-b", &got_b, &probes);
        let adapters = vec![adapter_a.clone(), adapter_b.clone()];
        let elder_probes = session::ElderProbes::new(
            Duration::from_secs(300),
            session::Retirement::new(3, Duration::from_secs(3_600)).unwrap(),
        );
        let claims = std::sync::Arc::new(session::Claims::new(
            seats::Registry::new(
                seats::Decay::new(Duration::from_millis(10), Duration::from_millis(100)).unwrap(),
                None,
            ),
            adapters.clone(),
            reqwest::Client::new(),
        ));
        claims
            .register_join("http://u", "nav", "fifo:socket-a", &seats::parse_handle("alpha/abc").unwrap(), 1_000)
            .unwrap();
        claims
            .register_join("http://u", "nav", "fifo:socket-b", &seats::parse_handle("beta/xyz").unwrap(), 1_000)
            .unwrap();
        let budgets = std::sync::Arc::new(std::sync::Mutex::new(budget::Budgets::new(
            budget::Budget { burst: 10, refill_per_day: 1 },
        )));
        let dedup = std::sync::Arc::new(std::sync::Mutex::new(DedupRings::default()));
        let dead = std::env::temp_dir().join(format!("chorux-8e2f5a67-dead-{}.jsonl", std::process::id()));
        let retired = retired_log("fanout");
        let state = ledger_dir("fanout");

        // one broadcast line: BOTH gates match, BOTH seats are poked, each
        // through the injector that harness identity names
        deliver_to_seats(
            &serde_json::json!({"id": 1, "handle": "caller", "at": "2026-11-20T10:00:01Z", "text": "@all reply if you have an ear"}),
            "http://u",
            "nav",
            &claims,
            &adapters,
            &budgets,
            &dedup,
            &elder_probes,
            &dead,
            &retired,
            &state,
            2_000,
        )
        .await;
        {
            let a = got_a.lock().unwrap().clone();
            let b = got_b.lock().unwrap().clone();
            assert_eq!(a.len(), 1, "socket-a's seat was poked: {a:?}");
            assert_eq!(b.len(), 1, "socket-b's seat was poked too: {b:?}");
            assert_eq!(a[0].0, "abc", "alpha's session received it through ITS injector");
            assert_eq!(b[0].0, "xyz", "beta's session received it through ITS injector");
            assert!(a[0].1.contains("room line from caller: @all reply if you have an ear"));
        }

        // an alarm fans out the same way — one seat winning it would be a
        // single point of deafness
        deliver_to_seats(
            &serde_json::json!({"id": 2, "handle": "caller", "at": "2026-11-20T10:00:02Z", "text": "@swarm-alert substrate is down"}),
            "http://u",
            "nav",
            &claims,
            &adapters,
            &budgets,
            &dedup,
            &elder_probes,
            &dead,
            &retired,
            &state,
            2_000,
        )
        .await;
        assert_eq!(got_a.lock().unwrap().len(), 2, "the alarm reached socket-a's seat again");
        assert_eq!(got_b.lock().unwrap().len(), 2, "the alarm reached socket-b's seat again");

        // a nick-mention is single-seat by design: one gate matches
        deliver_to_seats(
            &serde_json::json!({"id": 3, "handle": "caller", "at": "2026-11-20T10:00:03Z", "text": "hey @alpha/abc only you"}),
            "http://u",
            "nav",
            &claims,
            &adapters,
            &budgets,
            &dedup,
            &elder_probes,
            &dead,
            &retired,
            &state,
            2_000,
        )
        .await;
        assert_eq!(got_a.lock().unwrap().len(), 3, "the mention reached the named seat");
        assert_eq!(got_b.lock().unwrap().len(), 2, "the other seat's gate never matched");
    }

    /// Card 8e2f5a67, per-event dedup in the exchange tier: one room line —
    /// however many `at` stamps the journal mints for it — wakes each
    /// matched seat ONCE (the measured double: the same test-fire line
    /// journaled twice 13s apart, two wake+poke pairs).
    #[tokio::test]
    async fn a_rejournaled_line_wakes_each_matched_seat_once() {
        let got = std::sync::Arc::new(std::sync::Mutex::new(Vec::<(String, String)>::new()));
        let probes = std::sync::Arc::new(std::sync::Mutex::new(Vec::<(String, String)>::new()));
        let adapter = recording(&got, &probes, true);
        let adapters = vec![adapter.clone()];
        let elder_probes = session::ElderProbes::new(
            Duration::from_secs(300),
            session::Retirement::new(3, Duration::from_secs(3_600)).unwrap(),
        );
        let claims = std::sync::Arc::new(session::Claims::new(
            seats::Registry::new(
                seats::Decay::new(Duration::from_millis(10), Duration::from_millis(100)).unwrap(),
                None,
            ),
            adapters.clone(),
            reqwest::Client::new(),
        ));
        claims
            .register_join("http://u", "nav", "fifo:recording", &seats::parse_handle("pilot/abc").unwrap(), 1_000)
            .unwrap();
        let budgets = std::sync::Arc::new(std::sync::Mutex::new(budget::Budgets::new(
            budget::Budget { burst: 30, refill_per_day: 30 },
        )));
        let dedup = std::sync::Arc::new(std::sync::Mutex::new(DedupRings::default()));
        let dead = std::env::temp_dir().join(format!("chorux-8e2f5a67-dedup-{}.jsonl", std::process::id()));
        let retired = retired_log("redjournal");
        let state = ledger_dir("redjournal");

        // the same utterance, journaled twice — fresh `at`, fresh id, 13s
        // apart (the measured shape)
        for (id, at) in [
            (1u64, "2026-11-20T10:00:00.902955759Z"),
            (2, "2026-11-20T10:00:13.216727709Z"),
        ] {
            deliver_to_seats(
                &serde_json::json!({"id": id, "handle": "vision-service-devops-2", "at": at, "text": "@pilot/abc ops-side corroboration, and the test fire in one"}),
                "http://u",
                "nav",
                &claims,
                &adapters,
                &budgets,
                &dedup,
                &elder_probes,
                &dead,
                &retired,
                &state,
                2_000,
            )
            .await;
        }
        let deliveries = got.lock().unwrap().clone();
        assert_eq!(
            deliveries.len(),
            1,
            "one room line, one poke per matched seat — the restamped journal row is not a second event: {deliveries:?}"
        );

        // the same words beyond the window are a NEW utterance (a re-fired
        // census) and wake the seat again
        deliver_to_seats(
            &serde_json::json!({"id": 3, "handle": "vision-service-devops-2", "at": "2026-11-20T10:20:00Z", "text": "@pilot/abc ops-side corroboration, and the test fire in one"}),
            "http://u",
            "nav",
            &claims,
            &adapters,
            &budgets,
            &dedup,
            &elder_probes,
            &dead,
            &retired,
            &state,
            2_000 + DEDUP_WINDOW_MS + 1,
        )
        .await;
        assert_eq!(got.lock().unwrap().len(), 2, "a re-fired line is a new event");
    }

    /// A seat's wake goes to its own harness or nowhere: an absent harness is
    /// refused loud and dead-lettered, never handed to a different adapter.
    #[tokio::test]
    async fn a_seat_whose_harness_is_absent_dead_letters_rather_than_misrouting() {
        let dedup = std::sync::Arc::new(std::sync::Mutex::new(DedupRings::default()));
        let got = std::sync::Arc::new(std::sync::Mutex::new(Vec::<(String, String)>::new()));
        let probes = std::sync::Arc::new(std::sync::Mutex::new(Vec::<(String, String)>::new()));
        let adapter = recording(&got, &probes, true);
        let elder_probes = session::ElderProbes::new(
            Duration::from_secs(300),
            session::Retirement::new(3, Duration::from_secs(3_600)).unwrap(),
        );
        let claims = std::sync::Arc::new(session::Claims::new(
            seats::Registry::new(
                seats::Decay::new(Duration::from_millis(10), Duration::from_millis(100)).unwrap(),
                None,
            ),
            vec![adapter.clone()],
            reqwest::Client::new(),
        ));
        // the recording adapter is a "fifo": this seat names a harness the host
        // does not run
        claims
            .register_join("http://u", "nav", "hook", &seats::parse_handle("pilot/abc").unwrap(), 1_000)
            .unwrap();
        let budgets = std::sync::Arc::new(std::sync::Mutex::new(budget::Budgets::new(
            budget::Budget {
                burst: 5,
                refill_per_day: 1,
            },
        )));
        let dead = std::env::temp_dir().join(format!("chorux-e5-dlq-{}.jsonl", std::process::id()));
        let retired = retired_log("absent-harness");
        let state = ledger_dir("absent-harness");
        let _ = std::fs::remove_file(&dead);
        deliver_to_seats(
            &serde_json::json!({"handle": "speaker", "at": "2026-11-20T10:00:00Z", "text": "hey @pilot/abc"}),
            "http://u",
            "nav",
            &claims,
            std::slice::from_ref(&adapter),
            &budgets,
            &dedup,
            &elder_probes,
            &dead,
            &retired,
            &state,
            1_000,
        )
        .await;
        assert!(
            got.lock().unwrap().is_empty(),
            "nothing is delivered to a harness the seat does not name"
        );
        let raw = std::fs::read_to_string(&dead).unwrap_or_default();
        assert!(
            raw.contains("no harness 'hook'"),
            "the refusal is dead-lettered and names the harness: {raw}"
        );
        assert!(
            raw.contains("hey @pilot/abc"),
            "the undelivered line is kept, never lost: {raw}"
        );
        let _ = std::fs::remove_file(&dead);
    }

    /// Storm guard (docs/09): a bare nick at an elder whose inject fails is a
    /// quiet dead-elder skip that backs off — one attempt per window, never
    /// one per room line — and the window's expiry re-opens the attempt.
    #[tokio::test]
    async fn a_dead_elder_costs_one_attempt_per_window_not_one_per_line() {
        let dedup = std::sync::Arc::new(std::sync::Mutex::new(DedupRings::default()));
        let got = std::sync::Arc::new(std::sync::Mutex::new(Vec::<(String, String)>::new()));
        let probes = std::sync::Arc::new(std::sync::Mutex::new(Vec::<(String, String)>::new()));
        // the inject fails: no session answers behind the id
        let adapter = recording(&got, &probes, false);
        let elder_probes = session::ElderProbes::new(
            Duration::from_secs(300),
            session::Retirement::new(3, Duration::from_secs(3_600)).unwrap(),
        );
        let claims = std::sync::Arc::new(session::Claims::new(
            seats::Registry::new(
                seats::Decay::new(Duration::from_millis(10), Duration::from_millis(100)).unwrap(),
                None,
            ),
            vec![adapter.clone()],
            reqwest::Client::new(),
        ));
        claims
            .register_join("http://u", "nav", "fifo:recording", &seats::parse_handle("pilot/abc").unwrap(), 1_000)
            .unwrap();
        {
            let mut reg = claims.registry();
            reg.sweep(1_000_000);
        }
        let budgets = std::sync::Arc::new(std::sync::Mutex::new(budget::Budgets::new(
            budget::Budget {
                burst: 10,
                refill_per_day: 1,
            },
        )));
        let dead = std::env::temp_dir().join(format!("chorux-elder-guard-{}.jsonl", std::process::id()));
        let retired = retired_log("elder-guard");
        let state = ledger_dir("elder-guard");
        let _ = std::fs::remove_file(&dead);
        let adapters = vec![adapter.clone()];
        let now = 2_000_000u64;

        let line = |n: u64, text: &str| {
            serde_json::json!({"id": n, "handle": "speaker", "at": format!("2026-11-20T10:00:{n:02}Z"), "text": text})
        };
        deliver_to_seats(&line(1, "hey @pilot"), "http://u", "nav", &claims, &adapters, &budgets, &dedup, &elder_probes, &dead, &retired, &state, now).await;
        assert!(got.lock().unwrap().is_empty(), "a dead elder is not delivered to");
        assert_eq!(probes.lock().unwrap().len(), 1, "the bare nick attempted the inject");
        assert_eq!(probes.lock().unwrap()[0].0, "abc");

        deliver_to_seats(&line(2, "hey @pilot again"), "http://u", "nav", &claims, &adapters, &budgets, &dedup, &elder_probes, &dead, &retired, &state, now + 1_000).await;
        assert_eq!(
            probes.lock().unwrap().len(),
            1,
            "inside the window: the next line costs no attempt"
        );

        deliver_to_seats(&line(3, "hey @pilot later"), "http://u", "nav", &claims, &adapters, &budgets, &dedup, &elder_probes, &dead, &retired, &state, now + 300_000).await;
        assert_eq!(
            probes.lock().unwrap().len(),
            2,
            "the window's expiry re-opens the attempt"
        );
        assert!(
            !dead.exists(),
            "a dead elder is a quiet skip — the guard is the record, never a DLQ storm"
        );
        let _ = std::fs::remove_file(&dead);
    }

    /// Card b716fd0e D3 — the delivery ledger is the seat's own place, on
    /// disk, and it says "already handed" across a restart. A fresh process
    /// (a new read of the file) must never re-hand a line it delivered, in
    /// either of the two ways it can prove one: by frame id (which a bare
    /// watermark cannot record when two lines share a timestamp) and by
    /// watermark (forward-only, never dragged back by an old frame).
    #[tokio::test]
    async fn the_delivery_ledger_never_hands_a_line_twice_across_a_restart() {
        let state = ledger_dir("ledger-unit");
        let path = ledger_file(&state, "http://u", "nav", "pilot/abc");

        assert!(claim_delivery(&path, Some(7), "2026-11-20T10:00:00Z", None).await);
        // the process dies here; the next claim reads only the file
        assert_eq!(read_ledger(&path).await.ids, vec![7]);

        assert!(
            !claim_delivery(&path, Some(7), "2026-11-20T10:00:00Z", None).await,
            "a restart does not re-hand a frame by id"
        );
        assert!(
            !claim_delivery(&path, None, "2026-11-20T10:00:00Z", None).await,
            "nor a line at or before the watermark (the ring replay's shape)"
        );
        assert!(
            !claim_delivery(&path, Some(9), "2026-11-20T09:59:00Z", None).await,
            "a NEW id whose place is behind the watermark is history, not news"
        );
        assert!(claim_delivery(&path, Some(8), "2026-11-20T10:00:05Z", None).await, "a new line is news");
        assert_eq!(
            read_ledger(&path).await.watermark.as_deref(),
            Some("2026-11-20T10:00:05Z"),
            "the watermark moved forward"
        );
        assert!(
            !claim_delivery(&path, None, "2026-11-20T10:00:03Z", None).await,
            "the watermark never walks back to an older place"
        );
        let _ = std::fs::remove_dir_all(&state);
    }

    /// Two seats of one lane share a lane handle and nothing else: their
    /// ledgers are separate files, so one session's place can never silence
    /// or re-feed the other (card b716fd0e — seat identity is session-scoped).
    #[tokio::test]
    async fn two_sessions_of_one_lane_keep_separate_ledgers() {
        let state = ledger_dir("ledger-two-seats");
        let a = ledger_file(&state, "http://u", "nav", "pilot/abc");
        let b = ledger_file(&state, "http://u", "nav", "pilot/abc12345");
        assert_ne!(a, b, "the handle including the session id keys the file");

        assert!(claim_delivery(&a, Some(1), "2026-11-20T10:00:00Z", None).await);
        assert!(
            claim_delivery(&b, Some(1), "2026-11-20T10:00:00Z", None).await,
            "the sibling session has its own place and is handed the line"
        );
        assert!(!claim_delivery(&a, Some(1), "2026-11-20T10:00:00Z", None).await);
        let _ = std::fs::remove_dir_all(&state);
    }

    /// A stand-in room that records every tool call it hears, so a receipt is
    /// COUNTED rather than assumed. It answers the MCP handshake, names its
    /// connection, and accepts join/say/DELETE.
    struct ReceiptRoom {
        base: String,
        mcp_session_id: String,
        calls: std::sync::Arc<std::sync::Mutex<Vec<serde_json::Value>>>,
    }

    impl ReceiptRoom {
        fn calls_named(&self, name: &str) -> Vec<serde_json::Value> {
            self.calls
                .lock()
                .unwrap()
                .iter()
                .filter(|c| c["params"]["name"] == name)
                .cloned()
                .collect()
        }
    }

    async fn receipt_room(name: &str) -> ReceiptRoom {
        use http_body_util::{BodyExt, Full};
        use hyper::body::{Bytes, Incoming};
        use hyper::server::conn::http1;
        use hyper::service::service_fn;
        use hyper::{Method, Request, Response, StatusCode};
        use hyper_util::rt::TokioIo;
        use std::convert::Infallible;

        let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
            .await
            .expect("bind receipt room");
        let port = listener.local_addr().unwrap().port();
        let mcp_session_id = format!("{name}-conn");
        let sid = mcp_session_id.clone();
        let calls = std::sync::Arc::new(std::sync::Mutex::new(Vec::<serde_json::Value>::new()));
        let shared = calls.clone();
        tokio::spawn(async move {
            loop {
                let (stream, _) = listener.accept().await.expect("accept receipt room");
                let calls = shared.clone();
                let sid = sid.clone();
                tokio::spawn(async move {
                    let service = service_fn(move |req: Request<Incoming>| {
                        let calls = calls.clone();
                        let sid = sid.clone();
                        async move {
                            let (parts, body) = req.into_parts();
                            if parts.method == Method::DELETE {
                                let _ = body.collect().await;
                                return Ok::<_, Infallible>(Response::new(Full::new(Bytes::new())));
                            }
                            let body = body.collect().await.expect("receipt body").to_bytes();
                            let payload: serde_json::Value =
                                serde_json::from_slice(&body).unwrap_or(serde_json::Value::Null);
                            let id = payload.get("id").cloned().unwrap_or(serde_json::json!(1));
                            match payload.get("method").and_then(|m| m.as_str()) {
                                Some("initialize") => {
                                    let reply = serde_json::json!({
                                        "jsonrpc": "2.0", "id": id,
                                        "result": {"protocolVersion": "2025-06-18", "capabilities": {}, "serverInfo": {"name": "receipt-room"}}
                                    });
                                    let mut resp =
                                        Response::new(Full::new(Bytes::from(reply.to_string())));
                                    resp.headers_mut()
                                        .insert("mcp-session-id", sid.parse().unwrap());
                                    Ok(resp)
                                }
                                Some("notifications/initialized") => Ok(Response::builder()
                                    .status(StatusCode::ACCEPTED)
                                    .body(Full::new(Bytes::new()))
                                    .unwrap()),
                                Some("tools/call") => {
                                    calls.lock().unwrap().push(payload);
                                    let reply = serde_json::json!({
                                        "jsonrpc": "2.0", "id": id,
                                        "result": {"content": [{"type": "text", "text": "ok"}]}
                                    });
                                    Ok(Response::new(Full::new(Bytes::from(reply.to_string()))))
                                }
                                other => panic!("unexpected JSON-RPC method: {other:?}"),
                            }
                        }
                    });
                    let _ = http1::Builder::new()
                        .serve_connection(TokioIo::new(stream), service)
                        .await;
                });
            }
        });
        ReceiptRoom {
            base: format!("http://127.0.0.1:{port}"),
            mcp_session_id,
            calls,
        }
    }

    /// A TOTALLY deleted session retires its seat: three consecutive failed
    /// probes spanning the bounded window transition the seat to terminal
    /// DEAD_LETTERED, with closure evidence in the state dir, ONE wall receipt,
    /// and the nick claimable clean by a fresh session (docs/14: *the seat's
    /// retirement*). The ear never re-provisions — the test claims the nick the
    /// way an orchestrator-minted session would.
    #[tokio::test]
    async fn a_totally_deleted_elder_retires_with_evidence_and_one_receipt() {
        let dedup = std::sync::Arc::new(std::sync::Mutex::new(DedupRings::default()));
        let room = receipt_room("nav").await;
        let got = std::sync::Arc::new(std::sync::Mutex::new(Vec::<(String, String)>::new()));
        let probes = std::sync::Arc::new(std::sync::Mutex::new(Vec::<(String, String)>::new()));
        // the inject keeps failing: nothing answers behind the id
        let adapter = recording(&got, &probes, false);
        let elder_probes = session::ElderProbes::new(
            Duration::from_secs(300),
            session::Retirement::new(3, Duration::from_secs(3_600)).unwrap(),
        );
        let claims = std::sync::Arc::new(session::Claims::new(
            seats::Registry::new(
                seats::Decay::new(Duration::from_millis(10), Duration::from_millis(100)).unwrap(),
                None,
            ),
            vec![adapter.clone()],
            reqwest::Client::new(),
        ));
        claims
            .register_join(
                &room.base,
                "nav",
                "fifo:recording",
                &seats::parse_handle("pilot/abc").unwrap(),
                1_000,
            )
            .unwrap();
        {
            let mut reg = claims.registry();
            reg.sweep(1_000_000); // abc is an elder: carried, claim-less
        }
        let budgets = std::sync::Arc::new(std::sync::Mutex::new(budget::Budgets::new(
            budget::Budget {
                burst: 10,
                refill_per_day: 1,
            },
        )));
        let dead = std::env::temp_dir()
            .join(format!("chorux-retire-dlq-{}.jsonl", std::process::id()));
        let _ = std::fs::remove_file(&dead);
        let retired = retired_log("integration");
        let state = ledger_dir("integration");
        let adapters = vec![adapter.clone()];
        let ev = |text: &str| serde_json::json!({"handle": "speaker", "at": "2026-11-20T10:00:00Z", "text": text});
        let now = 2_000_000u64;

        // three failures, each past the quiet window, spanning a full hour:
        // three DIFFERENT room lines (a repeat of one line is a replay the
        // delivery ledger rightly refuses)
        for (n, at) in [now, now + 1_800_000, now + 3_600_000].into_iter().enumerate() {
            deliver_to_seats(
                &serde_json::json!({
                    "id": n + 1,
                    "handle": "speaker",
                    "at": format!("2026-11-20T10:00:{:02}Z", n * 30 + 1),
                    "text": "hey @pilot",
                }),
                &room.base,
                "nav",
                &claims,
                &adapters,
                &budgets,
                &dedup,
                &elder_probes,
                &dead,
                &retired,
                &state,
                at,
            )
            .await;
        }
        assert_eq!(probes.lock().unwrap().len(), 3, "three attempts, three verdicts");
        assert!(
            claims.registry().seat("abc").is_none(),
            "the seat's entry frees — no residue for the nick"
        );

        // the closure evidence is auditable, beside the watermarks
        let raw = std::fs::read_to_string(&retired).expect("the retirement must be written");
        let lines: Vec<serde_json::Value> = raw
            .lines()
            .map(|l| serde_json::from_str::<serde_json::Value>(l).expect("evidence line is JSON"))
            .collect();
        assert_eq!(lines.len(), 1, "one retirement, one evidence line: {raw}");
        let rec = &lines[0];
        assert_eq!(rec["kind"], "seat_dead_lettered");
        assert_eq!(rec["session"], "abc");
        assert_eq!(rec["handle"], "pilot/abc");
        assert_eq!(rec["retired_at_ms"], serde_json::json!(now + 3_600_000));
        let recorded = rec["probes"].as_array().expect("probes carry the evidence");
        assert_eq!(recorded.len(), 3);
        assert_eq!(recorded[0]["at_ms"], serde_json::json!(now));
        assert_eq!(recorded[2]["at_ms"], serde_json::json!(now + 3_600_000));
        for probe in recorded {
            assert!(
                probe["verdict"].as_str().unwrap_or_default().contains("no live session"),
                "the adapter's verdict is kept verbatim: {probe}"
            );
        }

        // ONE wall receipt, INFO band, from the ear's own short-lived seat
        let says = room.calls_named("say");
        assert_eq!(says.len(), 1, "one receipt, never a storm: {:?}", room.calls.lock().unwrap());
        let said = &says[0]["params"]["arguments"];
        let text = said["text"].as_str().unwrap_or_default();
        assert!(text.starts_with("@all "), "INFO band: {text}");
        assert!(text.contains("DEAD_LETTERED") && text.contains("pilot/abc"), "{text}");
        let handle = said["handle"].as_str().unwrap_or_default();
        assert_eq!(
            handle,
            format!("{EAR_RECEIPT_NICK}/{}", room.mcp_session_id),
            "the receipt's handle ends in its own connection id"
        );
        let joins = room.calls_named("join");
        assert_eq!(joins.len(), 1, "the receipt seat is joined once, never held");
        assert_eq!(joins[0]["params"]["arguments"]["handle"], said["handle"]);

        // a later line naming the dead nick concludes nothing more
        deliver_to_seats(
            &ev("hey @pilot after"),
            &room.base,
            "nav",
            &claims,
            &adapters,
            &budgets,
            &dedup,
            &elder_probes,
            &dead,
            &retired,
            &state,
            now + 4_000_000,
        )
        .await;
        assert_eq!(probes.lock().unwrap().len(), 3, "a retired seat is never probed again");
        assert_eq!(room.calls_named("say").len(), 1, "the receipt fired exactly once");
        assert_eq!(
            std::fs::read_to_string(&retired).unwrap().lines().count(),
            1,
            "one evidence line, no second retirement"
        );

        // the nick re-claims clean: the orchestrator's fresh session joins
        claims
            .register_join(
                &room.base,
                "nav",
                "fifo:recording",
                &seats::parse_handle("pilot/fresh").unwrap(),
                now + 4_000_000,
            )
            .expect("a retired seat's nick is claimable with no residue");
        assert_eq!(
            claims
                .registry()
                .seat_in(&room.base, "nav", "fresh")
                .unwrap()
                .handle
                .name,
            "pilot"
        );
        let _ = std::fs::remove_file(&dead);
        let _ = std::fs::remove_file(&retired);
    }

    /// `Instant.toString()` trims the fraction: text order is not time order.
    #[test]
    fn at_key_orders_the_stamps_the_room_writes() {
        assert!(at_key("2026-11-18T10:00:00.1Z") < at_key("2026-11-18T10:00:00.12Z"));
        assert!(at_key("2026-11-18T10:00:00Z") < at_key("2026-11-18T10:00:00.000000001Z"));
        assert!(at_key("2026-11-18T09:59:59.999Z") < at_key("2026-11-18T10:00:00Z"));
        assert_eq!(at_key("2026-11-18T10:00:00Z"), at_key("2026-11-18T10:00:00Z"));
    }

    /// The bridge is a proof, not a guess: continuity holds exactly when the
    /// window's OLDEST line is not newer than the watermark.
    #[test]
    fn bridge_proves_continuity_or_names_the_hole() {
        let line = |at: &str, text: &str| serde_json::json!({"handle": "speaker", "at": at, "text": text});
        let window = vec![
            line("2026-11-18T10:00:00Z", "seen before the drop"),
            line("2026-11-18T10:00:02Z", "hey @pilot in the gap"),
            line("2026-11-18T10:00:04Z", "after it"),
        ];

        // covered: oldest == watermark, so every later line is here
        match bridge(&window, Some("2026-11-18T10:00:00Z")) {
            Bridge::Lines(lines) => {
                assert_eq!(lines.len(), 2, "only what the watermark has not crossed");
                assert_eq!(lines[0]["text"], "hey @pilot in the gap");
            }
            other => panic!("a covered window must bridge: {other:?}"),
        }

        // the window starts after the watermark: the hole is unprovable
        match bridge(&window, Some("2026-11-18T09:59:00Z")) {
            Bridge::Unbridgeable { oldest, lines } => {
                assert_eq!(oldest, "2026-11-18T10:00:00Z");
                assert_eq!(lines.len(), 3, "the whole window is the evidence");
            }
            other => panic!("a scrolled window must refuse to guess: {other:?}"),
        }

        // nothing newer than the watermark
        assert_eq!(bridge(&window, Some("2026-11-18T10:00:04Z")), Bridge::Lines(Vec::new()));
        // a quiet room proves nothing was missed
        assert_eq!(bridge(&[], Some("2026-11-18T10:00:00Z")), Bridge::Nothing);
        // a seat with no proven place has nothing to bridge
        assert_eq!(bridge(&window, None), Bridge::Nothing);
    }

    /// A stand-in room on one port: the SSE tap and the MCP `pulse`. Each GET
    /// hands out the next scripted frame body (the last repeats) and then ends
    /// the stream — the dropped stream, exactly as measured.
    struct MockRoom {
        base: String,
    }

    #[derive(Default)]
    struct MockState {
        scripts: Vec<String>,
        connections: usize,
        window: Vec<serde_json::Value>,
    }

    async fn mock_room(scripts: Vec<String>, window: Vec<serde_json::Value>) -> MockRoom {
        use http_body_util::{BodyExt, Full};
        use hyper::body::{Bytes, Incoming};
        use hyper::server::conn::http1;
        use hyper::service::service_fn;
        use hyper::{Method, Request, Response, StatusCode};
        use hyper_util::rt::TokioIo;
        use std::convert::Infallible;

        let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
            .await
            .expect("bind mock room");
        let port = listener.local_addr().unwrap().port();
        let state = std::sync::Arc::new(std::sync::Mutex::new(MockState {
            scripts,
            connections: 0,
            window,
        }));
        let shared = state.clone();
        tokio::spawn(async move {
            loop {
                let (stream, _) = listener.accept().await.expect("accept mock room");
                let state = shared.clone();
                tokio::spawn(async move {
                    let service = service_fn(move |req: Request<Incoming>| {
                        let state = state.clone();
                        async move {
                            let (parts, body) = req.into_parts();
                            if parts.method == Method::GET {
                                let _ = body.collect().await;
                                let script = {
                                    let mut s = state.lock().unwrap();
                                    let last = s.scripts.len().saturating_sub(1);
                                    let i = s.connections.min(last);
                                    s.connections += 1;
                                    s.scripts.get(i).cloned().unwrap_or_default()
                                };
                                return Ok::<_, Infallible>(
                                    Response::builder()
                                        .header("content-type", "text/event-stream")
                                        .body(Full::new(Bytes::from(script)))
                                        .unwrap(),
                                );
                            }
                            if parts.method == Method::DELETE {
                                return Ok(Response::new(Full::new(Bytes::new())));
                            }
                            let body = body.collect().await.expect("mock request body").to_bytes();
                            let payload: serde_json::Value =
                                serde_json::from_slice(&body).expect("JSON-RPC request");
                            let id = payload["id"].clone();
                            match payload.get("method").and_then(|m| m.as_str()) {
                                Some("initialize") => {
                                    let reply = serde_json::json!({
                                        "jsonrpc": "2.0", "id": id,
                                        "result": {"protocolVersion": "2025-03-26", "capabilities": {}, "serverInfo": {"name": "mock-room"}}
                                    });
                                    let mut resp =
                                        Response::new(Full::new(Bytes::from(reply.to_string())));
                                    resp.headers_mut()
                                        .insert("mcp-session-id", "mock-session".parse().unwrap());
                                    Ok(resp)
                                }
                                Some("notifications/initialized") => Ok(Response::builder()
                                    .status(StatusCode::ACCEPTED)
                                    .body(Full::new(Bytes::new()))
                                    .unwrap()),
                                Some("tools/call") => {
                                    let window = state.lock().unwrap().window.clone();
                                    let text = serde_json::json!({"recent": window}).to_string();
                                    let reply = serde_json::json!({
                                        "jsonrpc": "2.0", "id": id,
                                        "result": {"content": [{"type": "text", "text": text}]}
                                    });
                                    Ok(Response::new(Full::new(Bytes::from(reply.to_string()))))
                                }
                                other => panic!("unexpected JSON-RPC method: {other:?}"),
                            }
                        }
                    });
                    let _ = http1::Builder::new()
                        .serve_connection(TokioIo::new(stream), service)
                        .await;
                });
            }
        });
        MockRoom {
            base: format!("http://127.0.0.1:{port}"),
        }
    }

    /// One seat's whole listening state, as `run_seat` assembles it.
    struct SeatFixture {
        cfg: Config,
        id_file: PathBuf,
        wm_file: PathBuf,
        spool: PathBuf,
        dead: PathBuf,
        sink: WakeSink,
        rx: mpsc::UnboundedReceiver<Wake>,
    }

    fn gap_seat(name: &str, base: &str, nick: &str) -> SeatFixture {
        let dir = std::env::temp_dir().join(format!("chorux-gap-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let cfg = Config {
            base: base.to_string(),
            room: "nav".to_string(),
            nick: nick.to_string(),
            session: None,
            state: dir.clone(),
            also: Vec::new(),
            topics: Vec::new(),
            source: Source::Sse,
            poll_every: 5,
            injects: Vec::new(),
        };
        let (tx, rx) = mpsc::unbounded_channel::<Wake>();
        let gate = std::sync::Arc::new(std::sync::Mutex::new(
            gate::Gate::new(
                seats::Decay::new(ACTIVE_WINDOW, HORIZON).unwrap(),
                budget::Budget {
                    burst: WAKE_BURST,
                    refill_per_day: WAKE_REFILL_PER_DAY,
                },
                base,
                "nav",
                nick,
                gate::now_ms(),
            )
            .unwrap(),
        ));
        SeatFixture {
            id_file: dir.join(sse_id_file("nav", nick)),
            wm_file: dir.join(last_at_file("nav", nick)),
            spool: dir.join("spool.jsonl"),
            dead: dir.join("dead.jsonl"),
            cfg,
            sink: WakeSink {
                tx,
                dedup: std::sync::Arc::new(std::sync::Mutex::new(DedupRings::default())),
                group: "g".into(),
                gate,
            },
            rx,
        }
    }

    impl SeatFixture {
        /// A daemon restart: the in-process dedup ring is gone, only the files
        /// survive — so a wake reaching this sink was not swallowed by memory.
        fn rearm(&mut self) {
            let (tx, rx) = mpsc::unbounded_channel::<Wake>();
            self.sink.tx = tx;
            self.sink.dedup = std::sync::Arc::new(std::sync::Mutex::new(DedupRings::default()));
            self.rx = rx;
        }

        async fn tap_once(&self) -> Result<(), String> {
            let url = format!("{}/rooms/{}/events.stream", self.cfg.base, self.cfg.room);
            listen_once(
                &self.cfg,
                &self.cfg.room,
                &url,
                &self.id_file,
                &self.wm_file,
                &self.spool,
                &self.dead,
                &self.sink,
            )
            .await
        }

        fn spool_lines(&self) -> Vec<serde_json::Value> {
            std::fs::read_to_string(&self.spool)
                .unwrap_or_default()
                .lines()
                .filter_map(|l| serde_json::from_str::<serde_json::Value>(l).ok())
                .collect()
        }
    }

    /// The measured failure, replayed: a stream drops, a mention lands in the
    /// gap, and the reconnect delivers it — gated by the same wake gate.
    #[tokio::test]
    async fn reconnect_bridges_the_lines_said_during_the_gap() {
        let t1 = "2026-11-18T10:00:00Z";
        let t2 = "2026-11-18T10:00:02.500Z";
        let heard = serde_json::json!({"type":"Said","handle":"speaker","at":t1,"text":"nothing for @pilot yet"});
        let missed = serde_json::json!({"type":"Said","handle":"speaker","at":t2,"text":"hey @pilot said while you were gone"});
        let room = mock_room(
            vec![format!("id: 1\nevent: Said\ndata: {heard}\n\n"), String::new()],
            vec![heard, missed],
        )
        .await;
        let mut seat = gap_seat("bridge", &room.base, "pilot");

        // connection 1: the live line before the drop (a mention to @pilot,
        // delivered live) — then the stream ends, as it does.
        seat.tap_once().await.expect("first connection");
        let live = seat.rx.try_recv().expect("the live mention wakes once");
        assert!(live.event["text"].as_str().unwrap().contains("nothing for @pilot yet"));
        assert_eq!(
            std::fs::read_to_string(&seat.wm_file).unwrap(),
            t1,
            "the watermark is the last line this seat actually read"
        );

        // the daemon is the same process here; a restart later. Reconnect:
        // the replay ring is gone, the pulse window is the bridge.
        seat.tap_once().await.expect("reconnect");
        let bridged = seat.rx.try_recv().expect("the gap's mention is delivered");
        assert!(
            bridged.event["text"].as_str().unwrap().contains("said while you were gone"),
            "the missed line itself: {:?}",
            bridged.event
        );
        let spooled = seat.spool_lines();
        assert!(
            spooled.iter().any(|l| l["source"] == "reconcile"),
            "the backfill is journalled as a reconcile, not as live: {spooled:?}"
        );
        assert_eq!(
            std::fs::read_to_string(&seat.wm_file).unwrap(),
            t2,
            "the watermark crossed the delivered line"
        );
    }

    /// The tap's honesty bell, ranged shape: a `:gap <from>..<to>` (or
    /// `..open`) comment is a COMMENT — never an event, never a wake — but it
    /// rings the reconcile path and is journalled, so an unproven gap is
    /// never carried as silence.
    #[tokio::test]
    async fn a_ranged_gap_comment_rings_the_bell_without_waking_anyone() {
        let room = mock_room(
            vec![":gap 3..7\n\n".to_string(), String::new()],
            vec![],
        )
        .await;
        let mut seat = gap_seat("ranged-gap", &room.base, "pilot");

        seat.tap_once().await.expect("the tap connects");

        assert!(
            seat.rx.try_recv().is_err(),
            "a gap comment is framing, never a wake"
        );
        let spooled = seat.spool_lines();
        assert!(
            spooled.iter().any(|l| l["gap"] == serde_json::json!(true)),
            "the gap is journalled as the honesty bell: {spooled:?}"
        );
    }

    /// The deaf-seat incident's shape, healthy: a thin-tier seat with NO
    /// `session` field (the nick is the whole handle, so the bare nick IS
    /// the seat's exact token) hears its bare nick on a live line. The
    /// startup announcement "wake on @<nick>" and the gate agree — a seat
    /// that does not wake is a transport fault, never a gate verdict.
    #[tokio::test]
    async fn a_sessionless_configured_seat_wakes_on_its_bare_nick() {
        let line = serde_json::json!({
            "type": "Said",
            "handle": "speaker",
            "at": "2026-11-19T00:58:21Z",
            "text": "@vision-service-devops duplex check, do you copy"
        });
        let room = mock_room(
            vec![format!("id: 1\nevent: Said\ndata: {line}\n\n"), String::new()],
            vec![line.clone()],
        )
        .await;
        let mut seat = gap_seat("bare-nick", &room.base, "vision-service-devops");

        seat.tap_once().await.expect("the tap connects");
        let woke = seat
            .rx
            .try_recv()
            .expect("the bare nick wakes the sessionless seat");
        assert!(
            woke.event["text"]
                .as_str()
                .unwrap()
                .contains("duplex check"),
            "the line itself: {:?}",
            woke.event
        );
        assert_eq!(
            woke.frame,
            "room line from speaker: @vision-service-devops duplex check, do you copy",
            "quoted provenance (law 4), verbatim"
        );
        assert!(
            seat.spool_lines()
                .iter()
                .any(|l| l["source"] == "sse"
                    && l["text"].as_str().unwrap().contains("duplex check")),
            "the durable record: {:?}",
            seat.spool_lines()
        );
    }

    /// The cursor is the idempotence: after a restart (fresh in-process dedup
    /// ring) the same window re-read delivers nothing.
    #[tokio::test]
    async fn reconnect_does_not_redeliver_what_the_watermark_already_crossed() {
        let t1 = "2026-11-18T10:00:00Z";
        let t2 = "2026-11-18T10:00:02.500Z";
        let heard = serde_json::json!({"type":"Said","handle":"speaker","at":t1,"text":"nothing for @pilot yet"});
        let missed = serde_json::json!({"type":"Said","handle":"speaker","at":t2,"text":"hey @pilot said once"});
        let room = mock_room(
            vec![format!("id: 1\nevent: Said\ndata: {heard}\n\n"), String::new()],
            vec![heard, missed],
        )
        .await;
        let mut seat = gap_seat("noredeliver", &room.base, "pilot");

        seat.tap_once().await.expect("first connection");
        assert!(seat.rx.try_recv().is_ok(), "the live line");
        seat.tap_once().await.expect("reconnect delivers the gap");
        assert!(seat.rx.try_recv().is_ok(), "the gap line lands once");
        let reconciled = seat
            .spool_lines()
            .iter()
            .filter(|l| l["source"] == "reconcile")
            .count();
        assert_eq!(reconciled, 1);

        // a fresh daemon (no in-process memory) meets the same window again
        seat.rearm();
        seat.tap_once().await.expect("second reconnect");
        assert!(
            seat.rx.try_recv().is_err(),
            "a re-read window never pokes twice: the watermark is the cursor"
        );
        assert_eq!(
            seat.spool_lines()
                .iter()
                .filter(|l| l["source"] == "reconcile")
                .count(),
            1,
            "nothing new is spooled for a window already crossed"
        );
    }

    /// A gap the room's retention cannot bridge is named loudly and the window
    /// is dead-lettered — never delivered as if it were the missing lines.
    #[tokio::test]
    async fn unbridgeable_gap_dead_letters_the_window_loudly() {
        let stale = "2026-11-18T09:00:00Z";
        let lost = serde_json::json!({"type":"Said","handle":"speaker","at":"2026-11-18T10:05:00Z","text":"hey @pilot lost beyond retention"});
        let room = mock_room(vec![String::new()], vec![lost.clone()]).await;
        let mut seat = gap_seat("unbridgeable", &room.base, "pilot");
        // an upgraded seat: a sequence cursor exists, the watermark is behind
        // everything the room still holds
        std::fs::write(&seat.id_file, "7").unwrap();
        std::fs::write(&seat.wm_file, stale).unwrap();

        seat.tap_once().await.expect("the connection still listens");
        assert!(
            seat.rx.try_recv().is_err(),
            "an unprovable gap delivers nothing — never a guess"
        );
        let dead = std::fs::read_to_string(&seat.dead).expect("the gap must dead-letter");
        assert!(dead.contains("unbridgeable"), "the verdict is named: {dead}");
        assert!(
            dead.contains("lost beyond retention"),
            "the window itself is kept as evidence: {dead}"
        );

        // the hole is crossed once: a later reconnect does not re-dead-letter it
        seat.tap_once().await.expect("second reconnect");
        assert_eq!(
            std::fs::read_to_string(&seat.dead).unwrap().lines().count(),
            1,
            "one hole, one dead-letter — never a storm"
        );
    }

    /// The host's exchange tap (many seats, one per-room cursor) bridges the
    /// same way — the backfill is not a thin-tier privilege.
    #[tokio::test]
    async fn the_exchange_tap_bridges_the_gap_a_dropped_stream_left() {
        let dedup = std::sync::Arc::new(std::sync::Mutex::new(DedupRings::default()));
        let t1 = "2026-11-18T10:00:00Z";
        let t2 = "2026-11-18T10:00:02.500Z";
        let heard = serde_json::json!({"type":"Said","handle":"speaker","at":t1,"text":"nothing to see"});
        let missed = serde_json::json!({"type":"Said","handle":"speaker","at":t2,"text":"hey @pilot/abc in the gap"});
        let room = mock_room(
            vec![format!("id: 1\nevent: Said\ndata: {heard}\n\n"), String::new()],
            vec![heard, missed.clone()],
        )
        .await;

        let got = std::sync::Arc::new(std::sync::Mutex::new(Vec::<(String, String)>::new()));
        let probes = std::sync::Arc::new(std::sync::Mutex::new(Vec::<(String, String)>::new()));
        let adapter = recording(&got, &probes, true);
        let elder_probes = std::sync::Arc::new(session::ElderProbes::new(
            Duration::from_secs(300),
            session::Retirement::new(3, Duration::from_secs(3_600)).unwrap(),
        ));
        let claims = std::sync::Arc::new(session::Claims::new(
            seats::Registry::new(
                seats::Decay::new(Duration::from_secs(600), Duration::from_secs(3600)).unwrap(),
                None,
            ),
            vec![adapter.clone()],
            reqwest::Client::new(),
        ));
        claims
            .register_join(
                &room.base,
                "nav",
                "fifo:recording",
                &seats::parse_handle("pilot/abc").unwrap(),
                1_000,
            )
            .unwrap();
        let budgets = std::sync::Arc::new(std::sync::Mutex::new(budget::Budgets::new(
            budget::Budget {
                burst: 10,
                refill_per_day: 1,
            },
        )));
        let dir = std::env::temp_dir().join(format!("chorux-gap-tap-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let cursor = dir.join("last-id-nav");
        let wm = dir.join("last-at-nav");
        let dead = dir.join("dead.jsonl");
        let retired = dir.join("dead-lettered.jsonl");
        let url = format!("{}/rooms/nav/events.stream", room.base);
        let adapters = vec![adapter.clone()];

        let mut needs_reseat = false;
        let mut connected_ok = false;
        exchange_stream_once(
            &url,
            &cursor,
            &wm,
            &room.base,
            "nav",
            &claims,
            &adapters,
            &budgets,
            &dedup,
            &elder_probes,
            &dead,
            &retired,
            &dir,
            &mut needs_reseat,
            &mut connected_ok,
        )
        .await
        .expect("first tap connection");
        assert!(
            got.lock().unwrap().is_empty(),
            "a line that names nobody wakes nobody"
        );

        exchange_stream_once(
            &url,
            &cursor,
            &wm,
            &room.base,
            "nav",
            &claims,
            &adapters,
            &budgets,
            &dedup,
            &elder_probes,
            &dead,
            &retired,
            &dir,
            &mut needs_reseat,
            &mut connected_ok,
        )
        .await
        .expect("tap reconnect");
        {
            let got = got.lock().unwrap();
            assert_eq!(got.len(), 1, "the gap's mention reaches the seat: {got:?}");
            assert_eq!(got[0].0, "abc", "by session id");
            assert!(
                got[0].1.contains("in the gap"),
                "the missed line itself: {got:?}"
            );
        }
    }

    /// The overlap, measured live (the spool pairs: one reconcile entry, one
    /// sse entry, same `at`): a reconnect whose replay ring survived — other
    /// listeners held the room's stream alive — re-offers the very gap the
    /// backfill just bridged. One line must cost ONE journal entry and ONE
    /// wake: the content watermark is the cursor on BOTH catch-up paths, never
    /// only the backfill's.
    #[tokio::test]
    async fn a_replayed_ring_frame_the_backfill_delivered_costs_one_wake() {
        let t1 = "2026-11-18T10:00:00Z";
        let t2 = "2026-11-18T10:00:02.500Z";
        let heard = serde_json::json!({"type":"Said","handle":"speaker","at":t1,"text":"hey @pilot live before the drop"});
        let missed = serde_json::json!({"type":"Said","handle":"speaker","at":t2,"text":"hey @pilot said in the gap"});
        // the reconnect's script REPLAYS the ring's copy of the missed line
        // (its id is past the seat's cursor): other listeners kept the ring
        let room = mock_room(
            vec![
                format!("id: 1\nevent: Said\ndata: {heard}\n\n"),
                format!("id: 2\nevent: Said\ndata: {missed}\n\n"),
            ],
            vec![heard, missed],
        )
        .await;
        let mut seat = gap_seat("overlap", &room.base, "pilot");

        seat.tap_once().await.expect("first connection");
        assert!(seat.rx.try_recv().is_ok(), "the live line wakes once");

        seat.tap_once()
            .await
            .expect("reconnect: the backfill bridges, the ring replays");
        let mut wakes = 0;
        while seat.rx.try_recv().is_ok() {
            wakes += 1;
        }
        assert_eq!(wakes, 1, "one line, one wake — the replay is not a second delivery");
        let entries: Vec<_> = seat
            .spool_lines()
            .into_iter()
            .filter(|l| l["at"] == *t2)
            .collect();
        assert_eq!(entries.len(), 1, "one journal entry for one line: {entries:?}");
        assert_eq!(
            entries[0]["source"], "reconcile",
            "the backfill is the delivery of record: {entries:?}"
        );
        assert_eq!(
            std::fs::read_to_string(&seat.id_file).unwrap(),
            "2",
            "the replayed frame's id still resumes the protocol"
        );
        assert_eq!(
            std::fs::read_to_string(&seat.wm_file).unwrap(),
            t2,
            "the watermark crossed the delivered line"
        );
    }

    /// The churn shape behind the live 2x/3x receipts: a reconnect backfills
    /// the gap and dies before the ring's replay is read, so the sequence
    /// cursor never crosses it. A RESTARTED ear (fresh in-process dedup —
    /// memory is not the contract) reconnects, the ring still holds the line
    /// past the stale cursor, and the replay re-delivers what a backfill
    /// already delivered. The watermark must hold it back: idempotence is the
    /// cursor, not process memory.
    #[tokio::test]
    async fn a_ring_replay_never_redelivers_what_a_backfill_crossed_across_reconnects() {
        let t1 = "2026-11-18T10:00:00Z";
        let t2 = "2026-11-18T10:00:02.500Z";
        let heard = serde_json::json!({"type":"Said","handle":"speaker","at":t1,"text":"hey @pilot live before the drop"});
        let missed = serde_json::json!({"type":"Said","handle":"speaker","at":t2,"text":"hey @pilot said once in the gap"});
        let room = mock_room(
            vec![
                format!("id: 1\nevent: Said\ndata: {heard}\n\n"),
                String::new(), // reconnect 1 dies before any replay frame is read
                format!("id: 2\nevent: Said\ndata: {missed}\n\n"), // reconnect 2: the ring still holds it
            ],
            vec![heard, missed],
        )
        .await;
        let mut seat = gap_seat("churn", &room.base, "pilot");

        seat.tap_once().await.expect("first connection");
        assert!(seat.rx.try_recv().is_ok(), "the live line");

        // reconnect 1: the backfill bridges the gap; the stream dies before
        // the replay, so the cursor stays behind the line
        seat.tap_once().await.expect("backfill-only reconnect");
        assert!(seat.rx.try_recv().is_ok(), "the gap line lands once");
        assert_eq!(
            std::fs::read_to_string(&seat.wm_file).unwrap(),
            t2,
            "the watermark crossed the delivered line"
        );
        assert_eq!(
            std::fs::read_to_string(&seat.id_file).unwrap(),
            "1",
            "the ring's replay was never read — the cursor did not cross the gap"
        );

        // the ear restarts: the dedup ring dies with the process
        seat.rearm();
        seat.tap_once().await.expect("second reconnect");
        assert!(
            seat.rx.try_recv().is_err(),
            "a line the watermark already crossed never wakes twice — the ring replay is not a re-delivery"
        );
        let entries: Vec<_> = seat
            .spool_lines()
            .into_iter()
            .filter(|l| l["at"] == *t2)
            .collect();
        assert_eq!(entries.len(), 1, "one journal entry, one delivery: {entries:?}");
        assert_eq!(
            std::fs::read_to_string(&seat.id_file).unwrap(),
            "2",
            "the replayed frame's id still resumes the protocol"
        );
    }

    /// The exchange tap has no in-process dedup ring: its ring replay
    /// re-delivering the backfilled gap is an unconditional double poke. The
    /// per-room watermark holds it back exactly like the thin seat's.
    #[tokio::test]
    async fn the_exchange_taps_ring_replay_never_redelivers_its_backfilled_gap() {
        let t1 = "2026-11-18T10:00:00Z";
        let t2 = "2026-11-18T10:00:02.500Z";
        let quiet = serde_json::json!({"type":"Said","handle":"speaker","at":t1,"text":"nothing to see"});
        let missed = serde_json::json!({"type":"Said","handle":"speaker","at":t2,"text":"hey @pilot/abc in the gap"});
        let room = mock_room(
            vec![
                format!("id: 1\nevent: Said\ndata: {quiet}\n\n"),
                format!("id: 2\nevent: Said\ndata: {missed}\n\n"),
            ],
            vec![quiet, missed],
        )
        .await;

        let got = std::sync::Arc::new(std::sync::Mutex::new(Vec::<(String, String)>::new()));
        let probes = std::sync::Arc::new(std::sync::Mutex::new(Vec::<(String, String)>::new()));
        let adapter = recording(&got, &probes, true);
        let elder_probes = std::sync::Arc::new(session::ElderProbes::new(
            Duration::from_secs(300),
            session::Retirement::new(3, Duration::from_secs(3_600)).unwrap(),
        ));
        let claims = std::sync::Arc::new(session::Claims::new(
            seats::Registry::new(
                seats::Decay::new(Duration::from_secs(600), Duration::from_secs(3600)).unwrap(),
                None,
            ),
            vec![adapter.clone()],
            reqwest::Client::new(),
        ));
        claims
            .register_join(
                &room.base,
                "nav",
                "fifo:recording",
                &seats::parse_handle("pilot/abc").unwrap(),
                1_000,
            )
            .unwrap();
        let budgets = std::sync::Arc::new(std::sync::Mutex::new(budget::Budgets::new(
            budget::Budget { burst: 10, refill_per_day: 1 },
        )));
        let dedup = std::sync::Arc::new(std::sync::Mutex::new(DedupRings::default()));
        let dir = std::env::temp_dir().join(format!("chorux-gap-tap-overlap-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let cursor = dir.join("last-id-nav");
        let wm = dir.join("last-at-nav");
        let dead = dir.join("dead.jsonl");
        let retired = dir.join("dead-lettered.jsonl");
        let url = format!("{}/rooms/nav/events.stream", room.base);
        let adapters = vec![adapter.clone()];

        let mut needs_reseat = false;
        let mut connected_ok = false;
        exchange_stream_once(
            &url, &cursor, &wm, &room.base, "nav", &claims, &adapters, &budgets,
            &dedup, &elder_probes, &dead, &retired, &dir,
            &mut needs_reseat, &mut connected_ok,
        )
        .await
        .expect("first tap connection");
        assert!(
            got.lock().unwrap().is_empty(),
            "a line that names nobody wakes nobody"
        );

        // the reconnect: the backfill bridges the gap, then the ring replays
        // the same line — one delivery, not two
        exchange_stream_once(
            &url, &cursor, &wm, &room.base, "nav", &claims, &adapters, &budgets,
            &dedup, &elder_probes, &dead, &retired, &dir,
            &mut needs_reseat, &mut connected_ok,
        )
        .await
        .expect("tap reconnect: backfill + ring replay");
        let deliveries = got.lock().unwrap().clone();
        assert_eq!(
            deliveries.len(),
            1,
            "the gap's mention reaches the seat ONCE — the ring replay is not a second poke: {deliveries:?}"
        );
        assert!(deliveries[0].1.contains("in the gap"), "the missed line itself: {deliveries:?}");
        assert_eq!(
            std::fs::read_to_string(&cursor).unwrap(),
            "2",
            "the replayed frame's id still resumes the protocol"
        );
    }

    /// Card b716fd0e, the undelivered half of its D1: a lane seat that was
    /// never seated (`--nick omo`) woke on a line addressed `@omo-3` because
    /// the `from` guard compared the speaker against the BARE nick — the
    /// line was spoken as `omo-3`, and `from == nick` called it the seat's
    /// own. Exact-token addressing forbids it: `omo-3` is a different seat,
    /// and its speech is a different seat's business.
    #[tokio::test]
    async fn a_lane_seat_never_treats_a_longer_handle_as_its_own_speech() {
        let dedup = std::sync::Arc::new(std::sync::Mutex::new(DedupRings::default()));
        let got = std::sync::Arc::new(std::sync::Mutex::new(Vec::<(String, String)>::new()));
        let probes = std::sync::Arc::new(std::sync::Mutex::new(Vec::<(String, String)>::new()));
        let adapter = recording(&got, &probes, true);
        let claims = Arc::new(session::Claims::new(
            seats::Registry::new(
                seats::Decay::new(Duration::from_secs(86_400), Duration::from_secs(604_800))
                    .expect("decay"),
                None,
            ),
            vec![adapter.clone()],
            reqwest::Client::new(),
        ));
        let elder_probes = elder_probes();
        let budgets = std::sync::Arc::new(std::sync::Mutex::new(budget::Budgets::new(
            budget::Budget {
                burst: 10,
                refill_per_day: 1,
            },
        )));
        let dead = std::env::temp_dir().join(format!("chorux-d2-{}.jsonl", std::process::id()));
        let retired = retired_log("d2-own-line");
        let state = ledger_dir("d2-own-line");
        let _ = std::fs::remove_file(&dead);
        let adapters = vec![adapter.clone()];

        // seat 1: the lane nick itself, seated by a join (the thin tier)
        claims
            .register_join("http://u", "nav", "fifo:recording", &seats::parse_handle("omo/1a2b3c4d").unwrap(), 1_000)
            .unwrap();
        // seat 2: the longer lane the line is actually addressed to
        let long = seats::parse_handle("omo-3/9f8e7d6c").unwrap();
        claims.register_join("http://u", "nav", "fifo:recording", &long, 1_000).unwrap();

        // spoken AS omo-3 — seat 1 must hear nothing; seat 2 gets its mention
        let ev = serde_json::json!({"handle": "operator", "at": "2026-11-20T10:00:00Z", "text": "hey @omo-3 go"});
        deliver_to_seats(&ev, "http://u", "nav", &claims, &adapters, &budgets, &dedup, &elder_probes, &dead, &retired, &state, 2_000).await;
        let deliveries = got.lock().unwrap().clone();
        assert_eq!(deliveries.len(), 1, "exactly one seat hears: {deliveries:?}");
        assert_eq!(deliveries[0].0, "9f8e7d6c", "the addressed seat, never the prefix neighbour");
        drop(deliveries);

        got.lock().unwrap().clear();

        // and a line spoken AS omo-3 is that seat's own line, never the lane's:
        // the bare `omo` seat must not count it as its own speech (self-skip)
        let own = serde_json::json!({"handle": "omo-3", "at": "2026-11-20T10:00:05Z", "text": "@omo go"});
        deliver_to_seats(&own, "http://u", "nav", &claims, &adapters, &budgets, &dedup, &elder_probes, &dead, &retired, &state, 3_000).await;
        let heard = got.lock().unwrap().clone();
        assert_eq!(
            heard.iter().filter(|(seat, _)| seat == "1a2b3c4d").count(),
            1,
            "the addressed lane answers, exactly once: {heard:?}"
        );
        assert!(
            heard.iter().all(|(_, frame)| !frame.contains("hey @omo-3 go")),
            "the prefix seat is never handed the longer lane's line: {heard:?}"
        );
        let _ = std::fs::remove_file(&dead);
    }

    /// Shared default for the per-line tests: a generous budget and no elder
    /// probes in flight.
    fn elder_probes() -> session::ElderProbes {
        session::ElderProbes::new(
            Duration::from_secs(300),
            session::Retirement::new(3, Duration::from_secs(3_600)).expect("retirement"),
        )
    }

    /// A mock plane carrying the drift law's surfaces: the namespace roster
    /// (mutable, so a test can move the room mid-flight) and, for any room
    /// the ear gates, the SSE stream and the pulse window.
    struct DriftPlane {
        base: String,
    }

    async fn drift_room(
        roster: std::sync::Arc<std::sync::Mutex<Option<serde_json::Value>>>,
        scripts: Vec<(String, String)>,
    ) -> DriftPlane {
        use http_body_util::{BodyExt, Full};
        use hyper::body::{Bytes, Incoming};
        use hyper::server::conn::http1;
        use hyper::service::service_fn;
        use hyper::{Method, Request, Response, StatusCode};
        use hyper_util::rt::TokioIo;
        use std::collections::HashMap;
        use std::convert::Infallible;

        let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
            .await
            .expect("bind mock plane");
        let port = listener.local_addr().unwrap().port();
        let scripts = std::sync::Arc::new(std::sync::Mutex::new(
            scripts.into_iter().collect::<HashMap<String, String>>(),
        ));
        let shared = (roster, scripts);
        tokio::spawn(async move {
            loop {
                let (stream, _) = listener.accept().await.expect("accept mock plane");
                let state = shared.clone();
                let service = service_fn(move |req: Request<Incoming>| {
                    let (roster, scripts) = state.clone();
                    let path = req.uri().path().to_string();
                    async move {
                        let (parts, body) = req.into_parts();
                        if parts.method == Method::GET && path.starts_with("/namespace/") {
                            let _ = body.collect().await;
                            return Ok::<_, Infallible>(match roster.lock().unwrap().clone() {
                                Some(v) => Response::new(Full::new(Bytes::from(
                                    v.to_string(),
                                ))),
                                None => Response::builder()
                                    .status(StatusCode::NOT_FOUND)
                                    .body(Full::new(Bytes::from(
                                        "no nick remembered in plane 'mock'",
                                    )))
                                    .unwrap(),
                            });
                        }
                        if parts.method == Method::GET {
                            let _ = body.collect().await;
                            let room = path
                                .strip_prefix("/rooms/")
                                .and_then(|r| r.strip_suffix("/events.stream"))
                                .unwrap_or("")
                                .to_string();
                            let script = scripts
                                .lock()
                                .unwrap()
                                .get(&room)
                                .cloned()
                                .unwrap_or_default();
                            return Ok(Response::builder()
                                .header("content-type", "text/event-stream")
                                .body(Full::new(Bytes::from(script)))
                                .unwrap());
                        }
                        let body = body.collect().await.expect("mock body").to_bytes();
                        let payload: serde_json::Value =
                            serde_json::from_slice(&body).expect("JSON-RPC request");
                        let id = payload["id"].clone();
                        match payload.get("method").and_then(|m| m.as_str()) {
                            Some("initialize") => {
                                let mut resp = Response::new(Full::new(Bytes::from(
                                    serde_json::json!({
                                        "jsonrpc": "2.0", "id": id,
                                        "result": {"protocolVersion": "2025-03-26"}
                                    })
                                    .to_string(),
                                )));
                                resp.headers_mut().insert(
                                    "mcp-session-id",
                                    "mock-session".parse().unwrap(),
                                );
                                Ok(resp)
                            }
                            Some("notifications/initialized") => Ok(Response::builder()
                                .status(StatusCode::ACCEPTED)
                                .body(Full::new(Bytes::new()))
                                .unwrap()),
                            Some("tools/call") => {
                                let joined = payload.pointer("/params/name")
                                    .and_then(serde_json::Value::as_str)
                                    == Some("join");
                                let text = if joined {
                                    "{\"joined\":true}"
                                } else {
                                    "{\"recent\":[]}"
                                };
                                let reply = serde_json::json!({
                                    "jsonrpc": "2.0", "id": id,
                                    "result": {"content": [{
                                        "type": "text", "text": text
                                    }]}
                                })
                                .to_string();
                                Ok(Response::new(Full::new(Bytes::from(reply))))
                            }
                            other => panic!("unexpected method: {other:?}"),
                        }
                    }
                });
                let _ = http1::Builder::new()
                    .serve_connection(TokioIo::new(stream), service)
                    .await;
            }
        });
        DriftPlane {
            base: format!("http://127.0.0.1:{port}"),
        }
    }

    /// The thin seat's drift state over a temp state dir and a channel the
    /// test reads pokes from (the pump's place).
    fn thin_drift(
        name: &str,
        base: &str,
        room: &str,
    ) -> (ThinDrift, mpsc::UnboundedReceiver<Wake>) {
        let dir = std::env::temp_dir().join(format!("chorux-drift-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("drift state dir");
        let cfg = Config {
            base: base.to_string(),
            room: room.to_string(),
            nick: "pilot".to_string(),
            session: None,
            state: dir.clone(),
            also: Vec::new(),
            topics: Vec::new(),
            source: Source::Sse,
            poll_every: 5,
            injects: Vec::new(),
        };
        let (tx, rx) = mpsc::unbounded_channel::<Wake>();
        let gate = std::sync::Arc::new(std::sync::Mutex::new(
            gate::Gate::new(
                seats::Decay::new(ACTIVE_WINDOW, HORIZON).unwrap(),
                budget::Budget {
                    burst: WAKE_BURST,
                    refill_per_day: WAKE_REFILL_PER_DAY,
                },
                base,
                room,
                "pilot",
                gate::now_ms(),
            )
            .unwrap(),
        ));
        let sink = WakeSink {
            tx,
            dedup: std::sync::Arc::new(std::sync::Mutex::new(DedupRings::default())),
            group: format!("spool:{}", dir.join("spool.jsonl").display()),
            gate,
        };
        (
            ThinDrift::new(
                cfg,
                sink,
                dir.join("spool.jsonl"),
                dir.join("dead.jsonl"),
            ),
            rx,
        )
    }

    /// The measured defect, replayed and cured (card 892ac106): the seat's
    /// claims move to another group, and within ONE sweep the ear follows —
    /// the new room is tapped and the seat is poked with the loud drift line.
    #[tokio::test]
    async fn the_thin_drift_follows_the_room_move_and_pokes_within_one_sweep() {
        let roster = std::sync::Arc::new(std::sync::Mutex::new(Some(
            serde_json::json!({"rooms": ["mesh-sight"], "lifecycle": "active"}),
        )));
        let plane = drift_room(
            roster,
            vec![("ee-swarm".to_string(), String::new())],
        )
        .await;
        let (mut drift, mut rx) = thin_drift("move", &plane.base, "ee-swarm");

        drift.sweep().await;

        assert!(
            drift.taps.contains_key("mesh-sight"),
            "the moved-to room is gated within one sweep"
        );
        assert!(drift.taps.contains_key("ee-swarm"), "the floor is kept");
        assert!(drift.rang_whereabouts, "the move was rung");

        let poke = tokio::time::timeout(Duration::from_secs(5), rx.recv())
            .await
            .expect("the drift poke lands within one sweep")
            .expect("channel alive");
        assert!(
            poke.frame.contains("chorux-ear notice"),
            "provenance is the ear: {}",
            poke.frame
        );
        assert!(poke.frame.contains("room move followed"), "{}", poke.frame);
        assert!(poke.frame.contains("mesh-sight"), "{}", poke.frame);
        assert!(poke.frame.contains("'ee-swarm'"), "{}", poke.frame);

        // the sweep again changes nothing: one poke per transition
        drift.sweep().await;
        assert!(rx.try_recv().is_err(), "no second poke for the same drift");
    }

    /// The seat returns to the configured room: the drift law stands down,
    /// visibly, and re-arms when it moves again.
    #[tokio::test]
    async fn the_seat_coming_back_stands_the_drift_law_down() {
        let roster = std::sync::Arc::new(std::sync::Mutex::new(Some(
            serde_json::json!({"rooms": ["mesh-sight"], "lifecycle": "active"}),
        )));
        let plane = drift_room(
            roster.clone(),
            vec![("ee-swarm".to_string(), String::new())],
        )
        .await;
        let (mut drift, mut rx) = thin_drift("back", &plane.base, "ee-swarm");

        drift.sweep().await;
        let _ = tokio::time::timeout(Duration::from_secs(5), rx.recv())
            .await
            .expect("the move was rung");

        *roster.lock().unwrap() =
            Some(serde_json::json!({"rooms": ["ee-swarm"], "lifecycle": "active"}));
        drift.sweep().await;
        assert!(!drift.rang_whereabouts, "seated again: the law stands down");
        assert!(rx.try_recv().is_err(), "no poke when the seat is back");

        *roster.lock().unwrap() =
            Some(serde_json::json!({"rooms": ["mesh-sight"], "lifecycle": "active"}));
        drift.sweep().await;
        assert!(drift.rang_whereabouts, "moved again: the law re-arms");
        let _ = tokio::time::timeout(Duration::from_secs(5), rx.recv())
            .await
            .expect("the second move is rung too");
    }

    /// A dead group never reports healthy silence: the receipt becomes the
    /// card's own loud line, and the seat is poked exactly once per
    /// transition into the dead state.
    #[tokio::test]
    async fn a_dead_group_rings_loud_once_and_pokes_the_seat_once() {
        let roster = std::sync::Arc::new(std::sync::Mutex::new(Some(
            serde_json::json!({"rooms": ["ee-swarm"], "lifecycle": "active"}),
        )));
        let plane = drift_room(
            roster,
            vec![("ee-swarm".to_string(), String::new())],
        )
        .await;
        let (mut drift, mut rx) = thin_drift("dead", &plane.base, "ee-swarm");
        drift.sweep().await; // arms the floor, seated: no whereabouts poke
        assert!(rx.try_recv().is_err(), "no drift poke for a seated seat");

        // the journal went silent five days ago: the receipt IS the loud line
        let silent_since = "2026-11-18T09:00:00Z";
        let at = drift::iso_ms(silent_since).expect("a real stamp");
        let wm = drift
            .cfg
            .state
            .join(last_at_file("ee-swarm", "pilot"));
        std::fs::write(&wm, silent_since).expect("seed the watermark");

        drift.receipts(at + drift::DEAD_GROUP_AFTER.as_millis() as u64 + 1)
            .await;
        let poke = tokio::time::timeout(Duration::from_secs(5), rx.recv())
            .await
            .expect("the dead-group poke lands once")
            .expect("channel alive");
        assert!(
            poke.frame.contains(
                "gating a group with no journal activity since 2026-11-18T09:00:00Z"
            ),
            "the card's own phrase: {}",
            poke.frame
        );
        assert!(poke.frame.contains("'ee-swarm'"), "{}", poke.frame);
        assert!(poke.frame.contains("@pilot"), "{}", poke.frame);

        // a second receipt tick while still dead: loud in the log, no second poke
        drift.receipts(at + 2 * drift::DEAD_GROUP_AFTER.as_millis() as u64)
            .await;
        assert!(rx.try_recv().is_err(), "one poke per transition, not per tick");
    }

    /// A roster the ear cannot read is never guessed past: the floor stays
    /// gated, the plane's own words are said once, and the law re-arms when
    /// the roster becomes readable again.
    #[tokio::test]
    async fn an_unreadable_roster_keeps_the_floor_and_rings_once() {
        let roster = std::sync::Arc::new(std::sync::Mutex::new(None));
        let plane = drift_room(
            roster.clone(),
            vec![("ee-swarm".to_string(), String::new())],
        )
        .await;
        let (mut drift, mut rx) = thin_drift("unreadable", &plane.base, "ee-swarm");

        drift.sweep().await;
        assert_eq!(drift.taps.len(), 1, "only the floor is gated");
        assert!(drift.taps.contains_key("ee-swarm"));
        assert!(drift.said_unreadable, "the unreadable roster was said");
        assert!(rx.try_recv().is_err(), "no poke on an unreadable roster");

        // readable again: the flag resets, silently
        *roster.lock().unwrap() =
            Some(serde_json::json!({"rooms": ["ee-swarm"], "lifecycle": "active"}));
        drift.sweep().await;
        assert!(!drift.said_unreadable, "readable again: the flag resets");

        // unreadable again: said again — once per transition
        *roster.lock().unwrap() = None;
        drift.sweep().await;
        assert!(drift.said_unreadable, "the flag re-arms");
    }

    /// The exchange tier's drift receipt (card 892ac106): a room whose
    /// journal has been silent past the window gets the loud line, and every
    /// seat living there is poked once — liveness-consulted exactly as a
    /// room line's wake would be.
    #[tokio::test]
    async fn the_exchange_receipt_pokes_the_seats_of_a_dead_room() {
        let got = std::sync::Arc::new(std::sync::Mutex::new(Vec::<(String, String)>::new()));
        let probes = std::sync::Arc::new(std::sync::Mutex::new(Vec::<(String, String)>::new()));
        let adapter = recording(&got, &probes, true);
        let claims = std::sync::Arc::new(session::Claims::new(
            seats::Registry::new(
                seats::Decay::new(Duration::from_millis(10), Duration::from_millis(100)).unwrap(),
                None,
            ),
            vec![adapter.clone()],
            reqwest::Client::new(),
        ));
        claims
            .register_join(
                "http://u",
                "nav",
                "fifo:recording",
                &seats::parse_handle("pilot/abc").unwrap(),
                1_000,
            )
            .unwrap();
        let state = ledger_dir("exchange-drift");
        let silent_since = "2026-11-18T09:00:00Z";
        let at = drift::iso_ms(silent_since).expect("a real stamp");
        let wm = state.join(format!("last-at-{}-{}", slug("http://u"), slug("nav")));
        std::fs::write(&wm, silent_since).expect("seed the watermark");
        let mut rang = std::collections::HashSet::new();

        exchange_receipt(
            "http://u",
            "nav",
            &claims,
            std::slice::from_ref(&adapter),
            &state,
            at,
            &mut rang,
            at + drift::DEAD_GROUP_AFTER.as_millis() as u64 + 1,
        )
        .await;
        {
            let heard = got.lock().unwrap();
            assert_eq!(heard.len(), 1, "every seat of the dead room is poked: {heard:?}");
            assert_eq!(heard[0].0, "abc", "delivered by session id");
            assert!(
                heard[0].1.contains(
                    "gating a group with no journal activity since 2026-11-18T09:00:00Z"
                ),
                "the card's own phrase: {}",
                heard[0].1
            );
            assert!(heard[0].1.contains("@pilot/abc"), "{}", heard[0].1);
        }

        // still dead on the next tick: loud in the log, no second poke
        exchange_receipt(
            "http://u",
            "nav",
            &claims,
            std::slice::from_ref(&adapter),
            &state,
            at,
            &mut rang,
            at + 2 * drift::DEAD_GROUP_AFTER.as_millis() as u64,
        )
        .await;
        assert_eq!(got.lock().unwrap().len(), 1, "one poke per transition");

        // the journal moves: the flag clears, and a later silence re-arms it
        std::fs::write(&wm, "2999-01-01T00:00:00Z").expect("a live watermark");
        exchange_receipt(
            "http://u",
            "nav",
            &claims,
            std::slice::from_ref(&adapter),
            &state,
            at,
            &mut rang,
            at,
        )
        .await;
        assert!(rang.is_empty(), "a living journal clears the dead flag");
        std::fs::write(&wm, silent_since).expect("silent again");
        exchange_receipt(
            "http://u",
            "nav",
            &claims,
            std::slice::from_ref(&adapter),
            &state,
            at,
            &mut rang,
            at + drift::DEAD_GROUP_AFTER.as_millis() as u64 + 1,
        )
        .await;
        assert_eq!(got.lock().unwrap().len(), 2, "the re-armed silence pokes again");
    }

    #[tokio::test]
    async fn reseat_flushes_immediately_on_sse_reconnect_after_outage() {
        use http_body_util::{BodyExt, Full};
        use hyper::body::{Bytes, Incoming};
        use hyper::server::conn::http1;
        use hyper::service::service_fn;
        use hyper::{Request, Response, StatusCode};
        use hyper_util::rt::TokioIo;
        use std::convert::Infallible;
        use std::path::Path;
        use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
        use std::sync::{Arc, Mutex};

        struct StubHarness;
        impl adapters::HarnessAdapter for StubHarness {
            fn kind(&self) -> &'static str { "opencode-serve" }
            fn describe(&self) -> String { "opencode-serve:stub".to_string() }
            fn deliver<'a>(
                &'a self,
                _: &'a serde_json::Value,
                _: &'a str,
                _: &'a Path,
            ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + 'a>> {
                Box::pin(async {})
            }
            fn attest<'a>(
                &'a self,
            ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<Vec<adapters::AttestedSession>, String>> + Send + 'a>> {
                Box::pin(async {
                    Ok(vec![adapters::AttestedSession {
                        id: "ses_alpha_1".to_string(),
                        title: Some("alpha".to_string()),
                        last_activity_ms: None,
                    }])
                })
            }
        }

        let healthy = Arc::new(AtomicBool::new(false));
        let joins = Arc::new(Mutex::new(Vec::<String>::new()));
        let seq = Arc::new(AtomicUsize::new(0));

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let port = listener.local_addr().unwrap().port();
        let healthy_s = Arc::clone(&healthy);
        let joins_s = Arc::clone(&joins);
        let seq_s = Arc::clone(&seq);
        let _server = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else { break };
                let h = Arc::clone(&healthy_s);
                let j = Arc::clone(&joins_s);
                let s = Arc::clone(&seq_s);
                tokio::spawn(async move {
                    let svc = service_fn(move |req: Request<Incoming>| {
                        let h = Arc::clone(&h);
                        let j = Arc::clone(&j);
                        let s = Arc::clone(&s);
                        async move {
                            if !h.load(Ordering::SeqCst) {
                                return Ok::<_, Infallible>(
                                    Response::builder()
                                        .status(StatusCode::SERVICE_UNAVAILABLE)
                                        .body(Full::new(Bytes::from_static(b"restarting")))
                                        .unwrap(),
                                );
                            }
                            let path = req.uri().path().to_string();
                            if path.ends_with("/events.stream") {
                                return Ok(Response::builder()
                                    .status(StatusCode::OK)
                                    .header("content-type", "text/event-stream")
                                    .body(Full::new(Bytes::from_static(b": hb\n\n")))
                                    .unwrap());
                            }
                            let raw = req.into_body().collect().await.unwrap().to_bytes();
                            let body_str = String::from_utf8_lossy(&raw).to_string();
                            if body_str.contains("\"initialize\"") {
                                let n = s.fetch_add(1, Ordering::SeqCst) + 1;
                                return Ok(Response::builder()
                                    .status(StatusCode::OK)
                                    .header("content-type", "application/json")
                                    .header("mcp-session-id", format!("claim-{n}"))
                                    .body(Full::new(Bytes::from_static(b"{\"jsonrpc\":\"2.0\",\"id\":1,\"result\":{}}")))
                                    .unwrap());
                            }
                            if body_str.contains("\"join\"") {
                                j.lock().unwrap().push(body_str);
                                return Ok(Response::builder()
                                    .status(StatusCode::OK)
                                    .header("content-type", "application/json")
                                    .body(Full::new(Bytes::from_static(b"{\"jsonrpc\":\"2.0\",\"id\":2,\"result\":{\"content\":[]}}")))
                                    .unwrap());
                            }
                            Ok(Response::builder()
                                .status(StatusCode::OK)
                                .header("content-type", "application/json")
                                .body(Full::new(Bytes::from_static(b"{\"jsonrpc\":\"2.0\",\"id\":3,\"result\":{\"content\":[]}}")))
                                .unwrap())
                        }
                    });
                    let _ = http1::Builder::new().serve_connection(TokioIo::new(stream), svc).await;
                });
            }
        });

        let dir = std::env::temp_dir().join(format!("chorux-reseat-test-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let universe = format!("http://127.0.0.1:{port}");
        let room = "room-alpha";
        let url = format!("{universe}/rooms/{room}/events.stream");
        let adapter: Arc<dyn adapters::HarnessAdapter> = Arc::new(StubHarness);
        let claims = Arc::new(session::Claims::new(
            seats::Registry::new(
                seats::Decay::new(Duration::from_secs(3600), Duration::from_secs(7200)).unwrap(),
                None,
            ),
            vec![Arc::clone(&adapter)],
            reqwest::Client::new(),
        ));
        claims
            .register_join_with_wire(
                &universe,
                room,
                "opencode-serve",
                &seats::SeatName { name: "alpha".to_string(), session: "ses_alpha_1".to_string() },
                true,
                session::now_ms(),
            )
            .expect("register seat");

        let budgets = Arc::new(Mutex::new(budget::Budgets::new(budget::Budget { burst: 10, refill_per_day: 100 })));
        let dedup = Arc::new(Mutex::new(DedupRings::default()));
        let elder_probes = Arc::new(session::ElderProbes::new(
            Duration::from_secs(60),
            session::Retirement::new(3, Duration::from_secs(3_600)).unwrap(),
        ));
        let cursor = dir.join("last-id");
        let wm = dir.join("last-at");
        let dead = dir.join("dead.jsonl");
        let retired = dir.join("dead-lettered.jsonl");

        let mut needs_reseat = false;
        let mut connected_ok = false;
        let res = exchange_stream_once(
            &url, &cursor, &wm, &universe, room, &claims, std::slice::from_ref(&adapter),
            &budgets, &dedup, &elder_probes, &dead, &retired, &dir,
            &mut needs_reseat, &mut connected_ok,
        ).await;
        assert!(res.is_err());
        assert!(!connected_ok);
        needs_reseat = true;
        let out_down = claims.reseat_room_sessions(&universe, room, session::now_ms()).await;
        assert!(!out_down.all_ok, "reseat during outage must report failure");
        assert!(joins.lock().unwrap().is_empty());

        healthy.store(true, Ordering::SeqCst);
        let mut connected_ok2 = false;
        let res2 = exchange_stream_once(
            &url, &cursor, &wm, &universe, room, &claims, std::slice::from_ref(&adapter),
            &budgets, &dedup, &elder_probes, &dead, &retired, &dir,
            &mut needs_reseat, &mut connected_ok2,
        ).await;
        assert!(res2.is_ok(), "reconnect stream should succeed: {res2:?}");
        assert!(connected_ok2);
        assert!(!needs_reseat, "needs_reseat must clear once all seats restore on reconnect");
        let recorded = joins.lock().unwrap().clone();
        assert_eq!(recorded.len(), 1, "exactly one reseat join must fire on reconnect: {recorded:?}");
        assert!(recorded[0].contains("\"alpha\"") && recorded[0].contains("\"ses_alpha_1\""));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn structural_gateway_404_classifier_distinguishes_surface_mismatch_from_transient_errors() {
        assert!(is_structural_gateway_404(
            "http 404 Not Found: no such surface: /rooms/demo/events.stream — see GET /docs"
        ));
        assert!(!is_structural_gateway_404("http 404 Not Found: room not formed yet"));
        assert!(!is_structural_gateway_404("http 502 Bad Gateway"));
        assert!(!is_structural_gateway_404("connect: connection refused"));
    }

    #[tokio::test]
    async fn deliver_to_seats_wakes_mixed_case_and_bare_handle_seats_on_precision_mentions() {
        struct RecordingAdapter {
            sessions: Vec<String>,
            delivered: Arc<std::sync::Mutex<Vec<(String, String)>>>,
        }
        impl adapters::HarnessAdapter for RecordingAdapter {
            fn kind(&self) -> &'static str {
                "opencode-serve"
            }
            fn describe(&self) -> String {
                "opencode-serve:http://127.0.0.1:4096".into()
            }
            fn deliver<'a>(
                &'a self,
                _event: &'a serde_json::Value,
                frame: &'a str,
                _dead: &'a std::path::Path,
            ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + 'a>> {
                let delivered = Arc::clone(&self.delivered);
                let line = frame.to_string();
                Box::pin(async move {
                    delivered.lock().unwrap().push(("<default>".into(), line));
                })
            }
            fn attest<'a>(
                &'a self,
            ) -> std::pin::Pin<
                Box<
                    dyn std::future::Future<Output = Result<Vec<adapters::AttestedSession>, String>>
                        + Send
                        + 'a,
                >,
            > {
                let live = self
                    .sessions
                    .iter()
                    .map(|id| adapters::AttestedSession {
                        id: id.clone(),
                        last_activity_ms: Some(1_000),
                        title: None,
                    })
                    .collect();
                Box::pin(async move { Ok(live) })
            }
            fn deliver_to<'a>(
                &'a self,
                session: &'a str,
                _event: &'a serde_json::Value,
                frame: &'a str,
                _dead: &'a std::path::Path,
            ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + 'a>> {
                let delivered = Arc::clone(&self.delivered);
                let sid = session.to_string();
                let line = frame.to_string();
                Box::pin(async move {
                    delivered.lock().unwrap().push((sid, line));
                })
            }
            fn probe_session<'a>(
                &'a self,
                _session: &'a str,
                _frame: &'a str,
            ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), String>> + Send + 'a>>
            {
                Box::pin(async { Ok(()) })
            }
            fn proves_liveness(&self) -> bool {
                true
            }
        }

        let dir = std::env::temp_dir().join(format!(
            "chorux-ear-wake-b1-b2-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let delivered = Arc::new(std::sync::Mutex::new(Vec::<(String, String)>::new()));
        let adapter: Arc<dyn adapters::HarnessAdapter> = Arc::new(RecordingAdapter {
            sessions: vec![
                "ses_AbC123456789XyZ".to_string(),
                "ses_MiXeD7890123456".to_string(),
            ],
            delivered: Arc::clone(&delivered),
        });
        let claims = Arc::new(session::Claims::new(
            seats::Registry::new(
                seats::Decay {
                    active_window: Duration::from_secs(3_600),
                    horizon: Duration::from_secs(86_400),
                },
                None,
            ),
            vec![Arc::clone(&adapter)],
            reqwest::Client::new(),
        ));
        let universe = "http://room.example";
        let room = "clearing";
        let now = session::now_ms();
        // Bare-handle seat (Bug B2) with mixed-case base62 session ID (Bug B1)
        claims
            .register_join_with_wire(
                universe,
                room,
                &adapter.describe(),
                &seats::SeatName {
                    name: "bird".into(),
                    session: "ses_AbC123456789XyZ".into(),
                },
                true,
                now,
            )
            .unwrap();
        // Session-suffixed seat with mixed-case base62 session ID (Bug B1)
        claims
            .register_join_with_wire(
                universe,
                room,
                &adapter.describe(),
                &seats::SeatName {
                    name: "owl".into(),
                    session: "ses_MiXeD7890123456".into(),
                },
                false,
                now,
            )
            .unwrap();

        let budgets = Arc::new(std::sync::Mutex::new(budget::Budgets::new(budget::Budget {
            burst: 10,
            refill_per_day: 100,
        })));
        let dedup = Arc::new(std::sync::Mutex::new(DedupRings::default()));
        let elder_probes = session::ElderProbes::new(
            Duration::from_secs(60),
            session::Retirement::new(3, Duration::from_secs(3_600)).unwrap(),
        );
        let dead = dir.join("dead.jsonl");
        let retired = dir.join("dead-lettered.jsonl");

        // 1) Precision mixed-case mention wakes bare-handle seat
        let ev1 = serde_json::json!({
            "id": 1,
            "at": "2026-12-11T00:00:01Z",
            "handle": "human",
            "text": "@bird/ses_AbC123456789XyZ hello bare seat"
        });
        deliver_to_seats(
            &ev1,
            universe,
            room,
            &claims,
            std::slice::from_ref(&adapter),
            &budgets,
            &dedup,
            &elder_probes,
            &dead,
            &retired,
            &dir,
            now + 10,
        )
        .await;

        // 2) 8-char short prefix precision mention wakes bare-handle seat
        let ev2 = serde_json::json!({
            "id": 2,
            "at": "2026-12-11T00:00:02Z",
            "handle": "human",
            "text": "@bird/ses_AbC1 short prefix check"
        });
        deliver_to_seats(
            &ev2,
            universe,
            room,
            &claims,
            std::slice::from_ref(&adapter),
            &budgets,
            &dedup,
            &elder_probes,
            &dead,
            &retired,
            &dir,
            now + 20,
        )
        .await;

        // 3) Mixed-case precision mention wakes non-bare seat
        let ev3 = serde_json::json!({
            "id": 3,
            "at": "2026-12-11T00:00:03Z",
            "handle": "human",
            "text": "@owl/ses_MiXeD7890123456 mixed-case check"
        });
        deliver_to_seats(
            &ev3,
            universe,
            room,
            &claims,
            std::slice::from_ref(&adapter),
            &budgets,
            &dedup,
            &elder_probes,
            &dead,
            &retired,
            &dir,
            now + 30,
        )
        .await;

        // 4) Different session ID on the same nick MUST NOT wake bird
        let ev4 = serde_json::json!({
            "id": 4,
            "at": "2026-12-11T00:00:04Z",
            "handle": "human",
            "text": "@bird/ses_Other999999999XyZ wrong session"
        });
        deliver_to_seats(
            &ev4,
            universe,
            room,
            &claims,
            std::slice::from_ref(&adapter),
            &budgets,
            &dedup,
            &elder_probes,
            &dead,
            &retired,
            &dir,
            now + 40,
        )
        .await;

        // 5) Self-speech from mixed-case precision handle MUST NOT wake self
        let ev5 = serde_json::json!({
            "id": 5,
            "at": "2026-12-11T00:00:05Z",
            "handle": "bird/ses_AbC123456789XyZ",
            "text": "@bird/ses_AbC123456789XyZ self echo"
        });
        deliver_to_seats(
            &ev5,
            universe,
            room,
            &claims,
            std::slice::from_ref(&adapter),
            &budgets,
            &dedup,
            &elder_probes,
            &dead,
            &retired,
            &dir,
            now + 50,
        )
        .await;

        let got = delivered.lock().unwrap().clone();
        assert_eq!(got.len(), 3, "expected exactly 3 wakes, got: {got:?}");
        assert_eq!(got[0].0, "ses_AbC123456789XyZ");
        assert!(got[0].1.contains("hello bare seat"));
        assert_eq!(got[1].0, "ses_AbC123456789XyZ");
        assert!(got[1].1.contains("short prefix check"));
        assert_eq!(got[2].0, "ses_MiXeD7890123456");
        assert!(got[2].1.contains("mixed-case check"));

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn sse_parser_handles_crlf_multiline_data_gap_and_line_cap() {
        let mut parser = SseParser::default();
        let raw = b":gap 1..5\r\n\r\nid: 42\r\nevent: Said\r\ndata: {\"a\":1,\r\ndata: \"b\":2}\r\n\r\n";
        let frames = parser.feed(raw).unwrap();
        assert_eq!(frames.len(), 2);
        assert!(frames[0].gap);
        assert_eq!(frames[1].id, Some(42));
        assert_eq!(frames[1].event, "Said");
        assert_eq!(frames[1].data.as_deref(), Some("{\"a\":1,\n\"b\":2}"));

        // Line exceeding MAX_SSE_LINE_BYTES fails loud instead of OOMing
        let mut bounded = SseParser::default();
        let huge = vec![b'a'; MAX_SSE_LINE_BYTES + 16];
        let err = bounded.feed(&huge).unwrap_err();
        assert!(err.contains("exceeded"), "err: {err}");
    }

    #[tokio::test]
    async fn delivery_ledger_distinguishes_same_timestamp_events_by_hash() {
        let state = ledger_dir("ledger-same-ts");
        let path = ledger_file(&state, "http://u", "nav", "pilot/abc");
        let ts = "2026-12-11T12:00:00Z";
        let h1 = Some(wake_identity("alice", "@pilot first"));
        let h2 = Some(wake_identity("bob", "@pilot second"));

        assert!(claim_delivery(&path, None, ts, h1).await);
        // Same timestamp, DIFFERENT (from, text) hash -> MUST NOT be dropped!
        assert!(
            claim_delivery(&path, None, ts, h2).await,
            "distinct events sharing the same timestamp must both be delivered"
        );
        // Exact replay of either -> suppressed even without an SSE id
        assert!(!claim_delivery(&path, None, ts, h1).await);
        assert!(!claim_delivery(&path, None, ts, h2).await);
        // Strictly older timestamp -> suppressed as history
        assert!(!claim_delivery(&path, None, "2026-12-11T11:59:59Z", Some(wake_identity("c", "old"))).await);
        let _ = std::fs::remove_dir_all(&state);
    }

    #[test]
    fn reject_unknown_args_fails_loud_on_typos() {
        let args = Arguments::from_vec(vec![
            std::ffi::OsString::from("--unknown-flag"),
            std::ffi::OsString::from("123"),
        ]);
        let err = reject_unknown_args(args).expect_err("unknown CLI args must be rejected");
        assert!(err.contains("--unknown-flag"), "err: {err}");
    }
}
