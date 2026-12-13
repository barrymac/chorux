//! host — the host's facts (docs/14: *What a host declares*).
//!
//! Only what is true of the host: the universes it speaks to, the harnesses
//! that live on it, the active window, the horizon, and the wake budget's
//! burst and refill. Never a nick, a room, a session or a title — those are
//! the session's to state, and a host that declares them is guessing on
//! someone else's behalf.
//!
//! The facts come FROM THE COMMAND LINE, no file. Universes are the existing
//! mouth `PORT=URL` form and are parsed by the mouth's own parser (one parser,
//! one shape). Harnesses are adapter specs in the registry's `kind:arg` form.
//! Durations parse loud; an active window longer than the horizon is refused;
//! and `announce` states every effective value on one line, because a fact
//! the host acts on and never says is a fact nobody can check.

use std::time::Duration;

use crate::adapters::builders;
use crate::mouth::{parse_home_seat, parse_mouth, HomeSeatSpec, MouthSpec};

/// One harness on this host: the adapter spec verbatim, split for the caller.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HarnessSpec {
    pub kind: String,
    pub arg: String,
    pub spec: String,
}

/// Everything the host declares. All of it required: the durations and the
/// budget numbers have no defaults here — the caller states them, and the
/// stated defaults (active one day, horizon seven days, burst 30 refilling 30
/// a day) belong to whoever wires the command line, not to this parser.
#[derive(Debug, Clone)]
pub struct HostFacts {
    pub universes: Vec<MouthSpec>,
    pub home_seats: Vec<HomeSeatSpec>,
    pub harnesses: Vec<HarnessSpec>,
    pub active_window: Duration,
    pub horizon: Duration,
    pub wake_burst: u32,
    pub wake_refill_per_day: u32,
}

/// Parse the host's facts from arguments. Flag-with-value pairs, repeatable
/// where the fact is a list:
///
///   --universe PORT=URL        (repeatable; the mouth's own form)
///   --harness kind:arg         (repeatable; the adapter registry's form)
///   --active-window DURATION   (required)
///   --horizon DURATION         (required)
///   --wake-burst N             (required)
///   --wake-refill N            (required)
///
/// Arguments this parser does not know are LEFT ALONE, because the same
/// command line carries the ear's other flags and this is not the only
/// parser on it. A recognised flag with a missing or unparseable value is
/// refused loud, and a fact that was never declared is refused as missing —
/// never defaulted.
pub fn parse_facts(args: &[String]) -> Result<HostFacts, String> {
    let mut universes: Vec<String> = Vec::new();
    let mut home_seats: Vec<String> = Vec::new();
    let mut harnesses: Vec<String> = Vec::new();
    let mut active: Option<String> = None;
    let mut horizon: Option<String> = None;
    let mut burst: Option<String> = None;
    let mut refill: Option<String> = None;

    let mut i = 0;
    while i < args.len() {
        let flag = args[i].as_str();
        let takes_value = matches!(
            flag,
            "--universe"
                | "--home-seat"
                | "--harness"
                | "--active-window"
                | "--horizon"
                | "--wake-burst"
                | "--wake-refill"
        );
        if !takes_value {
            i += 1;
            continue;
        }
        let value = args.get(i + 1).ok_or_else(|| {
            format!("host: {flag} needs a value (nothing declared, nothing guessed)")
        })?;
        match flag {
            "--universe" => universes.push(value.clone()),
            "--home-seat" => home_seats.push(value.clone()),
            "--harness" => harnesses.push(value.clone()),
            "--active-window" => active = Some(value.clone()),
            "--horizon" => horizon = Some(value.clone()),
            "--wake-burst" => burst = Some(value.clone()),
            "--wake-refill" => refill = Some(value.clone()),
            _ => unreachable!("takes_value above is the only way in"),
        }
        i += 2;
    }

    if universes.is_empty() {
        return Err(
            "host: no --universe declared — a host says which universes it speaks to".into(),
        );
    }
    if harnesses.is_empty() {
        return Err("host: no --harness declared — a host says which harnesses live on it".into());
    }
    let active_window = parse_duration(&required("--active-window", active)?)?;
    let horizon = parse_duration(&required("--horizon", horizon)?)?;
    if active_window > horizon {
        return Err(format!(
            "host: active window {active_window:?} is longer than horizon {horizon:?} — \
             a seat cannot be active for longer than it exists"
        ));
    }

    Ok(HostFacts {
        universes: universes
            .iter()
            .map(|u| parse_mouth(u))
            .collect::<Result<_, _>>()?,
        home_seats: home_seats
            .iter()
            .map(|s| parse_home_seat(s))
            .collect::<Result<_, _>>()?,
        harnesses: harnesses
            .iter()
            .map(|h| parse_harness(h))
            .collect::<Result<_, _>>()?,
        active_window,
        horizon,
        wake_burst: parse_count("--wake-burst", &required("--wake-burst", burst)?)?,
        wake_refill_per_day: parse_count("--wake-refill", &required("--wake-refill", refill)?)?,
    })
}

/// One line stating every effective value. The caller prints it once at start.
pub fn announce(facts: &HostFacts) -> String {
    let universes = facts
        .universes
        .iter()
        .map(|m| format!("{}={}", m.port, m.upstream))
        .collect::<Vec<_>>()
        .join(", ");
    let harnesses = facts
        .harnesses
        .iter()
        .map(|h| h.spec.clone())
        .collect::<Vec<_>>()
        .join(", ");
    format!(
        "chorux-ear: host — universes [{universes}] | harnesses [{harnesses}] | active {} | \
         horizon {} | wake burst {} refilling {}/day",
        human_duration(facts.active_window),
        human_duration(facts.horizon),
        facts.wake_burst,
        facts.wake_refill_per_day
    )
}

fn required(flag: &str, value: Option<String>) -> Result<String, String> {
    value.ok_or_else(|| format!("host: {flag} is required — no silent default"))
}

/// A duration is a whole number of seconds, minutes, hours or days, stated
/// with its unit (`5s`, `90m`, `2h`, `7d`). Anything else refuses, naming the
/// value it could not read.
pub fn parse_duration(value: &str) -> Result<Duration, String> {
    let v = value.trim();
    let (digits, unit) = match v.char_indices().find(|(_, c)| !c.is_ascii_digit()) {
        Some((i, _)) => (&v[..i], &v[i..]),
        None => (v, "s"),
    };
    let n: u64 = digits.parse().map_err(|_| {
        format!("host: duration '{value}' is not a number with a unit (5s, 90m, 2h, 7d)")
    })?;
    let secs = match unit {
        "s" => Some(n),
        "m" => n.checked_mul(60),
        "h" => n.checked_mul(3600),
        "d" => n.checked_mul(86400),
        other => {
            return Err(format!(
                "host: duration '{value}' has unit '{other}' — want s, m, h or d"
            ))
        }
    }
    .ok_or_else(|| format!("host: duration '{value}' overflows u64 seconds"))?;
    Ok(Duration::from_secs(secs))
}

fn parse_count(flag: &str, value: &str) -> Result<u32, String> {
    value
        .trim()
        .parse()
        .map_err(|_| format!("host: {flag} wants a whole number, got '{value}'"))
}

/// A harness is an adapter spec `kind:arg`, and the kind must be one the
/// registry knows — a host cannot declare a harness nothing can build.
fn parse_harness(spec: &str) -> Result<HarnessSpec, String> {
    let (kind, arg) = spec.split_once(':').ok_or_else(|| {
        format!(
            "host: harness '{spec}' is not <kind>:<arg> (kinds: {})",
            kinds()
        )
    })?;
    if kind.is_empty() || arg.trim().is_empty() {
        return Err(format!(
            "host: harness '{spec}' has an empty kind or argument (kinds: {})",
            kinds()
        ));
    }
    if !builders().iter().any(|(k, _)| *k == kind) {
        return Err(format!(
            "host: harness '{spec}': unknown kind '{kind}' (kinds: {})",
            kinds()
        ));
    }
    Ok(HarnessSpec {
        kind: kind.to_string(),
        arg: arg.to_string(),
        spec: spec.to_string(),
    })
}

fn kinds() -> String {
    builders()
        .iter()
        .map(|(k, _)| *k)
        .collect::<Vec<_>>()
        .join("|")
}

/// The duration as stated, when it is a whole number of the largest unit.
fn human_duration(d: Duration) -> String {
    let s = d.as_secs();
    if s % 86400 == 0 {
        format!("{}d", s / 86400)
    } else if s % 3600 == 0 {
        format!("{}h", s / 3600)
    } else if s % 60 == 0 {
        format!("{}m", s / 60)
    } else {
        format!("{s}s")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(v: &[&str]) -> Vec<String> {
        v.iter().map(|s| s.to_string()).collect()
    }

    fn good() -> Vec<String> {
        args(&[
            "--universe",
            "18099=http://127.0.0.1:8080",
            "--harness",
            "hook:cat",
            "--active-window",
            "1d",
            "--horizon",
            "7d",
            "--wake-burst",
            "30",
            "--wake-refill",
            "30",
        ])
    }

    #[test]
    fn universes_use_the_mouth_parser_and_a_bad_one_refuses() {
        let facts = parse_facts(&good()).expect("a complete host parses");
        assert_eq!(facts.universes.len(), 1);
        assert_eq!(facts.universes[0].port, 18099);
        assert_eq!(facts.universes[0].upstream, "http://127.0.0.1:8080");

        let mut bad = good();
        bad[1] = "not-a-mouth-spec".to_string();
        let err = parse_facts(&bad).expect_err("a malformed universe must refuse");
        assert!(
            err.contains("PORT=UPSTREAM_URL"),
            "names the wanted form: {err}"
        );
    }

    #[test]
    fn harness_specs_are_the_registry_form_and_unknown_kinds_refuse() {
        let facts = parse_facts(&good()).expect("a complete host parses");
        assert_eq!(facts.harnesses.len(), 1);
        assert_eq!(facts.harnesses[0].kind, "hook");
        assert_eq!(facts.harnesses[0].arg, "cat");

        let mut bad = good();
        bad[3] = "carrier-pigeon:coop".to_string();
        let err = parse_facts(&bad).expect_err("an unknown kind must refuse");
        assert!(err.contains("unknown kind"), "{err}");
        assert!(
            err.contains("hook"),
            "the refusal lists the kinds it knows: {err}"
        );

        let mut malformed = good();
        malformed[3] = "hook".to_string();
        let err = parse_facts(&malformed).expect_err("a spec without a kind must refuse");
        assert!(err.contains("<kind>:<arg>"), "{err}");
    }

    #[test]
    fn durations_parse_loud_and_a_bad_one_names_the_value() {
        assert_eq!(parse_duration("5s").unwrap(), Duration::from_secs(5));
        assert_eq!(parse_duration("90").unwrap(), Duration::from_secs(90));
        assert_eq!(parse_duration("90m").unwrap(), Duration::from_secs(5400));
        assert_eq!(parse_duration("2h").unwrap(), Duration::from_secs(7200));
        assert_eq!(parse_duration("7d").unwrap(), Duration::from_secs(604800));
        let err = parse_duration("fortnight").expect_err("a unit-less word must refuse");
        assert!(err.contains("fortnight"), "names the value: {err}");
        let err = parse_duration("5w").expect_err("an unknown unit must refuse");
        assert!(err.contains("'w'"), "names the unit: {err}");
    }

    #[test]
    fn an_active_window_longer_than_the_horizon_is_refused() {
        let mut bad = good();
        bad[7] = "30d".to_string(); // horizon
        bad[5] = "60d".to_string(); // active window
        let err = parse_facts(&bad).expect_err("active > horizon must refuse");
        assert!(err.contains("longer than horizon"), "{err}");
    }

    #[test]
    fn a_missing_fact_is_refused_never_defaulted() {
        for flag in [
            "--universe",
            "--harness",
            "--active-window",
            "--horizon",
            "--wake-burst",
            "--wake-refill",
        ] {
            let complete = good();
            let mut trimmed: Vec<String> = Vec::new();
            let mut i = 0;
            while i < complete.len() {
                if complete[i] == flag {
                    i += 2;
                    continue;
                }
                trimmed.push(complete[i].clone());
                i += 1;
            }
            let err = parse_facts(&trimmed)
                .expect_err("a host that declares no value for a fact must refuse");
            assert!(
                err.contains(flag) || err.contains("no --"),
                "{flag}: the refusal names what is missing: {err}"
            );
        }
    }

    #[test]
    fn the_announce_line_states_every_effective_value() {
        let facts = parse_facts(&good()).expect("a complete host parses");
        let line = announce(&facts);
        for needle in [
            "18099=http://127.0.0.1:8080",
            "hook:cat",
            "active 1d",
            "horizon 7d",
            "burst 30",
            "30/day",
        ] {
            assert!(
                line.contains(needle),
                "the announce line must state '{needle}': {line}"
            );
        }
        assert_eq!(line.lines().count(), 1, "one line, not several: {line}");
    }
}
