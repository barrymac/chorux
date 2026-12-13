#!/usr/bin/env bash
# Static half of battery 5e8a1c42 (gates P5–P13): checks the battery's own files.
# Usage: battery-static.sh [--battery-dir DIR] [--patterns FILE]
#                          [--mutation-controls FILE] [--no-self-test]
# Exit: 0 OK · 1 violation · 64 usage · 66 unreadable · 69 no python3.
set -euo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
battery_dir="$here"
patterns="$here/../../ci/security-scan.sh"
controls="$here/mutations.jsonl"
self_test=1

while [ $# -gt 0 ]; do
  case "$1" in
    --battery-dir) battery_dir="$2"; shift 2 ;;
    --patterns) patterns="$2"; shift 2 ;;
    --mutation-controls) controls="$2"; shift 2 ;;
    --no-self-test) self_test=0; shift ;;
    -h|--help) sed -n '2,5p' "$0"; exit 0 ;;
    *) echo "battery-static: unknown argument: $1" >&2; exit 64 ;;
  esac
done

[ -r "$patterns" ] || { echo "FAIL pattern source unreadable: $patterns — ci/security-scan.sh is the single source of truth for leak classes" >&2; exit 66; }
command -v python3 >/dev/null 2>&1 || { echo "FAIL python3 not found on PATH — the checker cannot run" >&2; exit 69; }
if [ "$self_test" -eq 1 ]; then
  set -- "$battery_dir" "$patterns" "$controls"
else
  set -- "$battery_dir" "$patterns"
fi

set +e
PYTHONDONTWRITEBYTECODE=1 python3 - "$@" <<'PY'
import json
import os
import re
import sys

battery_dir, patterns_path = sys.argv[1], sys.argv[2]
controls_path = sys.argv[3] if len(sys.argv) > 3 else None
EM, EN = "\u2014", "\u2013"
GATE_FIELDS = {"id", "name", "observable", "oracle"}
BATTERY_FIELDS = {"battery", "subject", "status", "cards", "design", "generic_only", "static_half", "gates"}
PLACEHOLDERS = {"tbd", "todo", "fixme", "xxx", "none", "null", "nil", "empty", "placeholder",
                "minimal", "ok", "okay", "done", "na", "todo", "tba"}
POSIX = {"[[:space:]]": r"\s", "[[:digit:]]": r"\d", "[[:alpha:]]": "[A-Za-z]",
         "[[:alnum:]]": "[A-Za-z0-9]", "[[:upper:]]": "[A-Z]", "[[:lower:]]": "[a-z]",
         "[[:xdigit:]]": "[0-9A-Fa-f]"}
failures = []


def fail(msg):
    failures.append(msg)


def compile_ci(pattern):
    for k, v in POSIX.items():
        pattern = pattern.replace(k, v)
    return re.compile(pattern)


def ci_patterns(path):
    """The leak classes, read from the scanner's own `scan <class> '<regex>'` table.

    The class label is carried through so a finding names the same class the CI
    scan would report; the patterns are never restated here, so the two
    cannot drift.
    """
    with open(path, encoding="utf-8") as fh:
        lines = fh.read().splitlines()
    out = []
    for l in lines:
        m = CI_SCAN_RX.match(l)
        if not m:
            continue
        raw = m.group(3)
        if m.group(2) == '"':
            raw = raw.replace('\\"', '"')
        out.append(("%s:%s" % (m.group(1), raw), compile_ci(raw)))
    return out or None


CONTRACT = "P5 P6 P7 P8 P8b P9 P10 P11 P12 P13 S1 S2 S3".split()
CI_SCAN_RX = re.compile(r"^\s*scan\s+(\S+)\s+(['\"])(.*)\2\s*$")

PATTERNS = ci_patterns(patterns_path)
if not PATTERNS:
    print("FAIL cannot read any `scan <class> '<pattern>'` line from %s — the leak rule would "
          "pass vacuously" % patterns_path)
    sys.exit(1)
if not CONTRACT:
    print("FAIL the gate contract is empty — the gate-set pin would pass vacuously")
    sys.exit(1)

DOCS_RX = re.compile(r"docs/\S*")
WORD_RX = re.compile(r"[a-z0-9]{3,}")
BARE_LEAK_RX = re.compile(
    r"https?://|(?:\d{1,3}\.){3}\d{1,3}|\.(?:svc|cluster|local|internal)\b|/(?:home|Users)/[a-z]",
    re.IGNORECASE)


def leaks(text, docs_citation_ok):
    """Environment-specific literals, judged by the CI pattern set plus the bare shapes
    the camera cannot see: a URL, an RFC1918 address, an internal DNS suffix or a
    home path. A bare shape fails whether or not the line also cites docs/, so a
    citation can excuse the docs reference it names, never the literal beside it.
    """
    hits = []
    for n, line in enumerate(text.splitlines(), 1):
        body = DOCS_RX.sub(" ", line) if docs_citation_ok else line
        for raw, rx in PATTERNS:
            if rx.search(body):
                hits.append("line %d: /%s/" % (n, raw))
        if BARE_LEAK_RX.search(body):
            hits.append("line %d: bare environment literal %r"
                        % (n, BARE_LEAK_RX.search(body).group(0)))
    return hits


def words(text):
    return set(WORD_RX.findall(text.lower())) - PLACEHOLDERS


def frozen(obj):
    if isinstance(obj, dict):
        return tuple(sorted((k, frozen(v)) for k, v in obj.items()))
    if isinstance(obj, list):
        return tuple(frozen(v) for v in obj)
    return obj


HEADING_RX = re.compile(r"^#{1,6}\s")
SECTION_RX = re.compile(r"^###\s+(\S+)\s+[%s%s-]\s+\S" % (EM, EN))
OBS_RX = re.compile(r"^\s*[-*]\s+\*\*Observable:\*\*\s*(\S.*)$")
ORA_RX = re.compile(r"^\s*[-*]\s+\*\*Oracle:\*\*\s*(\S.*)$")


def md_sections(lines):
    heads = [i for i, l in enumerate(lines) if HEADING_RX.match(l)]
    sections, repeated, order = {}, [], []
    for pos, i in enumerate(heads):
        m = SECTION_RX.match(lines[i])
        if not m:
            continue
        gid = m.group(1)
        end = heads[pos + 1] if pos + 1 < len(heads) else len(lines)
        if gid in sections:
            repeated.append(gid)
        sections[gid] = lines[i + 1:end]
        order.append(gid)
    return sections, repeated, order


def section_facts(body):
    obs = [m.group(1).strip() for m in map(OBS_RX.match, body) if m]
    ora = [m.group(1).strip() for m in map(ORA_RX.match, body) if m]
    return obs, ora


def check_gates(doc):
    out = []
    for field in ("battery", "subject", "design"):
        v = doc.get(field)
        if not isinstance(v, str) or not v.strip():
            out.append("battery-level %r is missing, empty or not a string" % field)
    # status is optional (a battery may omit it), but when present it is the
    # pre-registered/run state read by reviewers: it must state something.
    if "status" in doc:
        v = doc["status"]
        if not isinstance(v, str) or not v.strip():
            out.append("battery-level 'status' is empty or not a string")
    unknown = sorted(set(doc) - BATTERY_FIELDS)
    if unknown:
        out.append("battery carries field(s) this checker does not read: %s" % ", ".join(unknown))
    gates = doc.get("gates")
    if not isinstance(gates, list) or not gates:
        return out + ["gates is not a non-empty list — a battery with no gates proves nothing"]
    ids, seen, claims = [], {}, {}
    for n, g in enumerate(gates):
        if not isinstance(g, dict):
            out.append("gate #%d is not an object" % (n + 1))
            continue
        gid = g.get("id")
        if not isinstance(gid, str) or not gid.strip():
            out.append("gate #%d has no id" % (n + 1))
            continue
        ids.append(gid)
        seen[gid] = seen.get(gid, 0) + 1
        unknown = sorted(set(g) - GATE_FIELDS)
        if unknown:
            out.append("gate %s carries field(s) this checker does not read: %s"
                       % (gid, ", ".join(unknown)))
        for field in ("name", "observable", "oracle"):
            v = g.get(field)
            if not isinstance(v, str) or not v.strip():
                out.append("gate %s: %r is missing, empty or not a string" % (gid, field))
        oracle = g.get("oracle")
        if isinstance(oracle, str):
            w = words(oracle)
            claims[gid] = w
            if oracle.strip() and not w:
                out.append("gate %s: oracle is a placeholder, not a claim" % gid)
    dup = sorted(k for k, v in seen.items() if v > 1)
    if dup:
        out.append("duplicate gate ids: %s" % ", ".join(dup))
    for gid in sorted(set(CONTRACT) - set(ids)):
        out.append("contracted gate %s is missing from the .battery.json — the gate list shrank"
                   % gid)
    for gid in sorted(set(ids) - set(CONTRACT)):
        out.append("gate %s is not in the battery's %d-gate contract — an undeclared gate "
                   "cannot be reviewed" % (gid, len(CONTRACT)))
    for gid, w in sorted(claims.items()):
        if not w:
            continue
        twin = [o for o, ow in claims.items() if o != gid and ow and ow <= w]
        if twin:
            out.append("gate %s: oracle reuses gate %s's claim — a shared stub is not a verdict"
                       % (gid, twin[0]))
    return out


def check_sections(doc, md_text):
    out = []
    gates = doc.get("gates") if isinstance(doc, dict) else None
    gates = [g for g in gates if isinstance(g, dict)] if isinstance(gates, list) else []
    by_id = {g.get("id"): g for g in gates}
    ids = [g.get("id") for g in gates if isinstance(g.get("id"), str)]
    sections, repeated, order = md_sections(md_text.split("\n"))
    if repeated:
        out.append("more than one .md section for: %s" % ", ".join(sorted(set(repeated))))
    for gid in sorted(set(ids) - set(sections)):
        out.append("gate %s has no '### %s %s ...' section in the .md" % (gid, gid, EM))
    for gid in sorted(set(sections) - set(ids)):
        out.append("orphan .md section %s has no gate in the .battery.json" % gid)
    held = 0
    for gid in order:
        obs, ora = section_facts(sections[gid])
        gate = by_id.get(gid, {})
        if not obs:
            out.append("section %s lacks a non-empty '- **Observable:**'" % gid)
        elif gate:
            want = words(str(gate.get("observable", ""))) | {gid.lower()}
            if not want:
                out.append("gate %s: its observable field is a placeholder, not an observation"
                           % gid)
            elif not (words(" ".join(obs)) & want):
                out.append("section %s: its Observable shares nothing with the gate's observable "
                           "field — the two files describe different gates" % gid)
        if not ora:
            out.append("section %s lacks a non-empty '- **Oracle:**'" % gid)
        else:
            held += 1
            if gate:
                want = words(str(gate.get("oracle", ""))) | {gid.lower()}
                if want and not (words(" ".join(ora)) & want):
                    out.append("section %s: its Oracle shares nothing with the gate's oracle "
                               "field — the two files describe different verdicts" % gid)
    if order and not held:
        out.append("no gate section carries an Oracle — the battery states no verdict")
    return out


def check_battery(json_text, md_text, declared=None):
    try:
        doc = json.loads(json_text)
    except json.JSONDecodeError as e:
        return ["battery JSON does not parse: %s" % e]
    if not isinstance(doc, dict):
        return ["battery JSON is not an object"]
    frozen_before = frozen(doc)
    out = check_gates(doc)
    if declared is not None:
        shape, known = declared
        if tuple(sorted(doc)) != shape:
            out.append("battery JSON declares a different field set than the battery's own")
        gate_ids = {g.get("id") for g in doc.get("gates") or [] if isinstance(g, dict)}
        extra = sorted(str(x) for x in gate_ids - known)
        if extra:
            out.append("gate(s) %s appeared in the JSON that the battery never declared"
                       % ", ".join(extra))
    out.extend(check_sections(doc, md_text))
    for name, text, docs_ok in ((".md", md_text, True), (".json", json_text, False)):
        for hit in leaks(text, docs_ok):
            out.append("%s carries an environment specific: %s" % (name, hit))
    if frozen(json.loads(json_text)) != frozen_before:
        out.append("battery JSON changed while it was being checked")
    return out


def load(dirpath):
    md = sorted(n for n in os.listdir(dirpath) if n.endswith(".md"))
    js = sorted(n for n in os.listdir(dirpath) if n.endswith(".battery.json"))
    if len(md) != 1 or len(js) != 1:
        return None
    with open(os.path.join(dirpath, js[0]), encoding="utf-8") as fh:
        j = fh.read()
    with open(os.path.join(dirpath, md[0]), encoding="utf-8") as fh:
        m = fh.read()
    return j, m


loaded = load(battery_dir)
if loaded is None:
    print("FAIL expected exactly one .md and one .battery.json under %s" % battery_dir)
    sys.exit(1)
json_text, md_text = loaded
declared = None
try:
    doc = json.loads(json_text)
    if isinstance(doc, dict) and isinstance(doc.get("gates"), list):
        declared = (tuple(sorted(doc)),
                    {g.get("id") for g in doc["gates"] if isinstance(g, dict)})
except json.JSONDecodeError:
    declared = None
failures.extend(check_battery(json_text, md_text, declared))

controls = 0
if controls_path and not failures:
    base = (json_text, md_text)
    try:
        with open(controls_path, encoding="utf-8") as fh:
            corpus = [json.loads(l) for l in fh if l.strip()]
    except (OSError, json.JSONDecodeError) as e:
        corpus = []
        fail("mutation controls unreadable (%s): %s" % (controls_path, e))
    for c in corpus:
        controls += 1
        tgt = 0 if c["target"] == "json" else 1
        src = base[tgt]
        pos = src.find(c["find"])
        if pos < 0:
            fail("CONTROL %s (%s): its find text is gone from the battery, so the mutation no "
                 "longer applies — the control is stale and proves nothing" % (c["id"], c["claim"]))
            continue
        mutated = list(base)
        mutated[tgt] = src[:pos] + c["replace"] + src[pos + len(c["find"]):]
        got = check_battery(mutated[0], mutated[1], declared)
        if not any(c["expect"] in h for h in got):
            fail("CONTROL %s (%s): the mutation PASSED the rules silently — the rule it guards "
                 "has stopped firing" % (c["id"], c["claim"]))
    if not controls:
        fail("no mutation controls ran — the self-test was vacuous")

if failures:
    for x in failures:
        print("FAIL " + x)
    print("BATTERY-STATIC FAIL %s %d violation(s)" % (EM, len(failures)))
    sys.exit(1)

n = len(json.loads(json_text)["gates"])
tail = ", %d mutation controls fired" % controls if controls_path else ""
print("BATTERY-STATIC OK %s %d gates, shapes complete, tree generic%s" % (EM, n, tail))
PY
rc=$?
set -e
exit "$rc"
