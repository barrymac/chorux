#!/usr/bin/env python3
import argparse
import concurrent.futures
import datetime
import json
import os
from pathlib import Path
import re
import subprocess
import sys


def parse_environments(raw):
    try:
        entries = json.loads(raw)
    except json.JSONDecodeError as error:
        raise ValueError("REAL_AGENT_DIALOGUE_ENVIRONMENTS must be valid JSON") from error
    if not isinstance(entries, list) or not entries:
        raise ValueError("REAL_AGENT_DIALOGUE_ENVIRONMENTS must be a non-empty array")
    names = set()
    required = ("name", "namespace", "pod", "agentABase", "agentBBase", "choruxMcpUrl", "choruxStreamBase", "agentAModel", "agentBModel")
    for entry in entries:
        if not isinstance(entry, dict):
            raise ValueError("each environment must be an object")
        missing = [key for key in required if key not in entry]
        if missing:
            raise ValueError(f"environment is missing required fields: {missing}")
        name = entry["name"]
        if not isinstance(name, str) or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_-]{0,31}", name):
            raise ValueError(f"invalid environment name: {name!r}")
        if name in names:
            raise ValueError(f"duplicate environment name: {name}")
        names.add(name)
        for key in ("namespace", "pod"):
            if not isinstance(entry[key], str) or not entry[key].strip():
                raise ValueError(f"{name}.{key} must be non-empty")
        for key in ("agentABase", "agentBBase", "choruxMcpUrl", "choruxStreamBase"):
            value = entry[key]
            if not isinstance(value, str) or not value.startswith(("http://", "https://")) or "@" in value:
                raise ValueError(f"{name}.{key} must be an HTTP(S) URL without user info")
        for key in ("agentAModel", "agentBModel"):
            model = entry[key]
            if not isinstance(model, dict) or not model.get("id") or not model.get("providerID"):
                raise ValueError(f"{name}.{key} requires id and providerID")
    return entries


def run_command(args, timeout, log_path=None):
    result = subprocess.run(args, text=True, capture_output=True, timeout=timeout, check=False)
    output = result.stdout + result.stderr
    if log_path:
        log_path.write_text(output)
    return result.returncode, output


def run_environment(entry, artifact_root, repeats, timeout):
    name = entry["name"]
    destination = artifact_root / name
    destination.mkdir(parents=True, exist_ok=True)
    source = Path(__file__).resolve().parent
    setup = ["kubectl", "-n", entry["namespace"], "exec", entry["pod"], "--", "mkdir", "-p", "/tmp/ci"]
    code, output = run_command(setup, 60)
    if code:
        raise RuntimeError(f"{name}: failed to create /tmp/ci: {output}")
    for filename in ("__init__.py", "dialogue_oracle.py", "real_agent_dialogue.py"):
        code, output = run_command(["kubectl", "-n", entry["namespace"], "cp", str(source / filename), f"{entry['pod']}:/tmp/ci/{filename}"], 60)
        if code:
            raise RuntimeError(f"{name}: failed to stage {filename}: {output}")
    runs = []
    for index in range(1, repeats + 1):
        env = os.environ.copy()
        env.update({
            "AGENT_A_BASE": entry["agentABase"],
            "AGENT_B_BASE": entry["agentBBase"],
            "CHORUX_MCP_URL": entry["choruxMcpUrl"],
            "CHORUX_STREAM_BASE": entry["choruxStreamBase"],
            "ENVIRONMENT": name,
            "AGENT_A_MODEL_JSON": json.dumps(entry["agentAModel"], separators=(",", ":")),
            "AGENT_B_MODEL_JSON": json.dumps(entry["agentBModel"], separators=(",", ":")),
        })
        args = ["kubectl", "-n", entry["namespace"], "exec", "-i", entry["pod"], "--request-timeout=30s", "--", "env"]
        args += [f"{key}={value}" for key, value in env.items() if key in {
            "AGENT_A_BASE", "AGENT_B_BASE", "CHORUX_MCP_URL", "CHORUX_STREAM_BASE", "ENVIRONMENT",
            "AGENT_A_MODEL_JSON", "AGENT_B_MODEL_JSON", "DIALOGUE_STAGE_TIMEOUT_SECONDS",
        }]
        args += ["python3", "/tmp/ci/real_agent_dialogue.py"]
        log_path = destination / f"run-{index}.log"
        code, output = run_command(args, timeout, log_path)
        match = re.search(r"report=(/\S+)", output)
        remote_report = match.group(1) if match else None
        local_report = destination / f"run-{index}-report.json"
        copied = False
        if remote_report:
            copy_code, copy_output = run_command(["kubectl", "-n", entry["namespace"], "cp", f"{entry['pod']}:{remote_report}", str(local_report)], 60)
            copied = copy_code == 0 and local_report.is_file()
            if not copied:
                log_path.write_text(log_path.read_text() + f"\nREPORT_COPY_FAILED: {copy_output}\n")
        status = "passed" if code == 0 and "REAL_AGENT_DIALOGUE_PASSED" in output and copied else "failed"
        runs.append({"run": index, "status": status, "remoteReport": remote_report, "reportCopied": copied, "log": str(log_path), "report": str(local_report) if copied else None})
        if status != "passed":
            break
    return {"name": name, "status": "passed" if len(runs) == repeats and all(run["status"] == "passed" for run in runs) else "failed", "runs": runs}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--artifacts", required=True)
    parser.add_argument("--repeats", type=int, default=3)
    parser.add_argument("--timeout", type=int, default=1200)
    args = parser.parse_args()
    if args.repeats < 1:
        raise ValueError("--repeats must be positive")
    entries = parse_environments(os.environ.get("REAL_AGENT_DIALOGUE_ENVIRONMENTS", ""))
    artifact_root = Path(args.artifacts)
    artifact_root.mkdir(parents=True, exist_ok=True)
    results = []
    with concurrent.futures.ThreadPoolExecutor(max_workers=len(entries)) as executor:
        futures = {executor.submit(run_environment, entry, artifact_root, args.repeats, args.timeout): entry for entry in entries}
        for future in concurrent.futures.as_completed(futures):
            entry = futures[future]
            try:
                result = future.result()
            except Exception as error:
                result = {"name": entry["name"], "status": "failed", "error": f"{type(error).__name__}: {error}", "runs": []}
            results.append(result)
            print(f"REAL_AGENT_DIALOGUE_ENV_{result['status'].upper()} {result['name']}", flush=True)
    results.sort(key=lambda result: result["name"])
    summary = {
        "schemaVersion": 1,
        "generatedAt": datetime.datetime.now(datetime.timezone.utc).isoformat(),
        "requiredRepeats": args.repeats,
        "status": "passed" if all(result["status"] == "passed" for result in results) else "failed",
        "environments": results,
    }
    (artifact_root / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")
    print(f"REAL_AGENT_DIALOGUE_{summary['status'].upper()} summary={artifact_root / 'summary.json'}", flush=True)
    return 0 if summary["status"] == "passed" else 1


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Exception as error:
        print(f"REAL_AGENT_DIALOGUE_RUNNER_ERROR {type(error).__name__}: {error}", file=sys.stderr)
        sys.exit(2)
