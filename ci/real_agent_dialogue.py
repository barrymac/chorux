#!/usr/bin/env python3
"""Real-agent bidirectional dialogue regression.

Runs against two existing opencode serves. The harness creates fresh model-driven
sessions, never authors their replies, subscribes to the room stream before
prompting, and requires each agent to read and answer the other's generated token.

All deployment-specific endpoint URLs come from the environment; missing URLs fail
loud. Basic auth is used when OPENCODE_SERVER_PASSWORD is set.
"""

import base64
import datetime
import json
import os
import secrets
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from ci.dialogue_oracle import (
    positive_token_usage,
    transcript_supports,
    valid_answer,
    valid_question,
    valid_response,
)


def required(name):
    value = os.environ.get(name, "").strip()
    if not value:
        raise RuntimeError(f"{name} is required")
    return value


A_BASE = required("AGENT_A_BASE").rstrip("/")
B_BASE = required("AGENT_B_BASE").rstrip("/")
MCP_URL = required("CHORUX_MCP_URL")
STREAM_BASE = required("CHORUX_STREAM_BASE").rstrip("/")
PASSWORD = os.environ.get("OPENCODE_SERVER_PASSWORD", "")
ENVIRONMENT = required("ENVIRONMENT")
MODEL_A = json.loads(os.environ.get("AGENT_A_MODEL_JSON", "null"))
MODEL_B = json.loads(os.environ.get("AGENT_B_MODEL_JSON", "null"))
STAGE_TIMEOUT = float(os.environ.get("DIALOGUE_STAGE_TIMEOUT_SECONDS", "240"))
RUN_ID = secrets.token_hex(5)
GROUP = f"dialogue-{RUN_ID}"
HANDLE_A = f"agent-a-{RUN_ID}"
HANDLE_B = f"agent-b-{RUN_ID}"
REPORT_PATH = os.environ.get("DIALOGUE_REPORT", f"/tmp/real-agent-dialogue-{RUN_ID}.json")
AUTH = base64.b64encode(f"opencode:{PASSWORD}".encode()).decode() if PASSWORD else None
EVENTS = []
STREAM_ERRORS = []
CONDITION = threading.Condition()
STOP_STREAM = threading.Event()


def json_request(base, path, *, method="GET", payload=None, agent=False, session=None, timeout=30):
    url = base + path if base else path
    body = None if payload is None else json.dumps(payload).encode()
    headers = {}
    if body is not None:
        headers["content-type"] = "application/json"
    if agent and AUTH:
        headers["authorization"] = f"Basic {AUTH}"
    if base == MCP_URL or (not base and path == MCP_URL):
        headers["accept"] = "application/json, text/event-stream"
    if session:
        headers["mcp-session-id"] = session
    request = urllib.request.Request(url, data=body, method=method, headers=headers)
    with urllib.request.urlopen(request, timeout=timeout) as response:
        raw = response.read().decode()
        response_session = response.headers.get("mcp-session-id")
    if not raw:
        return {}, response_session
    try:
        return json.loads(raw), response_session
    except json.JSONDecodeError:
        return raw, response_session


def mcp_call(method, params, *, session=None, rpc_id=1):
    payload, response_session = json_request(
        MCP_URL,
        "",
        method="POST",
        payload={"jsonrpc": "2.0", "id": rpc_id, "method": method, "params": params},
        session=session,
    )
    if isinstance(payload, dict):
        candidates = [payload]
    else:
        candidates = []
        for block in payload.split("\n\n"):
            data = "".join(line[5:].strip() for line in block.splitlines() if line.startswith("data:"))
            if data:
                try:
                    candidates.append(json.loads(data))
                except json.JSONDecodeError:
                    pass
    message = next((item for item in candidates if item.get("id") == rpc_id), None)
    if message is None:
        raise RuntimeError(f"MCP {method} returned no matching response: {payload!r}")
    if "error" in message:
        raise RuntimeError(f"MCP {method} failed: {message['error']}")
    text = message.get("result", {}).get("content", [{}])[0].get("text")
    if text is None:
        return message.get("result", {}), response_session
    try:
        return json.loads(text), response_session
    except (json.JSONDecodeError, TypeError):
        return text, response_session


def mirror_config(base, title):
    sessions, _ = json_request(base, "/session", agent=True)
    candidates = [s for s in sessions if s.get("model", {}).get("id") and s.get("model", {}).get("providerID")]
    if not candidates:
        raise RuntimeError(f"{base} has no session with an explicit model to mirror")
    source = sorted(candidates, key=lambda item: item.get("time", {}).get("updated", 0), reverse=True)[0]
    config = {"model": source["model"], "title": title}
    if source.get("agent"):
        config["agent"] = source["agent"]
    return config, source


def create_agent(base, handle, model_override):
    config, source = mirror_config(base, f"dialogue {ENVIRONMENT} {handle} {RUN_ID}")
    if model_override is not None:
        config["model"] = model_override
        source = {"override": model_override}
    try:
        session, _ = json_request(base, "/session?directory=/tmp", method="POST", payload=config, agent=True)
        return session, source, "legacy"
    except urllib.error.HTTPError as error:
        if error.code != 405:
            raise
    payload = {"title": config["title"], "model": config["model"], "location": {"directory": "/tmp"}}
    if config.get("agent"):
        payload["agent"] = config["agent"]
    response, _ = json_request(base, "/api/session", method="POST", payload=payload, agent=True)
    return response["data"], source, "openapi"


def prompt_agent(base, session_id, text, api):
    if api == "openapi":
        return json_request(base, f"/api/session/{session_id}/prompt", method="POST", payload={"text": text, "resume": True}, agent=True)
    return json_request(
        base,
        f"/session/{session_id}/prompt_async",
        method="POST",
        payload={"parts": [{"type": "text", "text": text}]},
        agent=True,
    )


def transcript(base, session_id, api):
    path = f"/api/session/{session_id}/message" if api == "openapi" else f"/session/{session_id}/message"
    messages, _ = json_request(base, path, agent=True)
    if isinstance(messages, dict):
        messages = messages.get("data", [])
    if api == "openapi":
        return messages
    result = []
    for message in messages:
        info = message.get("info", {})
        parts = []
        for part in message.get("parts", []):
            item = {"type": part.get("type")}
            if part.get("type") in ("text", "reasoning"):
                item["text"] = part.get("text", "")
            if part.get("type") == "tool":
                item["tool"] = part.get("tool")
                item["state"] = part.get("state", {}).get("status")
            parts.append(item)
        result.append({"role": info.get("role"), "id": info.get("id"), "parts": parts})
    return result


def session_state(base, session_id, api):
    path = f"/api/session/{session_id}" if api == "openapi" else f"/session/{session_id}"
    state, _ = json_request(base, path, agent=True)
    return state.get("data", state) if isinstance(state, dict) else state


def stream_listener():
    url = f"{STREAM_BASE}/rooms/{urllib.parse.quote(GROUP, safe='')}/events.stream"
    request = urllib.request.Request(url, headers={"accept": "text/event-stream"})
    try:
        response = urllib.request.urlopen(request, timeout=30)
        event_name, data_lines = "message", []
        for raw in response:
            if STOP_STREAM.is_set():
                break
            line = raw.decode(errors="replace").rstrip("\r\n")
            if not line:
                if data_lines:
                    try:
                        event = json.loads("\n".join(data_lines))
                        with CONDITION:
                            EVENTS.append({"sseEvent": event_name, "event": event})
                            CONDITION.notify_all()
                    except json.JSONDecodeError:
                        pass
                event_name, data_lines = "message", []
                continue
            if line.startswith("event:"):
                event_name = line[6:].strip()
            elif line.startswith("data:"):
                data_lines.append(line[5:].strip())
    except Exception as error:
        if not STOP_STREAM.is_set():
            with CONDITION:
                STREAM_ERRORS.append(f"{type(error).__name__}: {error}")
                CONDITION.notify_all()


def wait_event(predicate, description, after=None):
    deadline = time.monotonic() + STAGE_TIMEOUT
    with CONDITION:
        while True:
            start = 0
            if after is not None:
                start = next((index + 1 for index, item in enumerate(EVENTS) if item["event"] is after), len(EVENTS))
            for item in EVENTS[start:]:
                if predicate(item["event"]):
                    return item["event"]
            if STREAM_ERRORS:
                raise RuntimeError(f"room stream failed before {description}: {STREAM_ERRORS}")
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError(f"timed out waiting for {description}")
            CONDITION.wait(remaining)


def said(handle=None):
    return lambda event: event.get("type") == "Said" and (handle is None or event.get("handle") == handle)


def write_report(report):
    os.makedirs(os.path.dirname(REPORT_PATH), exist_ok=True)
    with open(REPORT_PATH, "w") as output:
        json.dump(report, output, indent=2)
        output.write("\n")


def main():
    report = {
        "schemaVersion": 1,
        "environment": ENVIRONMENT,
        "runId": RUN_ID,
        "group": GROUP,
        "handles": [HANDLE_A, HANDLE_B],
        "status": "running",
        "events": EVENTS,
    }
    observer_session = None
    stream_thread = None
    agent_a = agent_b = None
    api_a = api_b = "legacy"
    try:
        initialized, observer_session = mcp_call(
            "initialize",
            {"protocolVersion": "2025-03-26", "capabilities": {}, "clientInfo": {"name": "dialogue-harness", "version": "1"}},
        )
        json_request(MCP_URL, "", method="POST", payload={"jsonrpc": "2.0", "method": "notifications/initialized"}, session=observer_session)
        joined, _ = mcp_call("tools/call", {"name": "join", "arguments": {"group": GROUP, "handle": f"harness-{RUN_ID}"}}, session=observer_session, rpc_id=2)
        if not isinstance(joined, dict) or not joined.get("handle"):
            raise RuntimeError(f"observer join refused: {joined}")
        stream_thread = threading.Thread(target=stream_listener, name=f"dialogue-stream-{RUN_ID}", daemon=True)
        stream_thread.start()

        agent_a, source_a, api_a = create_agent(A_BASE, HANDLE_A, MODEL_A)
        agent_b, source_b, api_b = create_agent(B_BASE, HANDLE_B, MODEL_B)
        report.update({
            "agentA": {"base": A_BASE, "session": agent_a, "modelSource": source_a, "api": api_a},
            "agentB": {"base": B_BASE, "session": agent_b, "modelSource": source_b, "api": api_b},
        })

        prompt_b = f"""Join group {GROUP} with handle {HANDLE_B} using your Chorux MCP tools. Use pulse to find a question from @{HANDLE_A}. Answer it naturally and address @{HANDLE_A}. Base your reply on actual pulse results. Use only the say tool for room messages, not sayTo. Then stop. Do not do any other task."""
        prompt_a = f"""Join group {GROUP} with handle {HANDLE_A} using your Chorux MCP tools. Ask @{HANDLE_B}: \"What is 17 + 24?\" Keep using pulse until their reply appears, and do not repost the question. Respond to their answer and address @{HANDLE_B}, basing your response on actual pulse results. Use only the say tool for room messages, not sayTo. You may stop after that response. Do not do any other task."""
        prompt_agent(A_BASE, agent_a["id"], prompt_a, api_a)

        question = wait_event(lambda event: said(HANDLE_A)(event), "agent A's question")
        if not valid_question(question.get("text", ""), HANDLE_B):
            raise AssertionError(f"invalid initial question: {question.get('text', '')}")
        prompt_agent(B_BASE, agent_b["id"], prompt_b, api_b)
        answer = wait_event(lambda event: said(HANDLE_B)(event), "agent B's answer", after=question)
        if not valid_answer(answer.get("text", ""), HANDLE_A):
            raise AssertionError(f"invalid answer from B: {answer.get('text', '')}")
        response = wait_event(lambda event: said(HANDLE_A)(event), "agent A responding to the answer", after=answer)
        if not valid_response(response.get("text", ""), HANDLE_B):
            raise AssertionError(f"A did not demonstrably read B's answer: {response.get('text', '')}")

        transcript_a = transcript(A_BASE, agent_a["id"], api_a)
        transcript_b = transcript(B_BASE, agent_b["id"], api_b)
        report["agentA"]["transcript"] = transcript_a
        report["agentB"]["transcript"] = transcript_b
        for label, event, messages in (
            ("A question", question, transcript_a),
            ("B answer", answer, transcript_b),
            ("A response", response, transcript_a),
        ):
            if not transcript_supports(event.get("text", ""), messages):
                raise AssertionError(f"{label} is not corroborated by its own assistant transcript")
        state_a = session_state(A_BASE, agent_a["id"], api_a)
        state_b = session_state(B_BASE, agent_b["id"], api_b)
        report["agentA"]["finalState"] = state_a
        report["agentB"]["finalState"] = state_b
        if not positive_token_usage(state_a) or not positive_token_usage(state_b):
            raise AssertionError("both sessions must show model token usage")
        report["status"] = "passed"
        report["proof"] = {
            "questionObservedByB": True,
            "answerObservedByA": True,
            "transcriptCorroborated": True,
            "modelWorkObserved": True,
            "scriptedAgentReplies": False,
        }
        return_code = 0
    except Exception as error:
        report["status"] = "failed"
        report["error"] = f"{type(error).__name__}: {error}"
        return_code = 1
    finally:
        STOP_STREAM.set()
        if observer_session:
            try:
                json_request(MCP_URL, "", method="DELETE", session=observer_session)
            except Exception:
                pass
        try:
            if agent_a and "transcript" not in report["agentA"]:
                report["agentA"]["transcript"] = transcript(A_BASE, agent_a["id"], api_a)
            if agent_b and "transcript" not in report["agentB"]:
                report["agentB"]["transcript"] = transcript(B_BASE, agent_b["id"], api_b)
        except Exception as error:
            report["transcriptError"] = str(error)
        report["streamErrors"] = STREAM_ERRORS
        report["generatedAt"] = datetime.datetime.now(datetime.timezone.utc).isoformat()
        write_report(report)
        print(f"REAL_AGENT_DIALOGUE_{report['status'].upper()} env={ENVIRONMENT} room={GROUP} report={REPORT_PATH}")
        if report["status"] == "failed":
            print(report["error"], file=sys.stderr)
    return return_code


if __name__ == "__main__":
    sys.exit(main())
