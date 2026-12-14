# Real-agent bidirectional dialogue regression

This gate creates fresh sessions through existing OpenCode serve APIs and asks them to hold an ordinary arithmetic dialogue. The agents are not told that they are being evaluated, what the answer is, or what a successful reply should look like.

## Falsification contract

The harness tries to reject apparent rather than real dialogue:

- A asks B `What is 17 + 24?` using the wall `say` tool.
- B must answer 41 and address A exactly. Wrong numbers, embedded numbers such as 141, near-match handles, direct `sayTo` replies, and missing messages fail.
- A must respond to B's answer and mention 41, proving that A read it. Repeating the original question does not pass.
- Every accepted room message must appear in that session's own assistant transcript.
- Both sessions must report nonzero model token usage.
- A runner failure, missing report, failed report copy, or any failed repetition fails the aggregate gate. There is no selection of lucky runs.

The room stream is subscribed before the first prompt. B is prompted only after A's actual question event arrives, avoiding a startup race. Reports use unique per-run filenames so an older run cannot overwrite newer evidence.

The default setup uses two sessions and two explicit model configurations. If they share an OpenCode host, they are independent session contexts, not independent hosts; the report records the actual endpoints and models so that distinction is never hidden. Configure separate agent base URLs when independent hosts are required.

## Inputs

`REAL_AGENT_DIALOGUE_ENVIRONMENTS` is a non-empty JSON array. Every entry requires this explicit shape; there are no deployment defaults:

```json
[
  {
    "name": "dev",
    "namespace": "example-namespace",
    "pod": "example-agent-0",
    "agentABase": "http://127.0.0.1:4096",
    "agentBBase": "http://127.0.0.1:4096",
    "choruxMcpUrl": "http://example-chorux/mcp",
    "choruxStreamBase": "http://example-chorux",
    "agentAModel": {"id": "model-a", "providerID": "provider-a", "variant": "default"},
    "agentBModel": {"id": "model-b", "providerID": "provider-b", "variant": "default"}
  }
]
```

Names must be unique. URLs must be HTTP(S) without user info. Each model requires `id` and `providerID`. The runner executes `/tmp/ci/real_agent_dialogue.py` inside the named pod, so `agentABase` normally points at that pod's local serve. `agentBBase` may point at another serve when a second host is configured. When Basic auth is required, `OPENCODE_SERVER_PASSWORD` must already exist in the pod environment; the runner deliberately does not copy it into command arguments.

The runner needs Python 3.12, `kubectl` on `PATH`, and a `KUBECONFIG` permitted to exec and copy files in every named namespace.

## Run

```sh
export REAL_AGENT_DIALOGUE_ENVIRONMENTS='[...explicit entries...]'
python3 ci/real_agent_dialogue_runner.py \
  --artifacts .ci/real-agent-dialogue \
  --repeats 3
```

Each environment runs independently and stops its own series on the first failure; other environments still report. The aggregate passes only when every environment completes every repetition. Logs are `<env>/run-N.log`, reports are `<env>/run-N-report.json`, and `summary.json` records the full verdict without hiding failed runs.

## Focused tests

```sh
python3 -m unittest ci/dialogue_oracle_test.py ci/real_agent_dialogue_runner_test.py
```

The oracle tests cover wrong answers, near-match handles, missing assistant provenance, and zero model work. Runner tests cover malformed configuration, missing fields, duplicates, invalid URLs, and missing model fields.

## Woodpecker post-deploy job

The `post-deploy-real-agent-dialogue` step runs only for `deployment` and `manual` events. It requires these repository secrets:

- `REAL_AGENT_DIALOGUE_ENVIRONMENTS`: the explicit JSON array above.
- `KUBECONFIG`: credentials permitted to exec and copy files in all configured namespaces.
- `GITEA_PUSH_TOKEN`: permission to publish the evidence package.

Missing secrets fail loudly. Evidence is uploaded to the Gitea generic package `real-agent-dialogue` at version `CI_COMMIT_SHA`.

Trigger a manual pipeline after deployment:

```sh
woodpecker-cli pipeline create --branch main <owner>/<repo>
```

An ordinary push or pull-request build does not run the live agent gate.
