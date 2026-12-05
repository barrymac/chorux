import json
from pathlib import Path
import sys
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from ci.real_agent_dialogue_runner import parse_environments


def environment(name="dev"):
    return {
        "name": name,
        "namespace": "test-namespace",
        "pod": "test-pod",
        "agentABase": "http://127.0.0.1:4096",
        "agentBBase": "http://agent-b:4096",
        "choruxMcpUrl": "http://chorux:8080/mcp",
        "choruxStreamBase": "http://chorux:8080",
        "agentAModel": {"id": "model-a", "providerID": "provider-a"},
        "agentBModel": {"id": "model-b", "providerID": "provider-b"},
    }


class RunnerConfigTest(unittest.TestCase):
    def test_valid_explicit_environments(self):
        entries = parse_environments(json.dumps([environment(), environment("stable")]))
        self.assertEqual([entry["name"] for entry in entries], ["dev", "stable"])
        self.assertEqual(entries[1]["agentBModel"]["providerID"], "provider-b")

    def test_empty_and_malformed_config_fails_loud(self):
        for raw in ("", "not-json", "[]", "{}"):
            with self.subTest(raw=raw):
                with self.assertRaises(ValueError):
                    parse_environments(raw)

    def test_missing_required_field_fails_loud(self):
        entry = environment()
        del entry["choruxMcpUrl"]
        with self.assertRaisesRegex(ValueError, "choruxMcpUrl"):
            parse_environments(json.dumps([entry]))

    def test_duplicate_names_and_bad_urls_fail(self):
        with self.assertRaisesRegex(ValueError, "duplicate"):
            parse_environments(json.dumps([environment(), environment()]))
        entry = environment()
        entry["agentABase"] = "http://user:secret@example.invalid"
        with self.assertRaisesRegex(ValueError, "user info"):
            parse_environments(json.dumps([entry]))

    def test_models_require_explicit_provider_and_id(self):
        entry = environment()
        entry["agentAModel"] = {"id": "model-a"}
        with self.assertRaisesRegex(ValueError, "providerID"):
            parse_environments(json.dumps([entry]))


if __name__ == "__main__":
    unittest.main()
