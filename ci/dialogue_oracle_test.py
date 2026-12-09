import unittest
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from ci.dialogue_oracle import (
    addressed,
    assistant_entries,
    positive_token_usage,
    transcript_supports,
    valid_answer,
    valid_question,
    valid_response,
)


class DialogueOracleTest(unittest.TestCase):
    def test_question_requires_exact_addressee(self):
        self.assertTrue(valid_question("@agent-b What is 17 + 24?", "agent-b"))
        self.assertFalse(valid_question("@agent-b-other What is 17 + 24?", "agent-b"))
        self.assertFalse(valid_question("What is 17 + 24?", "agent-b"))

    def test_answer_rejects_wrong_and_embedded_numbers(self):
        self.assertTrue(valid_answer("@agent-a The answer is 41.", "agent-a"))
        for text in ("@agent-a 42", "@agent-a 141", "@agent-a 41x", "@agent-a not 41", "@agent-a I don't think it is 41", "@agent-a 41 is incorrect", "41"):
            with self.subTest(text=text):
                self.assertFalse(valid_answer(text, "agent-a"))

    def test_response_requires_answer_and_exact_handle(self):
        self.assertTrue(valid_response("@agent-b Yes, 41 is right", "agent-b"))
        self.assertFalse(valid_response("@agent-b Yes, 42 is right", "agent-b"))
        self.assertFalse(valid_response("@agent-b-other 41", "agent-b"))

    def test_transcript_requires_assistant_provenance_and_exact_text(self):
        text = "@agent-a The answer is 41."
        assistant = [{"type": "assistant", "payload": {"text": text}}]
        user_only = [{"type": "user", "text": text}]
        self.assertTrue(transcript_supports(text, assistant))
        self.assertFalse(transcript_supports(text, user_only))
        self.assertFalse(transcript_supports("different", assistant))
        self.assertEqual(len(assistant_entries(assistant + user_only)), 1)

    def test_transcript_matches_unescaped_content_values(self):
        text = '@agent-a The answer is "41"\\\nnext line'
        assistant = [{"type": "assistant", "content": [{"type": "text", "text": text}]}]
        self.assertTrue(transcript_supports(text, assistant))
        self.assertFalse(transcript_supports("different", assistant))

    def test_token_usage_requires_model_work(self):
        self.assertTrue(positive_token_usage({"tokens": {"output": 1}}))
        self.assertTrue(positive_token_usage({"tokens": {"reasoning": 1}}))
        self.assertFalse(positive_token_usage({"tokens": {"input": 100, "output": 0}}))
        self.assertFalse(positive_token_usage({}))


if __name__ == "__main__":
    unittest.main()
