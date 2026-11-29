"""Unit tests for the OpenCode-Go ⇄ Gemini adapter (scripts/opencode_go_proxy.py)."""
import importlib.util
import json
import os
import sys
import unittest

_REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
_spec = importlib.util.spec_from_file_location(
    "opencode_go_proxy", os.path.join(_REPO, "scripts", "opencode_go_proxy.py"))
proxy = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(proxy)


class TestGeminiAdapter(unittest.TestCase):
    def test_request_translation(self):
        req = {
            "systemInstruction": {"parts": [{"text": "be brief"}]},
            "contents": [
                {"role": "user", "parts": [{"text": "hi"}]},
                {"role": "model", "parts": [{"text": "hello"}]},
                {"role": "user", "parts": [{"text": "again"}]},
            ],
            "generationConfig": {"maxOutputTokens": 16, "temperature": 0.2},
            "tools": [{"functionDeclarations": [
                {"name": "get_time", "description": "clock", "parameters": {"type": "object"}}]}],
        }
        out = proxy.gemini_to_openai(req)
        self.assertEqual(out["messages"][0], {"role": "system", "content": "be brief"})
        self.assertEqual(out["messages"][1], {"role": "user", "content": "hi"})
        self.assertEqual(out["messages"][2], {"role": "assistant", "content": "hello"})
        self.assertEqual(out["max_tokens"], 16)
        self.assertEqual(out["temperature"], 0.2)
        self.assertEqual(out["tools"][0]["function"]["name"], "get_time")

    def test_response_translation_text(self):
        oa = {"choices": [{"message": {"role": "assistant", "content": "HELLO"},
                           "finish_reason": "stop"}],
              "usage": {"prompt_tokens": 3, "completion_tokens": 1, "total_tokens": 4}}
        g = proxy.openai_to_gemini(oa, "deepseek-v4.1-flash")
        self.assertEqual(g["candidates"][0]["content"]["parts"][0]["text"], "HELLO")
        self.assertEqual(g["candidates"][0]["finishReason"], "STOP")
        self.assertEqual(g["usageMetadata"]["totalTokenCount"], 4)

    def test_response_translation_tool_call(self):
        oa = {"choices": [{"message": {"role": "assistant", "content": None,
                                       "tool_calls": [{"id": "1", "type": "function",
                                                       "function": {"name": "get_time",
                                                                    "arguments": "{\"tz\":\"UTC\"}"}}]},
                           "finish_reason": "tool_calls"}]}
        g = proxy.openai_to_gemini(oa, "m")
        part = g["candidates"][0]["content"]["parts"][0]
        self.assertEqual(part["functionCall"]["name"], "get_time")
        self.assertEqual(part["functionCall"]["args"]["tz"], "UTC")

    def test_models_endpoint_payload(self):
        # the model name agy validates against customModelsConfig
        self.assertEqual(proxy.FALLBACK_MODEL, "deepseek-v4.1-flash")


if __name__ == "__main__":
    unittest.main()
