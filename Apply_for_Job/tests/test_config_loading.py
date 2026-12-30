"""Amap key resolution and the Gemini provider request shape (offline)."""
import json
import os
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

from src.utils import Amap
from src.chat_bot import llm


class TestAmapKey(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        root = Path(self.tmp.name)
        self.key_file = root / "config" / "amapkey.json"
        self.key_file.parent.mkdir()
        self.patches = [
            mock.patch.object(Amap, "_PROJECT_ROOT", root),  # no project .env here
            mock.patch.object(Amap, "_KEY_FILE", self.key_file),
        ]
        for p in self.patches:
            p.start()
        Amap._load_key.cache_clear()

    def tearDown(self):
        for p in self.patches:
            p.stop()
        Amap._load_key.cache_clear()
        self.tmp.cleanup()

    def _env(self, **values):
        env = {k: v for k, v in os.environ.items() if k != "AMAP_KEY"}
        env.update(values)
        return mock.patch.dict(os.environ, env, clear=True)

    def test_env_var_wins(self):
        self.key_file.write_text(json.dumps({"key": "file-key"}), encoding="utf-8")
        with self._env(AMAP_KEY="env-key"):
            self.assertEqual(Amap._load_key(), "env-key")

    def test_legacy_file_fallback(self):
        self.key_file.write_text(json.dumps({"key": "file-key"}), encoding="utf-8")
        with self._env():
            self.assertEqual(Amap._load_key(), "file-key")

    def test_placeholder_is_not_a_key(self):
        self.key_file.write_text(json.dumps({"key": "替换此处"}), encoding="utf-8")
        with self._env(), self.assertRaises(ValueError):
            Amap._load_key()

    def test_missing_everywhere(self):
        with self._env(), self.assertRaises(ValueError):
            Amap._load_key()


class _Recorder:
    def __init__(self, **kwargs):
        self.__dict__.update(kwargs)


class TestGeminiProvider(unittest.TestCase):
    def test_request_shape(self):
        calls = {}

        def generate_content(**kwargs):
            calls.update(kwargs)
            return SimpleNamespace(text="  好的  ")

        provider = llm._GeminiProvider.__new__(llm._GeminiProvider)  # skip SDK import
        provider.model = "gemini-test"
        provider._client = SimpleNamespace(models=SimpleNamespace(generate_content=generate_content))
        provider._types = SimpleNamespace(
            Content=_Recorder, GenerateContentConfig=_Recorder,
            Part=SimpleNamespace(from_text=lambda text: _Recorder(text=text)),
        )
        out = provider.chat("sys", [
            {"role": "user", "content": "q1"},
            {"role": "assistant", "content": "a1"},
            {"role": "user", "content": "q2"},
        ], max_tokens=64, temperature=0.3)

        self.assertEqual(out, "好的")
        self.assertEqual(calls["model"], "gemini-test")
        self.assertEqual([c.role for c in calls["contents"]], ["user", "model", "user"])
        self.assertEqual(calls["contents"][1].parts[0].text, "a1")
        cfg = calls["config"]
        self.assertEqual((cfg.system_instruction, cfg.max_output_tokens, cfg.temperature), ("sys", 64, 0.3))

    def test_default_models(self):
        self.assertEqual(llm._DEFAULTS["deepseek"], "deepseek-flash")
        self.assertEqual(llm._DEFAULTS["gemini"], "gemini-3.1-flash-lite")


if __name__ == "__main__":
    unittest.main()
