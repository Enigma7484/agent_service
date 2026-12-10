import json
import os
import unittest
from unittest.mock import patch
from urllib.error import HTTPError

from core.enrichment import enrich_subscriptions, gemini_models


class GeminiFallbackTest(unittest.TestCase):
    subscriptions = [{"merchant": "Sample merchant", "avg_amount": 15}]
    classification = json.dumps({
        "results": [{"id": 0, "category": "Streaming", "description": "Video streaming."}],
    })

    def test_replaces_the_previous_default_with_the_low_latency_defaults(self):
        with patch.dict(os.environ, {"GEMINI_MODEL": "models/gemini-3.5-flash"}, clear=True):
            self.assertEqual(gemini_models(), ["gemini-3.1-flash-lite", "gemini-3.5-flash-lite"])

    def test_tries_second_model_on_timeout_or_rate_limit(self):
        for error in (
            TimeoutError(),
            HTTPError("https://example.test", 429, "Rate limited", {}, None),
        ):
            with self.subTest(error=type(error).__name__):
                with patch.dict(os.environ, {"GEMINI_API_KEY": "test-key"}, clear=True):
                    with patch("core.enrichment.gemini_output", side_effect=[error, self.classification]) as generate:
                        result = enrich_subscriptions(self.subscriptions)

                models = [call.args[1] for call in generate.call_args_list]
                self.assertEqual(models, ["gemini-3.1-flash-lite", "gemini-3.5-flash-lite"])
                self.assertEqual(result["enrichment_provider"], "gemini")
                self.assertEqual(result["enrichment_model"], "gemini-3.5-flash-lite")
                self.assertEqual(result["subscriptions"][0]["avg_amount"], 15)
                self.assertEqual(result["warnings"], [])

    def test_retries_one_transient_failure_after_trying_the_alternate_model(self):
        unavailable = HTTPError("https://example.test", 503, "Unavailable", {}, None)
        with patch.dict(os.environ, {"GEMINI_API_KEY": "test-key"}, clear=True):
            with patch("core.enrichment.sleep") as backoff:
                with patch("core.enrichment.gemini_output", side_effect=[unavailable, TimeoutError(), self.classification]) as generate:
                    result = enrich_subscriptions(self.subscriptions)

        models = [call.args[1] for call in generate.call_args_list]
        self.assertEqual(models, ["gemini-3.1-flash-lite", "gemini-3.5-flash-lite", "gemini-3.1-flash-lite"])
        backoff.assert_called_once_with(1)
        self.assertEqual(result["enrichment_model"], "gemini-3.1-flash-lite")
        self.assertEqual(result["warnings"], [])
