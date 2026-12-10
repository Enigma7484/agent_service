import json
import os
import unittest
from io import BytesIO
from unittest.mock import patch
from urllib.error import HTTPError

from core.enrichment import enrich_subscriptions, gemini_error_status, gemini_interactions_output, gemini_models


class GeminiFallbackTest(unittest.TestCase):
    subscriptions = [{"merchant": "Sample merchant", "avg_amount": 15}]
    classification = json.dumps({
        "results": [{"id": 0, "category": "Streaming", "description": "Video streaming."}],
    })

    def test_replaces_the_previous_default_with_the_low_latency_defaults(self):
        with patch.dict(os.environ, {"GEMINI_MODEL": "models/gemini-3.5-flash"}, clear=True):
            self.assertEqual(gemini_models(), ["gemini-3.5-flash-lite", "gemini-2.5-flash-lite"])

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
                self.assertEqual(models, ["gemini-3.5-flash-lite", "gemini-2.5-flash-lite"])
                self.assertEqual(result["enrichment_provider"], "gemini")
                self.assertEqual(result["enrichment_model"], "gemini-2.5-flash-lite")
                self.assertEqual(result["enrichment_endpoint"], "generateContent")
                self.assertEqual(result["subscriptions"][0]["avg_amount"], 15)
                self.assertEqual(result["warnings"], [])

    @patch.dict(os.environ, {"GEMINI_API_KEY": "test-key"}, clear=True)
    @patch("core.enrichment.sleep")
    @patch("core.enrichment.gemini_output")
    @patch("core.enrichment.gemini_interactions_output")
    def test_falls_back_to_interactions_after_generate_content_fails(self, interactions, generate, backoff):
        unavailable = HTTPError("https://example.test", 503, "Unavailable", {}, None)
        generate.side_effect = [unavailable, TimeoutError()]
        interactions.return_value = self.classification
        result = enrich_subscriptions(self.subscriptions)

        self.assertEqual([call.args[1] for call in generate.call_args_list], gemini_models())
        self.assertEqual(interactions.call_args.args[1], "gemini-3.8-flash")
        self.assertEqual(interactions.call_count, 1)
        backoff.assert_called_once_with(1)
        self.assertEqual(result["enrichment_model"], "gemini-3.8-flash")
        self.assertEqual(result["enrichment_endpoint"], "interactions")
        self.assertEqual(result["warnings"], [])

    def test_reports_only_the_machine_readable_gemini_error_status(self):
        payload = BytesIO(b'{"error":{"status":"UNAVAILABLE","message":"provider details"}}')
        error = HTTPError("https://example.test", 503, "Unavailable", {}, payload)
        self.assertEqual(gemini_error_status(error), "UNAVAILABLE")

    @patch("core.enrichment.urllib.request.urlopen")
    def test_interactions_extracts_only_model_output_and_disables_storage(self, urlopen):
        urlopen.return_value = BytesIO(json.dumps({
            "status": "completed",
            "steps": [
                {"type": "thought", "content": [{"type": "text", "text": "Ignore this."}]},
                {"type": "model_output", "content": [{"type": "text", "text": self.classification}]},
            ],
        }).encode())

        result = gemini_interactions_output("Sample prompt", "gemini-3.8-flash", "test-key", 10)
        self.assertEqual(result, self.classification)
        request = urlopen.call_args.args[0]
        self.assertTrue(request.full_url.endswith("/v1beta/interactions"))
        self.assertEqual(request.get_header("Api-revision"), "2026-05-20")
        body = json.loads(request.data)
        self.assertIs(body["store"], False)
        self.assertEqual(body["response_format"]["mime_type"], "application/json")
