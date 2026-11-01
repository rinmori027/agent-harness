"""Independent accounting controls; no network, Docker or real model usage."""
import copy
import importlib.util
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

sys.dont_write_bytecode = True
spec = importlib.util.spec_from_file_location("p3_report", Path(__file__).with_name("p3-report.py"))
r = importlib.util.module_from_spec(spec)
spec.loader.exec_module(r)
p = r.p


class P3ReportTests(unittest.TestCase):
    def setUp(self):
        self.f = {"model": {"name": "deepseek-flash", "endpoint": "https://api.deepseek.com/chat/completions", "max_tokens": 2048},
                  "model_context_tokens": 1000, "model_metadata_sha256": "a" * 64,
                  "limits": {"max_model_calls": 20, "max_tokens": 3_000_000},
                  "spending": {"peak_input_per_million_usd": "0.30", "peak_output_per_million_usd": "1.20", "requested_usd": "33"}}
        limits = {"max_calls": 20, "max_tokens": 3_000_000}
        total = {"calls": 2, "known_tokens": 10, "reserved_tokens": 0, "unknown_tokens": 3048}
        self.ledger = {"schema_version": 1, "campaign_id": "synthetic-campaign", "revision": 5,
                       "profile": {"provider": "deepseek", "endpoint": self.f["model"]["endpoint"], "model": "deepseek-flash", "context_tokens": 1000,
                                   "max_output_tokens": 2048, "source_sha256": "a" * 64, "verified_at": "2026-11-01T10:00:00Z"},
                       "limits": limits, "totals": total, "targets": {"task": {"limits": limits, "run_id": "run-1", "totals": total}}, "calls": [], "rejections": []}
        for i, state in enumerate(("settled", "unknown"), 1):
            call = {"id": f"call-{i}", "target_id": "task", "run_id": "run-1", "input_sha256": "b" * 64, "reserved_tokens": 3048, "state": state,
                    "outcome": "reply" if state == "settled" else "model_error", "created_at": "2026-11-01T10:00:01Z", "updated_at": "2026-11-01T10:00:02Z"}
            if state == "settled":
                call["usage"] = {"InputTokens": 8, "OutputTokens": 2, "TotalTokens": 10}
            self.ledger["calls"].append(call)

    def test_known_usage_and_conservative_occupancy_are_separate(self):
        result = r.budget(self.ledger, self.f)
        self.assertEqual(result["calls"], 2)
        self.assertEqual(result["known_tokens"], 10)
        self.assertEqual(result["unknown_tokens"], 3048)
        self.assertEqual(result["known_peak_estimate_usd"], "0.0000048")
        self.assertEqual(result["unsettled_peak_upper_usd"], "0.0036576")

    def test_duplicate_call_or_lost_occupancy_is_not_accepted(self):
        ledger = copy.deepcopy(self.ledger)
        ledger["calls"][1]["id"] = "call-1"
        with self.assertRaises(Exception):
            r.budget(ledger, self.f)
        ledger = copy.deepcopy(self.ledger)
        ledger["totals"]["unknown_tokens"] = 0
        with self.assertRaises(Exception):
            r.budget(ledger, self.f)
        ledger = copy.deepcopy(self.ledger)
        ledger["profile"]["source_sha256"] = "c" * 64
        with self.assertRaisesRegex(ValueError, "model profile differs"):
            r.budget(ledger, self.f)

    def test_absent_ledger_stays_unknown_instead_of_zero(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            (root / "run/miniflux-01").mkdir(parents=True)
            row = r.outcome(self.f, "miniflux-01", root / "run", root / "reference", {}, root / "report")
            self.assertIsNone(row["budget"])
            self.assertEqual(row["execution"], "unknown")

    def test_nine_observed_nonstarts_preserve_denominator_and_na(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            run, reference, output = root / "run", root / "reference", root / "report"
            run.mkdir()
            reference.mkdir()
            self.f.update(schedule=[f"{repo}-{i:02d}" for i in range(1, 4) for repo in ("miniflux", "remark42", "shiori")], repositories=[])
            p.publish(run / "authorization.json", {"authorized": True, "protocol_sha256": "synthetic", "model": "deepseek-flash", "authorized_usd": "33", "user_answer": "synthetic test only"})
            p.publish(run / "campaign.json", {"protocol_sha256": "synthetic", "schedule": self.f["schedule"], "authorization_sha256": p.sha(run / "authorization.json")})
            p.publish(run / "execution-finished.json", {"finished_at": p.now()})
            p.publish(reference / "campaign.json", {"protocol_sha256": "synthetic", "generation_campaign_sha256": p.sha(run / "campaign.json")})
            for slot in self.f["schedule"]:
                (run / slot).mkdir()
                p.publish(run / slot / "not-started.json", {"reason": "synthetic metadata drift", "kind": "campaign_stopped"})
            summary = r.report(self.f, "synthetic", run, reference, None, output)
            self.assertEqual(summary["scheduled"], 9)
            self.assertEqual(summary["truth_unknown"], 9)
            self.assertEqual(summary["confirmed_automatic_success"], 0)
            self.assertEqual(summary["budget"]["calls"], 0)
            self.assertIsNone(summary["budget"]["invoice_usd"])
            self.assertIn("N/A: zero denominator", (output / "REPORT.md").read_text())


if __name__ == "__main__":
    unittest.main()
