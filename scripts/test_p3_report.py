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

    def truth_fixture(self, root, reference_candidate, *, reference_started=False, automated="unknown", decision="unknown"):
        self.f.update(system_prompt=p.SYSTEM, user_prompt=p.USER, execution={}, harness={"sha256": "binary"})
        self.f["limits"]["max_tool_calls"] = 60
        repo = {"id": "miniflux", "roots": {"workspace": "workspace"}, "protected_paths": []}
        self.f["repositories"] = [repo]
        slot = "miniflux-01"
        directory = root / "run" / slot
        workspace = directory / "inputs/workspace"
        workspace.mkdir(parents=True)
        (workspace / "value.go").write_text("package synthetic\nconst Value = 1\n")
        config = p.request(self.f, repo, directory / "inputs", directory / "host", "2026-11-01T12:00:00Z")
        p.publish(directory / "request.json", config)
        (directory / "host").mkdir()
        p.publish(directory / "host/host.json", {"binary_sha256": "binary", "request": config})
        oracle = root / "reference" / slot
        oracle.mkdir(parents=True)
        ref = {"slot": slot, "truth": automated, "classification": "execution_resources_unknown", "reference_started": reference_started}
        if reference_candidate is not None:
            ref["candidate_inventory_sha256"] = r.value_sha(p.inventory(workspace)) if reference_candidate == "current" else reference_candidate
        p.publish(oracle / "result.json", ref)
        evidence = {"path": (oracle / "result.json").relative_to(root).as_posix(), "sha256": p.sha(oracle / "result.json")}
        review = {"slot": slot, "reference_result_sha256": evidence["sha256"],
                  "candidate_inventory_sha256": r.value_sha(p.inventory(workspace)), "reviewer_id": "independent-synthetic-review",
                  "evidence": [evidence], "decision": decision}
        return {slot: review}, {"slot": slot, "repository": "miniflux", "truth": "unknown", "reviewed": False, "errors": []}

    def test_missing_reference_digest_stays_unknown_and_reads_current_bound_review(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            reviews, row = self.truth_fixture(root, None, decision="pass")
            with patch.object(p, "ROOT", root), patch.object(r, "audit_child", return_value={"stopped": True}):
                r.verify_truth(self.f, "miniflux-01", root / "run", root / "reference", reviews, root / "report", row)
            self.assertTrue(row["reviewed"])
            self.assertEqual(row["truth"], "unknown")
            self.assertEqual(row["automated_truth"], "unknown")
            self.assertEqual(row["reference_candidate_binding"], "missing")
            self.assertIn("digest is missing", row["errors"][0])
            self.assertNotIn("differs", row["errors"][0])

    def test_changed_reference_digest_is_rejected_not_treated_as_missing(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            reviews, row = self.truth_fixture(root, "a" * 64)
            with patch.object(p, "ROOT", root), patch.object(r, "audit_child", return_value={"stopped": True}):
                with self.assertRaisesRegex(ValueError, "current candidate differs"):
                    r.verify_truth(self.f, "miniflux-01", root / "run", root / "reference", reviews, root / "report", row)
            self.assertFalse(row["reviewed"])

    def test_executed_or_conclusive_reference_cannot_omit_candidate_binding(self):
        for reference_started, truth in ((True, "unknown"), (False, "pass"), (False, "fail")):
            with self.subTest(started=reference_started, truth=truth), tempfile.TemporaryDirectory() as temp:
                root = Path(temp)
                reviews, row = self.truth_fixture(root, None, reference_started=reference_started, automated=truth)
                with patch.object(p, "ROOT", root), patch.object(r, "audit_child", return_value={"stopped": True}):
                    with self.assertRaisesRegex(ValueError, "digest is missing"):
                        r.verify_truth(self.f, "miniflux-01", root / "run", root / "reference", reviews, root / "report", row)

    def test_missing_reference_binding_does_not_relax_independent_review_binding(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            reviews, row = self.truth_fixture(root, None)
            reviews["miniflux-01"]["candidate_inventory_sha256"] = "b" * 64
            with patch.object(p, "ROOT", root), patch.object(r, "audit_child", return_value={"stopped": True}):
                with self.assertRaisesRegex(ValueError, "candidate review identity/evidence missing"):
                    r.verify_truth(self.f, "miniflux-01", root / "run", root / "reference", reviews, root / "report", row)
            self.assertFalse(row["reviewed"])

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
