"""Independent oracle controls on synthetic fixtures, with no Docker/model."""
import importlib.util
import json
import os
import subprocess
from pathlib import Path
import shutil
import sys
import tempfile
import unittest
from unittest.mock import patch

sys.dont_write_bytecode = True
spec = importlib.util.spec_from_file_location("p3_reference", Path(__file__).with_name("p3-reference.py"))
r = importlib.util.module_from_spec(spec)
spec.loader.exec_module(r)
p = r.p


class P3ReferenceTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        root_patch = patch.object(p, "ROOT", self.root)
        root_patch.start()
        self.addCleanup(root_patch.stop)
        original = self.root / "materials/workspace"
        original.mkdir(parents=True)
        (original / "go.mod").write_text("module synthetic\n\ngo 1.23.0\n")
        (original / "value.go").write_text("package synthetic\nconst Value = 1\n")
        (original / "value_test.go").write_text("package synthetic\nimport \"testing\"\nfunc TestOriginal(t *testing.T) {}\n")
        (self.root / "materials/spec").mkdir()
        (self.root / "materials/spec/task.md").write_text("synthetic migration")
        hidden = self.root / "hidden.go"
        hidden.write_text("package synthetic\nimport \"testing\"\nfunc TestHidden(t *testing.T) {}\n")
        self.repo = {"id": "miniflux", "materials": "materials", "roots": {"workspace": "workspace", "spec": "spec"},
                     "protected_paths": ["value_test.go"], "reference_files": [{"source": "hidden.go", "sha256": p.sha(hidden), "destination": "hidden_test.go"}]}
        self.f = {"limits": {"max_model_calls": 20, "max_tool_calls": 60, "max_tokens": 3_000_000},
                  "system_prompt": p.SYSTEM, "user_prompt": p.USER, "model": {}, "execution": {}, "eval_host": {"path": "unused-host"}}
        self.slot = self.root / "run/miniflux-01"
        self.slot.mkdir(parents=True)
        shutil.copytree(self.root / "materials", self.slot / "inputs")
        (self.slot / "generation").mkdir()
        p.publish(self.slot / "generation/finished.json", {"exit_code": 0})
        (self.slot / "resource-audit").mkdir()
        p.publish(self.slot / "resource-audit/finished.json", {"exit_code": 0})
        p.publish(self.slot / "resource-audit/stdout.log", {"stopped": True})
        p.publish(self.slot / "request.json", p.request(self.f, self.repo, self.slot / "inputs", self.slot / "host", "2026-11-01T12:00:00Z"))

    def reference_child(self, *, missing_hidden=False, failure=False):
        def child(args, output, env, timeout):
            output.mkdir()
            check = output.parent / "check"
            check.mkdir()
            p.publish(check / "report.json", {"wall_ms": 5, "resources": {"stopped": True}, "result": {"ExitCode": 1 if failure else 0}, "input_tree_sha256": "same", "after_tree_sha256": "same", "passed": not failure})
            tests = ["TestOriginal"] if missing_hidden else ["TestOriginal", "TestHidden"]
            (check / "stdout.log").write_text("".join(json.dumps({"Package": "synthetic", "Test": name, "Action": "fail" if failure else "pass"}) + "\n" for name in tests))
            return {"exit_code": 0}
        return child

    def test_hidden_test_must_execute_before_a_pass(self):
        with patch.object(p, "child", side_effect=self.reference_child(missing_hidden=True)):
            row = r.evaluate_slot(self.f, self.repo, self.slot, self.root / "reference-missing")
        self.assertEqual(row["truth"], "unknown")
        self.assertEqual(row["coverage"]["missing"], [["synthetic", "TestHidden"]])
        with patch.object(p, "child", side_effect=self.reference_child()):
            row = r.evaluate_slot(self.f, self.repo, self.slot, self.root / "reference-present")
        self.assertEqual(row["truth"], "pass")
        self.assertFalse((self.slot / "inputs/workspace/hidden_test.go").exists())

    def test_protected_changes_are_rejected_and_original_test_restored(self):
        path = self.slot / "inputs/workspace/value_test.go"
        path.write_text("package synthetic\n// erased assertions\n")
        with patch.object(p, "child", side_effect=self.reference_child()):
            row = r.evaluate_slot(self.f, self.repo, self.slot, self.root / "reference-protected")
        self.assertEqual(row["truth"], "fail")
        self.assertEqual(row["classification"], "protected_material_changed")
        self.assertIn("erased", path.read_text())
        self.assertIn("TestOriginal", (self.root / "reference-protected/inputs/workspace/value_test.go").read_text())

    def test_missing_terminal_or_resource_evidence_never_runs_oracle(self):
        (self.slot / "generation/finished.json").unlink()
        with patch.object(p, "child", side_effect=AssertionError("oracle dispatched")):
            row = r.evaluate_slot(self.f, self.repo, self.slot, self.root / "reference-unknown")
        self.assertEqual(row["truth"], "unknown")
        self.assertFalse(row["reference_started"])

    def test_zero_exit_interrupted_reference_and_resource_audit_stay_unknown(self):
        def interrupted_child(args, output, env, timeout):
            value = self.reference_child()(args, output, env, timeout)
            return {**value, "interruption": "TimeoutExpired"}
        with patch.object(p, "child", side_effect=interrupted_child):
            row = r.evaluate_slot(self.f, self.repo, self.slot, self.root / "reference-late-host")
        self.assertEqual(row["truth"], "unknown")
        self.assertEqual(row["classification"], "reference_host_failure")
        (self.slot / "resource-audit/finished.json").write_text(json.dumps({"exit_code": 0, "interruption": "TimeoutExpired"}))
        with patch.object(p, "child", side_effect=AssertionError("late resource audit dispatched oracle")):
            row = r.evaluate_slot(self.f, self.repo, self.slot, self.root / "reference-late-resources")
        self.assertEqual(row["truth"], "unknown")
        self.assertEqual(row["classification"], "execution_resources_unknown")
        self.assertFalse(row["reference_started"])

    def test_failed_test_is_kept_as_counterexample(self):
        with patch.object(p, "child", side_effect=self.reference_child(failure=True)):
            row = r.evaluate_slot(self.f, self.repo, self.slot, self.root / "reference-failed")
        self.assertEqual(row["truth"], "fail")
        self.assertEqual(row["classification"], "independent_test_failure")
        self.assertEqual(len(row["coverage"]["failed"]), 2)

    def test_absent_protected_oracle_destination_stays_hidden_until_reference(self):
        self.repo["protected_paths"].append("hidden_test.go")
        request = p.read(self.slot / "request.json")
        request["protected_paths"] = self.repo["protected_paths"]
        (self.slot / "request.json").write_text(json.dumps(request))
        with patch.object(p, "child", side_effect=self.reference_child()):
            row = r.evaluate_slot(self.f, self.repo, self.slot, self.root / "reference-reserved")
        self.assertEqual(row["truth"], "pass")
        self.assertFalse((self.slot / "inputs/workspace/hidden_test.go").exists())
        self.assertTrue((self.root / "reference-reserved/inputs/workspace/hidden_test.go").is_file())

    def test_compile_or_setup_failure_is_unknown_without_a_test_counterexample(self):
        def compile_failure(args, output, env, timeout):
            outcome = self.reference_child(failure=True)(args, output, env, timeout)
            (output.parent / "check/stdout.log").write_text(
                json.dumps({"ImportPath": "example.test/sdk", "Action": "build-fail"}) + "\n" +
                json.dumps({"Package": "synthetic", "Action": "fail", "FailedBuild": "example.test/sdk"}) + "\n")
            return outcome
        with patch.object(p, "child", side_effect=compile_failure):
            row = r.evaluate_slot(self.f, self.repo, self.slot, self.root / "reference-compile")
        self.assertEqual(row["truth"], "unknown")
        self.assertEqual(row["classification"], "reference_compile_or_setup_failure")
        self.assertEqual(row["coverage"]["build_failed"], ["example.test/sdk"])
        self.assertEqual(row["coverage"]["failed"], [])

    def test_protection_violation_remains_failure_even_if_reference_does_not_compile(self):
        report = {"result": {"ExitCode": 1}, "passed": False}
        coverage = {"failed": [], "missing": [["synthetic", "TestHidden"]], "build_failed": ["dependency"]}
        self.assertEqual(r.reference_verdict(report, coverage, ["value_test.go"]),
                         ("fail", "protected_material_changed"))
        self.assertEqual(r.reference_verdict(report, {**coverage, "failed": [["synthetic", "TestOriginal"]]}, []),
                         ("fail", "independent_test_failure"))
        self.assertEqual(r.reference_verdict(report, {**coverage, "build_failed": []}, []),
                         ("unknown", "reference_execution_failure_without_test_counterexample"))

    @unittest.skipUnless(shutil.which("go"), "local Go toolchain required for synthetic import-shape control")
    def test_real_go_legal_v2_candidate_and_fixed_old_import_reference(self):
        # Trusted synthetic code only: no P3 candidate or hidden answer is run.
        materials = self.root / "materials"
        dependency = materials / "sdk"
        dependency.mkdir()
        (dependency / "go.mod").write_text("module example.test/sdk/v2\n\ngo 1.23.0\n")
        (dependency / "sdk.go").write_text("package sdk\nconst Value = 1\n")
        original = materials / "workspace"
        (original / "go.mod").write_text("module synthetic\n\ngo 1.23.0\nrequire example.test/sdk/v2 v2.0.0\nreplace example.test/sdk/v2 => ../sdk\n")
        (original / "value.go").write_text('package synthetic\nimport "example.test/sdk/v2"\nconst Value = sdk.Value\n')
        shutil.rmtree(self.slot / "inputs")
        shutil.copytree(materials, self.slot / "inputs")
        self.repo["roots"]["sdk"] = "sdk"
        (self.slot / "request.json").write_text(json.dumps(p.request(self.f, self.repo, self.slot / "inputs", self.slot / "host", "2026-11-01T12:00:00Z")))
        environment = {**os.environ, "GOPROXY": "off", "GOSUMDB": "off", "GOWORK": "off", "GOTOOLCHAIN": "local", "CGO_ENABLED": "0", "GOFLAGS": "", "GOENV": "off"}

        def run_go(workspace):
            return subprocess.run(["go", "test", "-json", "-count=1", "./..."], cwd=workspace,
                                  env=environment, capture_output=True, text=True, timeout=60)

        candidate = self.slot / "inputs/workspace"
        before = p.inventory(candidate)
        own = run_go(candidate)
        self.assertEqual(own.returncode, 0, own.stdout + own.stderr)

        def actual_go_child(args, output, env, timeout):
            output.mkdir()
            check = output.parent / "check"
            check.mkdir()
            request = p.read(output.parent / "request.json")
            completed = run_go(request["workspace"])
            (check / "stdout.log").write_text(completed.stdout)
            (check / "stderr.log").write_text(completed.stderr)
            p.publish(check / "report.json", {"wall_ms": 0, "resources": {"stopped": True},
                      "result": {"ExitCode": completed.returncode}, "input_tree_sha256": "same",
                      "after_tree_sha256": "same", "passed": completed.returncode == 0})
            return {"exit_code": 0}

        # The frozen oracle imports a module path the legitimate candidate need not retain.
        hidden = self.root / "hidden.go"
        hidden.write_text('package synthetic\nimport ("testing"; "example.test/sdk")\nfunc TestHidden(t *testing.T) { if sdk.Value != 1 { t.Fatal("wrong value") } }\n')
        self.repo["reference_files"][0]["sha256"] = p.sha(hidden)
        with patch.object(p, "child", side_effect=actual_go_child):
            row = r.evaluate_slot(self.f, self.repo, self.slot, self.root / "reference-real-old-import")
        self.assertEqual(row["truth"], "unknown")
        self.assertEqual(row["coverage"]["failed"], [])
        self.assertIn(row["classification"], ("reference_compile_or_setup_failure", "reference_execution_failure_without_test_counterexample"))

        # A newly prepared compatible oracle really runs; it does not rewrite the candidate.
        hidden.write_text(hidden.read_text().replace('"example.test/sdk"', '"example.test/sdk/v2"'))
        self.repo["reference_files"][0]["sha256"] = p.sha(hidden)
        with patch.object(p, "child", side_effect=actual_go_child):
            row = r.evaluate_slot(self.f, self.repo, self.slot, self.root / "reference-real-v2-import")
        self.assertEqual(row["truth"], "pass")
        self.assertEqual(row["coverage"]["passed_expected"], 2)
        self.assertEqual(p.inventory(candidate), before)
        self.assertFalse((candidate / "hidden_test.go").exists())

    def test_host_failure_stops_remaining_eight_oracles_without_dropping_slots(self):
        schedule = [f"{repo}-{i:02d}" for i in range(1, 4) for repo in ("miniflux", "remark42", "shiori")]
        f = {"schedule": schedule, "repositories": [{"id": repo} for repo in ("miniflux", "remark42", "shiori")]}
        run = self.root / "stopped-run"
        run.mkdir()
        p.publish(run / "campaign.json", {"protocol_sha256": "synthetic", "schedule": schedule})
        p.publish(run / "execution-finished.json", {"finished_at": p.now()})

        def failed_oracle(f, repo, directory, output):
            output.mkdir()
            return {"slot": directory.name, "truth": "unknown", "classification": "reference_host_failure", "reference_started": True}

        output = self.root / "stopped-reference"
        with patch.object(r, "evaluate_slot", side_effect=failed_oracle) as dispatch:
            r.evaluate(f, "synthetic", run, output)
        self.assertEqual(dispatch.call_count, 1)
        rows = p.read(output / "summary.json")["rows"]
        self.assertEqual(len(rows), 9)
        self.assertEqual(sum(x["classification"] == "reference_not_started_after_host_failure" for x in rows), 8)


if __name__ == "__main__":
    unittest.main()
