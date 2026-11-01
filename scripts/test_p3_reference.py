"""Independent oracle controls on synthetic fixtures, with no Docker/model."""
import importlib.util
import json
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

    def test_failed_test_is_kept_as_counterexample(self):
        with patch.object(p, "child", side_effect=self.reference_child(failure=True)):
            row = r.evaluate_slot(self.f, self.repo, self.slot, self.root / "reference-failed")
        self.assertEqual(row["truth"], "fail")
        self.assertEqual(row["classification"], "independent_test_or_compile_failure")
        self.assertEqual(len(row["coverage"]["failed"]), 2)


if __name__ == "__main__":
    unittest.main()
