"""Synthetic driver controls; never call provider metadata or generation APIs."""
import importlib.util
import hashlib
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch, Mock

sys.dont_write_bytecode = True
spec = importlib.util.spec_from_file_location("p3_run", Path(__file__).with_name("p3-run.py"))
p = importlib.util.module_from_spec(spec)
spec.loader.exec_module(p)


class P3RunTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.patch_root = patch.object(p, "ROOT", self.root)
        self.patch_root.start()
        self.addCleanup(self.patch_root.stop)
        for name in ("harness", "eval-host"):
            (self.root / name).write_text(name)
        (self.root / "models.json").write_text(json.dumps({"object": "list", "data": [{"id": "deepseek-flash", "context_window": 8192, "max_output_tokens": 4096, "input_modalities": ["text"], "output_modalities": ["text"]}]}))
        runtime_patch = patch.object(p, "RUNTIME_SHA256", p.sha(self.root / "harness"))
        runtime_patch.start()
        self.addCleanup(runtime_patch.stop)
        repositories = []
        for name in p.REPOS:
            material = self.root / name
            (material / "workspace").mkdir(parents=True)
            (material / "workspace/value.txt").write_text("zero")
            (material / "workspace/value_test.go").write_text("original protected assertions")
            (material / "spec").mkdir()
            (material / "spec/task.md").write_text("synthetic migration")
            hidden = self.root / (name + "-hidden.go")
            hidden.write_text("synthetic frozen behavior reference")
            references = [{"source": hidden.name, "sha256": p.sha(hidden), "destination": "hidden_test.go"}]
            review = self.root / (name + "-review.json")
            review.write_text(json.dumps({"status": "accepted", "reviewer_id": "synthetic-independent", "preparer_id": "synthetic-preparer",
                                          "material_inventory_sha256": hashlib.sha256(json.dumps(p.inventory(material), sort_keys=True, separators=(",", ":")).encode()).hexdigest(),
                                          "reference_files": references, "reference_manifest_sha256": hashlib.sha256(json.dumps(references, sort_keys=True, separators=(",", ":")).encode()).hexdigest()}))
            repositories.append({"id": name, "status": "prepared", "materials": name,
                                 "input_files": p.inventory(material), "roots": {"workspace": "workspace", "spec": "spec"},
                                 "protected_paths": ["value_test.go"], "reference_files": references,
                                 "method_review": {"path": review.name, "sha256": p.sha(review)}})
        self.freeze = {"version": 1, "id": "p3-unseen-v0.1.0", "runtime_source_commit": "d2a00a8caf1b9e53feb8fd2fc608ed554bbcf9a4",
                       "harness": {"path": "harness", "sha256": p.sha(self.root / "harness")},
                       "eval_host": {"path": "eval-host", "sha256": p.sha(self.root / "eval-host")},
                       "implementation_files": {}, "evidence_files": {}, "system_prompt": p.SYSTEM, "user_prompt": p.USER,
                       "repositories": repositories, "schedule": [f"{repo}-{i:02d}" for i in range(1, 4) for repo in p.REPOS],
                       "limits": {"max_model_calls": 20, "max_tool_calls": 60, "max_tokens": 3_000_000, "timeout_seconds": 360},
                       "model": {"name": "deepseek-flash", "endpoint": "https://api.deepseek.com/chat/completions", "max_tokens": 2048},
                       "execution": {"go_check": True, "image": "sha256:53eeac89074db483fdf0ab3be1df32bf6e47562263d2d0d6baa7f26acb4957dd", "cpus": 2, "memory_mib": 2048, "pids": 128},
                       "model_metadata_path": "models.json", "model_metadata_sha256": p.sha(self.root / "models.json"),
                       "model_context_tokens": 8192,
                       "spending": {"max_calls": 180, "max_tokens": 27_000_000, "peak_input_per_million_usd": "0.30", "peak_output_per_million_usd": "1.20", "frozen_upper_usd": "32.4", "requested_usd": "33"}}
        self.path = self.root / "freeze.json"

    def save(self):
        self.path.write_text(json.dumps(self.freeze))
        return p.sha(self.path)

    def authorize(self, digest):
        auth = self.root / "authorization.json"
        p.publish(auth, {"protocol_sha256": digest, "model": "deepseek-flash", "authorized": True, "authorized_usd": "33", "user_answer": "synthetic test authorization only"})
        return auth

    def test_verify_binds_denominator_bytes_permissions_and_hidden_inputs(self):
        digest = self.save()
        p.verify(self.path, digest)
        changed = self.root / "miniflux/workspace/value.txt"
        changed.chmod(0o700)
        with self.assertRaisesRegex(ValueError, "input changed"):
            p.verify(self.path, digest)
        changed.chmod(self.freeze["repositories"][0]["input_files"]["workspace/value.txt"]["mode"])
        empty = self.root / "miniflux/workspace/empty"
        empty.mkdir()
        with self.assertRaisesRegex(ValueError, "input changed"):
            p.verify(self.path, digest)
        empty.rmdir()
        self.freeze["schedule"].pop()
        with self.assertRaisesRegex(ValueError, "denominator"):
            p.verify(self.path, self.save())

    def test_unauthorized_never_reads_key_or_dispatches(self):
        digest = self.save()
        auth = self.authorize("wrong-protocol")
        with patch.object(p, "key_from_env", side_effect=AssertionError("read secret")), patch.object(p, "metadata", side_effect=AssertionError("network")):
            with self.assertRaisesRegex(ValueError, "authorization"):
                p.execute(self.freeze, digest, auth, self.root / "run")
        self.assertFalse((self.root / "run").exists())

    def test_nine_slots_keep_unsupported_and_cannot_reuse_output(self):
        self.freeze["repositories"][1].update(status="unsupported", reason="synthetic preparation failure")
        digest = self.save()
        auth = self.authorize(digest)
        called = []

        def simulated_child(args, output, env, timeout):
            output.mkdir()
            called.append((args, output.name))
            return {"exit_code": 0, "interruption": None}

        output = self.root / "run"
        with patch.object(p, "key_from_env", return_value="synthetic-key"), patch.object(p, "metadata", return_value=b"frozen metadata"), patch.object(p, "child", side_effect=simulated_child):
            p.execute(self.freeze, digest, auth, output)
            with self.assertRaisesRegex(ValueError, "cannot be overwritten"):
                p.execute(self.freeze, digest, auth, output)
        self.assertEqual(len([x for x in called if x[1] == "generation"]), 6)
        self.assertEqual(len([x for x in called if x[1] == "resource-audit"]), 6)
        self.assertEqual(len(list(output.glob("*/not-started.json"))), 3)
        self.assertEqual(p.read(output / "campaign.json")["schedule"], self.freeze["schedule"])
        for name in ("miniflux", "shiori"):
            trees = [output / f"{name}-{i:02d}/inputs/workspace/value.txt" for i in range(1, 4)]
            self.assertEqual([x.read_text() for x in trees], ["zero"] * 3)
            trees[0].write_text("one")
            self.assertEqual(trees[1].read_text(), "zero")
        for path in output.rglob("*.json"):
            self.assertNotIn("synthetic-key", path.read_text())

    def test_resource_uncertainty_stops_remaining_eight_slots(self):
        digest = self.save()
        auth = self.authorize(digest)

        def simulated_child(args, output, env, timeout):
            output.mkdir()
            return {"exit_code": 1 if output.name == "resource-audit" else 0, "interruption": None}

        output = self.root / "run"
        with patch.object(p, "key_from_env", return_value="synthetic-key"), patch.object(p, "metadata", return_value=b"frozen metadata"), patch.object(p, "child", side_effect=simulated_child):
            p.execute(self.freeze, digest, auth, output)
        self.assertEqual(len(list(output.glob("*/generation"))), 1)
        self.assertEqual(len(list(output.glob("*/not-started.json"))), 8)
        self.assertIn("resources", p.read(output / "execution-finished.json")["stop_reason"])

    def test_zero_exit_interrupted_observations_stop_further_dispatch(self):
        for stage in ("configuration-check", "generation", "resource-audit"):
            with self.subTest(stage=stage):
                digest = self.save()
                auth = self.root / (stage + "-authorization.json")
                p.publish(auth, {"protocol_sha256": digest, "model": "deepseek-flash", "authorized": True, "authorized_usd": "33", "user_answer": "synthetic only"})
                def child(args, output, env, timeout):
                    output.mkdir()
                    return {"exit_code": 0, "interruption": "TimeoutExpired" if output.name == stage else None}
                output = self.root / (stage + "-run")
                with patch.object(p, "key_from_env", return_value="synthetic-key"), patch.object(p, "metadata", return_value=b"metadata"), patch.object(p, "child", side_effect=child):
                    p.execute(self.freeze, digest, auth, output)
                self.assertEqual(len(list(output.glob("*/not-started.json"))), 9 if stage == "configuration-check" else 8)
                self.assertTrue(p.read(output / "execution-finished.json")["stop_reason"])

    def test_duplicate_json_and_path_escape_rejected(self):
        self.path.write_text('{"authorized":false,"authorized":true}')
        with self.assertRaisesRegex(ValueError, "duplicate"):
            p.read(self.path)
        with self.assertRaisesRegex(ValueError, "unsafe"):
            p.relative(self.root, "../outside")
        (self.root / "link").symlink_to(self.root.parent, target_is_directory=True)
        with self.assertRaisesRegex(ValueError, "escapes"):
            p.relative(self.root, "link/outside")

    def test_method_review_cannot_be_self_review_or_different_input(self):
        review = self.root / "miniflux-review.json"
        value = p.read(review)
        value["reviewer_id"] = value["preparer_id"]
        review.write_text(json.dumps(value))
        self.freeze["repositories"][0]["method_review"]["sha256"] = p.sha(review)
        with self.assertRaisesRegex(ValueError, "independent method review"):
            p.verify(self.path, self.save())

    def test_hidden_only_revision_requires_a_new_method_review(self):
        hidden = self.root / "miniflux-hidden.go"
        hidden.write_text("revised behavior reference")
        self.freeze["repositories"][0]["reference_files"][0]["sha256"] = p.sha(hidden)
        with self.assertRaisesRegex(ValueError, "hidden reference/deployment version"):
            p.verify(self.path, self.save())

    def test_reserved_protected_destination_can_be_absent(self):
        self.freeze["repositories"][0]["protected_paths"].append("hidden_test.go")
        p.verify(self.path, self.save())

    def test_child_wall_jump_and_backward_jump_cannot_extend_timeout(self):
        for wall, elapsed in [(2000, 10), (900, 30)]:
            process = Mock(args=["controlled-child"])
            with patch.object(p.time, "time", return_value=wall), patch.object(p.time, "monotonic", return_value=elapsed):
                with self.assertRaises(p.subprocess.TimeoutExpired):
                    p.wait_child(process, 5, started_wall=1000, started_monotonic=10)
            process.wait.assert_not_called()

    def test_child_returning_after_wall_cutoff_keeps_timeout_without_signaling_dead_pid(self):
        wall = [1000]
        process = Mock(args=["controlled-child"], pid=123, returncode=0)
        process.poll.return_value = 0
        def late_return(**kwargs):
            wall[0] += 100
            return 0
        process.wait.side_effect = late_return
        with patch.object(p.subprocess, "Popen", return_value=process), patch.object(p.time, "time", side_effect=lambda: wall[0]), patch.object(p.time, "monotonic", return_value=10), patch.object(p.os, "killpg") as kill:
            result = p.child(["controlled-child"], self.root / "late-child", {}, 5)
        self.assertEqual(result["interruption"], "TimeoutExpired")
        self.assertEqual(result["exit_code"], 0)
        self.assertEqual(result["utc_elapsed_ms"], 100000)
        kill.assert_not_called()

    def test_actual_child_failure_timeout_and_existing_evidence(self):
        output = self.root / "child-failed"
        result = p.child([sys.executable, "-c", "print('failed candidate'); raise SystemExit(7)"], output, p.environment("synthetic-key"), 5)
        self.assertEqual(result["exit_code"], 7)
        self.assertIsNone(result["interruption"])
        self.assertTrue((output / "intent.json").exists())
        self.assertEqual((output / "stdout.log").read_text().strip(), "failed candidate")
        with self.assertRaises(FileExistsError):
            p.child([sys.executable, "-c", "raise SystemExit(0)"], output, {}, 5)
        output = self.root / "child-timeout"
        result = p.child([sys.executable, "-c", "import time; time.sleep(60)"], output, p.environment("synthetic-key"), 0.05)
        self.assertNotEqual(result["exit_code"], 0)
        self.assertEqual(result["interruption"], "TimeoutExpired")
        self.assertEqual(p.read(output / "finished.json"), result)


if __name__ == "__main__":
    unittest.main()
