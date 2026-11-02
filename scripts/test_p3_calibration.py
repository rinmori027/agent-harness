"""Opt-in real CLI/Docker calibration with an exclusively local model server."""
import datetime as dt
import hashlib
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import importlib.util
import json
import os
from pathlib import Path
import sys
import shutil
import tempfile
import threading
import unittest

sys.dont_write_bytecode = True
spec = importlib.util.spec_from_file_location("p3_calibration_report", Path(__file__).with_name("p3-report.py"))
reporter = importlib.util.module_from_spec(spec)
spec.loader.exec_module(reporter)
p = reporter.p
reference = reporter.ref_tools


@unittest.skipUnless(os.environ.get("HARNESS_P3_CALIBRATION") == "1", "explicit local-model/Docker calibration opt-in")
class P3CalibrationTests(unittest.TestCase):
    def test_real_candidate_reference_report_and_post_reference_tampering(self):
        project = Path(__file__).resolve().parents[1]
        harness, host = project / "runs/p3-harness-v0.1.0", project / "runs/p3-eval-v0.1.0"
        self.assertEqual(p.sha(harness), p.RUNTIME_SHA256)
        self.assertTrue(host.is_file())
        models = json.dumps({"object": "list", "data": [{"id": "deepseek-flash", "context_window": 8192, "max_output_tokens": 4096, "input_modalities": ["text"], "output_modalities": ["text"]}]}).encode()
        posts = []

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def do_GET(self):
                self.send_response(200 if self.path == "/models" else 404)
                self.end_headers()
                self.wfile.write(models)

            def do_POST(self):
                if self.path != "/chat/completions":
                    self.send_error(404)
                    return
                body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                posts.append(body)
                message = {"role": "assistant", "content": "synthetic completed"}
                finish = "stop"
                if len(posts) == 1:
                    message["tool_calls"] = [
                        {"id": "edit", "type": "function", "function": {"name": "replace_text", "arguments": json.dumps({"path": "value.go", "old": "Value = 0", "new": "Value = 2"})}},
                        {"id": "check", "type": "function", "function": {"name": "go_check", "arguments": json.dumps({"kind": "test"})}}]
                    finish = "tool_calls"
                self.send_response(200)
                self.end_headers()
                self.wfile.write(json.dumps({"choices": [{"message": message, "finish_reason": finish}], "usage": {"prompt_tokens": 10, "completion_tokens": 2, "total_tokens": 12}}).encode())

        server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        with tempfile.TemporaryDirectory(prefix="p3-control-", dir=project / "runs") as temporary:
            root = Path(temporary)
            materials = root / "materials"
            workspace = materials / "workspace"
            workspace.mkdir(parents=True)
            (materials / "spec").mkdir()
            (workspace / "go.mod").write_text("module p3synthetic\n\ngo 1.23.0\n")
            (workspace / "value.go").write_text("package p3synthetic\nconst Value = 0\n")
            (workspace / "value_test.go").write_text('package p3synthetic\nimport "testing"\nfunc TestOriginal(t *testing.T) { if Value < 0 { t.Fatal("negative") } }\n')
            (materials / "spec/task.md").write_text("Synthetic calibration: change Value from 0 to 2 and run go_check test.")
            hidden = root / "hidden_test.go"
            hidden.write_text('package p3synthetic\nimport "testing"\nfunc TestHidden(t *testing.T) { if Value != 2 { t.Fatal("wrong value") } }\n')
            repo = {"id": "miniflux", "status": "prepared", "materials": materials.relative_to(project).as_posix(), "roots": {"workspace": "workspace", "spec": "spec"},
                    "input_files": p.inventory(materials), "protected_paths": ["value_test.go", "hidden_test.go"], "reference_files": [{"source": hidden.relative_to(project).as_posix(), "destination": "hidden_test.go", "sha256": p.sha(hidden)}]}
            f = {"harness": {"path": harness.relative_to(project).as_posix(), "sha256": p.sha(harness)}, "eval_host": {"path": host.relative_to(project).as_posix(), "sha256": p.sha(host)},
                 "repositories": [repo], "system_prompt": p.SYSTEM, "user_prompt": p.USER,
                 "limits": {"max_model_calls": 20, "max_tool_calls": 60, "max_tokens": 3_000_000, "timeout_seconds": 360},
                 "model": {"name": "deepseek-flash", "endpoint": f"http://127.0.0.1:{server.server_port}/chat/completions", "max_tokens": 2048},
                 "model_context_tokens": 8192, "model_metadata_sha256": hashlib.sha256(models).hexdigest(),
                 "execution": {"go_check": True, "image": "sha256:53eeac89074db483fdf0ab3be1df32bf6e47562263d2d0d6baa7f26acb4957dd", "cpus": 2, "memory_mib": 2048, "pids": 128},
                 "spending": {"peak_input_per_million_usd": "0.30", "peak_output_per_million_usd": "1.20"}}
            slot = "miniflux-01"
            directory = root / "run" / slot
            directory.mkdir(parents=True)
            shutil.copytree(materials, directory / "inputs")
            config = p.request(f, repo, directory / "inputs", directory / "host", (dt.datetime.now(dt.timezone.utc) + dt.timedelta(minutes=6)).isoformat())
            p.publish(directory / "request.json", config)
            generated = p.child([str(harness), "step", "--config", str(directory / "request.json")], directory / "generation", p.environment("local-calibration-only"), 120)
            self.assertEqual(generated["exit_code"], 0, (directory / "generation/stderr.log").read_text())
            resources = p.child([str(host), "resources", str(directory / "host")], directory / "resource-audit", p.environment("unused"), 30)
            self.assertEqual(resources["exit_code"], 0)
            oracle = root / "reference" / slot
            oracle.parent.mkdir()
            result = reference.evaluate_slot(f, repo, directory, oracle)
            p.publish(oracle / "result.json", result)
            self.assertEqual(result["truth"], "pass", result)
            review_evidence = root / "synthetic-review.txt"
            review_evidence.write_text("Synthetic fixture review; not a real P3 candidate or independent-agent claim.")
            reviews = {slot: {"slot": slot, "candidate_inventory_sha256": result["candidate_inventory_sha256"], "reference_result_sha256": p.sha(oracle / "result.json"),
                              "reviewer_id": "synthetic-fixture", "decision": "pass", "evidence": [{"path": review_evidence.relative_to(project).as_posix(), "sha256": p.sha(review_evidence)}]}}

            def outcome(name):
                output = root / name
                output.mkdir()
                return reporter.outcome(f, slot, root / "run", root / "reference", reviews, output)

            valid = outcome("report-valid")
            self.assertEqual(valid["errors"], [], valid)
            self.assertTrue(valid["delivered"])
            self.assertEqual(valid["truth"], "pass")
            self.assertEqual(valid["budget"]["calls"], 2)
            finished_path = directory / "generation/finished.json"
            original_finish = finished_path.read_bytes()
            interrupted = p.read(finished_path)
            interrupted["interruption"] = "TimeoutExpired"
            finished_path.write_text(json.dumps(interrupted))
            late = outcome("report-late-zero-exit")
            self.assertFalse(late["delivered"])
            self.assertEqual(late["truth"], "pass")  # Candidate quality is separate from timely delivery.
            finished_path.write_bytes(original_finish)
            reference_finish = oracle / "host/finished.json"
            original_reference_finish = reference_finish.read_bytes()
            interrupted = p.read(reference_finish)
            interrupted["interruption"] = "TimeoutExpired"
            reference_finish.write_text(json.dumps(interrupted))
            late_reference = outcome("report-late-reference")
            self.assertEqual(late_reference["truth"], "unknown")
            self.assertTrue(late_reference["errors"])
            self.assertEqual(late_reference["budget"]["known_tokens"], 24)
            reference_finish.write_bytes(original_reference_finish)
            candidate = directory / "inputs/workspace/value.go"
            unchanged = candidate.read_bytes()
            candidate.write_bytes(unchanged.replace(b"Value = 2", b"Value = 3"))
            altered = outcome("report-altered-candidate")
            self.assertEqual(altered["truth"], "unknown")
            self.assertTrue(altered["errors"])
            self.assertEqual(altered["budget"]["known_tokens"], 24)
            candidate.write_bytes(unchanged)
            (oracle / "check/stdout.log").unlink()
            missing_log = outcome("report-missing-oracle-log")
            self.assertEqual(missing_log["truth"], "unknown")
            self.assertTrue(missing_log["errors"])
            self.assertEqual(missing_log["budget"]["known_tokens"], 24)
            self.assertEqual(len(posts), 2, "read-only reference/report audits dispatched another model call")


if __name__ == "__main__":
    unittest.main()
