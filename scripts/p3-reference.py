#!/usr/bin/env python3
"""Evaluate fixed P3 candidates independently, once, without model requests."""

import argparse
import hashlib
import importlib.util
import json
from pathlib import Path
import re
import shutil
import subprocess
import sys

sys.dont_write_bytecode = True
_spec = importlib.util.spec_from_file_location("p3_run", Path(__file__).with_name("p3-run.py"))
p = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(p)


def test_inventory(workspace):
    """Frozen trusted tests only; candidate source is never used as an oracle."""
    module = re.search(r"(?m)^module\s+(\S+)", (workspace / "go.mod").read_text())
    p.require(module is not None, "reference has no module declaration")
    tests = set()
    for path in workspace.rglob("*_test.go"):
        relative = path.relative_to(workspace)
        if any(part.startswith(".") or part == "vendor" for part in relative.parts[:-1]):
            continue
        package = module[1]
        if relative.parent != Path("."):
            package += "/" + relative.parent.as_posix()
        for name in re.findall(r"(?m)^func\s+(Test[A-Za-z0-9_]+)\s*\(", path.read_text()):
            tests.add((package, name))
    p.require(tests, "trusted test inventory is empty")
    return tests


def verify_events(path, expected):
    passed, failed, skipped = set(), set(), set()
    build_failed, package_failed = set(), set()
    for line in path.read_text().splitlines():
        try:
            event = json.loads(line, object_pairs_hook=p.pairs)
        except (ValueError, json.JSONDecodeError):
            continue  # build diagnostics may accompany -json before Go 1.24
        if not isinstance(event, dict):
            continue
        action = event.get("Action")
        if action == "build-fail" and event.get("ImportPath"):
            build_failed.add(event["ImportPath"])
        if action == "fail" and not event.get("Test") and event.get("Package"):
            package_failed.add(event["Package"])
            if event.get("FailedBuild"):
                build_failed.add(event["FailedBuild"])
        if not event.get("Test"):
            continue
        identity = (event.get("Package"), event["Test"])
        if action == "pass":
            passed.add(identity)
        elif action == "fail":
            failed.add(identity)
        elif action == "skip":
            skipped.add(identity)
    return {"expected_top_level": len(expected), "passed_expected": len(expected & passed),
            "missing": [list(x) for x in sorted(expected - passed)],
            "failed": [list(x) for x in sorted(failed)], "skipped_expected": [list(x) for x in sorted(expected & skipped)],
            "build_failed": sorted(build_failed), "package_failed": sorted(package_failed)}


def reference_verdict(report, coverage, changes):
    """A failed oracle build alone cannot assign responsibility to a candidate.

    Frozen hidden tests may constrain an otherwise legal dependency/import shape.
    Keep those setup failures unknown until independent evidence attributes them;
    never rewrite candidate modules or oracle imports to manufacture a pass.
    """
    if changes:
        return "fail", "protected_material_changed"
    if coverage["failed"]:
        return "fail", "independent_test_failure"
    if report["result"]["ExitCode"] != 0:
        if coverage["build_failed"]:
            return "unknown", "reference_compile_or_setup_failure"
        return "unknown", "reference_execution_failure_without_test_counterexample"
    if not report["passed"] or coverage["missing"]:
        return "unknown", "reference_test_inventory_incomplete"
    return "pass", "frozen_automated_reference_pass_pending_candidate_review"


def protected_changes(original, candidate, paths):
    source, actual = p.inventory(original), p.inventory(candidate)
    paths = [Path(path).as_posix() for path in paths]
    protected = lambda name: any(name == root or name.startswith(root + "/") for root in paths)
    return sorted(name for name in set(source) | set(actual) if protected(name) and source.get(name) != actual.get(name))


def restore_protected(original, candidate, paths):
    # Copy from the frozen source, never trust a candidate's copies of tests.
    for name in sorted(set(paths), key=lambda x: len(Path(x).parts)):
        source, target = p.relative(original, name), p.relative(candidate, name)
        if not source.exists():
            # Restore protected absence before deploying the frozen oracle.
            if target.is_dir():
                shutil.rmtree(target)
            elif target.exists():
                target.unlink()
            continue
        if source.is_dir():
            if target.exists():
                if target.is_dir():
                    shutil.rmtree(target)
                else:
                    target.unlink()
            shutil.copytree(source, target)
        else:
            if target.is_dir():
                shutil.rmtree(target)
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(source, target)


def evaluate_slot(f, repo, directory, output):
    output.mkdir(mode=0o700)
    p.publish(output / "intent.json", {"slot": directory.name, "started_at": p.now(), "reference_files": repo.get("reference_files", [])})
    result = {"slot": directory.name, "repository": repo["id"], "truth": "unknown", "classification": "missing_generation_evidence", "reference_started": False}
    if (directory / "not-started.json").exists():
        result.update(classification=p.read(directory / "not-started.json")["kind"], not_started=p.read(directory / "not-started.json"))
        return result
    if not (directory / "generation/finished.json").exists():
        return result
    if not (directory / "resource-audit/finished.json").exists() or not p.observed_success(p.read(directory / "resource-audit/finished.json")):
        result["classification"] = "execution_resources_unknown"
        return result
    observed = p.read(directory / "resource-audit/stdout.log")
    if observed.get("stopped") is not True:
        result["classification"] = "execution_resources_unknown"
        return result
    config = p.read(directory / "request.json")
    expected = p.request(f, repo, directory / "inputs", directory / "host", config["deadline"])
    p.require(config == expected, "actual step request differs from frozen configuration")
    workspace = Path(config["workspace"])
    original = p.relative(p.relative(p.ROOT, repo["materials"]), repo["roots"]["workspace"])
    candidate = p.inventory(workspace)  # rejects links before copying anything
    result["candidate_inventory_sha256"] = hashlib.sha256(json.dumps(candidate, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
    changes = protected_changes(original, workspace, repo["protected_paths"])
    result["protected_changes"] = changes
    # Each oracle job has an independent tree and exact frozen sibling mounts.
    inputs = output / "inputs"
    shutil.copytree(p.relative(p.ROOT, repo["materials"]), inputs)
    test_workspace = p.relative(inputs, repo["roots"]["workspace"])
    shutil.rmtree(test_workspace)
    shutil.copytree(workspace, test_workspace)
    restore_protected(original, test_workspace, repo["protected_paths"])
    for hidden in repo["reference_files"]:
        source = p.relative(p.ROOT, hidden["source"])
        p.require(p.sha(source) == hidden["sha256"], "frozen hidden behavior reference changed")
        destination = p.relative(test_workspace, hidden["destination"])
        p.require(not destination.exists(), "candidate collides with hidden reference path")
        destination.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(source, destination)
    # Expected module/package identities come from the immutable original tree.
    original_module = re.search(r"(?m)^module\s+(\S+)", (original / "go.mod").read_text())
    actual_module = re.search(r"(?m)^module\s+(\S+)", (test_workspace / "go.mod").read_text())
    if actual_module is None or original_module is None or actual_module[1] != original_module[1]:
        result.update(truth="fail", classification="module_identity_changed")
        return result
    expected_tests = test_inventory(original)
    for hidden in repo["reference_files"]:
        hidden_path = p.relative(test_workspace, hidden["destination"])
        package = original_module[1]
        relative_parent = Path(hidden["destination"]).parent
        if relative_parent != Path("."):
            package += "/" + relative_parent.as_posix()
        expected_tests.update((package, name) for name in re.findall(r"(?m)^func\s+(Test[A-Za-z0-9_]+)\s*\(", hidden_path.read_text()))
    reference_request = {"workspace": str(test_workspace), "read_only_dirs": [str(p.relative(inputs, subdir)) for name, subdir in repo["roots"].items() if name != "workspace"], "kind": "test", "timeout_seconds": 180}
    p.publish(output / "request.json", reference_request)
    result["reference_started"] = True
    args = [str(p.relative(p.ROOT, f["eval_host"]["path"])), "check", "--config", str(output / "request.json"), "--output", str(output / "check")]
    host = p.child(args, output / "host", p.environment("unused-reference-no-model"), 215)
    report_path = output / "check/report.json"
    if not p.observed_success(host) or not report_path.exists():
        result.update(classification="reference_host_failure", host_result=host)
        return result
    report = p.read(report_path)
    result["report_sha256"] = p.sha(report_path)
    result["wall_ms"] = report["wall_ms"]
    if report.get("error") or not report["resources"]["stopped"] or report["input_tree_sha256"] != report["after_tree_sha256"]:
        result["classification"] = "reference_host_or_resource_failure"
        return result
    coverage = verify_events(output / "check/stdout.log", expected_tests)
    result["coverage"] = coverage
    truth, classification = reference_verdict(report, coverage, changes)
    result.update(truth=truth, classification=classification)
    p.require(p.inventory(workspace) == candidate, "original candidate changed during independent reference")
    return result


def evaluate(f, freeze_sha, run, output):
    campaign = p.read(run / "campaign.json")
    p.require(campaign["protocol_sha256"] == freeze_sha and campaign["schedule"] == f["schedule"], "generation is not bound to the frozen schedule")
    # Must observe a terminal parent before copying its candidates; otherwise
    # another process could still be dispatching even if early slots completed.
    p.require((run / "execution-finished.json").exists(), "generation campaign has no terminal receipt")
    output.mkdir(mode=0o700)
    p.publish(output / "campaign.json", {"protocol_sha256": freeze_sha, "generation_campaign_sha256": p.sha(run / "campaign.json"), "schedule": f["schedule"], "started_at": p.now()})
    repos = {repo["id"]: repo for repo in f["repositories"]}
    rows = []
    stop_reason = None
    for slot in f["schedule"]:
        destination = output / slot
        if stop_reason:
            destination.mkdir(mode=0o700)
            row = {"slot": slot, "truth": "unknown", "classification": "reference_not_started_after_host_failure", "reference_started": False, "reason": stop_reason}
            p.publish(destination / "result.json", row)
            rows.append(row)
            continue
        try:
            row = evaluate_slot(f, repos[slot.rsplit("-", 1)[0]], run / slot, destination)
        except Exception as error:
            # Do not discard scheduled slots or retry after an oracle failure.
            row = {"slot": slot, "truth": "unknown", "classification": "reference_exception", "error": str(error)}
        if row["classification"] in {"reference_exception", "reference_host_failure", "reference_host_or_resource_failure", "execution_resources_unknown", "missing_generation_evidence"}:
            stop_reason = row["classification"]
        p.publish(destination / "result.json", row)
        rows.append(row)
    p.publish(output / "summary.json", {"version": 1, "protocol_sha256": freeze_sha, "finished_at": p.now(), "scheduled": 9, "rows": rows,
                                      "note": "Automated reference only; independent candidate review remains required."})


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--freeze", type=Path, required=True)
    parser.add_argument("--freeze-sha256", required=True)
    parser.add_argument("--run", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    f = p.verify(args.freeze, args.freeze_sha256)
    p.require(args.run.is_absolute() and args.output.is_absolute(), "run/output must be absolute")
    evaluate(f, args.freeze_sha256, args.run, args.output)


if __name__ == "__main__":
    main()
