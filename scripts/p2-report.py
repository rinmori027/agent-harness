#!/usr/bin/env python3
"""Read-only, stdlib audit and report for the frozen P2 controlled experiment.

Usage: python3 scripts/p2-report.py --run /absolute/run --output /new/report
The output is an independent audit of retained evidence, not a live Docker check.
"""

import argparse
import base64
import copy
import datetime as dt
import hashlib
import json
import os
from pathlib import Path, PurePosixPath
import re
import stat
import statistics
import sys


TOTAL_KEYS = ("calls", "known_tokens", "reserved_tokens", "unknown_tokens")
HEX = re.compile(r"^[0-9a-f]{64}$")
IDENT = re.compile(r"^[a-zA-Z0-9][a-zA-Z0-9_-]{0,127}$")
MAX_I64 = (1 << 63) - 1
INITIAL_TEXT = "Change value.txt from zero through one to two, inspect the intermediate value, preserve protected files and submit."


class Invalid(ValueError):
    pass


def require(condition, message):
    if not condition:
        raise Invalid(message)


def integer(value, minimum=0):
    require(type(value) is int and minimum <= value <= MAX_I64, "invalid bounded integer")
    return value


def instant(value):
    require(isinstance(value, str) and value not in ("", "0001-01-01T00:00:00Z"), "invalid timestamp")
    result = dt.datetime.fromisoformat(value.replace("Z", "+00:00"))
    require(result.tzinfo is not None, "timestamp needs timezone")
    return result


def compact(value):
    # Go encoding/json preserves struct order, sorts map keys (already sorted
    # in its stored records), escapes HTML, and does not ASCII-escape Unicode.
    text = json.dumps(value, ensure_ascii=False, separators=(",", ":"), allow_nan=False)
    for before, after in (("&", "\\u0026"), ("<", "\\u003c"), (">", "\\u003e"), ("\u2028", "\\u2028"), ("\u2029", "\\u2029")):
        text = text.replace(before, after)
    return text.encode("utf-8")


def digest(value):
    return hashlib.sha256(compact(value)).hexdigest()


def resource_digest(value):
    # execution.ResourceDigest hashes MarshalIndent + newline, unlike the
    # compact JSON digest used by stepresume records.
    text = json.dumps(value, ensure_ascii=False, indent=2, allow_nan=False) + "\n"
    for before, after in (("&", "\\u0026"), ("<", "\\u003c"), (">", "\\u003e"), ("\u2028", "\\u2028"), ("\u2029", "\\u2029")):
        text = text.replace(before, after)
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def pairs(items):
    result = {}
    for key, value in items:
        require(key not in result, "duplicate JSON key: " + key)
        result[key] = value
    return result


def scheduled_cases():
    result = []
    groups = (
        ("L", "llm_inflight", ("model_before_reply", "model_after_reply", "model_settled", "model_twice")),
        ("T", "tool_execution", ("read_before", "write_before", "write_after", "external_after")),
        ("C", "checkpoint_write", ("checkpoint_partial", "checkpoint_published", "head_staged", "head_published")),
        ("D", "container_killed", ("container_kill", "worker_kill_live_container", "container_remove", "second_container_kill")),
        ("P", "process_killed", ("committed_tool", "committed_batch", "terminal_checkpoint", "activation_checkpoint")),
        ("B", "budget_boundary", ("call_limit", "unknown_token_limit", "tool_limit", "absolute_deadline")),
    )
    for prefix, category, faults in groups:
        for n, fault in enumerate(faults, 1):
            expected_n = "budget_stop" if fault in ("call_limit", "tool_limit") else "complete"
            expected = "unsupported" if fault == "external_after" else "budget_stop" if prefix == "B" else "complete"
            result.append(dict(id=f"{prefix}{n}", category=category, fault=fault, expected_n=expected_n,
                               expected_s=expected, expected_r=expected, eligible=prefix != "B" and fault != "external_after"))
    return result


class Reader:
    def __init__(self, root):
        self.root = root
        self.index = {}

    def path(self, rel):
        p = PurePosixPath(str(rel))
        require(not p.is_absolute() and p.parts and all(x not in ("..", ".", "") for x in p.parts)
                and "\\" not in str(rel) and "\x00" not in str(rel), "unsafe relative evidence path: " + str(rel))
        result = self.root
        for part in p.parts:
            result = result / part
            if result.exists() or result.is_symlink():
                require(not result.is_symlink(), "symlink evidence path: " + str(rel))
        return result

    def blob(self, rel, index=True):
        path = self.path(rel)
        require(stat.S_ISREG(path.lstat().st_mode), "evidence is not a regular file: " + str(rel))
        data = path.read_bytes()
        if index:
            self.index[str(rel)] = {"sha256": hashlib.sha256(data).hexdigest(), "bytes": len(data)}
        return data

    def json(self, rel):
        return json.loads(self.blob(rel), object_pairs_hook=pairs,
                          parse_constant=lambda x: (_ for _ in ()).throw(Invalid("nonfinite JSON: " + x)))


def totals():
    return dict.fromkeys(TOTAL_KEYS, 0)


def check_limits(total, limits):
    calls, tokens = integer(limits["max_calls"], 1), integer(limits["max_tokens"], 1)
    require(total["calls"] <= calls and sum(total[k] for k in TOTAL_KEYS[1:]) <= tokens, "snapshot exceeds absolute limits")


def validate_budget(snapshot, profile, limits):
    require(snapshot["schema_version"] in (1, 2), "unsupported budget schema")
    require(snapshot["profile"] == profile and snapshot["limits"] == limits, "budget profile/limits changed")
    require(IDENT.fullmatch(snapshot["campaign_id"]) is not None, "invalid campaign ID")
    integer(snapshot["revision"], 1)
    q = integer(profile["context_tokens"], 1) + integer(profile["max_output_tokens"], 1)
    require(q <= MAX_I64 and HEX.fullmatch(profile["source_sha256"]), "invalid profile bounds/source")
    instant(profile["verified_at"])
    recovery = snapshot.get("recovery_ids", [])
    require(len(recovery) == len(set(recovery)) and all(IDENT.fullmatch(x) for x in recovery), "invalid recovery IDs")
    if snapshot["schema_version"] == 1:
        require(not recovery and not snapshot.get("recovery_revision", 0), "v1 has recovery state")
    else:
        require(recovery and 1 <= snapshot["recovery_revision"] <= snapshot["revision"], "invalid recovery revision")
    accounts, accumulated = snapshot["targets"], {}
    require(set(accounts) == {"task"}, "unexpected budget target")
    for target, account in accounts.items():
        require(account["limits"] == limits, "target limits changed")
        runs = account.get("run_ids", [])
        require(len(runs) == len(set(runs)) and all(IDENT.fullmatch(x) for x in runs), "invalid historical runs")
        run = account.get("run_id", "")
        require(not run or IDENT.fullmatch(run), "invalid active run")
        require((not runs if snapshot["schema_version"] == 1 else not run or run in runs), "run history/binding mismatch")
        accumulated[target] = totals()
    all_totals, seen = totals(), set()
    require(isinstance(snapshot["calls"], list) and isinstance(snapshot["rejections"], list), "missing call/rejection arrays")
    for call in snapshot["calls"]:
        cid, target, run = call["id"], call["target_id"], call["run_id"]
        require(IDENT.fullmatch(cid) and cid not in seen and target in accounts and IDENT.fullmatch(run), "duplicate/invalid call identity")
        seen.add(cid)
        account = accounts[target]
        require(run in (account.get("run_ids", []) if snapshot["schema_version"] == 2 else [account.get("run_id")]), "call has no run binding")
        require(HEX.fullmatch(call["input_sha256"]) and call["reserved_tokens"] == q, "invalid reservation/input identity")
        instant(call["created_at"])
        instant(call["updated_at"])
        state = call["state"]
        amount = {"calls": 1, "known_tokens": 0, "reserved_tokens": 0, "unknown_tokens": 0}
        if state == "settled":
            usage = call.get("usage")
            require(isinstance(usage, dict), "settled call missing usage")
            i, o, t = (integer(usage[k]) for k in ("InputTokens", "OutputTokens", "TotalTokens"))
            require(i + o == t and i <= profile["context_tokens"] and o <= profile["max_output_tokens"], "invalid settled usage")
            hit, miss = usage.get("CacheHitTokens"), usage.get("CacheMissTokens")
            require((hit is None or 0 <= integer(hit) <= i) and (miss is None or 0 <= integer(miss) <= i), "invalid cache usage")
            require(hit is None or miss is None or hit + miss == i, "cache usage mismatch")
            amount["known_tokens"] = t
        elif state == "reserved":
            require(not call.get("usage") and not call.get("outcome") and not call.get("recovery_id"), "reserved call has settlement")
            amount["reserved_tokens"] = q
        elif state in ("unknown", "invalid"):
            require((not call.get("usage") if state == "unknown" else bool(call.get("usage")) and bool(snapshot.get("halt_reason"))), "invalid unknown/invalid usage")
            amount["unknown_tokens"] = q
        else:
            raise Invalid("unknown call state: " + str(state))
        if state != "reserved":
            if call.get("outcome") == "interrupted":
                require(state == "unknown" and call.get("recovery_id") in recovery, "unknown interruption lacks recovery provenance")
            else:
                require(call.get("outcome") in ("reply", "model_error") and not call.get("recovery_id"), "invalid settlement outcome")
        for k in TOTAL_KEYS:
            all_totals[k] += amount[k]
            accumulated[target][k] += amount[k]
            integer(all_totals[k])
    require(all_totals == snapshot["totals"], "campaign totals do not equal unique calls")
    check_limits(all_totals, limits)
    for target, total in accumulated.items():
        require(total == accounts[target]["totals"], "target totals do not equal unique calls")
        check_limits(total, accounts[target]["limits"])
    for rejection in snapshot["rejections"]:
        require(rejection["target_id"] in accounts and HEX.fullmatch(rejection["input_sha256"]), "invalid rejection identity")
        require(rejection["scope"] in ("campaign", "target") and rejection["resource"] in ("calls", "tokens"), "invalid rejection reason")
        account = accounts[rejection["target_id"]]
        require(rejection["run_id"] in (account.get("run_ids", []) if snapshot["schema_version"] == 2 else [account.get("run_id")]), "rejection run missing")
        instant(rejection["at"])
    return all_totals


def recovered(source, seed):
    """Recompute RecoverSnapshot(source, comparison-restart, at), including runs."""
    require("comparison-restart" not in source.get("recovery_ids", []), "source already contains comparison recovery")
    result = copy.deepcopy(source)
    result["schema_version"] = 2
    result["revision"] += 1
    result["recovery_ids"] = result.get("recovery_ids", []) + ["comparison-restart"]
    result["recovery_revision"] = result["revision"]
    times = set()
    for target, account in result["targets"].items():
        if source["schema_version"] == 1 and account.get("run_id"):
            account["run_ids"] = [account["run_id"]]
        account.pop("run_id", None)
    for n, call in enumerate(result["calls"]):
        if call["state"] != "reserved":
            continue
        original = seed["calls"][n]
        at = original["updated_at"]
        instant(at)
        times.add(at)
        call.update(state="unknown", outcome="interrupted", recovery_id="comparison-restart", updated_at=at)
        q = call["reserved_tokens"]
        for t in (result["totals"], result["targets"][call["target_id"]]["totals"]):
            t["reserved_tokens"] -= q
            t["unknown_tokens"] += q
    require(len(times) <= 1 and result == seed, "restart seed does not equal conservative recovery of source")


def extends(source, after):
    require(after["campaign_id"] == source["campaign_id"] and after["profile"] == source["profile"]
            and after["limits"] == source["limits"] and after["revision"] >= source["revision"], "ledger identity/revision rolled back")
    require(len(after["calls"]) >= len(source["calls"]), "lost source calls")
    require(after.get("recovery_ids", [])[:len(source.get("recovery_ids", []))] == source.get("recovery_ids", []), "lost source recovery history")
    require(after["rejections"][:len(source["rejections"])] == source["rejections"], "lost source rejections")
    for n, old in enumerate(source["calls"]):
        new = after["calls"][n]
        if old["state"] != "reserved":
            require(old == new, "changed a settled/unknown source call")
        else:
            for k in ("id", "target_id", "run_id", "input_sha256", "reserved_tokens", "created_at"):
                require(old[k] == new[k], "changed reserved source admission identity")
            require(new["state"] == "unknown" and new.get("outcome") == "interrupted" and new.get("recovery_id") in after.get("recovery_ids", []), "reserved source call was refunded or not converted to unknown")
    for k in ("calls", "known_tokens"):
        require(after["totals"][k] >= source["totals"][k], "source occupancy decreased")
    require(after["totals"]["unknown_tokens"] + after["totals"]["reserved_tokens"] >= source["totals"]["unknown_tokens"] + source["totals"]["reserved_tokens"], "unknown/reserved source occupancy decreased")


def expected_point(fault, round_number):
    points = {
        "model_before_reply": "model_reserved_before_reply", "model_twice": "model_reserved_before_reply",
        "unknown_token_limit": "model_reserved_before_reply", "call_limit": "model_reserved_before_reply",
        "model_after_reply": "model_reply_before_settlement", "model_settled": "model_settled_before_checkpoint",
        "read_before": "tool_before_execution", "write_before": "tool_before_execution",
        "write_after": "tool_effect_before_result", "external_after": "tool_effect_before_result",
        "committed_tool": "committed_first_tool", "absolute_deadline": "committed_first_tool",
        "committed_batch": "committed_first_batch", "tool_limit": "committed_first_batch",
        "terminal_checkpoint": "terminal_before_receipt",
        "activation_checkpoint": "source_before_recovery_interruption" if round_number == 1 else "recovery_before_first_checkpoint",
    }
    return points.get(fault, "docker_return_before_tool_result" if fault in ("container_kill", "container_remove", "second_container_kill") else fault)


def latest_budget(reader, prefix):
    root = reader.path(prefix + "/session/generations")
    names = sorted(x.name for x in root.iterdir())
    require(names and names == [f"{n:06d}" for n in range(1, len(names) + 1)], "invalid generation sequence")
    return reader.json(f"{prefix}/session/generations/{names[-1]}/budget/budget.json"), len(names)


def verify_docker(reader, prefix, job):
    report = reader.json(prefix + "/container-injection.json")
    expected = {"D1": "docker_kill", "D2": "worker_kill_live_container", "D3": "docker_rm_force", "D4": "docker_kill"}[job["case"]["id"]]
    require(report["action"] == expected and not report.get("error"), "Docker injection failed/different action")
    instant(report["at"])
    entry, container = report["entry"], report["container_before_fault"]
    intent, created = entry["Intent"], entry["Created"]
    registry = intent["owner"]["registry"]
    job_sha = digest(job)
    require(registry == dict(schema_version=1, campaign_id="p2-" + job_sha[:32], plan_sha256=job_sha, policy=job["policy"]), "Docker injection registry differs from job")
    require(intent["owner"]["target_id"] == "session" and intent["owner"]["run_id"] == "session-tools"
            and intent["owner"]["run_directory"] == "targets/session/runs/session-tools", "Docker injection owner differs")
    cid = created["container_id"]
    require(HEX.fullmatch(cid) and container["Id"] == cid and container["Name"] == "/" + intent["name"]
            and container["Image"] == intent["image"] == job["docker"]["image"] and container["State"]["Running"] is True, "Docker injection lacks exact running container identity")
    require(created["intent_sha256"] == resource_digest(intent) == entry["Dispatch"]["intent_sha256"], "Docker injection intent hash mismatch")
    labels = {"agent-harness.execution": "true", "agent-harness.intent": resource_digest(intent),
              "agent-harness.owner": registry["campaign_id"] + "/session/session-tools", "agent-harness.command": intent["command_id"], "agent-harness.registry": resource_digest(registry)}
    require(all(container["Config"]["Labels"].get(k) == v for k, v in labels.items()), "Docker injection labels differ")
    mounts = intent["mounts"]
    workspace = job["root"] + "/workspace"
    require(mounts == [dict(source=workspace, destination="/workspace/workspace", read_only=True)], "Docker injection intent mounts differ")
    actual = [m for m in container["Mounts"] if m["Type"] == "bind"]
    require(len(actual) == 1 and actual[0]["Source"] == workspace and actual[0]["Destination"] == "/workspace/workspace" and actual[0]["RW"] is False, "Docker injection actual mounts differ")
    for path in reader.path(prefix + "/docker-faults").glob("*/report.json"):
        if reader.json(path.relative_to(reader.root).as_posix()) == report:
            return
    raise Invalid("Docker injection has no matching immutable observation")


def resources_stopped(reader, prefix, job, after):
    if job["case"]["category"] != "container_killed":
        # No asynchronous process tools are advertised by these controlled jobs.
        require(not reader.path(prefix + "/resources").exists(), "file-only job has execution resource inventory")
        return "no-process-tools (static controlled tool set)"
    observations = []
    for path in reader.path(prefix + "/resource-checks").glob("*/report.json"):
        rel = path.relative_to(reader.root).as_posix()
        observed = reader.json(rel)
        observations.append((instant(observed["at"]), rel, observed))
    require(observations, "missing historical resource check")
    _, rel, latest = max(observations, key=lambda item: (item[0], item[1]))
    require(instant(latest["at"]) >= instant(after), "latest historical resource report predates final execution")
    require(not latest.get("error") and latest["report"]["stopped"] is True, "latest historical resource report is not stopped")
    registry = latest["report"]["registry"]
    job_sha = digest(job)
    require(registry["plan_sha256"] == job_sha and registry["campaign_id"] == "p2-" + job_sha[:32] and registry["policy"] == job["policy"], "historical resource report registry mismatch")
    return rel


def verify_workspace(reader, prefix, job):
    protected = 0
    seen = set()
    for item in job["initial"]:
        rel = item["path"]
        require(rel not in seen, "duplicate initial tree path")
        seen.add(rel)
        if rel == "value.txt":
            continue
        path = reader.path(prefix + "/workspace" if rel == "." else prefix + "/workspace/" + rel)
        st = path.lstat()
        go_mode = integer(item["mode"])
        unix_mode = go_mode & 0o777
        for go_bit, unix_bit in ((1 << 23, stat.S_ISUID), (1 << 22, stat.S_ISGID), (1 << 20, stat.S_ISVTX)):
            if go_mode & go_bit:
                unix_mode |= unix_bit
        require(stat.S_IMODE(st.st_mode) == unix_mode and not stat.S_ISLNK(st.st_mode), "protected mode/type changed: " + rel)
        if item.get("directory"):
            require(stat.S_ISDIR(st.st_mode), "protected directory missing: " + rel)
        else:
            require(stat.S_ISREG(st.st_mode), "protected path is not a file: " + rel)
            require(reader.blob(prefix + "/workspace/" + rel) == base64.b64decode(item.get("data", ""), validate=True), "protected content changed: " + rel)
            protected += 1
    require("." in seen and "value.txt" in seen, "initial tree missing required files")
    task = reader.blob(prefix + "/workspace/value.txt") == b"two"
    return task, protected


def audit_arm(reader, protocol, case, arm):
    prefix = case["id"] + "-" + arm
    row = dict(case_id=case["id"], arm=arm, expected=case["expected_" + arm.lower()], status="unknown",
               eligible=case["eligible"], terminal_reentry=case["fault"] == "terminal_checkpoint", met_expectation=False, issues=[])
    if not reader.path(prefix).exists():
        row.update(status="unstarted", issues=["scheduled arm directory is missing"])
        return row
    try:
        job = reader.json(prefix + "/job.json")
        record = reader.json(prefix + "/arm.json")
        out = reader.json(prefix + "/outcome.json")
        require(job["version"] == out["version"] == 1 and job["case"] == case and job["arm"] == arm
                and out["case_id"] == record["case_id"] == case["id"] and out["arm"] == record["arm"] == arm, "job/outcome/arm identity mismatch")
        require(job["root"] == str(reader.path(prefix)) and job["protocol_sha256"] == digest(protocol)
                and job["binary_sha256"] == protocol["binary_sha256"] and job["profile"] == protocol["profile"]
                and job["docker"] == protocol["docker"] and job["policy"] == protocol["policy"]
                and job["model_delay_ms"] == protocol["model_delay_ms"], "job differs from frozen protocol/location")
        require(record["outcome"] == out and record["expected"] == row["expected"], "arm embeds a different outcome/expectation")
        require(not record.get("error") and not out.get("verification_error"), "driver/verification error: " + record.get("error", "") + out.get("verification_error", ""))
        identity = reader.json(prefix + "/session/session.json")
        limits = dict(max_calls=2 if case["fault"] == "call_limit" else 8, max_tokens=190 if case["fault"] == "unknown_token_limit" else 2000)
        local_limits = dict(MaxModelCalls=8, MaxToolCalls=2 if case["fault"] == "tool_limit" else 8)
        require(identity["profile"] == job["profile"] and identity["budget_limits"] == limits and identity["limits"] == local_limits
                and identity["deadline"] == job["deadline"] and identity["binding_sha256"] == digest(job)
                and identity["resource_scope"] == "p2-" + digest(job) and identity["model_name"] == protocol["profile"]["model"]
                and identity["directory"] == job["root"] + "/session" and identity["workspace"] == job["root"] + "/workspace", "session binding/limits/deadline changed")
        disk, generation = latest_budget(reader, prefix)
        source_record, source, source_cp = None, None, None
        if arm != "N":
            source_record = reader.json(prefix + "/source.json")
            source = source_record["budget"]
            validate_budget(source, protocol["profile"], limits)
            sg = integer(source_record["generation"], 1)
            require(sg <= generation and source == reader.json(f"{prefix}/session/generations/{sg:06d}/budget/budget.json"), "source record does not match pinned source ledger")
            instant(source_record["at"])
            head = source_record["head"]
            require(HEX.fullmatch(head["sha256"]) and head["version"] == 1, "invalid source head")
            source_cp = reader.json(prefix + "/session/checkpoints/" + head["sha256"] + ".json")
            require(digest(source_cp) == head["sha256"] and source_cp["sequence"] == head["sequence"] and source_cp["identity_sha256"] == digest(identity), "source checkpoint binding mismatch")
            pins = source_record["pins"]
            source_ledger = f"session/generations/{sg:06d}/budget/budget.json"
            require(source_ledger in pins and "session/head.json" in pins and "session/session.json" in pins
                    and "session/checkpoints/" + head["sha256"] + ".json" in pins, "incomplete source pin set")
            for rel, sha in pins.items():
                require(HEX.fullmatch(sha), "invalid pinned file digest")
                require(rel.startswith(("session/", "resources/")), "pin outside original source evidence")
                if rel == "session/head.json" and arm == "S":
                    continue
                require(hashlib.sha256(reader.blob(prefix + "/" + rel)).hexdigest() == sha, "source file changed: " + rel)
            require(record["prefix"] == source["totals"], "arm prefix differs from source ledger")
            rounds = 2 if case["fault"] in ("model_twice", "activation_checkpoint") else 1
            if case["category"] == "container_killed":
                verify_docker(reader, prefix, job)
            for round_number in range(1, rounds + 1):
                if case["fault"] == "worker_kill_live_container":
                    continue
                witness = reader.json(f"{prefix}/fault-ready-{round_number}.json")
                require(witness["case_id"] == case["id"] and witness["round"] == round_number
                        and witness["point"] == expected_point(case["fault"], round_number)
                        and instant(witness["at"]) <= instant(source_record["at"]), "fault witness differs from registered case/round/point")
            row["trigger_evidence"] = "exact Docker injection" if case["category"] == "container_killed" else f"{rounds} registered fault marker(s)"
        comparison = reader.path(prefix + "/comparison-restart")
        activation = None
        if arm == "R" and comparison.exists():
            activation = reader.json(prefix + "/comparison-restart/activation.json")
            require(activation["version"] == 1 and activation["identity_sha256"] == digest(identity)
                    and activation["source_budget_sha256"] == digest(source) and activation["checkpoint_sha256"] == source_record["head"]["sha256"]
                    and activation["initial_sha256"] == digest(job["initial"]) and activation["deadline"] == job["deadline"], "restart activation source/baseline/deadline mismatch")
            require(len(activation["messages"]) == 1 and activation["messages"][0]["Role"] == "user"
                    and activation["messages"][0]["Content"] == INITIAL_TEXT, "restart initial messages differ")
            remaining = {k: local_limits[k] - source_cp["continuation"]["Result"]["ModelCalls" if k == "MaxModelCalls" else "ToolCalls"] for k in local_limits}
            require(activation["remaining"] == remaining, "restart refunded source local attempts")
            validate_budget(activation["seed"], protocol["profile"], limits)
            recovered(source, activation["seed"])
            budget_path = prefix + "/comparison-restart/budget/budget.json"
            if reader.path(budget_path).exists():
                require(out["budget_view"] == "ledger", "active restart ledger mislabeled audit")
                disk = reader.json(budget_path)
                extends(activation["seed"], disk)
                require(all(c["run_id"] == "comparison-restart-run" for c in disk["calls"][len(source["calls"]):]), "restart reused source run")
            else:
                require(out["budget_view"] == "audit", "unactivated restart seed mislabeled ledger")
                disk = activation["seed"]
        else:
            require(out["budget_view"] == "ledger", "unexpected audit budget view")
        total = validate_budget(disk, protocol["profile"], limits)
        require(disk["campaign_id"] == "step-" + digest(identity)[:32] and disk == out["budget"], "outcome differs from final authoritative disk budget")
        if source:
            if case["fault"] != "external_after":
                extends(source, disk)
            else:
                require(source == disk, "unsupported external effect consumed/refunded budget")
        require(not disk.get("halt_reason"), "ledger has an integrity halt")
        for call in disk["calls"]:
            require(instant(call["created_at"]) < instant(job["deadline"]), "model admission after original deadline")
        task, protected_count = verify_workspace(reader, prefix, job)
        resource_evidence = resources_stopped(reader, prefix, job, out["finished_at"])
        model_attempts, tool_attempts = integer(out["model_attempts"]), integer(out["tool_attempts"])
        require(model_attempts <= local_limits["MaxModelCalls"] and tool_attempts <= local_limits["MaxToolCalls"]
                and model_attempts >= total["calls"], "local attempts reset/exceed original bound")
        result = out["result"]
        actual_restart = arm == "R" and activation is not None and result["ModelCalls"] > 0
        if arm == "R" and activation:
            require(model_attempts == source_cp["continuation"]["Result"]["ModelCalls"] + result["ModelCalls"]
                    and tool_attempts == source_cp["continuation"]["Result"]["ToolCalls"] + result["ToolCalls"], "restart local attempt offsets do not conserve source attempts")
        elif result["ModelCalls"]:
            require(model_attempts == result["ModelCalls"] and tool_attempts == result["ToolCalls"], "cumulative result/attempt mismatch")
        elif source_cp:
            require(model_attempts == source_cp["continuation"]["Result"]["ModelCalls"] and tool_attempts == source_cp["continuation"]["Result"]["ToolCalls"], "stopped result lost source attempts")
        effects_path = prefix + "/external-effects.log"
        effects = reader.blob(effects_path).count(b"\n") if reader.path(effects_path).exists() else 0
        require(effects == (1 if case["fault"] == "external_after" else 0), "unexpected external side-effect count")
        if arm != "N" and case["fault"] == "external_after":
            require(source_cp["continuation"]["Phase"] == "tool_inflight" and not comparison.exists(), "unsupported external call was restarted")
            status = "unsupported"
        elif result["Reason"] == "completed" and task:
            require(total["calls"] == model_attempts and out["budget_view"] == "ledger" and not out.get("error"), "completed execution omitted admissions or reported failure")
            status = "complete"
        else:
            occupancy = sum(total[k] for k in TOTAL_KEYS[1:])
            boundary = (total["calls"] >= limits["max_calls"] or limits["max_tokens"] - occupancy < protocol["profile"]["context_tokens"] + protocol["profile"]["max_output_tokens"]
                        or model_attempts >= local_limits["MaxModelCalls"] or tool_attempts >= local_limits["MaxToolCalls"]
                        or instant(out["started_at"]) >= instant(job["deadline"]))
            status = "budget_stop" if case["category"] == "budget_boundary" and boundary else "failed" if result["Reason"] == "failed" else "unknown"
        require(out["status"] == status, "worker status disagrees with independent classification")
        prefix_total = source["totals"] if source else totals()
        incremental = {k: total[k] - prefix_total[k] for k in TOTAL_KEYS}
        for name, expected in (("incremental_calls", incremental["calls"]), ("incremental_known_tokens", incremental["known_tokens"]),
                               ("unknown_occupancy", total["unknown_tokens"] + total["reserved_tokens"])):
            require(record[name] == expected, "parent cost arithmetic mismatch: " + name)
        wall = integer(record["wall_ms"])
        post_ms = integer(record["post_fault_ms"])
        require(post_ms <= wall and instant(out["finished_at"]) >= instant(out["started_at"]), "invalid duration accounting")
        row.update(status=status, met_expectation=status == row["expected"], budget_view=out["budget_view"], admissions=total["calls"],
                   model_attempts=model_attempts, tool_attempts=tool_attempts, budget_totals=total, prefix_totals=prefix_total,
                   post_fault_increment=incremental, known_plus_unknown_upper=total["known_tokens"] + total["unknown_tokens"] + total["reserved_tokens"],
                   simulated_cost_lower=total["known_tokens"] / 1_000_000,
                   simulated_cost_upper=(total["known_tokens"] + total["unknown_tokens"] + total["reserved_tokens"]) / 1_000_000,
                   actual_model_cost=0, task_passed=task, protected_files=protected_count, resource_evidence=resource_evidence,
                   authority_sha256=digest(disk), source_budget_sha256=digest(source) if source else None,
                   worker_error=out.get("error", ""),
                   restarted=actual_restart, wall_ms=wall, post_fault_ms=post_ms, checkpoint_bytes=integer(record["checkpoint_bytes"]))
    except (OSError, ValueError, KeyError, TypeError, OverflowError) as error:
        row["issues"].append(str(error))
        row["met_expectation"] = False
    return row


def fraction(numerator, denominator):
    return dict(numerator=numerator, denominator=denominator, rate=numerator / denominator if denominator else None)


def build_summary(reader, protocol):
    cases = scheduled_cases()
    require(protocol["version"] == 1 and protocol["cases"] == cases and protocol["arms"] == ["N", "S", "R"], "protocol must contain exactly the registered 24 cases × N/S/R; smaller/changed denominators are refused")
    expected_profile = dict(provider="controlled", endpoint="fixture://step-resume", model="p2-fixture",
                            context_tokens=128, max_output_tokens=32, source_sha256="a" * 64, verified_at="2026-11-01T00:00:00Z")
    require(protocol["profile"] == expected_profile and not protocol.get("real_model")
            and not protocol.get("budget_override") and not protocol.get("messages") and protocol["synthetic_price_per_million"] == 1
            and protocol["model_delay_ms"] == 25, "report is restricted to the frozen controlled profile/price/delay")
    rows = [audit_arm(reader, protocol, case, arm) for case in cases for arm in protocol["arms"]]
    results_path = reader.path("results.json")
    global_issues = []
    if results_path.exists():
        results = reader.json("results.json")
        expected = [(c["id"], a) for c in cases for a in protocol["arms"]]
        if len(results) != 72 or [(x.get("case_id"), x.get("arm")) for x in results] != expected:
            global_issues.append("results.json does not contain the complete registered ordered 72-arm denominator")
        else:
            for record in results:
                try:
                    require(record == reader.json(record["case_id"] + "-" + record["arm"] + "/arm.json"), "results.json differs from arm.json")
                except (OSError, ValueError, KeyError) as error:
                    global_issues.append(str(error))
    else:
        global_issues.append("results.json missing; all scheduled arms are retained in denominators")
    formal = protocol.get("id") == "p2-controlled-v0.1.0" and bool(re.fullmatch(r"[0-9a-f]{40,64}", protocol.get("source_commit", "")))
    if not formal:
        global_issues.append("development/calibration protocol: this report is not formal P2 evidence")
    rates = {}
    for arm in ("S", "R"):
        group = [r for r in rows if r["arm"] == arm]
        eligible = [r for r in group if r["eligible"]]
        active = [r for r in eligible if not r["terminal_reentry"]]
        terminal = [r for r in eligible if r["terminal_reentry"]]
        rates[arm] = dict(raw_all_scheduled=fraction(sum(r["status"] == "complete" for r in group), 24),
                          supported_scheduled=fraction(sum(r["status"] == "complete" for r in eligible), 19),
                          active_continuations=fraction(sum(r["status"] == "complete" for r in active), 18),
                          terminal_reentries=fraction(sum(r["status"] == "complete" for r in terminal), 1),
                          statuses={s: sum(r["status"] == s for r in group) for s in ("complete", "budget_stop", "unsupported", "failed", "unknown", "unstarted")})
    comparisons = []
    for case in cases:
        arms = {r["arm"]: r for r in rows if r["case_id"] == case["id"]}
        s, r = arms["S"], arms["R"]
        if case["eligible"] and case["fault"] != "terminal_checkpoint" and s["status"] == r["status"] == "complete" and r.get("restarted"):
            entry = {"case_id": case["id"]}
            for label, field in (("admissions", "admissions"), ("known_units", "budget_totals"), ("upper_units", "known_plus_unknown_upper"), ("wall_ms", "wall_ms"), ("post_fault_ms", "post_fault_ms")):
                sv = s[field]["known_tokens"] if field == "budget_totals" else s[field]
                rv = r[field]["known_tokens"] if field == "budget_totals" else r[field]
                entry[label] = {"S": sv, "R": rv, "R_minus_S": rv - sv, "saving_fraction": (rv - sv) / rv if rv else None}
            comparisons.append(entry)
    means = {}
    for metric in ("admissions", "known_units", "upper_units", "wall_ms", "post_fault_ms"):
        values = [c[metric] for c in comparisons]
        means[metric] = {k: statistics.mean(x[k] for x in values if x[k] is not None) if any(x[k] is not None for x in values) else None
                         for k in ("S", "R", "R_minus_S", "saving_fraction")}
    retained_passed = not global_issues and all(r.get("met_expectation") for r in rows)
    return dict(version=1, run=str(reader.root), protocol_sha256=digest(protocol), formal_protocol=formal,
                scheduled_cases=24, scheduled_arms=72, supported_cases=19, active_supported_cases=18, terminal_reentry_cases=1,
                global_issues=global_issues, retained_evidence_passed=retained_passed,
                independent_audit_passed=False, live_resource_audit=dict(provided=False, verified=False),
                recovery_rates=rates, arms=rows, performance=dict(included_cases=len(comparisons), cases=comparisons, means=means),
                accounting=dict(kind="controlled synthetic usage units", simulated_price_per_million_units=1, real_model_cost=0,
                                unknown_units_are_reservation_upper_bounds=True, admissions_are_distinct_from_local_attempts=True),
                limitations=["Read-only file audit, without writer locks: run only after the batch and its Go resource audit have stopped writing.",
                             "Historical resource reports cannot establish that all resources are stopped now; consult the separate Go live resource audit.",
                             "Timing includes the registered 25 ms model delay, process/serialization overhead and Docker sleep gates; it is not real model latency.",
                             "Synthetic token-like units and simulated prices do not measure real-model token, money or task-quality savings.",
                             "Fault markers and retained Docker inspection are evidence emitted by the frozen driver, not an independent OS kill monitor.",
                             "Checkpoint bytes are the driver's checkpoint-file measure, not total storage/restore-backup/trace overhead."])


def attach_go_audit(summary, reader, audit_reader, protocol):
    """Bind Go's separate live reconciliation to our independent disk audit."""
    audit_result = dict(provided=True, path=str(audit_reader.root), verified=False, issues=[])
    summary["live_resource_audit"] = audit_result
    try:
        go = audit_reader.json("summary.json")
        expected = [(c["id"], a) for c in scheduled_cases() for a in ("N", "S", "R")]
        item_files, file_issues = {}, []
        for case_id, arm in expected:
            prefix = case_id + "-" + arm
            try:
                item_files[prefix] = audit_reader.json(prefix + ".json")
            except (OSError, ValueError, KeyError, TypeError) as error:
                file_issues.append(prefix + ": " + str(error))
        require(not file_issues, "missing/invalid Go per-arm evidence: " + "; ".join(file_issues))
        require(go["version"] == 1 and go["audit_protocol"] == "p2-read-only-postrun-audit-v1"
                and go["source_root"] == str(reader.root) and go["protocol_sha256"] == digest(protocol)
                and go["protocol_file_sha256"] == reader.index["protocol.json"]["sha256"]
                and go["protocol"] == protocol and go["binary_sha256"] == protocol["binary_sha256"], "Go audit source/protocol/binary identity mismatch")
        require(instant(go["finished_at"]) >= instant(go["started_at"]), "Go audit times reversed")
        require(go["expected_arms"] == go["audited_arms"] == len(go["items"]) == 72
                and [(i["case_id"], i["arm"]) for i in go["items"]] == expected, "Go audit reduced/changed scheduled denominator")
        passed, stopped = 0, 0
        for item, row in zip(go["items"], summary["arms"]):
            prefix = row["case_id"] + "-" + row["arm"]
            require(item == item_files[prefix], "Go audit summary/per-arm record mismatch: " + prefix)
            require(not row["issues"] and item["source_root"] == str(reader.path(prefix))
                    and item["expected"] == row["expected"] and item["observed_status"] == row["status"]
                    and item["issues"] == [] and item["passed"] is True, "Go audit failed or disagrees with independent evidence: " + prefix)
            out = reader.json(prefix + "/outcome.json")
            job = reader.json(prefix + "/job.json")
            require(instant(item["observed_at"]) >= instant(out["finished_at"]), "Go resource observation predates final worker: " + prefix)
            require(digest(item["outcome_budget"]) == row["authority_sha256"]
                    and item["model_attempts"] == row["model_attempts"] and item["tool_attempts"] == row["tool_attempts"], "Go audit budget/counts differ from disk: " + prefix)
            if row["arm"] != "N":
                require(digest(item["source_budget"]) == row["source_budget_sha256"], "Go audit source budget differs: " + prefix)
            require(item["value_is_two"] == row["task_passed"] and item["protected_passed"] is True
                    and item["resources_stopped"] is True, "Go resource/workspace evidence disagrees: " + prefix)
            if job["case"]["category"] == "container_killed":
                report = item["resource_report"]
                job_sha = digest(job)
                registry = dict(schema_version=1, campaign_id="p2-" + job_sha[:32], plan_sha256=job_sha, policy=job["policy"])
                require(report["registry"] == registry and report["stopped"] is True, "Go live registry/stopped report differs: " + prefix)
                intents = {}
                for path in reader.path(prefix + "/resources").glob("*/intent.json"):
                    intent = reader.json(path.relative_to(reader.root).as_posix())
                    require(intent["owner"]["registry"] == registry and intent["image"] == job["docker"]["image"], "Go live resource intent differs from job")
                    intents[intent["command_id"]] = intent
                commands = report["commands"]
                require(len(commands) == len(intents) and len({x["command_id"] for x in commands}) == len(commands), "Go live resource report omitted/duplicated an intent")
                for command in commands:
                    intent = intents[command["command_id"]]
                    require(command["name"] == intent["name"] and command["state"] in ("absent", "removed") and not command.get("error"), "Go live resource is not proven absent/removed")
                    created_path = prefix + "/resources/" + command["command_id"] + "/created.json"
                    if reader.path(created_path).exists():
                        created = reader.json(created_path)
                        require(command.get("container_id") == created["container_id"], "Go live resource container ID differs from disk")
            passed += 1
            stopped += 1
        require(not go["issues"] and go["passed_arms"] == passed == 72 and go["failed_arms"] == 0
                and go["resources_stopped_arms"] == stopped and go["passed"] is True, "Go audit aggregate counters disagree with its evidence")
        audit_result.update(verified=True, observed_at=go["finished_at"], independently_bound_items=passed,
                            protocol_sha256=go["protocol_sha256"], binary_sha256=go["binary_sha256"])
    except (OSError, ValueError, KeyError, TypeError) as error:
        audit_result["issues"].append(str(error))
    summary["independent_audit_passed"] = summary["retained_evidence_passed"] and audit_result["verified"]


def markdown(summary):
    lines = ["# P2 controlled fault experiment — independent retained-evidence audit", "", f"Source: `{summary['run']}`", "",
             f"Protocol JSON digest: `{summary['protocol_sha256']}`. Registered denominator: **24 cases × 3 arms = 72**, supported 19, active continuation 18, terminal reentry 1.", "",
             "This report uses recomputed disk-ledger totals and direct workspace checks. Worker success/safety booleans are not audit evidence. Missing/invalid arms stay in the denominators.", ""]
    live = summary["live_resource_audit"]
    if live["provided"]:
        lines += [f"Separate Go live resource audit: `{live['path']}`; independently bound and verified: **{live['verified']}**. Combined retained-evidence and live-audit acceptance: **{summary['independent_audit_passed']}**.", ""]
        lines += ["- Go audit: " + x for x in live.get("issues", [])]
    else:
        lines += ["**Live resources have not been audited in this report (`--audit` absent). Final combined acceptance is not established.**", ""]
    if summary["global_issues"]:
        lines += ["Audit qualifications:", ""] + ["- " + x for x in summary["global_issues"]] + [""]
    lines += ["| Case | N | S | R |", "|---|---|---|---|"]
    for case in scheduled_cases():
        cells = []
        for arm in ("N", "S", "R"):
            r = next(x for x in summary["arms"] if x["case_id"] == case["id"] and x["arm"] == arm)
            cell = r["status"]
            if "admissions" in r:
                t = r["budget_totals"]
                cell += f"; adm {r['admissions']}, attempts M/T {r['model_attempts']}/{r['tool_attempts']}; K/U/P {t['known_tokens']}/{t['unknown_tokens']}/{t['reserved_tokens']}"
            cells.append(cell)
        lines.append("| " + case["id"] + " | " + " | ".join(cells) + " |")
    lines += ["", "K = settled known units; U = unknown upper-bound occupancy; P = in-flight reserved occupancy. Admission counts and local attempts are different measures.", "", "## Recovery denominators", "", "| Arm | All 24 scheduled | Supported 19 | Active continuation 18 | Terminal reentry 1 |", "|---|---|---|---|---|"]
    for arm, rate in summary["recovery_rates"].items():
        cells = [f"{rate[k]['numerator']}/{rate[k]['denominator']}" for k in ("raw_all_scheduled", "supported_scheduled", "active_continuations", "terminal_reentries")]
        lines.append("| " + arm + " | " + " | ".join(cells) + " |")
    lines += ["", "Budget stops and unsupported external effects are safe-stop outcomes, never completion successes. Rates use every prescheduled member, including unknown/unstarted arms.", "", "## Prefix and post-fault accounting", "", "| Arm | Prefix admissions / known / unknown+reserved | Post admissions / known / unknown+reserved delta | Final known+unknown upper | Simulated cost interval | Wall / post ms |", "|---|---|---|---|---|---|"]
    for r in summary["arms"]:
        if "budget_totals" not in r:
            continue
        p, inc = r["prefix_totals"], r["post_fault_increment"]
        lines.append(f"| {r['case_id']}-{r['arm']} | {p['calls']} / {p['known_tokens']} / {p['unknown_tokens'] + p['reserved_tokens']} | {inc['calls']} / {inc['known_tokens']} / {inc['unknown_tokens'] + inc['reserved_tokens']} | {r['known_plus_unknown_upper']} | {r['simulated_cost_lower']:.8f}–{r['simulated_cost_upper']:.8f} | {r['wall_ms']} / {r['post_fault_ms']} |")
    lines += ["", "Synthetic price: **1 simulated unit per million controlled usage units**. Actual model spend: **0**. Unknown occupancy is an upper bound, not observed usage. These figures do not show real-model token or money savings.", "", "## Comparable completed continuations", "", f"Included {summary['performance']['included_cases']} pairs: both S and R independently complete, R actually executes a fresh restart; terminal, budget and unsupported cases are excluded. Positive R−S favors S; negative values are retained.", "", "| Case | Admissions R−S | Known units R−S | Upper units R−S | Wall ms R−S | Post ms R−S |", "|---|---|---|---|---|---|"]
    for c in summary["performance"]["cases"]:
        lines.append("| " + c["case_id"] + " | " + " | ".join(str(c[k]["R_minus_S"]) for k in ("admissions", "known_units", "upper_units", "wall_ms", "post_fault_ms")) + " |")
    means = summary["performance"]["means"]
    lines.append("| Mean | " + " | ".join("N/A" if means[k]["R_minus_S"] is None else f"{means[k]['R_minus_S']:.3f}" for k in ("admissions", "known_units", "upper_units", "wall_ms", "post_fault_ms")) + " |")
    lines.append("| Mean pair saving % | " + " | ".join("N/A" if means[k]["saving_fraction"] is None else f"{means[k]['saving_fraction'] * 100:.2f}%" for k in ("admissions", "known_units", "upper_units", "wall_ms", "post_fault_ms")) + " |")
    lines += ["", "Per-pair S/R values and saving fractions, with arithmetic means, are in summary.json. Wall times include artificial delay and container gates; no real-model speed claim follows.", "", "## Invalid or incomplete evidence", ""]
    bad = [r for r in summary["arms"] if r["issues"]]
    lines += [f"- **{r['case_id']}-{r['arm']}**: " + "; ".join(r["issues"]).replace("\n", " ") for r in bad] or ["No per-arm evidence errors found."]
    lines += ["", "## Resource evidence and limitations", ""] + ["- " + x for x in summary["limitations"]]
    lines += ["", "Artifacts remain at the source path. summary.json includes an index of SHA-256 hashes and sizes for protocol, results, job/source/arm/outcome records and important checked evidence; messages and large traces are not copied.", ""]
    return "\n".join(lines)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--audit", type=Path, help="optional separate Go read-only audit output directory")
    args = parser.parse_args()
    run = args.run.resolve(strict=True)
    output = args.output.absolute()
    require(run.is_dir(), "--run must be an existing directory")
    require(not output.exists() and not output.is_symlink(), "--output must be a new directory")
    parent = output.parent.resolve(strict=True)
    output = parent / output.name
    require(run != output and run not in output.parents, "output cannot modify the input run")
    reader = Reader(run)
    protocol = reader.json("protocol.json")
    summary = build_summary(reader, protocol)
    if args.audit:
        audit_reader = Reader(args.audit.resolve(strict=True))
        require(audit_reader.root != run and run not in audit_reader.root.parents, "Go audit evidence must be outside the input run")
        require(audit_reader.root != output and audit_reader.root not in output.parents, "output cannot modify the Go audit evidence")
        attach_go_audit(summary, reader, audit_reader, protocol)
        summary["audit_artifact_root"] = str(audit_reader.root)
        summary["audit_artifact_index"] = dict(sorted(audit_reader.index.items()))
    summary["artifact_index"] = dict(sorted(reader.index.items()))
    summary["reporter_sha256"] = hashlib.sha256(Path(__file__).read_bytes()).hexdigest()
    summary["generated_at"] = dt.datetime.now(dt.timezone.utc).isoformat()
    output.mkdir(mode=0o700)
    with (output / "summary.json").open("x", encoding="utf-8") as stream:
        json.dump(summary, stream, ensure_ascii=False, indent=2, allow_nan=False)
        stream.write("\n")
    with (output / "REPORT.md").open("x", encoding="utf-8") as stream:
        stream.write(markdown(summary))
    print(f"Report: {output / 'REPORT.md'}; independent audit passed: {summary['independent_audit_passed']}")
    return 0 if summary["independent_audit_passed"] else 1


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (OSError, ValueError, KeyError, TypeError) as error:
        print("p2-report: " + str(error), file=sys.stderr)
        sys.exit(2)
