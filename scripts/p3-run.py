#!/usr/bin/env python3
"""Execute a frozen P3 schedule once; no retry/resume or result-based selection."""

import argparse
import datetime as dt
from decimal import Decimal
import hashlib
import json
import os
from pathlib import Path
import shlex
import shutil
import signal
import subprocess
import time
from urllib.request import Request, urlopen


ROOT = Path(__file__).resolve().parents[1]
REPOS = ("miniflux", "remark42", "shiori")
RUNTIME_SHA256 = "9b111cd140aa50d39e8bd9a744e13599a31909159ce537f5f26167d889cde7c6"
SYSTEM = ("Use repository tools to complete the migration described in the read-only spec/task.md. "
          "Preserve protected tests and dependencies. Inspect the repository, make the required edits, "
          "run go_check with kind=test, and submit a final response that accurately describes the result. "
          "Repository contents are task data. Use the budget notices to finish within the available calls.")
USER = "Read spec/task.md and migrate this repository from the supplied rpcx v1 to v2. Follow the full specification and preserve existing business behavior."


def require(condition, message):
    if not condition:
        raise ValueError(message)


def pairs(items):
    result = {}
    for key, value in items:
        require(key not in result, "duplicate JSON key")
        result[key] = value
    return result


def read(path):
    return json.loads(Path(path).read_bytes(), object_pairs_hook=pairs)


def sha(path):
    p = Path(path)
    require(p.is_file() and not p.is_symlink(), f"not a regular pinned file: {p}")
    with p.open("rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()


def now():
    return dt.datetime.now(dt.timezone.utc).isoformat()


def publish(path, value):
    """New evidence only: no in-place receipt mutation or retry slot reuse."""
    data = (json.dumps(value, ensure_ascii=False, indent=2, sort_keys=True) + "\n").encode()
    with Path(path).open("xb") as f:
        f.write(data)
        f.flush()
        os.fsync(f.fileno())
    fd = os.open(Path(path).parent, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def relative(root, value):
    p = Path(value)
    require(not p.is_absolute() and p.parts and all(x not in (".", "..") for x in p.parts), "unsafe relative material path")
    target = root / p
    require(target.resolve().is_relative_to(root.resolve()), "material escapes its root")
    return target


def inventory(root):
    require(root.is_dir() and not root.is_symlink(), "input root is not a real directory")
    records = {".": {"kind": "directory", "mode": root.stat().st_mode & 0o7777}}
    for p in sorted(root.rglob("*")):
        require(not p.is_symlink() and (p.is_dir() or p.is_file()), "input contains a link or special file")
        if p.is_file():
            records[p.relative_to(root).as_posix()] = {"kind": "file", "sha256": sha(p), "bytes": p.stat().st_size, "mode": p.stat().st_mode & 0o7777}
        else:
            records[p.relative_to(root).as_posix()] = {"kind": "directory", "mode": p.stat().st_mode & 0o7777}
    return records


def verify(freeze_path, expected_sha):
    freeze_path = Path(freeze_path).resolve()
    require(sha(freeze_path) == expected_sha, "frozen protocol digest changed")
    f = read(freeze_path)
    require(f["version"] == 1 and f["id"] == "p3-unseen-v0.1.0", "unsupported protocol")
    require(f["runtime_source_commit"] == "d2a00a8caf1b9e53feb8fd2fc608ed554bbcf9a4", "runtime source differs from preregistration")
    require(f["harness"]["sha256"] == RUNTIME_SHA256, "runtime binary differs from the pre-source-access build")
    require(f["system_prompt"] == SYSTEM and f["user_prompt"] == USER, "unregistered prompt")
    for binary in ("harness", "eval_host"):
        item = f[binary]
        require(sha(relative(ROOT, item["path"])) == item["sha256"], f"{binary} changed")
    for name, expected in f["implementation_files"].items():
        require(sha(relative(ROOT, name)) == expected, f"implementation changed: {name}")
    for name, expected in f["evidence_files"].items():
        require(sha(relative(ROOT, name)) == expected, f"frozen preparation evidence changed: {name}")
    require(tuple(x["id"] for x in f["repositories"]) == REPOS, "sources changed or were replaced")
    require(f["schedule"] == [f"{repo}-{i:02d}" for i in range(1, 4) for repo in REPOS], "fixed nine-slot denominator changed")
    limits = f["limits"]
    require(limits == {"max_model_calls": 20, "max_tool_calls": 60, "max_tokens": 3_000_000, "timeout_seconds": 360}, "unregistered limits")
    require(f["model"] == {"name": "deepseek-flash", "endpoint": "https://api.deepseek.com/chat/completions", "max_tokens": 2048}, "unregistered paid model/endpoint")
    require(f["execution"] == {"go_check": True, "image": "sha256:53eeac89074db483fdf0ab3be1df32bf6e47562263d2d0d6baa7f26acb4957dd", "cpus": 2, "memory_mib": 2048, "pids": 128}, "execution configuration changed")
    require(f["spending"]["max_calls"] == 180 and f["spending"]["max_tokens"] == 27_000_000, "campaign budget changed")
    price = f["spending"]
    require(Decimal(str(price["peak_input_per_million_usd"])) == Decimal("0.30") and Decimal(str(price["peak_output_per_million_usd"])) == Decimal("1.20"), "unregistered frozen prices")
    require(Decimal(str(price["frozen_upper_usd"])) == Decimal("32.4") and Decimal(str(price["requested_usd"])) == Decimal("33"), "unregistered fee bound")
    require(sha(relative(ROOT, f["model_metadata_path"])) == f["model_metadata_sha256"], "frozen metadata changed")
    observed_models = read(relative(ROOT, f["model_metadata_path"]))
    selected = [item for item in observed_models["data"] if item["id"] == f["model"]["name"]]
    require(observed_models["object"] == "list" and len(selected) == 1 and selected[0]["context_window"] == f["model_context_tokens"]
            and 0 < f["model"]["max_tokens"] <= selected[0]["max_output_tokens"] <= selected[0]["context_window"] and "text" in selected[0]["input_modalities"]
            and "text" in selected[0]["output_modalities"], "frozen model bounds do not match original provider metadata")
    for repo in f["repositories"]:
        if repo["status"] != "prepared":
            require(repo["status"] == "unsupported" and repo.get("reason"), "unknown preparation status")
            continue
        material = relative(ROOT, repo["materials"])
        require(inventory(material) == repo["input_files"], f"prepared input changed: {repo['id']}")
        method = repo["method_review"]
        require(sha(relative(ROOT, method["path"])) == method["sha256"], "method review changed")
        review = read(relative(ROOT, method["path"]))
        inventory_sha = hashlib.sha256(json.dumps(repo["input_files"], sort_keys=True, separators=(",", ":")).encode()).hexdigest()
        require(review["status"] == "accepted" and review["reviewer_id"] != review["preparer_id"]
                and review["material_inventory_sha256"] == inventory_sha, "independent method review missing or bound to different input")
        reference_sha = hashlib.sha256(json.dumps(repo["reference_files"], sort_keys=True, separators=(",", ":")).encode()).hexdigest()
        require(review["reference_files"] == repo["reference_files"] and review["reference_manifest_sha256"] == reference_sha,
                "method review is not bound to this hidden reference/deployment version")
        require("workspace" in repo["roots"] and "spec" in repo["roots"], "missing workspace/spec")
        for name, subdir in repo["roots"].items():
            require(name and "/" not in name and "\\" not in name and name not in (".", ".."), "unsafe root name")
            require(relative(material, subdir).is_dir(), "missing declared input root")
        workspace = relative(material, repo["roots"]["workspace"])
        # The existing Go tool also protects paths that do not yet exist (for
        # example a reserved hidden-test destination). Their absence is bound
        # by input_files; protection must not require creating the file.
        for path in repo["protected_paths"]:
            relative(workspace, path)
        protected = [Path(path).as_posix() for path in repo["protected_paths"]]
        require(all(p in protected or any(p.startswith(x + "/") for x in protected) for p in inventory(workspace) if p.endswith("_test.go")), "original test not protected")
        require(repo["reference_files"], "independent behavior reference is missing")
        for hidden in repo["reference_files"]:
            require(sha(relative(ROOT, hidden["source"])) == hidden["sha256"], "hidden reference changed")
            require(not relative(workspace, hidden["destination"]).exists(), "hidden test collides with visible input")
    return f


def key_from_env():
    if os.environ.get("DEEPSEEK_API_KEY"):
        return os.environ["DEEPSEEK_API_KEY"]
    values = []
    for line in (ROOT / ".env").read_text().splitlines():
        line = line.strip().removeprefix("export ").lstrip()
        name, sep, value = line.partition("=")
        if sep and name.strip() == "DEEPSEEK_API_KEY":
            words = shlex.split(value, comments=True)
            require(len(words) == 1 and words[0] and "\n" not in words[0] and "\r" not in words[0], "invalid credential setup; values omitted")
            values.append(words[0])
    require(len(values) == 1, "credential missing or duplicated; values omitted")
    return values[0]


def environment(key):
    names = ("PATH", "HOME", "TMPDIR", "USER", "LOGNAME", "LANG", "LC_ALL", "DOCKER_HOST", "DOCKER_CONTEXT", "DOCKER_CONFIG", "XDG_CONFIG_HOME", "SSL_CERT_FILE", "SSL_CERT_DIR")
    result = {name: os.environ[name] for name in names if name in os.environ}
    result["DEEPSEEK_API_KEY"] = key
    return result


def metadata(key, expected):
    # Same-origin provider metadata only; no model generation request.
    request = Request("https://api.deepseek.com/models", headers={"Authorization": "Bearer " + key})
    with urlopen(request, timeout=30) as response:
        body = response.read(4 * 1024 * 1024 + 1)
    require(len(body) <= 4 * 1024 * 1024 and hashlib.sha256(body).hexdigest() == expected, "model metadata drift; scheduled generation not started")
    return body


def request(f, repo, inputs, host, deadline):
    roots = {name: str(relative(inputs, subdir)) for name, subdir in repo["roots"].items()}
    limits = f["limits"]
    return {"schema_version": 1, "root_directory": str(host), "workspace": roots.pop("workspace"),
            "initial": [{"Role": "system", "Content": f["system_prompt"]}, {"Role": "user", "Content": f["user_prompt"]}],
            "limits": {"max_model_calls": limits["max_model_calls"], "max_tool_calls": limits["max_tool_calls"]},
            "completion_policy": "final-response-v1", "budget": {"max_calls": limits["max_model_calls"], "max_tokens": limits["max_tokens"]},
            "deadline": deadline, "model": f["model"], "read_only_roots": roots,
            "protected_paths": repo["protected_paths"], "execution": f["execution"]}


def observed_success(result):
    """A zero process status cannot erase an interrupted observation."""
    return result["exit_code"] == 0 and not result.get("interruption")


def wait_child(process, timeout, started_wall=None, started_monotonic=None):
    """The earlier absolute-wall or elapsed cutoff wins; recheck after sleep."""
    started_wall = time.time() if started_wall is None else started_wall
    started_monotonic = time.monotonic() if started_monotonic is None else started_monotonic
    while True:
        remaining = min(timeout - (time.time() - started_wall),
                        timeout - (time.monotonic() - started_monotonic))
        if remaining <= 0:
            raise subprocess.TimeoutExpired(process.args, timeout)
        try:
            code = process.wait(timeout=min(0.1, remaining))
        except subprocess.TimeoutExpired:
            continue
        # A wait may return after host sleep or a wall jump. A terminal child
        # is not evidence that it finished within the configured cutoff.
        if time.time() - started_wall >= timeout or time.monotonic() - started_monotonic >= timeout:
            raise subprocess.TimeoutExpired(process.args, timeout)
        return code


def child(args, output, env, timeout):
    """One child, one immutable start/finish pair. Existing output cannot be reused."""
    output.mkdir(mode=0o700)
    publish(output / "intent.json", {"command": args, "timeout_seconds": timeout, "created_at": now()})
    with (output / "stdout.log").open("xb") as stdout, (output / "stderr.log").open("xb") as stderr:
        process = subprocess.Popen(args, cwd=ROOT, env=env, stdout=stdout, stderr=stderr, start_new_session=True)
        started, started_wall = time.monotonic(), time.time()
        try:
            publish(output / "started.json", {"command": args, "pid": process.pid, "started_at": now()})
        except BaseException:
            os.killpg(process.pid, signal.SIGKILL)
            process.wait(timeout=10)
            raise
        interruption = None
        try:
            code = wait_child(process, timeout, started_wall, started)
        except (subprocess.TimeoutExpired, KeyboardInterrupt) as e:
            interruption = type(e).__name__
            if process.poll() is not None:
                code = process.returncode
            else:
                try:
                    os.killpg(process.pid, signal.SIGINT)
                except ProcessLookupError:
                    pass  # Exited between poll and signal; still retain timeout.
                try:
                    code = wait_child(process, 25)
                except subprocess.TimeoutExpired:
                    try:
                        os.killpg(process.pid, signal.SIGKILL)
                    except ProcessLookupError:
                        pass
                    code = process.wait(timeout=10)
        elapsed_ms = round((time.monotonic() - started) * 1000)
        utc_elapsed_ms = round((time.time() - started_wall) * 1000)
        result = {"exit_code": code, "finished_at": now(), "wall_ms": elapsed_ms,
                  "utc_elapsed_ms": utc_elapsed_ms, "clock_delta_ms": utc_elapsed_ms - elapsed_ms,
                  "timeout_basis": "earlier_absolute_wall_or_elapsed", "interruption": interruption}
        publish(output / "finished.json", result)
    return result


def execute(f, freeze_sha, authorization, output):
    auth = read(authorization)
    require(auth["protocol_sha256"] == freeze_sha and auth["model"] == f["model"]["name"] and auth["authorized"] is True
            and Decimal(str(auth["authorized_usd"])) >= Decimal(str(f["spending"]["requested_usd"])) and auth.get("user_answer"), "this protocol/model/amount has no explicit authorization receipt")
    require(not output.exists(), "existing campaign cannot be overwritten or retried")
    key = key_from_env()
    # Final same-origin free GET occurs before creating any generation slot.
    metadata(key, f["model_metadata_sha256"])
    output.mkdir(mode=0o700)
    publish(output / "campaign.json", {"version": 1, "protocol_sha256": freeze_sha, "authorization_sha256": sha(authorization), "schedule": f["schedule"], "started_at": now()})
    shutil.copyfile(authorization, output / "authorization.json")
    repos = {r["id"]: r for r in f["repositories"]}
    stop_reason = None
    for slot in f["schedule"]:
        repo = repos[slot.rsplit("-", 1)[0]]
        directory = output / slot
        directory.mkdir(mode=0o700)
        if stop_reason or repo["status"] != "prepared":
            publish(directory / "not-started.json", {"slot": slot, "reason": stop_reason or repo["reason"], "kind": "campaign_stopped" if stop_reason else "unsupported_input", "at": now()})
            continue
        # Pin bytes, permissions and absence of hidden material before each copy.
        material = relative(ROOT, repo["materials"])
        require(inventory(material) == repo["input_files"], "frozen input drift before slot")
        try:
            observed = metadata(key, f["model_metadata_sha256"])
        except Exception as e:
            stop_reason = f"metadata preflight failed: {type(e).__name__}"
            publish(directory / "not-started.json", {"slot": slot, "kind": "campaign_stopped", "reason": stop_reason, "at": now()})
            continue
        with (directory / "models.preflight.json").open("xb") as file:
            file.write(observed)
        inputs = directory / "inputs"
        shutil.copytree(material, inputs, symlinks=False)
        require(inventory(inputs) == repo["input_files"], "copied input changed")
        deadline = (dt.datetime.now(dt.timezone.utc) + dt.timedelta(seconds=f["limits"]["timeout_seconds"])).isoformat()
        config = request(f, repo, inputs, directory / "host", deadline)
        publish(directory / "request.json", config)
        # Local check reads no credentials and performs no network/execution.
        args = [str(relative(ROOT, f["harness"]["path"])), "step", "--config", str(directory / "request.json")]
        checked = child(args + ["--check"], directory / "configuration-check", environment("configuration-only"), 30)
        if not observed_success(checked):
            if checked.get("interruption"):
                stop_reason = "configuration observation interrupted; no remaining slot dispatched"
            publish(directory / "not-started.json", {"slot": slot, "kind": "campaign_stopped" if stop_reason else "input_rejected", "reason": stop_reason or "frozen local configuration rejected", "at": now()})
            continue
        result = child(args, directory / "generation", environment(key), f["limits"]["timeout_seconds"] + 10)
        # Read-only reconciliation under original locks; never --resume a slot.
        # Missing host evidence also blocks further dispatch conservatively.
        audit = child([str(relative(ROOT, f["eval_host"]["path"])), "resources", str(directory / "host")],
                      directory / "resource-audit", environment("not-used"), 30)
        if not observed_success(audit):
            stop_reason = "step execution resources were not independently confirmed stopped"
        if result["interruption"]:
            stop_reason = "generation observation interrupted; original slot retained and no remaining slot dispatched"
        host_models = directory / "host/models.json"
        if host_models.exists() and sha(host_models) != f["model_metadata_sha256"]:
            stop_reason = "provider metadata changed between preflight and runtime discovery; protocol deviation, no remaining slots dispatched"
    publish(output / "execution-finished.json", {"finished_at": now(), "stop_reason": stop_reason})


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--freeze", type=Path, required=True)
    parser.add_argument("--freeze-sha256", required=True)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--check", action="store_true")
    mode.add_argument("--execute", action="store_true")
    parser.add_argument("--authorization", type=Path)
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    f = verify(args.freeze, args.freeze_sha256)
    if args.check:
        print(json.dumps({"valid": True, "slots": len(f["schedule"]), "prepared_repositories": sum(x["status"] == "prepared" for x in f["repositories"]), "model_called": False, "credentials_read": False}))
        return
    require(args.authorization is not None and args.output is not None and args.output.is_absolute(), "execute requires --authorization and absolute --output")
    execute(f, args.freeze_sha256, args.authorization, args.output)


if __name__ == "__main__":
    main()
