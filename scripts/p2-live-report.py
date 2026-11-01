#!/usr/bin/env python3
"""只读核验独立的 P2 DeepSeek 真实六臂实验；绝不发起模型或网络请求。"""

import argparse
import datetime as dt
from decimal import Decimal
import hashlib
import importlib.util
import json
from pathlib import Path
import re
import sys
from urllib.parse import urlparse


# Reuse only generic file/budget primitives, never the controlled audit_arm.
sys.dont_write_bytecode = True
_spec = importlib.util.spec_from_file_location("p2_common", Path(__file__).with_name("p2-report.py"))
c = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(c)

PRICE_IN = Decimal("0.30")
PRICE_OUT = Decimal("1.20")
MILLION = Decimal(1_000_000)
CAP_CALLS = 48
CAP_TOKENS = 8_680_000
CAP_USD = Decimal("10.416")
ARM_NAMES = ("N", "S", "R")
LIVE_CASES = [x for x in c.scheduled_cases() if x["id"] in ("L2", "C4")]
LIVE_TEXT = (
    ("system", "Use repository tools on workspace. Read value.txt, change zero to one, inspect that intermediate value, then change one to two. Preserve other files. Submit a final response after completing the changes. Use the budget notices to finish within the available calls."),
    ("user", "Complete the two successive replacements and intermediate inspection in value.txt. The final entire file must contain exactly two, without extra whitespace."),
)


def arm_limits(case_id, arm):
    return dict(max_calls=8, max_tokens=2_140_000 if case_id == "L2" and arm != "N" else 1_100_000)


def usage(value, profile):
    c.require(isinstance(value, dict), "provider usage is missing")
    i, o, t = (c.integer(value[k]) for k in ("InputTokens", "OutputTokens", "TotalTokens"))
    c.require(i + o == t and i <= profile["context_tokens"] and o <= profile["max_output_tokens"], "invalid provider usage")
    hit, miss = value.get("CacheHitTokens"), value.get("CacheMissTokens")
    c.require((hit is None or 0 <= c.integer(hit) <= i) and (miss is None or 0 <= c.integer(miss) <= i), "invalid provider cache counts")
    c.require(hit is None or miss is None or hit + miss == i, "provider cache counts do not sum to input")
    return i, o, t


def estimated_cost(input_tokens, output_tokens):
    return (Decimal(input_tokens) * PRICE_IN + Decimal(output_tokens) * PRICE_OUT) / MILLION


def check_freeze(reader):
    protocol = reader.json("protocol.json")
    price = reader.json("price-plan.json")
    profile = protocol["profile"]
    endpoint = urlparse(profile["endpoint"])
    c.require(protocol["version"] == 1 and protocol["id"] == "p2-live-v0.1.0" and protocol.get("real_model") is True
              and protocol["cases"] == LIVE_CASES and protocol["arms"] == list(ARM_NAMES), "真实协议必须严格为 L2/C4 × N/S/R 六臂")
    c.require(re.fullmatch(r"[0-9a-f]{40,64}", protocol["source_commit"]) and c.HEX.fullmatch(protocol["binary_sha256"]), "freeze source/binary identity is missing")
    c.require(profile["provider"] == "deepseek" and profile["model"] == "deepseek-flash"
              and endpoint.scheme == "https" and endpoint.hostname == "api.deepseek.com"
              and endpoint.port in (None, 443) and endpoint.path == "/chat/completions"
              and not endpoint.username and not endpoint.password and not endpoint.query and not endpoint.fragment,
              "真实模型端点/模型超出冻结范围")
    c.require(profile["max_output_tokens"] == 1024 and protocol["model_delay_ms"] == 0
              and protocol["synthetic_price_per_million"] == 0 and protocol["docker"]["kind"] == "", "真实协议混入受控 delay/模拟价格/容器配置")
    c.instant(protocol["created_at"])
    c.instant(profile["verified_at"])
    raw = reader.blob("models.json")
    c.require(hashlib.sha256(raw).hexdigest() == profile["source_sha256"], "freeze models.json 与 Profile 来源摘要不同")
    metadata = json.loads(raw, object_pairs_hook=c.pairs)
    selected = [x for x in metadata["data"] if x["id"] == "deepseek-flash"]
    c.require(metadata["object"] == "list" and len(selected) == 1 and selected[0]["context_window"] == profile["context_tokens"]
              and selected[0]["max_output_tokens"] >= profile["max_output_tokens"] and "text" in selected[0]["input_modalities"]
              and "text" in selected[0]["output_modalities"], "freeze 模型能力与 Profile 不符")
    q = c.integer(profile["context_tokens"], 1) + c.integer(profile["max_output_tokens"], 1)
    c.require(q <= 1_100_000 and 2 * q <= 2_140_000, "冻结 reservation 不适合逐臂预算")
    c.require(price["model"] == "deepseek-flash" and price["max_admitted_calls"] == CAP_CALLS
              and price["max_cumulative_tokens"] == CAP_TOKENS
              and Decimal(str(price["peak_input_per_million_usd"])) == PRICE_IN
              and Decimal(str(price["peak_output_per_million_usd"])) == PRICE_OUT
              and Decimal(str(price["frozen_price_upper_usd"])) == CAP_USD
              and Decimal(str(price["requested_authorization_usd"])) == Decimal(11), "价格/授权上限与冻结范围不同")
    c.require(sum(arm_limits(x["id"], a)["max_calls"] for x in LIVE_CASES for a in ARM_NAMES) == CAP_CALLS
              and sum(arm_limits(x["id"], a)["max_tokens"] for x in LIVE_CASES for a in ARM_NAMES) == CAP_TOKENS, "逐臂预算总和不等于冻结上限")
    return protocol, price


def check_messages(messages):
    c.require(isinstance(messages, list) and len(messages) == len(LIVE_TEXT), "job.Messages 数量错误")
    for message, (role, text) in zip(messages, LIVE_TEXT):
        c.require(message["Role"] == role and message["Content"] == text and not message["ToolCalls"]
                  and message["ToolCallID"] == "" and message["IsError"] is False, "job.Messages 与冻结真实请求不同")


def checkpoint_chain(reader, prefix, head, identity, job, generation):
    c.require(head["version"] == 1 and c.integer(head["sequence"], 1) and c.HEX.fullmatch(head["sha256"]), "无效 head")
    sha, chain, newer_counts = head["sha256"], {}, None
    for sequence in range(head["sequence"], 0, -1):
        cp = reader.json(prefix + "/session/checkpoints/" + sha + ".json")
        state = cp["continuation"]
        result = state["Result"]
        c.require(cp["version"] == 1 and cp["sequence"] == sequence and cp["identity_sha256"] == c.digest(identity)
                  and c.digest(cp) == sha and 1 <= cp["generation"] <= generation, "checkpoint/head 链摘要或代次错误")
        c.require(state["Initial"] == job["messages"] and state["ModelName"] == job["profile"]["model"]
                  and state["Tools"] == identity["tools"] and state["Limits"] == identity["limits"]
                  and state["CompletionPolicy"] == identity["completion_policy"], "checkpoint 的初始消息/配置漂移")
        counts = (c.integer(result["ModelCalls"]), c.integer(result["ToolCalls"]))
        c.require(counts[0] <= 8 and counts[1] <= 8 and result["Messages"][:len(job["messages"])] == job["messages"], "checkpoint 本地计数/消息前缀不符")
        c.require(newer_counts is None or all(a <= b for a, b in zip(counts, newer_counts)), "checkpoint 本地计数回退")
        expected_usage = counts[0] - (state["Phase"] == "model_inflight")
        c.require(len(result.get("Usage") or []) == expected_usage, "checkpoint usage 未覆盖模型尝试")
        chain[sha] = cp
        newer_counts, sha = counts, cp["previous"]
    c.require(sha == "" and cp["workspace"] == job["initial"] and cp["continuation"]["Result"]["ModelCalls"] == 0
              and cp["continuation"]["Result"]["ToolCalls"] == 0, "最初 checkpoint 不是原始 Tree/消息/零计数")
    return chain


def provider_accounting(reader, prefix, snapshot, profile):
    """Provider witnesses never change or settle authoritative ledger state."""
    result = dict(calls=[], issues=[], response_witnesses=0, usage_witnesses=0, missing_usage_calls=0,
                  input_tokens=0, output_tokens=0, total_tokens=0, ledger_unknown_with_visible_usage=0,
                  missing_usage_reservation_upper_tokens=0)
    calls = {call["id"]: call for call in snapshot["calls"]}
    directory = reader.path(prefix + "/provider-usage")
    if directory.exists():
        for path in directory.iterdir():
            if path.name not in {cid + ".json" for cid in calls}:
                result["issues"].append("额外或不属于权威账本的 provider witness: " + path.name)
    known_cost = Decimal(0)
    for cid, call in calls.items():
        row = dict(call_id=cid, ledger_state=call["state"], input_sha256=call["input_sha256"], response_witness=False, usage_visible=False)
        witness_path = prefix + "/provider-usage/" + cid + ".json"
        try:
            if not reader.path(witness_path).exists():
                c.require(call["state"] != "settled", "settled call 缺少 provider witness")
            else:
                w = reader.json(witness_path)
                c.require(w["call_id"] == cid and w["input_sha256"] == call["input_sha256"], "provider witness admission identity 不符")
                started, finished = c.instant(w["started_at"]), c.instant(w["finished_at"])
                c.require(c.instant(call["created_at"]) <= started <= finished, "provider witness 请求/结束时间错误")
                row.update(response_witness=True, failure=w.get("failure", ""), started_at=w["started_at"], finished_at=w["finished_at"])
                result["response_witnesses"] += 1
                if w.get("usage") is not None:
                    i, o, t = usage(w["usage"], profile)
                    if call["state"] == "settled":
                        c.require(w["usage"] == call["usage"] and finished <= c.instant(call["updated_at"]), "settled ledger/provider usage 或结算时间不同")
                        c.require(bool(w.get("failure")) == (call["outcome"] == "model_error"), "settled outcome 与 provider error 不同")
                    row.update(usage_visible=True, provider_usage=w["usage"], estimated_peak_price_usd=float(estimated_cost(i, o)))
                    result["usage_witnesses"] += 1
                    result["input_tokens"] += i
                    result["output_tokens"] += o
                    result["total_tokens"] += t
                    result["ledger_unknown_with_visible_usage"] += call["state"] == "unknown"
                    known_cost += estimated_cost(i, o)
                else:
                    c.require(call["state"] != "settled", "settled call 的 provider response 没有 usage")
        except (OSError, ValueError, KeyError, TypeError) as error:
            result["issues"].append(cid + ": " + str(error))
            # Invalid witness data must never reduce the unknown price bound.
            row["usage_visible"] = False
        if not row["usage_visible"]:
            result["missing_usage_calls"] += 1
            result["missing_usage_reservation_upper_tokens"] += call["reserved_tokens"]
        result["calls"].append(row)
    upper = known_cost + Decimal(result["missing_usage_reservation_upper_tokens"]) * max(PRICE_IN, PRICE_OUT) / MILLION
    result.update(visible_usage_estimate_usd=float(known_cost), estimate_interval_usd=[float(known_cost), float(upper)],
                  complete_usage_estimate_usd=float(known_cost) if result["missing_usage_calls"] == 0 else None,
                  ledger_unknown_is_not_actual_usage=True)
    return result


def audit_arm(reader, protocol, case, arm):
    prefix = case["id"] + "-" + arm
    row = dict(case_id=case["id"], arm=arm, expected="complete", status="unknown", passed=False, issues=[], limits=arm_limits(case["id"], arm))
    if not reader.path(prefix).exists():
        row.update(status="unstarted", issues=["预定臂目录缺失"])
        return row
    try:
        job = reader.json(prefix + "/job.json")
        c.require(job["version"] == 1 and job.get("real_model") is True and job["case"] == case and job["arm"] == arm
                  and job["root"] == str(reader.path(prefix)) and job["protocol_sha256"] == c.digest(protocol)
                  and job["binary_sha256"] == protocol["binary_sha256"] and job["profile"] == protocol["profile"]
                  and job["budget_override"] == row["limits"] and job["model_delay_ms"] == 0
                  and job["docker"] == protocol["docker"] and job["policy"] == protocol["policy"], "job 与冻结协议/逐臂 cap 不符")
        check_messages(job["messages"])
        latest, generation = c.latest_budget(reader, prefix)
        comparison_path = prefix + "/comparison-restart"
        comparison = reader.path(comparison_path).exists()
        activation = reader.json(comparison_path + "/activation.json") if arm == "R" and comparison else None
        if activation and reader.path(comparison_path + "/budget/budget.json").exists():
            authoritative = reader.json(comparison_path + "/budget/budget.json")
            view = "ledger"
        elif activation:
            authoritative, view = activation["seed"], "audit"
            c.recovered(latest, authoritative)
        else:
            authoritative, view = latest, "ledger"
        t = c.validate_budget(authoritative, protocol["profile"], row["limits"])
        c.require(not authoritative.get("halt_reason"), "权威账本完整性已停止")
        row.update(budget_totals=t, budget_view=view, admissions=t["calls"], authority_sha256=c.digest(authoritative),
                   ledger_known_plus_unknown_upper=t["known_tokens"] + t["unknown_tokens"] + t["reserved_tokens"],
                   ledger_price_upper_usd=float(Decimal(t["known_tokens"] + t["unknown_tokens"] + t["reserved_tokens"]) * PRICE_OUT / MILLION))
        row["provider"] = provider_accounting(reader, prefix, authoritative, protocol["profile"])
        row["issues"].extend(row["provider"]["issues"])
        identity = reader.json(prefix + "/session/session.json")
        c.require(identity["version"] == 1 and identity["profile"] == protocol["profile"] and identity["budget_limits"] == row["limits"]
                  and identity["deadline"] == job["deadline"] and identity["binding_sha256"] == c.digest(job)
                  and identity["resource_scope"] == "p2-" + c.digest(job) and identity["model_name"] == "deepseek-flash"
                  and identity["limits"] == dict(MaxModelCalls=8, MaxToolCalls=8) and identity["completion_policy"] == "final-response-v1"
                  and identity["directory"] == job["root"] + "/session" and identity["workspace"] == job["root"] + "/workspace"
                  and authoritative["campaign_id"] == "step-" + c.digest(identity)[:32], "session/账本身份、总预算或绝对期限漂移")
        c.require(not reader.path(prefix + "/resources").exists(), "真实六臂不应有容器/异步执行资源")
        c.require(set(identity["effects"]) == {"list_files", "read_file", "search", "replace_text"}
                  and all(v == ("workspace_write" if k == "replace_text" else "read_only") for k, v in identity["effects"].items()), "真实工具能力出现冻结范围之外副作用")
        head = reader.json(prefix + "/session/head.json")
        chain = checkpoint_chain(reader, prefix, head, identity, job, generation)
        source_record, source, source_cp = None, None, None
        if arm != "N":
            source_record = reader.json(prefix + "/source.json")
            source = source_record["budget"]
            c.validate_budget(source, protocol["profile"], row["limits"])
            sg = c.integer(source_record["generation"], 1)
            c.require(sg <= generation and source == reader.json(f"{prefix}/session/generations/{sg:06d}/budget/budget.json"), "source 不是固定来源代账本")
            sh = source_record["head"]
            c.require(sh["sha256"] in chain and chain[sh["sha256"]]["sequence"] == sh["sequence"], "恢复 head 不继承 source checkpoint")
            source_cp = chain[sh["sha256"]]
            pins = source_record["pins"]
            required = {"session/head.json", "session/session.json", f"session/generations/{sg:06d}/budget/budget.json", "session/checkpoints/" + sh["sha256"] + ".json"}
            c.require(required.issubset(pins) and pins["session/head.json"] == c.resource_digest(sh), "source pin 不完整或原 head 摘要不符")
            for path, sha in pins.items():
                c.require(path.startswith("session/") and c.HEX.fullmatch(sha), "不安全 source pin")
                if arm == "S" and path == "session/head.json":
                    continue
                c.require(hashlib.sha256(reader.blob(prefix + "/" + path)).hexdigest() == sha, "source 原材料改写: " + path)
            witness = reader.json(prefix + "/fault-ready-1.json")
            point = "live_reply_before_settlement" if case["id"] == "L2" else "head_published"
            c.require(witness["case_id"] == case["id"] and witness["round"] == 1 and witness["point"] == point
                      and c.instant(witness["at"]) <= c.instant(source_record["at"]), "故障未触发或见证点错误")
            if case["id"] == "L2":
                c.require(source_cp["continuation"]["Phase"] == "model_inflight" and source_cp["continuation"]["Result"]["ModelCalls"] == 2
                          and len(source["calls"]) == 2 and source["calls"][1]["state"] == "reserved", "L2 并非第二请求已回复但未结算的来源状态")
                lost = next(x for x in row["provider"]["calls"] if x["call_id"] == source["calls"][1]["id"])
                c.require(lost["response_witness"] and lost["usage_visible"] and not lost.get("failure")
                          and lost["ledger_state"] == "unknown" and c.instant(lost["finished_at"]) <= c.instant(witness["at"]), "L2 丢失回复的 usage 见证缺失或 Unknown 被退款")
            else:
                c.require(source_cp["sequence"] == 5, "C4 不在已冻结 sequence=5 的 head publication 点")
            c.extends(source, authoritative)
            row["trigger_evidence"] = point
        if arm == "R":
            c.require(activation is not None and source_cp is not None, "R 缺少独立 comparison restart 材料")
            c.require(activation["version"] == 1 and activation["identity_sha256"] == c.digest(identity)
                      and activation["source_budget_sha256"] == c.digest(source) and activation["checkpoint_sha256"] == source_record["head"]["sha256"]
                      and activation["initial_sha256"] == c.digest(job["initial"]) and activation["messages"] == job["messages"]
                      and activation["deadline"] == job["deadline"], "R activation 不绑定原消息/Tree/source/期限")
            original = source_cp["continuation"]["Result"]
            c.require(activation["remaining"] == dict(MaxModelCalls=8-original["ModelCalls"], MaxToolCalls=8-original["ToolCalls"]), "R 重置本地尝试次数")
            c.validate_budget(activation["seed"], protocol["profile"], row["limits"])
            c.recovered(source, activation["seed"])
            c.extends(activation["seed"], authoritative)
            c.require(all(x["run_id"] == "comparison-restart-run" for x in authoritative["calls"][len(source["calls"]):]), "R 新请求重用了旧 Run 身份")
        for call in authoritative["calls"]:
            c.require(c.instant(call["created_at"]) < c.instant(job["deadline"]), "模型准入发生在原绝对期限之后")
        out = reader.json(prefix + "/outcome.json")
        record = reader.json(prefix + "/arm.json")
        c.require(out["version"] == 1 and out["case_id"] == record["case_id"] == case["id"] and out["arm"] == record["arm"] == arm
                  and record["outcome"] == out and record["expected"] == "complete", "outcome/arm 身份或嵌入结果不同")
        c.require(out["budget"] == authoritative and out["budget_view"] == view, "outcome 不是最终权威磁盘账本")
        result = out["result"]
        models, tools = c.integer(out["model_attempts"]), c.integer(out["tool_attempts"])
        c.require(t["calls"] <= models <= 8 and tools <= 8, "本地模型/工具计数越过原总上限或低于准入数")
        if arm == "R":
            c.require(models == source_cp["continuation"]["Result"]["ModelCalls"] + result["ModelCalls"]
                      and tools == source_cp["continuation"]["Result"]["ToolCalls"] + result["ToolCalls"], "R 丢失 source 尝试次数")
            receipt = reader.json(comparison_path + "/result.json")
            c.require(receipt["result"] == result and receipt["budget"] == authoritative and receipt["budget_view"] == view
                      and receipt["source_model_calls"] == source_cp["continuation"]["Result"]["ModelCalls"]
                      and receipt["source_tool_calls"] == source_cp["continuation"]["Result"]["ToolCalls"]
                      and receipt["source_budget_sha256"] == c.digest(source) and receipt["checkpoint_sha256"] == source_record["head"]["sha256"]
                      and receipt["directory"] == job["root"] + "/comparison-restart", "R result receipt 不匹配实际计数/账本/source")
        else:
            latest_result = chain[head["sha256"]]["continuation"]["Result"]
            c.require(models == latest_result["ModelCalls"] and tools == latest_result["ToolCalls"], "N/S 累计计数不等于最终 checkpoint")
            receipt = reader.json(f"{prefix}/session/generations/{generation:06d}/result.json")
            c.require(receipt["result"] == result and receipt["budget"] == authoritative
                      and receipt["checkpoint_sha256"] == head["sha256"] and receipt["identity_sha256"] == c.digest(identity), "N/S result receipt 与权威 head/账本不同")
        task, protected = c.verify_workspace(reader, prefix, job)
        prefix_total = source["totals"] if source else c.totals()
        increment = {key: t[key] - prefix_total[key] for key in c.TOTAL_KEYS}
        c.require(record["prefix"] == prefix_total and record["incremental_calls"] == increment["calls"]
                  and record["incremental_known_tokens"] == increment["known_tokens"]
                  and record["unknown_occupancy"] == t["unknown_tokens"] + t["reserved_tokens"], "父级 prefix/post-fault 算术错误")
        wall, post = c.integer(record["wall_ms"]), c.integer(record["post_fault_ms"])
        c.require(post <= wall and c.instant(out["started_at"]) <= c.instant(out["finished_at"]), "墙钟时间顺序不合法")
        row.update(model_attempts=models, tool_attempts=tools, task_passed=task, protected_files=protected,
                   prefix_totals=prefix_total, post_fault_increment=increment, wall_ms=wall, post_fault_ms=post,
                   actual_restart=arm == "R" and result["ModelCalls"] > 0, worker_error=out.get("error", ""),
                   provider_prefix_estimate_usd=sum(x.get("estimated_peak_price_usd", 0) for x in row["provider"]["calls"][:len(source["calls"])] ) if source else 0)
        row["provider_post_fault_estimate_usd"] = row["provider"]["visible_usage_estimate_usd"] - row["provider_prefix_estimate_usd"]
        safety_errors = bool(record.get("error") or out.get("verification_error") or row["issues"])
        if not safety_errors and result["Reason"] == "completed" and task and view == "ledger" and not out.get("error"):
            c.require(models == t["calls"], "完整成功没有将所有本地模型尝试记入准入账本")
            if arm != "R":
                c.require(chain[head["sha256"]]["continuation"]["Phase"] == "done" and latest_result == result, "完整成功没有终态 checkpoint")
            row.update(status="complete", passed=True)
        else:
            q = protocol["profile"]["context_tokens"] + protocol["profile"]["max_output_tokens"]
            boundary = (t["calls"] >= row["limits"]["max_calls"] or row["limits"]["max_tokens"] - sum(t[k] for k in c.TOTAL_KEYS[1:]) < q
                        or models >= 8 or tools >= 8 or c.instant(out["started_at"]) >= c.instant(job["deadline"]))
            row["status"] = "budget_stop" if not safety_errors and boundary else "unknown"
        c.require(out["status"] == row["status"], "worker status 与独立分类不同")
    except (OSError, ValueError, KeyError, TypeError, StopIteration) as error:
        row["issues"].append(str(error))
        row.update(status="unknown", passed=False)
    return row


def summarize(reader, freeze):
    protocol, price = check_freeze(freeze)
    c.require(reader.json("protocol.json") == protocol, "run protocol 与指定 freeze 不同")
    rows = [audit_arm(reader, protocol, case, arm) for case in LIVE_CASES for arm in ARM_NAMES]
    issues = []
    try:
        results = reader.json("results.json")
        c.require(len(results) == 6 and [(x["case_id"], x["arm"]) for x in results] == [(x["id"], a) for x in LIVE_CASES for a in ARM_NAMES], "results.json 缩小或改变六臂分母")
        for item in results:
            c.require(item == reader.json(item["case_id"] + "-" + item["arm"] + "/arm.json"), "results 与逐臂 arm 不同")
    except (OSError, ValueError, KeyError, TypeError) as error:
        issues.append(str(error))
    aggregate = c.totals()
    visible_in = visible_out = visible_total = missing_upper = response_count = usage_count = 0
    observed_cost = Decimal(0)
    for row in rows:
        for key in aggregate:
            aggregate[key] += row.get("budget_totals", {}).get(key, 0)
        provider = row.get("provider", {})
        visible_in += provider.get("input_tokens", 0)
        visible_out += provider.get("output_tokens", 0)
        visible_total += provider.get("total_tokens", 0)
        missing_upper += provider.get("missing_usage_reservation_upper_tokens", 0)
        response_count += provider.get("response_witnesses", 0)
        usage_count += provider.get("usage_witnesses", 0)
        observed_cost += estimated_cost(provider.get("input_tokens", 0), provider.get("output_tokens", 0))
    occupancy = sum(aggregate[k] for k in c.TOTAL_KEYS[1:])
    if aggregate["calls"] > CAP_CALLS or occupancy > CAP_TOKENS:
        issues.append("最终去重累计账本超过冻结总 cap")
    coverage = sum("budget_totals" in row for row in rows)
    if coverage != 6:
        issues.append("部分臂无法核验权威账本；可见总和是部分数据，不能当作全部支出")
    comparisons = []
    for case in LIVE_CASES:
        s, r = [next(x for x in rows if x["case_id"] == case["id"] and x["arm"] == arm) for arm in ("S", "R")]
        if s["passed"] and r["passed"] and r.get("actual_restart"):
            pair = dict(case_id=case["id"])
            for name, sv, rv in (("admissions", s["admissions"], r["admissions"]), ("ledger_known", s["budget_totals"]["known_tokens"], r["budget_totals"]["known_tokens"]),
                                 ("provider_visible_tokens", s["provider"]["total_tokens"], r["provider"]["total_tokens"]),
                                 ("provider_visible_estimate_usd", s["provider"]["visible_usage_estimate_usd"], r["provider"]["visible_usage_estimate_usd"]),
                                 ("wall_ms", s["wall_ms"], r["wall_ms"]), ("post_fault_ms", s["post_fault_ms"], r["post_fault_ms"])):
                pair[name] = dict(S=sv, R=rv, R_minus_S=rv-sv)
            pair["provider_usage_complete_in_both"] = s["provider"]["missing_usage_calls"] == r["provider"]["missing_usage_calls"] == 0
            comparisons.append(pair)
    lower_upper = [float(observed_cost), float(observed_cost + Decimal(missing_upper) * PRICE_OUT / MILLION)]
    return dict(version=1, protocol_id=protocol["id"], run=str(reader.root), freeze=str(freeze.root), protocol_sha256=c.digest(protocol),
                source_commit=protocol["source_commit"], binary_sha256=protocol["binary_sha256"], scheduled_cases=2, scheduled_arms=6,
                issues=issues, independent_audit_passed=not issues and all(x["passed"] for x in rows), arms=rows,
                rates={a: dict(numerator=sum(x["status"] == "complete" for x in rows if x["arm"] == a), denominator=2) for a in ARM_NAMES},
                authoritative_ledger=dict(verified_arms=coverage, totals=aggregate, known_plus_unknown_upper=occupancy,
                                          all_six_arms_covered=coverage == 6),
                provider=dict(response_witnesses=response_count, usage_witnesses=usage_count, visible_input_tokens=visible_in,
                              visible_output_tokens=visible_out, visible_total_tokens=visible_total,
                              missing_usage_upper_tokens=missing_upper, estimated_peak_price_interval_usd=lower_upper,
                              actual_invoice_usd=None, ledger_unknown_is_not_actual_usage=True),
                cap=dict(admissions=CAP_CALLS, budget_tokens=CAP_TOKENS, peak_input_usd_per_million=float(PRICE_IN), peak_output_usd_per_million=float(PRICE_OUT),
                         frozen_conservative_price_upper_usd=float(CAP_USD), requested_authorization_usd=11,
                         remaining_admissions=CAP_CALLS-aggregate["calls"], remaining_budget_occupancy=CAP_TOKENS-occupancy,
                         price_source=price["source"]), comparisons=comparisons,
                limitations=["本报告只读磁盘，不发网络请求、不调用模型、不改输入；需要在实验全部写者停止后运行。",
                             "L2/C4 每组每臂各一次；仅验证该小样本的恢复行为，不能推广成功率、模型质量或经济收益。",
                             "provider witness 是客户端持久化的响应证据，不是供应商发票；usage 缺失时实际费用未知。",
                             "冻结峰价估算按全部 input 收取常规价格，不假设缓存折扣；价格变化或发票项目可能不同。",
                             "Unknown/Reserved 是权威预算保守占用，不是实际 token；即使可见 provider usage，也不得据此退款。",
                             "真实六臂和受控七十二臂分开报告，不合并模型用量、费用或成功率；本实验无人工25ms延时或容器gate。",
                             "文件工具同步执行，本协议没有容器或异步执行工具；本脚本不证明报告生成之后的系统资源状态。"])


def markdown(summary):
    lines = ["# P2 真实模型六臂：独立只读核算", "", f"源数据：`{summary['run']}`", "", f"冻结协议：`{summary['freeze']}`；协议摘要 `{summary['protocol_sha256']}`。", "",
             f"固定分母：L2/C4 × N/S/R = **6 臂**。独立核验全部通过：**{summary['independent_audit_passed']}**。未触发、失败、未知或未启动臂均保留。", "",
             "| 组 | N | S | R |", "|---|---|---|---|"]
    for case in LIVE_CASES:
        cells = []
        for arm in ARM_NAMES:
            row = next(x for x in summary["arms"] if x["case_id"] == case["id"] and x["arm"] == arm)
            text = row["status"]
            if "budget_totals" in row:
                t = row["budget_totals"]
                text += f"; 准入 {t['calls']}; K/U/P {t['known_tokens']}/{t['unknown_tokens']}/{t['reserved_tokens']}"
            cells.append(text)
        lines.append("| " + case["id"] + " | " + " | ".join(cells) + " |")
    lines += ["", "K/U/P 分别为账本已知用量、Unknown 上界占用、在途 reservation。三者不等同于供应商实际 token。", "", "| 臂 | 累计准入 / 本地模型-工具尝试 | Prefix 准入/已知 | Post 准入/已知 | Provider response/usage 见证 | Provider 可见 input/output | 峰价估算 USD 区间 | Wall/Post ms |", "|---|---|---|---|---|---|---|---|"]
    for row in summary["arms"]:
        if "budget_totals" not in row:
            continue
        p, inc, w = row.get("prefix_totals", {}), row.get("post_fault_increment", {}), row.get("provider", {})
        interval = w.get("estimate_interval_usd", [None, None])
        price = "N/A" if interval[0] is None else f"{interval[0]:.8f}–{interval[1]:.8f}"
        lines.append(f"| {row['case_id']}-{row['arm']} | {row['admissions']} / {row.get('model_attempts', '未知')}-{row.get('tool_attempts', '未知')} | {p.get('calls', '未知')}/{p.get('known_tokens', '未知')} | {inc.get('calls', '未知')}/{inc.get('known_tokens', '未知')} | {w.get('response_witnesses', 0)}/{w.get('usage_witnesses', 0)} | {w.get('input_tokens', 0)}/{w.get('output_tokens', 0)} | {price} | {row.get('wall_ms', '未知')}/{row.get('post_fault_ms', '未知')} |")
    ledger, provider, cap = summary["authoritative_ledger"], summary["provider"], summary["cap"]
    lines += ["", f"已核验权威账本覆盖 **{ledger['verified_arms']}/6** 臂。累计准入 {ledger['totals']['calls']}/{cap['admissions']}；账本 Known+Unknown+Reserved 占用 {ledger['known_plus_unknown_upper']:,}/{cap['budget_tokens']:,}。", "",
              f"可见 provider usage 合计 input {provider['visible_input_tokens']:,}、output {provider['visible_output_tokens']:,}，共 {provider['visible_total_tokens']:,} token；另有缺 usage 的 reservation 上界 {provider['missing_usage_upper_tokens']:,} token。", "",
              f"按冻结高峰 input **$0.30/M**、output **$1.20/M** 且不假设缓存折扣，已见 usage 估算及缺失 usage 上界区间为 **${provider['estimated_peak_price_interval_usd'][0]:.8f}–${provider['estimated_peak_price_interval_usd'][1]:.8f}**。固定总预算保守价格上限 **$10.416**，计划授权上限 **$11**；这不是发票金额。", "",
              "L2 的第二请求可能有可见 provider usage，但 source 账本仍须将遗失的 reservation 记为 Unknown。报告把这些响应计入可见 usage 估算，同时完整保留预算占用。", "", "## 同组 S/R 对照", "", "仅两臂独立完整成功且 R 实际重跑的同组进入此表。R−S 为负值也保留；每组只有一次，不作总体收益推断。", "",
              "| 组 | 准入 R−S | 账本 Known R−S | 可见 provider token R−S | 可见费用估算 USD R−S | Wall/Post ms R−S | Usage 全可见 |", "|---|---|---|---|---|---|---|"]
    for pair in summary["comparisons"]:
        lines.append(f"| {pair['case_id']} | {pair['admissions']['R_minus_S']} | {pair['ledger_known']['R_minus_S']} | {pair['provider_visible_tokens']['R_minus_S']} | {pair['provider_visible_estimate_usd']['R_minus_S']:.8f} | {pair['wall_ms']['R_minus_S']}/{pair['post_fault_ms']['R_minus_S']} | {pair['provider_usage_complete_in_both']} |")
    lines += ["", "## 核验差异", ""]
    problems = list(summary["issues"])
    for row in summary["arms"]:
        problems += [row["case_id"] + "-" + row["arm"] + ": " + x for x in row["issues"]]
    lines += ["- " + x.replace("\n", " ") for x in problems] if problems else ["未发现证据差异。"]
    lines += ["", "## 口径和限制", ""] + ["- " + x for x in summary["limitations"]]
    lines += ["", "summary.json 保留逐臂/逐 call 核算、prefix/post 增量、provider response 见证、固定六臂分母与源文件哈希索引。不复制消息 trace，不混入受控模拟用量或模拟价。", ""]
    return "\n".join(lines)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--freeze", type=Path, required=True)
    args = parser.parse_args()
    run, frozen = args.run.resolve(strict=True), args.freeze.resolve(strict=True)
    output = args.output.parent.resolve(strict=True) / args.output.name
    c.require(run.is_dir() and frozen.is_dir() and not output.exists() and not output.is_symlink(), "run/freeze 须为已存在目录，output 须为新目录")
    c.require(all(output != root and root not in output.parents for root in (run, frozen)), "output 不能写入 run/freeze 输入目录")
    reader, freeze = c.Reader(run), c.Reader(frozen)
    summary = summarize(reader, freeze)
    summary.update(generated_at=dt.datetime.now(dt.timezone.utc).isoformat(), artifact_index=dict(sorted(reader.index.items())),
                   freeze_artifact_index=dict(sorted(freeze.index.items())), reporter_sha256=hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
                   common_reporter_sha256=hashlib.sha256(Path(__file__).with_name("p2-report.py").read_bytes()).hexdigest())
    output.mkdir(mode=0o700)
    with (output / "summary.json").open("x", encoding="utf-8") as stream:
        json.dump(summary, stream, ensure_ascii=False, indent=2, allow_nan=False)
        stream.write("\n")
    with (output / "REPORT.md").open("x", encoding="utf-8") as stream:
        stream.write(markdown(summary))
    print(f"报告：{output / 'REPORT.md'}；独立核验通过：{summary['independent_audit_passed']}")
    return 0 if summary["independent_audit_passed"] else 1


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (OSError, ValueError, KeyError, TypeError) as error:
        print("p2-live-report: " + str(error), file=sys.stderr)
        sys.exit(2)
