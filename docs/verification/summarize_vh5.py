"""Recompute V-H5 per-trial metrics from raw harness results, using only Python 3."""

import json
import math
from itertools import product
from pathlib import Path
from statistics import mean
from sys import argv

DATA = Path(__file__).parent / "eval_data"
ARMS = ("verify_legacy_feedback", "verify_judge_only_frozen", "verify_spec_fresh_seed")
TASKS = ("T01", "T02", "T10")


def wilson(k, n):
    if not n:
        return "—"
    z = 1.959964
    mid = k + z**2 / 2
    half = z * math.sqrt(k * (1 - k / n) + z**2 / 4)
    scale = 100 / (n + z**2)
    return f"{k}/{n} [{max(0, mid-half)*scale:.1f}, {(mid+half)*scale:.1f}]"


def check(report, repeats):
    assert report["backend_kind"] == "docker"
    assert report["backend_image"].startswith("sha256:53eeac89")
    assert report["total_model_call_budget"] == 48
    assert report["max_rounds"] == 3 and report["runtime_per_node_round_cap"] == 12
    assert report["repeats"] == repeats
    expected = set(product(TASKS, ARMS, range(1, repeats + 1)))
    seeds = set()
    for t in report["trials"]:
        key = (t["task_id"][:3], t["arm"], t["repeat"])
        expected.remove(key)
        assert 0 < t["llm_calls"] <= 48, key
        assert t.get("post_spec_evaluated"), (key, t.get("post_spec_error"))
        assert t["post_spec_seed"] > 0 and t["post_spec_seed"] not in seeds, key
        seeds.add(t["post_spec_seed"])
        rate = t.get("post_spec_pass_rate", 0)
        gap = t.get("generalization_gap", 0)
        assert math.isclose(gap, int(t["all_passed"]) - rate), key
        if repeats == 3:
            clauses = t["post_spec_clauses"]
            n = sum(c["samples_run"] for c in clauses)
            assert n == t["post_spec_samples"] and n > 0, key
            assert math.isclose(rate, sum(c["samples_passed"] for c in clauses) / n), key
            assert t.get("post_spec_passed", False) == all(c["passed"] for c in clauses), key
        hit = t["cache_hit_tokens"]
        miss = max(t["cache_miss_tokens"], t["input_tokens"] - hit)
        usd = (hit * .028 + miss * .28 + t["output_tokens"] * .42) / 1e6
        assert math.isclose(usd, t["estimated_cost_usd"]), key
    assert not expected, expected


def summarize(name):
    report = json.loads((DATA / name / "eval_report.json").read_text())
    check(report, 1 if "smoke" in name else 3)
    print(name, report["generated_at"])
    for arm in ARMS:
        rows = [t for t in report["trials"] if t["arm"] == arm]
        accepted = [t for t in rows if t["all_passed"]]
        rejected = [t for t in accepted if not t.get("post_spec_passed")]
        print(arm, "all", wilson(len(accepted), len(rows)),
              "post", wilson(sum(bool(t.get("post_spec_passed")) for t in rows), len(rows)),
              "rejected | all", wilson(len(rejected), len(accepted)))
        print("T01/T02/T10", [sum(t["task_id"].startswith(task) for t in accepted)
                              for task in TASKS])
        for metric in ("post_spec_pass_rate", "generalization_gap", "feedback_exposures",
                       "needs_attention_count", "llm_calls", "estimated_cost_usd", "infra_retries"):
            values = [t.get(metric, 0) for t in rows]
            print(f"  {metric}: mean={mean(values):.6f} sum={sum(values):.6f}")
        if accepted:
            print("  gap | all:", mean(t.get("generalization_gap", 0) for t in accepted))
        for t in rows:
            if not t["all_passed"] or t in rejected:
                print(" ", t["task_id"][:3], t["repeat"], t["llm_calls"],
                      t.get("error", "POST REJECTED"), t.get("post_spec_fallback", []),
                      [c["clause_id"] for c in t.get("post_spec_clauses", []) if not c["passed"]])


if __name__ == "__main__":
    for directory in argv[1:] or ("vh5_deepseek", "vh5_qwen_flash"):
        summarize(directory)
