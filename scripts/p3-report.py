#!/usr/bin/env python3
"""Recompute P3 scheduled outcomes and costs, preserving missing/unknown data."""

import argparse
import csv
from decimal import Decimal
import importlib.util
import json
from pathlib import Path
import sys

sys.dont_write_bytecode = True


def module(name, filename):
    spec = importlib.util.spec_from_file_location(name, Path(__file__).with_name(filename))
    value = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(value)
    return value


p = module("p3_run", "p3-run.py")
c = module("p2_budget_primitives", "p2-report.py")


def budget(ledger, f):
    profile = ledger["profile"]
    p.require(ledger["schema_version"] == 1 and not ledger.get("recovery_ids"), "formal slot was resumed; protocol deviation")
    p.require(profile["provider"] == "deepseek" and profile["model"] == f["model"]["name"] and profile["endpoint"] == f["model"]["endpoint"]
              and profile["source_sha256"] == f["model_metadata_sha256"] and profile["max_output_tokens"] == f["model"]["max_tokens"]
              and profile["context_tokens"] == f["model_context_tokens"], "actual model profile differs from freeze")
    limits = {"max_calls": f["limits"]["max_model_calls"], "max_tokens": f["limits"]["max_tokens"]}
    total = c.validate_budget(ledger, profile, limits)  # independent Python recomputation, no recovery
    i = sum(x["usage"]["InputTokens"] for x in ledger["calls"] if x["state"] == "settled")
    o = sum(x["usage"]["OutputTokens"] for x in ledger["calls"] if x["state"] == "settled")
    price = f["spending"]
    known_price = (Decimal(i) * Decimal(str(price["peak_input_per_million_usd"])) + Decimal(o) * Decimal(str(price["peak_output_per_million_usd"]))) / 1_000_000
    uncertain = total["reserved_tokens"] + total["unknown_tokens"]
    return {**total, "known_input_tokens": i, "known_output_tokens": o, "known_peak_estimate_usd": str(known_price),
            "unsettled_peak_upper_usd": str(Decimal(uncertain) * Decimal(str(price["peak_output_per_million_usd"])) / 1_000_000)}


def outcome(f, slot, run, reference, reviews, output):
    directory = run / slot
    row = {"slot": slot, "repository": slot.rsplit("-", 1)[0], "execution": "unknown", "delivered": False, "automated_truth": "unknown", "truth": "unknown", "budget": None, "reviewed": False, "errors": []}
    if (directory / "not-started.json").exists():
        row.update(execution="not_started", reason=p.read(directory / "not-started.json")["reason"])
        # No generation command was dispatched; this is observed zero, unlike a missing ledger.
        p.require(not (directory / "generation/intent.json").exists(), "not-started slot also has a generation intent")
        row["budget"] = {**c.totals(), "known_input_tokens": 0, "known_output_tokens": 0, "known_peak_estimate_usd": "0", "unsettled_peak_upper_usd": "0"}
        return row
    finish = directory / "generation/finished.json"
    if finish.exists():
        row["generation"] = p.read(finish)
    result_path = directory / "host/session/generations/000001/result.json"
    ledger_path = directory / "host/session/generations/000001/budget/budget.json"
    if ledger_path.exists():
        ledger = p.read(ledger_path)
        row["budget"] = budget(ledger, f)
        row["ledger_sha256"] = p.sha(ledger_path)
        # Cross-check with the existing Go validator; no ledger activation/model.
        audit_dir = output / slot
        audit_dir.mkdir()
        audit = p.child([str(p.relative(p.ROOT, f["eval_host"]["path"])), "audit-budget", str(ledger_path)], audit_dir / "budget-audit", p.environment("unused-no-model"), 20)
        p.require(audit["exit_code"] == 0, "Go budget integrity audit failed")
        p.require(p.read(audit_dir / "budget-audit/stdout.log") == ledger, "Go audit did not observe the same disk ledger")
        # Call IDs are local to a ledger (every campaign starts at call-1).
        row["model_call_ids"] = [f"{ledger['campaign_id']}:{x['run_id']}:{x['id']}" for x in ledger["calls"]]
    if result_path.exists():
        receipt = p.read(result_path)
        p.require(ledger_path.exists() and receipt["budget"] == p.read(ledger_path), "terminal receipt and disk ledger differ")
        head = p.read(directory / "host/session/head.json")
        p.require(receipt["checkpoint_sha256"] == head["sha256"] and receipt["generation"] == 1, "terminal receipt is not bound to the latest frozen generation")
        row["execution"] = receipt["result"]["Reason"]
        row["delivered"] = row["execution"] == "completed" and not receipt.get("error") and finish.exists() and row["generation"]["exit_code"] == 0
        row["model_attempts"] = receipt["result"]["ModelCalls"]
        row["tool_attempts"] = receipt["result"]["ToolCalls"]
        row["receipt_sha256"] = p.sha(result_path)
    reference_path = reference / slot / "result.json"
    if reference_path.exists():
        ref = p.read(reference_path)
        p.require(ref["slot"] == slot, "reference is bound to another slot")
        row["automated_truth"] = ref["truth"]
        row["reference_classification"] = ref["classification"]
        row["reference_result_sha256"] = p.sha(reference_path)
        review = reviews.get(slot)
        if review is not None:
            p.require(review["slot"] == slot and review["reference_result_sha256"] == p.sha(reference_path)
                      and review["candidate_inventory_sha256"] == ref.get("candidate_inventory_sha256")
                      and review.get("reviewer_id") and review.get("evidence") and review["decision"] in ("pass", "fail", "unknown"), "candidate review identity/evidence missing")
            for item in review["evidence"]:
                p.require(p.sha(p.relative(p.ROOT, item["path"])) == item["sha256"], "candidate review evidence changed")
            # A disagreement remains unknown until the recorded dispute is resolved.
            row["truth"] = review["decision"] if review["decision"] == ref["truth"] else "unknown"
            row["reviewed"] = True
            row["reviewer_id"] = review["reviewer_id"]
            row["review_reason"] = review.get("reason", "")
    return row


def report(f, freeze_sha, run, reference, reviews_path, output):
    campaign = p.read(run / "campaign.json")
    p.require(campaign["protocol_sha256"] == freeze_sha and campaign["schedule"] == f["schedule"], "campaign protocol/schedule mismatch")
    auth_path = run / "authorization.json"
    p.require(p.sha(auth_path) == campaign["authorization_sha256"], "campaign authorization receipt changed")
    auth = p.read(auth_path)
    p.require(auth["authorized"] is True and auth["protocol_sha256"] == freeze_sha and auth["model"] == f["model"]["name"]
              and Decimal(str(auth["authorized_usd"])) >= Decimal(str(f["spending"]["requested_usd"])) and auth.get("user_answer"), "campaign lacks the frozen model/fee authorization")
    p.require((run / "execution-finished.json").exists(), "generation has no terminal receipt")
    ref_campaign = p.read(reference / "campaign.json")
    p.require(ref_campaign["protocol_sha256"] == freeze_sha and ref_campaign["generation_campaign_sha256"] == p.sha(run / "campaign.json"), "reference belongs to another generation")
    review_rows = [] if reviews_path is None else p.read(reviews_path)["rows"]
    p.require(len({x["slot"] for x in review_rows}) == len(review_rows) and all(x["slot"] in f["schedule"] for x in review_rows), "duplicate/unregistered candidate reviews")
    reviews = {row["slot"]: row for row in review_rows}
    output.mkdir(mode=0o700)
    rows = []
    for slot in f["schedule"]:
        try:
            row = outcome(f, slot, run, reference, reviews, output)
        except Exception as error:
            row = {"slot": slot, "repository": slot.rsplit("-", 1)[0], "execution": "unknown", "delivered": False, "automated_truth": "unknown", "truth": "unknown", "budget": None, "reviewed": False, "errors": [str(error)]}
        rows.append(row)
    seen = set()
    for row in rows:
        identities = row.get("model_call_ids", [])
        p.require(not (seen & set(identities)), "model call identity was counted in multiple slots")
        seen.update(identities)
    sums = {key: sum(row["budget"][key] for row in rows if row["budget"] is not None) for key in (*c.TOTAL_KEYS, "known_input_tokens", "known_output_tokens")}
    known_price = sum((Decimal(row["budget"]["known_peak_estimate_usd"]) for row in rows if row["budget"] is not None), Decimal(0))
    unsettled_price = sum((Decimal(row["budget"]["unsettled_peak_upper_usd"]) for row in rows if row["budget"] is not None), Decimal(0))
    missing_budget = sum(row["budget"] is None for row in rows)
    delivered = sum(row["delivered"] for row in rows)
    success = sum(row["delivered"] and row["truth"] == "pass" for row in rows)
    wrong = sum(row["delivered"] and row["truth"] == "fail" for row in rows)
    unknown_released = sum(row["delivered"] and row["truth"] == "unknown" for row in rows)
    totals = {**sums, "known_peak_estimate_usd": str(known_price), "unsettled_peak_upper_usd": str(unsettled_price), "missing_budget_slots": missing_budget,
              "missing_budget_additional_upper_usd": str(Decimal(missing_budget * f["limits"]["max_tokens"]) * Decimal(str(f["spending"]["peak_output_per_million_usd"])) / 1_000_000), "invoice_usd": None}
    p.require(sums["calls"] <= 180 and sums["known_tokens"] + sums["reserved_tokens"] + sums["unknown_tokens"] <= 27_000_000, "observed campaign exceeded frozen budget")
    admissions = []
    for repo in f["repositories"]:
        item = repo["admission_result"]
        path = p.relative(p.ROOT, item["path"])
        p.require(p.sha(path) == item["sha256"], "full-system admission evidence changed")
        actual = p.read(path)
        p.require(type(actual["supported"]) is bool and actual["target"]["id"] == "p3-" + repo["id"], "admission evidence belongs to another repository")
        admissions.append({"repository": repo["id"], "supported": actual["supported"], "error": actual.get("error"), "evidence": item, "onboarding": repo["onboarding"]})
    summary = {"version": 1, "protocol_sha256": freeze_sha, "created_at": p.now(), "repositories": f["repositories"], "scheduled": 9, "delivered": delivered,
               "confirmed_automatic_success": success, "confirmed_wrong_release": wrong, "released_truth_unknown": unknown_released,
               "truth_pass": sum(row["truth"] == "pass" for row in rows), "truth_fail": sum(row["truth"] == "fail" for row in rows),
               "truth_unknown": sum(row["truth"] == "unknown" for row in rows), "all_budgets_observed": missing_budget == 0,
               "candidate_reviews_complete": all(row["reviewed"] or row["execution"] == "not_started" for row in rows),
               "audit_errors": sum(bool(row["errors"]) for row in rows), "budget": totals, "rows": rows, "full_system_admissions": admissions}
    p.publish(output / "summary.json", summary)
    with (output / "results.csv").open("x", newline="") as file:
        writer = csv.writer(file)
        writer.writerow(["slot", "execution", "delivered", "automated_truth", "truth", "reviewed", "calls", "known_tokens", "reserved_tokens", "unknown_tokens", "generation_wall_ms"])
        for row in rows:
            writer.writerow([row["slot"], row["execution"], row["delivered"], row["automated_truth"], row["truth"], row["reviewed"], *[None if row["budget"] is None else row["budget"][key] for key in c.TOTAL_KEYS], row.get("generation", {}).get("wall_ms")])
    lines = ["# P3 fixed unseen-repository results", "", "All nine preregistered slots remain in the denominator. Full rpcx profile support and step-runtime migration are separate results.", "",
             f"Full-system repository admission: {sum(x['supported'] for x in admissions)}/{len(admissions)}; see original refusal evidence and per-repository onboarding records in summary.json.", "",
             f"Confirmed automatic success: {success}/9. Delivered: {delivered}/9. Confirmed wrong releases: {wrong}/{delivered}" + (" (N/A: zero denominator)." if not delivered else "."),
             f"Released truth unknown: {unknown_released}. Missing budget slots: {missing_budget}. Candidate reviews complete: {summary['candidate_reviews_complete']}.", "",
             f"Observed admissions: {sums['calls']}; known tokens: {sums['known_tokens']}; reserved: {sums['reserved_tokens']}; unknown occupancy: {sums['unknown_tokens']}.",
             f"Known usage peak-price estimate: USD {known_price}; unsettled occupancy upper: USD {unsettled_price}; missing-ledger upper is separate in summary.json. Invoice unknown.", "",
             "| Slot | Execution | Delivered | Automated truth | Reviewed truth |", "|---|---|---|---|---|"]
    lines += [f"| {row['slot']} | {row['execution']} | {row['delivered']} | {row['automated_truth']} | {row['truth']} |" for row in rows]
    lines += ["", "See the frozen per-repository onboarding records for preparation work, human time, wall time and limitations. These are application slices with an injected local RPC transport, not full upstream deployments. No P1 success-rate denominator is pooled. Peak-price estimates are not supplier invoices or host/collaborator costs.", ""]
    (output / "REPORT.md").write_text("\n".join(lines))
    return summary


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("freeze", "run", "reference", "output"):
        parser.add_argument("--" + name, type=Path, required=True)
    parser.add_argument("--freeze-sha256", required=True)
    parser.add_argument("--reviews", type=Path)
    args = parser.parse_args()
    f = p.verify(args.freeze, args.freeze_sha256)
    p.require(all(x.is_absolute() for x in (args.run, args.reference, args.output)), "run/reference/output must be absolute")
    summary = report(f, args.freeze_sha256, args.run, args.reference, args.reviews, args.output)
    print(json.dumps({"scheduled": 9, "audit_errors": summary["audit_errors"], "candidate_reviews_complete": summary["candidate_reviews_complete"]}))


if __name__ == "__main__":
    main()
