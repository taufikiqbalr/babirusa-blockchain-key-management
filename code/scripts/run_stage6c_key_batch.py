#!/usr/bin/env python3
"""Phase 3: bounded ready-key batching on the restored Phase 1 receiver.

The preserved Phase 2 receive shortcut remains an experimental result. This
wrapper declares one final fresh matrix using the original isolated workers,
audits, fixed service windows and failure-preservation rules.
"""
from __future__ import annotations

import argparse
from copy import deepcopy
import json
from pathlib import Path
import random

import run_stage6c_progress as common
import run_stage6c_retransmission as phase2


BASE = phase2.BASE
PHASE1 = phase2.PHASE1
SELECTION = BASE / "receiver_selection_001.json"
PHASE2_REVIEW = common.ROOT / "results/stage6c_independent_review_002/receipt.json"


def receiver_provenance(selection=SELECTION, revised=common.ROOT):
    selection = Path(selection).resolve()
    receipt = json.loads(selection.read_text())
    if receipt["schema"] != "stage6c/runtime-selection/v1":
        raise ValueError("unknown receiver selection receipt")
    restored = receipt["restored_voting_sha256"]
    if common.file_hash(Path(revised) / "src/abobft/stage2/voting.py") != restored:
        raise ValueError("current receiver does not match the restored Phase 1 selection")
    if common.file_hash(receipt["active_reference_source"]) != restored:
        raise ValueError("restored receiver reference changed")
    if restored == receipt["experimental_voting_sha256"] or common.file_hash(receipt["experimental_source"]) != receipt["experimental_voting_sha256"]:
        raise ValueError("experimental receive shortcut is not preserved separately")
    review = json.loads(PHASE2_REVIEW.read_text())
    if not review["passed"] or review["phase"] != 2 or common.file_hash(PHASE2_REVIEW) != receipt["phase2_review_receipt_sha256"]:
        raise ValueError("receiver selection is not bound to the completed Phase 2 review")
    phase2_receipt = BASE / "retransmission_001/receipt.json"
    phase2_report = BASE / "retransmission_report_001/receipt.json"
    if common.file_hash(phase2_report) != review["results"]["report"]["report_receipt_sha256"]:
        raise ValueError("historical Phase 2 report differs from its review")
    return dict(selection_receipt=str(selection), selection_receipt_sha256=common.file_hash(selection),
        restored_voting_sha256=restored, experimental_voting_sha256=receipt["experimental_voting_sha256"],
        phase2_review_receipt_sha256=common.file_hash(PHASE2_REVIEW),
        phase2_execution_receipt_sha256=common.file_hash(phase2_receipt),
        phase2_report_receipt_sha256=common.file_hash(phase2_report),
        reason=receipt["reason"], experimental_guard_active=False)


def make_plan(phase1=PHASE1, revised=common.ROOT, selection=SELECTION):
    base = phase2.make_plan(phase1=phase1, revised=revised)
    provenance = receiver_provenance(selection, revised)
    templates, runs = base["runs"], []

    def add(seed, scenario, revision, arm):
        item = deepcopy(next(row for row in templates if row["scenario"] == scenario
                             and row["revision"] == revision and row["arm"] == arm))
        pair = f"stage6c-phase3-{scenario}-{seed}"
        item.update(index=len(runs), seed=seed, pair_id=pair,
                    trace_id=f"{pair}-{revision}-{arm}", case=f"stage6c_phase3_{scenario}")
        runs.append(item)

    for seed in range(2026123001, 2026123004):
        revisions = ["baseline", "revised"]
        random.Random(seed + 601).shuffle(revisions)
        for revision in revisions:
            add(seed, "matched_progress", revision, "retain")
    for arm in ("retain", "switch"):
        add(2026123091, "handover", "revised", arm)
    add(2026123092, "burst", "revised", "retain")
    base.update(schema="stage6c/bounded-ready-key-batch-plan/v1", phase=3, runs=runs,
        receiver_selection_provenance=provenance,
        purpose="bounded ready-key batching; restored Phase 1 receiver without experimental receive shortcut",
        baseline_description="restored Phase 1 proof-import/backpressure runtime without experimental receive shortcut or ready-key batching",
        primary="all nine planned postdecision originals; unchanged H8, cutoffs, cohorts and observers; fresh paired seeds",
        limitations=["one final fresh nine-arm engineering matrix; no replacement trials or longer service deadlines",
            "baseline is Phase 1 revised runtime, not Phase 2 experimental receiver",
            "previous development phases and fresh blocks are separate and must not be pooled",
            "handover and synchronized burst remain separate revised-only integration scenarios",
            "no key cache, MARL, learned gate, changed quorum rule or new Byzantine-safety theorem",
            "all planned originals, failures, censoring and unidentified costs remain retained"])
    return base


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--plan-only", type=Path)
    parser.add_argument("--load-plan", type=Path)
    parser.add_argument("--phase1", type=Path, default=PHASE1)
    parser.add_argument("--selection", type=Path, default=SELECTION)
    parser.add_argument("--output", type=Path)
    parser.add_argument("--active", type=Path, default=common.ROOT / "results/stage6c_batch_active")
    args = parser.parse_args()
    expected = make_plan(args.phase1, selection=args.selection)
    if args.plan_only:
        with args.plan_only.open("xb") as stream:
            stream.write(common.encoded(expected) + b"\n")
        return
    if args.load_plan is None or args.output is None:
        parser.error("use --plan-only or --load-plan with --output")
    plan = json.loads(args.load_plan.read_text())
    if plan != expected:
        raise SystemExit("frozen Phase 3 plan differs from restored receiver/source/workload")
    common.execute(args, plan)


if __name__ == "__main__":
    main()
