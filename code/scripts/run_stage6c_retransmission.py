#!/usr/bin/env python3
"""Phase 2: fresh multi-owner trials against the preserved Phase 1 runtime.

The unchanged Stage 6c runner supplies source-isolated workers, archival,
mandatory audits, fixed follow-up and failure preservation. Only the baseline,
fresh seed blocks and interpretation are versioned here.
"""
from __future__ import annotations

import argparse
from copy import deepcopy
import json
from pathlib import Path
import random

import run_stage6c_progress as original


BASE = Path("/mnt/hdd/taufik_abobft_stage6c_20261030")
PHASE1 = BASE / "progress_001"
BASELINE = PHASE1 / "source/revised"


def phase1_provenance(directory=PHASE1):
    directory = Path(directory).resolve()
    manifests = json.loads((directory / "source_manifest.json").read_text())
    receipt = json.loads((directory / "receipt.json").read_text())
    plan = json.loads((directory / "plan.json").read_text())
    expected = manifests["revised"]
    if not receipt["completed"] or not receipt["source_dependencies_unchanged"]:
        raise ValueError("Phase 1 baseline campaign is incomplete or its sources changed")
    digest = original.sha256(original.encoded(manifests)).hexdigest()
    if receipt["source_manifest_digest"] != digest or plan["source_manifests"] != manifests:
        raise ValueError("Phase 1 source manifest is not bound by its plan and receipt")
    if receipt["plan_sha256"] != original.file_hash(directory / "plan.json"):
        raise ValueError("Phase 1 plan differs from its completion receipt")
    if original.source_manifest(directory / "source/revised") != expected:
        raise ValueError("preserved Phase 1 revised source differs from its frozen manifest")
    return dict(directory=str(directory), baseline_source_root=str(directory / "source/revised"),
        baseline_file_count=len(expected),
        source_manifest_sha256=original.file_hash(directory / "source_manifest.json"),
        receipt_sha256=original.file_hash(directory / "receipt.json"),
        plan_sha256=original.file_hash(directory / "plan.json"),
        baseline_manifest_digest=original.sha256(original.encoded(expected)).hexdigest())


def make_plan(phase1=PHASE1, revised=original.ROOT):
    provenance = phase1_provenance(phase1)
    base = original.make_plan(Path(provenance["baseline_source_root"]), revised)
    templates = base["runs"]
    runs = []

    def add(seed, scenario, revision, arm):
        template = next(row for row in templates if row["scenario"] == scenario
                        and row["revision"] == revision and row["arm"] == arm)
        item = deepcopy(template)
        pair = f"stage6c-phase2-{scenario}-{seed}"
        item.update(index=len(runs), seed=seed, pair_id=pair,
                    trace_id=f"{pair}-{revision}-{arm}", case=f"stage6c_phase2_{scenario}")
        runs.append(item)

    for seed in range(2026122001, 2026122004):
        revisions = ["baseline", "revised"]
        random.Random(seed + 601).shuffle(revisions)
        for revision in revisions:
            add(seed, "matched_progress", revision, "retain")
    for arm in ("retain", "switch"):
        add(2026122091, "handover", "revised", arm)
    add(2026122092, "burst", "revised", "retain")
    base.update(schema="stage6c/retained-phase-retransmission-plan/v1", runs=runs,
        phase=2, previous_phase_provenance=provenance,
        purpose="phase2 exact-retained-phase retransmission; baseline already has proof-import and proposal-backpressure improvements",
        baseline_description="preserved Phase 1 revised runtime, without later retransmission processing improvement",
        primary="all nine planned postdecision originals; unchanged H8, windows, cohorts and two observers; fresh paired seeds",
        limitations=["three fresh paired shared-host synthetic blocks provide runtime engineering evidence, not optimizer superiority",
            "the baseline already includes Phase 1 improvements; Phase 1 and Phase 2 contrasts must not be pooled",
            "handover and synchronized burst are separate revised-only integration scenarios",
            "no key cache, MARL, learned gate, vote/quorum rule change or new Byzantine-safety theorem",
            "missing and unexposed follow-up remain unidentified; every failed attempt is retained without replacement"])
    return base


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--plan-only", type=Path)
    parser.add_argument("--load-plan", type=Path)
    parser.add_argument("--phase1", type=Path, default=PHASE1)
    parser.add_argument("--output", type=Path)
    parser.add_argument("--active", type=Path, default=original.ROOT / "results/stage6c_phase2_active")
    args = parser.parse_args()
    expected = make_plan(args.phase1)
    if args.plan_only:
        with args.plan_only.open("xb") as stream:
            stream.write(original.encoded(expected) + b"\n")
        return
    if args.load_plan is None or args.output is None:
        parser.error("use --plan-only or --load-plan with --output")
    plan = json.loads(args.load_plan.read_text())
    if plan != expected:
        raise SystemExit("frozen Phase 2 plan differs from preserved baseline/current source/workload")
    original.execute(args, plan)


if __name__ == "__main__":
    main()
