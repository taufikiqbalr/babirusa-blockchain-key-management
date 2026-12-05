"""Final fresh matrix, historical baseline and restored-receiver contracts."""
import importlib.util
import json
from pathlib import Path
import random

import pytest


@pytest.fixture
def wrapper(monkeypatch):
    path = Path(__file__).resolve().parents[1] / "scripts/run_stage6c_key_batch.py"
    monkeypatch.syspath_prepend(str(path.parent))
    spec = importlib.util.spec_from_file_location("stage6c_batch_runner_contract", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_final_plan_uses_phase1_baseline_and_restored_receiver_with_separate_phase2_history(wrapper):
    plan = wrapper.make_plan()
    phase1 = json.loads((wrapper.PHASE1 / "plan.json").read_text())
    phase2 = json.loads((wrapper.BASE / "retransmission_001/plan.json").read_text())
    assert plan == wrapper.make_plan() and plan["phase"] == 3
    assert plan["source_manifests"]["baseline"] == phase1["source_manifests"]["revised"]
    assert plan["baseline_source_root"] == str(wrapper.PHASE1 / "source/revised")
    provenance = plan["receiver_selection_provenance"]
    assert not provenance["experimental_guard_active"]
    voting = "src/abobft/stage2/voting.py"
    assert provenance["restored_voting_sha256"] == plan["source_manifests"]["baseline"][voting]
    assert provenance["restored_voting_sha256"] == plan["source_manifests"]["revised"][voting]
    assert provenance["experimental_voting_sha256"] == phase2["source_manifests"]["revised"][voting]
    assert provenance["selection_receipt_sha256"] == wrapper.common.file_hash(wrapper.SELECTION)
    assert provenance["phase2_review_receipt_sha256"] == wrapper.common.file_hash(wrapper.PHASE2_REVIEW)
    assert "Phase 1" in plan["baseline_description"] and "ready-key batching" in plan["baseline_description"]


def test_nine_fresh_runs_preserve_all_workloads_deadlines_and_recompute_revision_order(wrapper):
    plan = wrapper.make_plan()
    old = json.loads((wrapper.PHASE1 / "plan.json").read_text())
    previous = json.loads((wrapper.BASE / "retransmission_001/plan.json").read_text())
    assert len(plan["runs"]) == plan["run_count"] == 9 and plan["matched_pairs"] == 3
    assert [r["index"] for r in plan["runs"]] == list(range(9))
    assert not plan["optimizer_executed"] and not plan["profile_fit_or_refit"]
    assert not ({r["seed"] for r in plan["runs"]} & {r["seed"] for r in old["runs"] + previous["runs"]})
    for seed in range(2026123001, 2026123004):
        pair = [r for r in plan["runs"] if r["seed"] == seed]
        order = ["baseline", "revised"]
        random.Random(seed+601).shuffle(order)
        assert [r["revision"] for r in pair] == order and {r["arm"] for r in pair} == {"retain"}
    for row in plan["runs"]:
        template = next(r for r in old["runs"] if r["scenario"] == row["scenario"] and r["arm"] == row["arm"])
        for key in ("issues", "snapshot_offset_ms", "decision_offset_ms", "offered_window_ms", "drain_ms", "deadline_ms",
                    "old_delay_seconds", "candidate_delay_seconds", "other_tiers_delay_seconds", "observer_revision"):
            assert row[key] == template[key]
        assert row["pair_id"] == f"stage6c-phase3-{row['scenario']}-{row['seed']}"
        assert row["trace_id"] == f"{row['pair_id']}-{row['revision']}-{row['arm']}"
        primary = [i for i in row["issues"] if i["cohort"] == "postdecision"]
        assert len(primary) == 9
        assert all(i["offset_ms"]+row["deadline_ms"] <= row["offered_window_ms"]+row["drain_ms"] for i in primary)
    assert [r["arm"] for r in plan["runs"] if r["scenario"] == "handover"] == ["retain", "switch"]
    assert {r["seed"] for r in plan["runs"] if r["scenario"] == "handover"} == {2026123091}
    assert plan["runs"][-1]["scenario"] == "burst" and plan["runs"][-1]["seed"] == 2026123092


def test_source_closure_keeps_both_prior_wrappers_and_new_contracts(wrapper):
    manifest = wrapper.make_plan()["source_manifests"]["revised"]
    for name in ("scripts/run_stage6c_key_batch.py", "tests/test_stage6c_key_batch_runner.py",
                 "scripts/run_stage6c_retransmission.py", "scripts/run_stage6c_progress.py", "scripts/report_stage6c_progress.py"):
        assert manifest[name] == wrapper.common.file_hash(wrapper.common.ROOT / name)


@pytest.mark.parametrize("mode", ["wrong_current", "wrong_reference", "experimental_active", "unbound_review"])
def test_receiver_selection_rejects_wrong_or_unbound_active_source(tmp_path, monkeypatch, wrapper, mode):
    root = tmp_path / "current"
    voting = root / "src/abobft/stage2/voting.py"
    voting.parent.mkdir(parents=True)
    voting.write_text("# restored receiver\n")
    reference = tmp_path / "reference.py"
    reference.write_text(voting.read_text())
    experimental = tmp_path / "experimental.py"
    experimental.write_text("# experimental receiver\n")
    restored_sha, experimental_sha = wrapper.common.file_hash(voting), wrapper.common.file_hash(experimental)
    review = tmp_path / "review.json"
    wrapper.common.write_json(review, dict(passed=True, phase=2))
    selection = dict(schema="stage6c/runtime-selection/v1", restored_voting_sha256=restored_sha,
        experimental_voting_sha256=experimental_sha, active_reference_source=str(reference),
        experimental_source=str(experimental), phase2_review_receipt_sha256=wrapper.common.file_hash(review))
    if mode == "wrong_current":
        voting.write_text("# changed current\n")
    elif mode == "wrong_reference":
        reference.write_text("# changed reference\n")
    elif mode == "experimental_active":
        selection["experimental_voting_sha256"] = restored_sha
    elif mode == "unbound_review":
        selection["phase2_review_receipt_sha256"] = "unbound"
    path = tmp_path / "selection.json"
    wrapper.common.write_json(path, selection)
    monkeypatch.setattr(wrapper, "PHASE2_REVIEW", review)
    with pytest.raises(ValueError):
        wrapper.receiver_provenance(path, root)
