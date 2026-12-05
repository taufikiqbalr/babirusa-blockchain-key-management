"""Phase 2 baseline provenance, fresh paired seeds and unchanged workload."""
import importlib.util
import json
from pathlib import Path
import random

import pytest


@pytest.fixture
def wrapper(monkeypatch):
    path = Path(__file__).resolve().parents[1] / "scripts/run_stage6c_retransmission.py"
    monkeypatch.syspath_prepend(str(path.parent))
    spec = importlib.util.spec_from_file_location("stage6c_retransmission_contract", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_phase2_uses_exact_preserved_phase1_revised_baseline_and_pins_provenance(wrapper):
    provenance = wrapper.phase1_provenance()
    frozen = json.loads((wrapper.PHASE1 / "source_manifest.json").read_text())["revised"]
    assert provenance["baseline_file_count"] == len(frozen) == 179
    assert Path(provenance["baseline_source_root"]) == wrapper.BASELINE
    assert provenance["receipt_sha256"] == wrapper.original.file_hash(wrapper.PHASE1 / "receipt.json")
    assert provenance["source_manifest_sha256"] == wrapper.original.file_hash(wrapper.PHASE1 / "source_manifest.json")
    assert wrapper.original.source_manifest(wrapper.BASELINE) == frozen


def test_fresh_seed_order_and_paired_workloads_are_declared_without_mutating_phase1(wrapper):
    plan = wrapper.make_plan()
    old_plan = json.loads((wrapper.PHASE1 / "plan.json").read_text())
    assert plan == wrapper.make_plan() and plan["phase"] == 2
    assert plan["run_count"] == len(plan["runs"]) == 9 and plan["matched_pairs"] == 3
    assert plan["source_manifests"]["baseline"] == old_plan["source_manifests"]["revised"]
    assert not plan["optimizer_executed"] and not plan["profile_fit_or_refit"]
    assert [row["index"] for row in plan["runs"]] == list(range(9))
    assert not ({r["seed"] for r in plan["runs"]} & {r["seed"] for r in old_plan["runs"]})
    for seed in range(2026122001, 2026122004):
        pair = [r for r in plan["runs"] if r["seed"] == seed]
        expected = ["baseline", "revised"]
        random.Random(seed + 601).shuffle(expected)
        assert [r["revision"] for r in pair] == expected
        assert {r["arm"] for r in pair} == {"retain"}
        for row in pair:
            assert row["pair_id"] == f"stage6c-phase2-matched_progress-{seed}"
            assert row["trace_id"] == f"{row['pair_id']}-{row['revision']}-retain"
            assert row["offered_window_ms"] + row["drain_ms"] == 25000
            assert len(row["issues"]) == 12
        for key in ("issues", "decision_offset_ms", "snapshot_offset_ms", "deadline_ms", "old_delay_seconds"):
            assert pair[0][key] == pair[1][key]
    for row in plan["runs"]:
        template = next(r for r in old_plan["runs"] if r["scenario"] == row["scenario"]
                        and r["arm"] == row["arm"])
        for key in ("issues", "snapshot_offset_ms", "decision_offset_ms", "offered_window_ms", "drain_ms", "deadline_ms",
                    "observer_revision", "old_delay_seconds", "candidate_delay_seconds", "other_tiers_delay_seconds"):
            assert row[key] == template[key]
        primary = [i for i in row["issues"] if i["cohort"] == "postdecision"]
        assert len(primary) == 9
        assert all(i["offset_ms"] + row["deadline_ms"] <= row["offered_window_ms"] + row["drain_ms"] for i in primary)
    handover = [r for r in plan["runs"] if r["scenario"] == "handover"]
    assert [r["arm"] for r in handover] == ["retain", "switch"]
    assert {r["seed"] for r in handover} == {2026122091}
    assert plan["runs"][-1]["scenario"] == "burst" and plan["runs"][-1]["seed"] == 2026122092


def test_closure_binds_wrapper_contract_and_unchanged_worker_and_reporter(wrapper):
    manifest = wrapper.make_plan()["source_manifests"]["revised"]
    for name in ("scripts/run_stage6c_retransmission.py", "tests/test_stage6c_retransmission_runner.py",
                 "scripts/run_stage6c_progress.py", "scripts/report_stage6c_progress.py"):
        assert manifest[name] == wrapper.original.file_hash(wrapper.original.ROOT / name)


@pytest.mark.parametrize("mode", ["incomplete", "changed_source", "bad_digest", "bad_plan"])
def test_provenance_rejects_incomplete_or_mutated_phase1(tmp_path, monkeypatch, wrapper, mode):
    directory = tmp_path / "phase1"
    directory.mkdir()
    manifest = dict(baseline={"fixture.py": "old"}, revised={"fixture.py": "new"})
    plan = dict(source_manifests=manifest)
    wrapper.original.write_json(directory / "source_manifest.json", manifest)
    wrapper.original.write_json(directory / "plan.json", plan)
    receipt = dict(completed=mode != "incomplete", source_dependencies_unchanged=True,
        source_manifest_digest=wrapper.original.sha256(wrapper.original.encoded(manifest)).hexdigest(),
        plan_sha256=wrapper.original.file_hash(directory / "plan.json"))
    if mode == "bad_digest":
        receipt["source_manifest_digest"] = "unbound"
    if mode == "bad_plan":
        receipt["plan_sha256"] = "unbound"
    wrapper.original.write_json(directory / "receipt.json", receipt)
    monkeypatch.setattr(wrapper.original, "source_manifest", lambda _: manifest["baseline"] if mode == "changed_source" else manifest["revised"])
    with pytest.raises(ValueError):
        wrapper.phase1_provenance(directory)
