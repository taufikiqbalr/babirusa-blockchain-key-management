"""Contracts of the separate smoke plan and its audit/measurement gate.

Runner tests replace subprocesses and audits; they verify orchestration failure
handling, never constitute evidence of live consensus or cryptographic safety.
"""
import asyncio
from collections import defaultdict
from hashlib import sha256
import importlib.util
import json
from pathlib import Path
from types import SimpleNamespace

import pytest

from abobft.keys import KeyOwner, apply_operations, verify_operation
from abobft.stage6.pilot_v2 import pilot_plan


@pytest.fixture
def smoke(monkeypatch):
    scripts = Path(__file__).resolve().parents[1] / "scripts"
    monkeypatch.syspath_prepend(str(scripts))
    spec = importlib.util.spec_from_file_location("stage6b_smoke_contract", scripts / "run_stage6b_driver_smoke.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_smoke_is_a_fresh_fixed_pair_with_quiet_warmup_and_complete_mature_owner_lifecycles(smoke):
    plan = smoke.smoke_plan()
    assert plan == smoke.smoke_plan()
    assert plan["declared_before_outcomes"] and plan["excluded_from_research_comparisons"]
    assert plan["optimizer_executed"] is False and plan["profile_fit_or_refit"] is False
    assert len(plan["runs"]) == plan["run_count"] == 2 and plan["pair_count"] == 1
    assert plan["fixed_arm_order"] == [r["arm"] for r in plan["runs"]] == ["retain", "switch"]
    pilot_seeds = {row["seed"] for row in pilot_plan()["runs"]}
    assert all(row["seed"] not in pilot_seeds for row in plan["runs"])
    for item in plan["runs"]:
        assert item["split"] == "integration_smoke"
        assert item["offered_window_ms"] + item["drain_ms"] == 27000
        assert item["deadline_ms"] == 8000 and item["decision_offset_ms"] == 6000
        owners = {slot: KeyOwner(item["seed"], "local-0", slot) for slot in range(4)}
        primary, warmup, grouped, state = [], [], defaultdict(list), {}
        for issue in item["issues"]:
            op = owners[issue["owner_slot"]].operation(
                f"smoke-{issue['owner_slot']}-{issue['kind']}", issue["offset_ms"], issue["kind"])
            verify_operation(op)
            state = apply_operations(state, [op], "local-0")
            assert 0 <= issue["offset_ms"] < item["offered_window_ms"]
            assert issue["offset_ms"] + item["deadline_ms"] <= 27000
            if issue["cohort"] == "postdecision":
                assert issue["offset_ms"] > item["decision_offset_ms"]
                primary.append(op)
                grouped[op["owner_id"]].append(op)
            else:
                warmup.append(op)
                assert issue["offset_ms"] < item["snapshot_offset_ms"]
        assert len(primary) == 9 and len(warmup) == 1
        assert warmup[0]["kind"] == "register" and len(grouped) == 3
        for chain in grouped.values():
            assert [op["kind"] for op in chain] == ["register", "rotate", "revoke"]
            assert [op["version"] for op in chain] == [1, 2, 3]
        assert len(state["operations"]) == 10
    for key in ("seed", "issues", "pair_id", "runtime_id", "observer_revision", "old_delay_seconds",
            "snapshot_offset_ms", "decision_offset_ms", "offered_window_ms", "drain_ms", "deadline_ms"):
        assert plan["runs"][0][key] == plan["runs"][1][key]


def test_source_closure_pins_both_runners_driver_telemetry_and_its_own_contract_tests(smoke):
    manifest = smoke.smoke_manifest()
    assert list(manifest) == sorted(manifest)
    for name in ("scripts/run_stage6b_driver_smoke.py", "scripts/run_stage6b_review.py",
            "src/abobft/stage6/pilot_v2.py", "src/abobft/stage6/telemetry_v2.py",
            "src/abobft/stage5c/compaction.py", "tests/test_stage6b_smoke.py"):
        assert manifest[name] == smoke.file_hash(smoke.ROOT / name)


@pytest.mark.parametrize("mode", ["success", "uncertified", "missing_dispatch", "immature", "source_changed", "audit_error", "live_process"])
def test_runner_requires_full_dispatch_maturity_audit_certification_stopped_processes_and_frozen_source(
        tmp_path, monkeypatch, smoke, mode):
    async def scenario():
        root = tmp_path / "fixture_source"
        root.mkdir()
        (root / "marker.py").write_text("# fixed source fixture\n")
        source = {"marker.py": sha256((root / "marker.py").read_bytes()).hexdigest()}
        calls = dict(manifest=0, archive=0, audits=0, extraction=0, run=[])

        def manifest():
            calls["manifest"] += 1
            return source if mode != "source_changed" or calls["manifest"] < 4 else {"marker.py": "0" * 64}

        async def run(directory, item):
            directory.mkdir()
            calls["run"].append(item["arm"])
            ids = [f"smoke-original-{i}" for i in range(10)]
            dispatched = ids[:-1] if mode == "missing_dispatch" else ids
            case = dict(all_processes_stopped=mode != "live_process", completed=True,
                cohort=[dict(operation_id=value) for value in ids],
                events=[dict(kind="dispatch", operation_id=value) for value in dispatched],
                baseline_summary={"supported": True}, arm=item["arm"])
            (directory / "case.json").write_text(json.dumps(case))
            return case

        def archive(active, closed):
            assert mode != "live_process", "live process evidence must not be archived"
            calls["archive"] += 1
            active.rename(closed)
            return dict(after_processes_stopped=True, files=1, sha256="fixture")

        def audit(case, directory):
            assert calls["archive"] > calls["audits"]
            assert (directory / "case.json").is_file()
            calls["audits"] += 1
            if mode == "audit_error":
                raise ValueError("fixture invalid certificate")
            return {"completed": True}

        def transition(directory, case):
            return dict(attempted=case["arm"] == "switch",
                certified=case["arm"] == "switch" and mode != "uncertified")

        def extraction(directory, *, cohort_filter):
            assert cohort_filter == "postdecision"
            calls["extraction"] += 1
            return dict(original_endpoints=[dict(mature_followup=mode != "immature") for _ in range(9 * 2 * 3)])

        monkeypatch.setattr(smoke, "ROOT", root)
        monkeypatch.setattr(smoke, "smoke_manifest", manifest)
        monkeypatch.setattr(smoke, "run_pilot_case", run)
        monkeypatch.setattr(smoke, "archive_closed_case", archive)
        monkeypatch.setattr(smoke, "audit_prefix", audit)
        monkeypatch.setattr(smoke, "_certified_transition", transition)
        monkeypatch.setattr(smoke, "extract_finality", extraction)
        monkeypatch.setattr(smoke, "resources", lambda _: [])
        args = SimpleNamespace(output=tmp_path / "output", active=tmp_path / "active")
        if mode == "live_process":
            with pytest.raises(RuntimeError, match="live replicas remain"):
                await smoke.execute(args, smoke.smoke_plan())
            assert calls["archive"] == 0 and not (args.output / "receipt.json").exists()
            return
        if mode == "success":
            await smoke.execute(args, smoke.smoke_plan())
        else:
            with pytest.raises(SystemExit) as error:
                await smoke.execute(args, smoke.smoke_plan())
            assert error.value.code == 1
        receipt = json.loads((args.output / "receipt.json").read_text())
        assert receipt["integration_passed"] is (mode == "success")
        assert receipt["excluded_from_research_comparisons"]
        assert receipt["optimizer_executed"] is False and receipt["profile_fit_or_refit"] is False
        assert receipt["source_dependencies_unchanged"] is (mode != "source_changed")
        if mode != "audit_error":
            assert calls["run"] == ["retain", "switch"] and calls["audits"] == calls["extraction"] == 2
        if mode == "missing_dispatch":
            assert all(not row["exact_dispatch_set"] for row in receipt["runs"])
        if mode == "immature":
            assert all(not row["all_primary_followup_mature"] for row in receipt["runs"])
        if mode == "audit_error":
            assert calls["run"] == ["retain"] and calls["extraction"] == 0
            assert "invalid certificate" in receipt["runs"][0]["error"]

    asyncio.run(scenario())
