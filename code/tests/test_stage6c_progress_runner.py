"""Frozen runtime selection, complete denominators and bounded-run contracts."""
import json
from pathlib import Path
import importlib.util
from types import SimpleNamespace

import pytest

from abobft.keys import KeyOwner, apply_operations
from abobft.stage6.calibration_service import runtime_identity


@pytest.fixture
def runner(monkeypatch):
    path = Path(__file__).resolve().parents[1] / "scripts/run_stage6c_progress.py"
    monkeypatch.syspath_prepend(str(path.parent))
    spec = importlib.util.spec_from_file_location("stage6c_progress_contract", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_plan_has_fresh_matched_pairs_and_separate_complete_multi_owner_workloads(runner):
    plan = runner.make_plan()
    assert plan == runner.make_plan()
    assert plan["run_count"] == len(plan["runs"]) == 9
    assert plan["matched_pairs"] == 3 and plan["declared_before_outcomes"]
    assert not plan["optimizer_executed"] and not plan["profile_fit_or_refit"]
    pairs = {}
    for item in plan["runs"]:
        owners = {slot: KeyOwner(item["seed"], "local-0", slot) for slot in range(4)}
        state, primary, warmup = {}, [], []
        for issue in item["issues"]:
            op = owners[issue["owner_slot"]].operation(
                f"{issue['owner_slot']}-{issue['kind']}", issue["offset_ms"], issue["kind"])
            state = apply_operations(state, [op], "local-0")
            assert issue["offset_ms"] < item["offered_window_ms"]
            assert issue["offset_ms"] + item["deadline_ms"] <= item["offered_window_ms"] + item["drain_ms"]
            (primary if issue["cohort"] == "postdecision" else warmup).append(op)
        assert len(primary) == 9 and len({op["owner_id"] for op in primary}) == 3
        assert {op["kind"] for op in primary} == {"register", "rotate", "revoke"}
        assert len(warmup) == (3 if item["scenario"] == "matched_progress" else 1)
        assert item["observer_revision"] == "stage6b/v3_decision_prefix_refresh"
        if item["scenario"] == "matched_progress":
            assert item["arm"] == "retain" and item["decision_offset_ms"] == 4000
            assert item["offered_window_ms"] + item["drain_ms"] == 25000
            pairs.setdefault(item["pair_id"], []).append(item)
        else:
            assert item["revision"] == "revised" and item["decision_offset_ms"] == 6000
            assert item["offered_window_ms"] + item["drain_ms"] == 27000
        if item["scenario"] == "burst":
            for kind in ("register", "rotate", "revoke"):
                assert len({i["offset_ms"] for i in item["issues"] if i["cohort"] == "postdecision" and i["kind"] == kind}) == 1
    assert len(pairs) == 3
    for pair in pairs.values():
        assert {r["revision"] for r in pair} == {"baseline", "revised"}
        for key in ("seed", "arm", "issues", "decision_offset_ms", "deadline_ms", "old_delay_seconds"):
            assert pair[0][key] == pair[1][key]
    assert {r["arm"] for r in plan["runs"] if r["scenario"] == "handover"} == {"retain", "switch"}


def test_source_closure_and_runtime_fingerprint_bind_full_runners_tests_and_observers(runner):
    manifest = runner.source_manifest(runner.ROOT)
    assert runner.runtime_identity(runner.ROOT) == runtime_identity()
    for name in ("scripts/run_stage6c_progress.py", "tests/test_stage6c_progress_runner.py",
                 "scripts/run_stage6b_review.py", "src/abobft/stage6/pilot_v2.py", "pyproject.toml"):
        assert manifest[name] == runner.file_hash(runner.ROOT / name)
    assert all(manifest[str(p.relative_to(runner.ROOT))] for p in (runner.ROOT / "scripts").rglob("*.py"))


def test_plan_refuses_different_observer_bytes_between_revisions(tmp_path, runner):
    roots = [tmp_path / name for name in ("baseline", "revised")]
    for root in roots:
        stage = root / "src/abobft/stage6"
        stage.mkdir(parents=True)
        for name in ("pilot_v2.py", "telemetry_v2.py", "finality_v2.py"):
            (stage / name).write_text("# identical observer fixture\n")
        (root / "pyproject.toml").write_text("# fixture\n")
    (roots[1] / "src/abobft/stage6/finality_v2.py").write_text("# changed endpoint definition\n")
    with pytest.raises(ValueError, match="observers differ: finality_v2.py"):
        runner.make_plan(*roots)


def test_execute_rejects_changed_source_before_creating_output(tmp_path, monkeypatch, runner):
    baseline, revised = tmp_path / "baseline", tmp_path / "revised"
    for root in (baseline, revised):
        root.mkdir()
        (root / "pyproject.toml").write_text("# frozen\n")
    monkeypatch.setattr(runner, "ROOT", revised)
    manifests = dict(baseline=runner.source_manifest(baseline), revised=runner.source_manifest(revised))
    (revised / "pyproject.toml").write_text("# changed after plan freeze\n")
    args = SimpleNamespace(output=tmp_path / "output", active=tmp_path / "active")
    with pytest.raises(ValueError, match="source changed since plan freeze"):
        runner.execute(args, dict(baseline_source_root=str(baseline), source_manifests=manifests))
    assert not args.output.exists() and not args.active.exists()


def test_real_worker_imports_selected_tree_in_separate_interpreter(tmp_path, runner):
    source = tmp_path / "selected"
    stage = source / "src/abobft/stage6"
    stage.mkdir(parents=True)
    (stage.parent / "__init__.py").write_text("# selected fixture\n")
    (stage / "__init__.py").write_text("")
    (stage / "calibration_service.py").write_text("def runtime_identity():\n    return 'fixture-identity'\n")
    (stage / "pilot_v2.py").write_text(
        "import json\nfrom pathlib import Path\n"
        "async def run_pilot_case(directory,item):\n"
        "    directory=Path(directory);directory.mkdir()\n"
        "    result={'all_processes_stopped':True,'completed':True}\n"
        "    (directory/'case.json').write_text(json.dumps(result))\n"
        "    return result\n")
    item, active = tmp_path / "item.json", tmp_path / "active"
    item.write_text(json.dumps(dict(runtime_id="fixture-identity")))
    assert runner.run_worker(source, item, active, tmp_path / "worker") == 0
    receipt = json.loads((active / "worker_receipt.json").read_text())
    assert receipt["source_root"] == str(source)
    assert receipt["module_file"] == str(stage.parent / "__init__.py")
    command = json.loads((tmp_path / "worker.command.json").read_text())
    assert command["cwd"] == str(source)
    assert command["environment"]["PYTHONPATH"] == str(source / "src")
    item.write_text(json.dumps(dict(runtime_id="wrong-identity")))
    assert runner.run_worker(source, item, tmp_path / "bad_active", tmp_path / "bad_worker") != 0
    assert not (tmp_path / "bad_active").exists()


@pytest.mark.parametrize("mode", ["success", "early_failure", "audit_error", "missing_dispatch", "immature", "live", "source_changed"])
def test_runner_preserves_failures_and_requires_fixed_sources_dispatch_maturity_and_stopped_replicas(
        tmp_path, monkeypatch, runner, mode):
    root, baseline = tmp_path / "revised", tmp_path / "baseline"
    for path in (root, baseline):
        path.mkdir()
        (path / "marker.py").write_text("# frozen fixture\n")
    monkeypatch.setattr(runner, "ROOT", root)
    monkeypatch.setattr(runner, "source_manifest", lambda path: {"marker.py": runner.file_hash(Path(path) / "marker.py")})
    manifests = {k: runner.source_manifest(v) for k, v in (("baseline", baseline), ("revised", root))}
    plan = dict(run_count=2, baseline_source_root=str(baseline), source_manifests=manifests,
        runs=[dict(index=i, seed=123, revision=r, scenario="matched_progress", pair_id="pair", arm="retain")
              for i, r in enumerate(("baseline", "revised"))])
    calls = dict(workers=0, archives=0)

    def work(source, item, active, logs):
        assert source == args.output / "source" / json.loads(item.read_text())["revision"]
        calls["workers"] += 1
        active.mkdir()
        ids = ["a", "b"]
        case = dict(all_processes_stopped=mode != "live", completed=mode != "early_failure",
                    cohort=[dict(operation_id=i) for i in ids], baseline_summary=dict(supported=True),
                    events=[dict(kind="dispatch", operation_id=i) for i in (ids[:1] if mode == "missing_dispatch" else ids)])
        (active / "case.json").write_text(json.dumps(case))
        if mode == "source_changed":
            (root / "marker.py").write_text("# changed outside live worker\n")
        return 0

    def archive(active, closed):
        assert mode != "live"
        calls["archives"] += 1
        active.rename(closed)
        return dict(after_processes_stopped=True)

    def audit(case, closed):
        if mode == "audit_error":
            raise ValueError("invalid signed prefix fixture")
        return dict(valid=True)

    def extract(closed, *, cohort_filter):
        assert cohort_filter == "postdecision"
        return dict(original_endpoints=[dict(mature_followup=mode != "immature")])

    monkeypatch.setattr(runner, "run_worker", work)
    monkeypatch.setattr(runner, "execution_dependencies", lambda: (archive, audit, extract,
        lambda *_: dict(certified=False), lambda _: []))
    args = SimpleNamespace(output=tmp_path / "output", active=tmp_path / "active")
    if mode == "success":
        runner.execute(args, plan)
    else:
        with pytest.raises(SystemExit):
            runner.execute(args, plan)
    receipt = json.loads((args.output / "receipt.json").read_text())
    assert receipt["completed"] is (mode == "success")
    assert receipt["source_dependencies_unchanged"] is (mode != "source_changed")
    assert not receipt["optimizer_executed"] and receipt["declared_runs"] == 2
    if mode != "success":
        assert calls["workers"] == 1 and len(receipt["runs"]) == 1
    if mode == "live":
        assert calls["archives"] == 0 and "live replicas remain" in receipt["runs"][0]["error"]
    if mode == "audit_error":
        assert "invalid signed prefix" in receipt["runs"][0]["error"]
    if mode == "early_failure":
        assert receipt["runs"][0]["prefix_audit_passed"] and receipt["runs"][0]["extraction_passed"]
    if mode == "missing_dispatch":
        assert all(not r["exact_dispatch_set"] for r in receipt["runs"])
    if mode == "immature":
        assert all(not r["all_primary_followup_mature"] for r in receipt["runs"])
