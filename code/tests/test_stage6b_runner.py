"""Small synthetic failure/resource contracts for the diagnostic pilot runner."""
import asyncio
from hashlib import sha256
import importlib.util
import json
from pathlib import Path
from types import SimpleNamespace

import pytest


@pytest.fixture
def runner():
    source = Path(__file__).resolve().parents[1] / "scripts/run_stage6b_review.py"
    spec = importlib.util.spec_from_file_location("stage6b_review_runner_test", source)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_failed_case_without_snapshot_is_archived_and_recorded_before_exit(runner, tmp_path, monkeypatch):
    output, active = tmp_path / "closed", tmp_path / "active"
    item = dict(index=0, seed=2026120101, pair_id="failed-before-probe", arm="switch")
    plan = dict(runs=[item], run_count=1)
    case = dict(completed=False, all_processes_stopped=True, baseline_summary=None,
                runtime_errors=[dict(type="ProbeFailure", error="stopped before snapshot")])
    encoded = json.dumps(case, sort_keys=True).encode()
    config = runner.ROOT / "pyproject.toml"
    manifest = {"pyproject.toml": sha256(config.read_bytes()).hexdigest()}
    monkeypatch.setattr(runner, "source_manifest", lambda: manifest)

    async def failed_case(directory, _item):
        assert _item == item
        directory.mkdir()
        (directory / "case.json").write_bytes(encoded)
        (directory / "failed-replica.log").write_text("partial raw evidence\n")
        return case

    def incomplete_prefix(_case, directory):
        # Failure analysis must happen only after byte-preserving archival.
        assert (directory / "case.json").read_bytes() == encoded
        raise RuntimeError("incomplete prefix after early failure")

    def unexpected_report(*_args):
        raise AssertionError("a failed execution must not produce a success report")

    monkeypatch.setattr(runner, "run_pilot_case", failed_case)
    monkeypatch.setattr(runner, "audit_prefix", incomplete_prefix)
    monkeypatch.setattr(runner, "report", unexpected_report)
    with pytest.raises(SystemExit) as stopped:
        asyncio.run(runner.execute(SimpleNamespace(output=output, active=active), plan))
    assert stopped.value.code == 1

    name = "00_2026120101_switch"
    archived = output / name
    assert not (active / name).exists()
    assert (archived / "case.json").read_bytes() == encoded
    assert (archived / "failed-replica.log").read_text() == "partial raw evidence\n"
    inventory = json.loads((archived / "archive_manifest.json").read_text())
    assert inventory["case.json"] == sha256(encoded).hexdigest()
    failure = json.loads((archived / "audit_failure.json").read_text())
    assert failure["error"] == "RuntimeError: incomplete prefix after early failure"
    progress = json.loads((output / "progress.json").read_text())
    receipt = json.loads((output / "receipt.json").read_text())
    assert receipt["completed"] is False
    assert receipt["source_dependencies_unchanged"] is True
    assert receipt["optimizer_executed"] is receipt["profile_fit_or_refit"] is False
    assert receipt["runs"] == progress["runs"]
    row, = receipt["runs"]
    assert row["completed"] is row["baseline_supported"] is False
    assert row["prefix_audit_passed"] is row["extraction_passed"] is False
    assert row["error"] == failure["error"]
    assert row["case_sha256"] == sha256(encoded).hexdigest()
    assert not (output / "report").exists()


def test_resource_rows_use_disjoint_recorded_process_deltas_and_rpc_subset(runner, tmp_path):
    sequences = {
        "node-a": [dict(kind="process_start", process_cpu_ms=100, wall_ms=1000),
                   dict(kind="peer_attempt", request_bytes=17, response_bytes=9, cpu_ms=700),
                   dict(kind="peer_attempt", request_bytes=23, response_bytes=0, cpu_ms=800),
                   dict(kind="unrelated_work", request_bytes=9000, response_bytes=10000),
                   dict(kind="process_stop", process_cpu_ms=112, wall_ms=1050)],
        "node-b": [dict(kind="process_start", process_cpu_ms=200, wall_ms=1005),
                   dict(kind="process_stop", process_cpu_ms=208, wall_ms=1065)],
        "node-c": [dict(kind="process_start", process_cpu_ms=900, wall_ms=1008),
                   dict(kind="peer_attempt", request_bytes=5, response_bytes=3, cpu_ms=600)],
    }
    for name, events in sequences.items():
        path = tmp_path / name
        path.mkdir()
        (path / "observations.jsonl").write_text("".join(
            json.dumps(dict(node=name, **event)) + "\n" for event in events))
    rows = {row["node"]: row for row in runner.resources(tmp_path)}
    assert set(rows) == set(sequences)
    assert rows["node-a"]["process_cpu_ms"] == 12
    assert rows["node-a"]["process_wall_ms"] == 50
    assert rows["node-b"]["process_cpu_ms"] == 8
    assert rows["node-b"]["process_wall_ms"] == 60
    assert rows["node-a"]["checkpoint_rpc_attempts"] == 2
    assert rows["node-a"]["checkpoint_rpc_json_request_bytes"] == 40
    assert rows["node-a"]["checkpoint_rpc_json_response_bytes"] == 9
    assert rows["node-b"]["checkpoint_rpc_attempts"] == 0
    assert rows["node-c"]["complete_process_cpu_interval"] is False
    assert rows["node-c"]["process_cpu_ms"] is rows["node-c"]["process_wall_ms"] is None
    assert rows["node-c"]["checkpoint_rpc_json_request_bytes"] == 5
    assert rows["node-c"]["checkpoint_rpc_json_response_bytes"] == 3
    for row in rows.values():
        assert "subset" in row["scope"] and "not all wire bytes" in row["scope"]


def test_endpoint_summary_keeps_mature_censor_and_requires_complete_resource_coverage(runner):
    case = dict(pair_id="paired", seed=1, arm="switch", baseline_summary=None)
    extraction = dict(original_endpoints=[
        dict(endpoint="active_committee_qc", tier="global", restricted_cost_ms=1200,
             event_observed=True, duration_ms=1200, horizon_ms=8000),
        dict(endpoint="active_committee_qc", tier="global", restricted_cost_ms=8000,
             event_observed=False, duration_ms=10000, horizon_ms=8000)])
    resources = [dict(complete_process_cpu_interval=True, process_cpu_ms=2) for _ in range(24)]
    rows = runner.case_summary(case, extraction, dict(certified=False), resources)
    global_row, = [row for row in rows if row["endpoint"] == "active_committee_qc" and row["tier"] == "global"]
    assert global_row["offered"] == 2
    assert global_row["h8_mean_ms"] == 4600
    assert global_row["observed"] == global_row["timely"] == global_row["censored"] == 1
    assert global_row["baseline_supported"] is global_row["certified_switch"] is False
    assert global_row["total_process_cpu_ms"] == 48
    missing = runner.case_summary(case, extraction, dict(certified=False), resources[:-1])
    assert all(row["total_process_cpu_ms"] is None for row in missing)
    resources[0] = dict(complete_process_cpu_interval=False, process_cpu_ms=None)
    incomplete = runner.case_summary(case, extraction, dict(certified=False), resources)
    assert all(row["total_process_cpu_ms"] is None for row in incomplete)
