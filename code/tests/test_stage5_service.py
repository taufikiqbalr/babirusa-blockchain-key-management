"""Service-harness guarantees tested without launching replica processes."""
import asyncio
from copy import deepcopy
from hashlib import sha256
import json
from pathlib import Path
from types import SimpleNamespace

import pytest

from abobft.common import digest
from abobft.keys import verify_operation
from abobft.stage5 import service


def test_trace_offsets_and_digest_are_arm_independent_by_construction():
    # A plan has no selector or protocol-policy argument: every arm consumes the
    # same issue/fault offsets. Actual execution jitter is a separate raw field.
    plans = [service.trace_plan(202613501, "hierarchical_disruption")
             for _ in ("babirusa", "greedy", "local", "retain", "fixed", "periodic")]
    assert all(plan == plans[0] for plan in plans)
    assert len({digest(plan) for plan in plans}) == 1
    plan = plans[0]
    assert plan["issues"] == [dict(offset_ms=0,kind="register"),
        dict(offset_ms=1800,kind="rotate"),dict(offset_ms=3600,kind="revoke")]
    assert [row["offset_ms"] for row in plan["faults"]] == [700,1000,4700,6000]
    assert [row["action"] for row in plan["faults"]] == [
        "partition_links","crash_primaries","heal_links","restore_primaries"]
    assert plan["offered_window_ms"] == 6000
    assert plan["drain_ms"] == 6000
    assert max(row["offset_ms"] for row in plan["issues"]) < plan["offered_window_ms"]
    assert max(row["offset_ms"]+plan["deadline_ms"] for row in plan["issues"]) < (
        plan["offered_window_ms"]+plan["drain_ms"])


def test_case_and_seed_are_explicit_and_plans_have_no_shared_mutable_state():
    stable = service.trace_plan(31,"stable")
    disrupted = service.trace_plan(31,"hierarchical_disruption")
    other_seed = service.trace_plan(32,"hierarchical_disruption")
    assert stable["faults"] == []
    assert disrupted["faults"]
    assert stable["issues"] == disrupted["issues"] == other_seed["issues"]
    assert len({digest(stable),digest(disrupted),digest(other_seed)}) == 3
    assert disrupted["seed"] == 31 and other_seed["seed"] == 32
    untouched = deepcopy(disrupted)
    other_seed["issues"][0]["offset_ms"] = 20000
    stable["issues"].clear()
    assert service.trace_plan(31,"hierarchical_disruption") == disrupted == untouched
    with pytest.raises(ValueError,match="unknown predeclared"):
        service.trace_plan(31,"undeclared_case")


def test_deployment_only_constructs_isolated_configs_and_refuses_overwrite(tmp_path):
    # Construction reserves and closes local ports; start() is never called.
    directory = tmp_path/"same-ssd-active-case"
    deployment = service.Deployment(directory,seed=31,method="babirusa",reference_policy="adaptive")
    config_path = directory/"controller"/"public.config.json"
    before = config_path.read_bytes()
    config = json.loads(before)
    assert config["stage5"] == dict(reference_policy="adaptive",
        engine="unchanged_stage4_pbft_inspired",protocol_engine_contrast=False)
    assert config["stage4"]["method"] == "babirusa"
    assert config["stage4"]["minimum_residence_ms"] == 10000
    assert config["stage4"]["max_decisions"] == 8
    assert deployment.processes == {}
    assert deployment.controller_process is None
    assert len(deployment.commands) == 24
    assert all(command[2] == "abobft.stage4.node" for command in deployment.commands.values())
    with pytest.raises(FileExistsError):
        service.Deployment(directory,seed=99,method="greedy",reference_policy="periodic")
    assert config_path.read_bytes() == before
    assert deployment.processes == {}


def test_low_disk_guard_refuses_before_generating_or_removing_evidence(tmp_path,monkeypatch):
    previous = tmp_path/"previous-evidence.bin"
    previous.write_bytes(b"immutable old run")
    original = previous.read_bytes()
    monkeypatch.setattr(service.shutil,"disk_usage",lambda _:SimpleNamespace(free=1024**3-1))
    constructed = []
    monkeypatch.setattr(service,"Deployment",lambda *args,**kwargs:constructed.append((args,kwargs)))
    directory = tmp_path/"unstarted-case"
    with pytest.raises(RuntimeError,match="less than 1 GiB"):
        asyncio.run(service.run_service_case(directory,seed=31,case="stable",
            method="retain",reference_policy="fixed"))
    assert constructed == []
    assert not directory.exists()
    assert previous.read_bytes() == original


def _failing_deployment_factory(stage,created):
    """One isolated fake filesystem lifecycle; no synthetic process outcomes."""
    class FakeDeployment:
        def __init__(self,directory,**kwargs):
            self.directory = Path(directory)
            self.directory.mkdir(exist_ok=False)
            (self.directory/"retained-startup.log").write_text("before injected failure\n")
            self.chains = ("local-0","regional-0","global-0")
            self.nodes = {chain:(chain+"/v00",chain+"/v01") for chain in self.chains}
            self.commands = {node:["never launched"] for nodes in self.nodes.values() for node in nodes}
            self.processes = {}
            self.controller_process = None
            self.registry = {node:"public-test-marker" for node in self.commands}
            self.lifecycle = []
            created.append(self)

        async def start(self,nodes=None):
            self.lifecycle.append("start")
            if stage == "replica_start":
                raise TimeoutError("injected replica initialization failure")

        async def start_controller(self):
            self.lifecycle.append("start_controller")
            if stage == "controller_start":
                raise RuntimeError("injected controller initialization failure")

        async def stop_controller(self):
            self.lifecycle.append("stop_controller")

        async def rpc(self,*args,**kwargs):
            raise AssertionError("startup failure must not invent a replica observation")

        async def close(self):
            self.lifecycle.append("close")

    return FakeDeployment


@pytest.mark.parametrize("failure_stage",["replica_start","controller_start"])
def test_early_failure_retains_raw_case_without_invented_full_window_metrics(
        tmp_path,monkeypatch,failure_stage):
    directory = tmp_path/failure_stage
    monkeypatch.setattr(service.shutil,"disk_usage",lambda _:SimpleNamespace(free=2*1024**3))
    created = []
    monkeypatch.setattr(service,"Deployment",_failing_deployment_factory(failure_stage,created))
    evaluated = []
    def forbidden_metrics(*args,**kwargs):
        evaluated.append(True)
        raise AssertionError("an aborted run is not a complete fixed follow-up window")
    monkeypatch.setattr(service,"evaluate_run",forbidden_metrics)
    result = asyncio.run(service.run_service_case(directory,seed=31,case="stable",
        method="babirusa",reference_policy="adaptive"))
    assert evaluated == []
    assert result["completed"] is False
    assert result["metrics"] is None
    assert result["service_observations"] == []
    assert len(result["runtime_errors"]) == 1
    assert "injected" in result["runtime_errors"][0]["error"]
    assert result["trace_id"] == digest(service.trace_plan(31,"stable"))
    assert result["actual_stop_started_ms"] == result["administratively_observed_until_ms"]
    assert result["protocol_engine_contrast"] is False
    assert result["engine"] == "unchanged_stage4_pbft_inspired"
    assert created[0].lifecycle[-2:] == ["stop_controller","close"]
    assert (directory/"retained-startup.log").read_text() == "before injected failure\n"
    assert json.loads((directory/"case.json").read_text()) == result
    if failure_stage == "replica_start":
        assert result["cohort"] == []
        assert result["offered_start_ms"] is None
        assert result["drain_end_ms"] is None
        assert created[0].lifecycle == ["start","stop_controller","close"]
    else:
        assert len(result["cohort"]) == 3
        assert [operation["kind"] for operation in result["cohort"]] == ["register","rotate","revoke"]
        for operation in result["cohort"]:
            verify_operation(operation)
        assert result["administratively_observed_until_ms"] < result["drain_end_ms"]
        assert result["drain_end_ms"]-result["offered_start_ms"] == 12000
        assert created[0].lifecycle == ["start","start_controller","stop_controller","close"]


def test_archive_preserves_all_case_bytes_and_writes_verifiable_manifest(tmp_path):
    source, destination = tmp_path/"active-ssd-case",tmp_path/"closed-archive-case"
    (source/"replica").mkdir(parents=True)
    (source/"case.json").write_bytes(b'{"completed":false,"metrics":null}\n')
    (source/"replica"/"journal.sqlite").write_bytes(bytes(range(256)))
    (source/"replica"/"stderr.log").write_bytes(b"retained raw failure\n")
    before = {str(path.relative_to(source)):path.read_bytes() for path in source.rglob("*") if path.is_file()}
    receipt = service.archive_closed_case(source,destination)
    assert not source.exists()
    assert all((destination/name).read_bytes() == content for name,content in before.items())
    expected = {name:sha256(content).hexdigest() for name,content in before.items()}
    assert json.loads((destination/"archive_manifest.json").read_text()) == expected
    assert receipt == dict(files=3,sha256=digest(expected),active_storage="same SSD for every arm",
        archival_storage=str(destination),after_processes_stopped=True)


def test_archive_refuses_existing_destination_without_mutating_either_case(tmp_path):
    source,destination = tmp_path/"new-case",tmp_path/"previous-archive"
    source.mkdir();destination.mkdir()
    (source/"raw.bin").write_bytes(b"new run")
    (destination/"raw.bin").write_bytes(b"old immutable run")
    with pytest.raises(FileExistsError):
        service.archive_closed_case(source,destination)
    assert (source/"raw.bin").read_bytes() == b"new run"
    assert (destination/"raw.bin").read_bytes() == b"old immutable run"
    assert not (destination/"archive_manifest.json").exists()


def test_archive_detects_corrupted_copied_bytes_and_keeps_failure_for_inspection(tmp_path,monkeypatch):
    source,destination = tmp_path/"source-case",tmp_path/"archive-case"
    source.mkdir()
    (source/"raw.bin").write_bytes(b"authentic original case bytes")
    move = service.shutil.move
    def corrupt_move(old,new):
        result = move(old,new)
        (Path(new)/"raw.bin").write_bytes(b"injected archival corruption")
        return result
    monkeypatch.setattr(service.shutil,"move",corrupt_move)
    with pytest.raises(RuntimeError,match="archive hash mismatch"):
        service.archive_closed_case(source,destination)
    assert destination.exists()
    assert (destination/"raw.bin").read_bytes() == b"injected archival corruption"
    assert not (destination/"archive_manifest.json").exists()
