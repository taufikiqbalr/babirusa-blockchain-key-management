"""Real signed-runtime queue snapshots, without voting or performance claims."""
import asyncio
from copy import deepcopy
import json

import pytest

from abobft.common import ProtocolRejected
from abobft.keys import KeyOwner
from abobft.stage3.deployment import LocalDeployment
from abobft.stage6f import diagnostics
from abobft.stage6f.node import build_runtime


@pytest.mark.parametrize("settings", [None, [], False,
    {"active_voting_only": 0}, {"active_voting_only": 1}, {"active_voting_only": None},
    {"active_voting_only": "true"}, {"arm_idle_pending_timeout": 0},
    {"arm_idle_pending_timeout": 1}, {"arm_idle_pending_timeout": None},
    {"arm_idle_pending_timeout": "true"}])
def test_mechanism_flags_rejected_before_loading_keys_or_creating_storage(tmp_path, settings):
    database = tmp_path / "must-not-exist.sqlite"
    with pytest.raises(ProtocolRejected, match="settings must be"):
        build_runtime({"stage6f": settings}, "node", tmp_path / "missing-key", database)
    assert not database.exists()


@pytest.fixture
def runtime(tmp_path):
    deployment = LocalDeployment(tmp_path / "deployment", chains=("local-0",), ledger=True)
    node = deployment.nodes["local-0"][0]
    folder = deployment.directory / node.replace("/", "_")
    config = json.loads((deployment.directory / "local-0.config.json").read_text())
    config["stage5c"] = {"compact_runtime": True}
    result = build_runtime(config, node, folder / "private_fixture_key.hex", folder / "replica.sqlite")
    try:
        yield result
    finally:
        asyncio.run(result.close())


def test_default_and_explicit_false_status_do_not_read_diagnostics(runtime, monkeypatch):
    def forbidden(_runtime):
        raise AssertionError("ordinary status must not scan diagnostic services")
    monkeypatch.setattr("abobft.stage6f.node.snapshot", forbidden)
    for request in ({"op": "status"}, {"op": "status", "include_stage3_diagnostics": False}):
        result = asyncio.run(runtime.dispatch(request))
        assert "stage3_diagnostics" not in result["runtime"]
        assert result["sequence"] == 0 and result["pending"] is False


@pytest.mark.parametrize("invalid", [0, 1, None, "true", [], {}])
def test_non_boolean_opt_in_rejected_without_changing_state(runtime, invalid):
    before = runtime.replica.status()
    with pytest.raises(ProtocolRejected, match="explicitly boolean"):
        asyncio.run(runtime.dispatch({"op": "status", "include_stage3_diagnostics": invalid}))
    assert runtime.replica.status() == before


def test_real_queue_counts_and_counters_are_read_without_marking_work_finalized(runtime):
    owner = KeyOwner(2026136101, "local-0", 0)
    operation = owner.operation("stage6f-queued-register", 0)

    async def scenario():
        key_reply = await runtime.intents.submit({"kind": "key_update", "operations": [operation]})
        control_reply = await runtime.intents.submit({"kind": "control", "command": {
            "type": "PREPARE", "transition_id": "stage6f-queue-observation"}})
        runtime.intents.counters["forwarded"] = 3
        runtime.relay.counters["pending_replies"] = 2
        before_rows = runtime.intents.connection.execute(
            "SELECT * FROM stage3_intents ORDER BY position").fetchall()
        before_ledger = deepcopy(runtime.adapter.machine.application_state)
        before_status = runtime.replica.status()
        status = await runtime.dispatch({"op": "status", "include_stage3_diagnostics": True})
        report = status["runtime"]["stage3_diagnostics"]
        assert report["schema"] == diagnostics.SCHEMA
        assert report["node"] == runtime.node_id and report["chain"] == "local-0"
        assert report["collected_ms"] > 0
        assert report["mechanisms"] == dict(arm_idle_pending_timeout=False, active_voting_only=False)
        queue = report["intents"]
        assert queue["counts_by_kind_and_status"] == [
            {"kind": "control", "status": "queued", "count": 1},
            {"kind": "key_update", "status": "queued", "count": 1}]
        assert queue["counts_by_status"] == {"queued": 2}
        assert queue["queued_total"] == 2
        assert queue["queued_control"] == queue["queued_key_updates"] == 1
        assert queue["queued_checkpoint_work"] == 0
        assert set(queue["queued_by_kind"]) == runtime.intents.KINDS
        assert queue["counters"] == {"forwarded": 3}
        assert report["relay"] == runtime.relay.snapshot()
        assert report["relay"]["counters"] == {"pending_replies": 2}
        assert report["consensus"]["pending"] is False
        assert report["consensus"]["sequence"] == 0
        assert not key_reply["finalized"] and not control_reply["finalized"]
        assert before_status == runtime.replica.status()
        assert before_rows == runtime.intents.connection.execute(
            "SELECT * FROM stage3_intents ORDER BY position").fetchall()
        assert before_ledger == runtime.adapter.machine.application_state
        assert operation["operation_id"] not in before_ledger["operations"]
        runtime.intents.counters["forwarded"] += 1
        runtime.relay.counters["pending_replies"] += 1
        assert queue["counters"] == {"forwarded": 3}
        assert report["relay"]["counters"] == {"pending_replies": 2}

    asyncio.run(scenario())


def test_observation_contains_actual_pending_slot_and_runs_under_lock(runtime, monkeypatch):
    runtime.replica.propose({"type": "APPLY", "state": runtime.adapter.machine.application_state})
    ordinary_snapshot = diagnostics.snapshot

    def checked_snapshot(actual):
        assert actual is runtime and runtime.lock.locked()
        return ordinary_snapshot(actual)

    monkeypatch.setattr("abobft.stage6f.node.snapshot", checked_snapshot)
    report = asyncio.run(runtime.dispatch({"op": "status", "include_stage3_diagnostics": True}))
    assert report["runtime"]["stage3_diagnostics"]["consensus"]["pending"] is True
    assert runtime.adapter.sequence == 0


def test_done_and_superseded_rows_are_retained_but_not_counted_as_queued(runtime):
    rows = [("old-key", "key_update", "done"), ("old-control", "control", "superseded"),
            ("pending-parent", "parent_receipt", "queued"), ("pending-anchor", "accept_checkpoint", "queued")]
    with runtime.intents.connection:
        for index, (identity, kind, status) in enumerate(rows):
            runtime.intents.connection.execute(
                "INSERT INTO stage3_intents(id,position,kind,payload,status) VALUES(?,?,?,?,?)",
                (identity, index, kind, "{}", status))
    report = diagnostics.snapshot(runtime)["intents"]
    assert report["counts_by_status"] == {"done": 1, "queued": 2, "superseded": 1}
    assert report["queued_total"] == report["queued_checkpoint_work"] == 2
    assert report["queued_control"] == report["queued_key_updates"] == 0
    assert sum(row["count"] for row in report["counts_by_kind_and_status"]) == 4


def test_absent_optional_services_are_explicit(runtime):
    runtime.intents = runtime.relay = None
    report = diagnostics.snapshot(runtime)
    assert report["intents"] is None and report["relay"] is None
    assert report["consensus"]["sequence"] == 0


@pytest.mark.parametrize("arm_idle,active_only", [(False, False), (True, False), (False, True), (True, True)])
def test_all_four_factory_arms_preserve_compaction_and_expose_actual_flags(tmp_path, arm_idle, active_only):
    from abobft.stage5c.compaction import SealedSlotStore
    from abobft.stage6f.progress import ProgressRuntime
    from abobft.stage6f.routing import RoutingReplica

    deployment = LocalDeployment(tmp_path / "deployment", chains=("local-0",), ledger=True)
    node = deployment.nodes["local-0"][0]
    folder = deployment.directory / node.replace("/", "_")
    config = json.loads((deployment.directory / "local-0.config.json").read_text())
    config["stage5c"] = {"compact_runtime": True}
    config["stage6f"] = dict(arm_idle_pending_timeout=arm_idle, active_voting_only=active_only)
    actual = build_runtime(config, node, folder / "private_fixture_key.hex", folder / "replica.sqlite")
    try:
        assert isinstance(actual, ProgressRuntime)
        assert isinstance(actual.replica, RoutingReplica)
        assert isinstance(actual.replica.store, SealedSlotStore)
        assert actual.arm_idle_pending_timeout is arm_idle
        assert actual.replica.active_voting_only is active_only
        response = asyncio.run(actual.dispatch({"op": "status", "include_stage3_diagnostics": True}))
        report = response["runtime"]["stage3_diagnostics"]
        assert report["mechanisms"] == config["stage6f"]
        assert response["pending"] is False and response["sequence"] == 0
        assert actual.replica.state["history"] == []
    finally:
        asyncio.run(actual.close())
