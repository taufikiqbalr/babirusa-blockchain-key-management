"""Actual versioned factory settings, observer timing and durable queue integrity."""
import asyncio
from copy import deepcopy
import json

import pytest

from abobft.common import ProtocolRejected
from abobft.stage3.deployment import LocalDeployment
from abobft.stage5c.compaction import SealedSlotStore
from abobft.stage6h import observer
from abobft.stage6h.intents import PipelineIntentService
from abobft.stage6h.node import build_runtime
from abobft.stage6h.relay import PipelineRelayService
from test_stage6g_runtime import StubDeployment


@pytest.mark.parametrize("field,value", [
    ("pipelined_exports", 1), ("pipeline_scheduler", "true"),
    ("native_restart_limit", True), ("native_restart_limit", -1),
    ("native_restart_limit", 3), ("native_restart_limit", 1.0)])
def test_invalid_settings_fail_before_reading_keys_or_creating_journals(tmp_path, field, value):
    path = tmp_path / "never.sqlite"
    with pytest.raises(ProtocolRejected):
        build_runtime({"stage6h": {field: value}}, "node", tmp_path / "missing", path)
    assert not path.exists()


@pytest.mark.parametrize("pipeline", [False, True])
@pytest.mark.parametrize("scheduler", [False, True])
@pytest.mark.parametrize("compact", [False, True])
def test_factory_injects_actual_classes_and_diagnostics_cannot_change_ledger(
        tmp_path, pipeline, scheduler, compact):
    deployment = LocalDeployment(tmp_path / "deployment", chains=("local-0",), ledger=True)
    node = deployment.nodes["local-0"][0]
    folder = deployment.directory / node.replace("/", "_")
    config = json.loads((deployment.directory / "local-0.config.json").read_text())
    config["stage5c"] = dict(compact_runtime=True)
    config["stage6f"] = dict(arm_idle_pending_timeout=True, active_voting_only=False)
    config["stage6g"] = dict(compact_receipts=compact)
    config["stage6h"] = dict(pipelined_exports=pipeline, pipeline_scheduler=scheduler, native_restart_limit=1)
    runtime = build_runtime(config, node, folder / "private_fixture_key.hex", folder / "replica.sqlite")
    try:
        assert isinstance(runtime.intents, PipelineIntentService)
        assert isinstance(runtime.relay, PipelineRelayService)
        assert isinstance(runtime.replica.store, SealedSlotStore)
        assert runtime.intents.pipeline_scheduler is scheduler
        assert runtime.intents.compact_receipts is compact
        assert runtime.relay.pipelined_exports is pipeline
        before = deepcopy(runtime.adapter.machine.application_state)
        rows = runtime.intents.connection.execute("SELECT * FROM stage3_intents").fetchall()
        response = asyncio.run(runtime.dispatch({"op": "status", "include_stage3_diagnostics": True}))
        diag = response["runtime"]["stage3_diagnostics"]
        assert diag["schema"] == "stage6h/upstream-diagnostics/v1"
        assert diag["pipeline_settings"] == dict(pipelined_exports=pipeline, pipeline_scheduler=scheduler)
        assert diag["native_settings"] == {"native_restart_limit": 1}
        assert rows == runtime.intents.connection.execute("SELECT * FROM stage3_intents").fetchall()
        assert before == runtime.adapter.machine.application_state
        assert not runtime.replica.status()["pending"]
    finally:
        asyncio.run(runtime.close())


def test_versioned_observer_keeps_existing_requests_and_only_extends_final_status():
    deployed = observer.diagnostic_deployment(StubDeployment, {"final_status_timeout_seconds": 3})(
        "unused", seed=1, trace_id="declared")
    assert deployed.commands["node"][2] == "abobft.stage6h.node"
    for request, timeout in [({"op": "status"}, .8), ({"op": "probe"}, .6), ({"op": "status"}, 3)]:
        asyncio.run(deployed.rpc("node", request, timeout))
    assert deployed.calls == [("node", {"op": "status"}, .8),
        ("node", {"op": "probe"}, .6), ("node", {"op": "status", "include_stage3_diagnostics": True}, 3)]
