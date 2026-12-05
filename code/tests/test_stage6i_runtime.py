"""Actual scoped adapter injection and unchanged timing observer requests."""
import asyncio
from copy import deepcopy
import json

import pytest

from abobft.common import ProtocolRejected
from abobft.stage3.deployment import LocalDeployment
from abobft.stage6h.intents import PipelineIntentService
from abobft.stage6i.application import AtomicProofAdapter
from abobft.stage6i.node import build_runtime
from abobft.stage6i import observer
from test_stage6g_runtime import StubDeployment


@pytest.mark.parametrize("value", [None, [], True, 1, {"atomic_proof_import": 1},
    {"atomic_proof_import": "true"}, {"atomic_proof_import": None}])
def test_strict_flag_rejection_precedes_keys_and_journals(tmp_path, value):
    path = tmp_path / "never.sqlite"
    with pytest.raises(ProtocolRejected, match="explicitly boolean"):
        build_runtime({"stage6i": value}, "node", tmp_path / "missing-key", path)
    assert not path.exists()


@pytest.mark.parametrize("atomic", [False, True])
def test_actual_factory_preserves_fair_scheduler_and_exposes_unsigned_settings(tmp_path, atomic):
    deployment = LocalDeployment(tmp_path / "deployment", chains=("local-0",), ledger=True)
    node = deployment.nodes["local-0"][0]
    folder = deployment.directory / node.replace("/", "_")
    config = json.loads((deployment.directory / "local-0.config.json").read_text())
    config["stage5c"] = dict(compact_runtime=True)
    config["stage6f"] = dict(arm_idle_pending_timeout=True, active_voting_only=False)
    config["stage6g"] = dict(compact_receipts=True)
    config["stage6h"] = dict(pipelined_exports=False, pipeline_scheduler=True, native_restart_limit=1)
    config["stage6i"] = dict(atomic_proof_import=atomic)
    runtime = build_runtime(config, node, folder / "private_fixture_key.hex", folder / "replica.sqlite")
    try:
        assert type(runtime.adapter) is AtomicProofAdapter
        assert runtime.adapter.atomic_proof_import is atomic
        assert isinstance(runtime.intents, PipelineIntentService)
        assert runtime.intents.pipeline_scheduler is True
        before = deepcopy(runtime.adapter.machine.application_state)
        status = asyncio.run(runtime.dispatch({"op": "status", "include_stage3_diagnostics": True}))
        diag = status["runtime"]["stage3_diagnostics"]
        assert diag["schema"] == "stage6i/upstream-diagnostics/v1"
        assert diag["atomic_import"]["atomic_proof_import"] is atomic
        assert diag["pipeline_settings"] == dict(pipelined_exports=False, pipeline_scheduler=True)
        assert before == runtime.adapter.machine.application_state
        assert "stage3_diagnostics" not in asyncio.run(runtime.dispatch({"op": "status"}))["runtime"]
    finally:
        asyncio.run(runtime.close())


def test_observer_keeps_same_periodic_requests_and_only_extends_final_status():
    deployed = observer.diagnostic_deployment(StubDeployment, {"final_status_timeout_seconds": 3})(
        "unused", seed=1, trace_id="declared")
    assert deployed.commands["node"][2] == "abobft.stage6i.node"
    for request, timeout in [({"op": "status"}, .8), ({"op": "probe"}, .6), ({"op": "status"}, 3)]:
        asyncio.run(deployed.rpc("node", request, timeout))
    assert deployed.calls == [("node", {"op": "status"}, .8), ("node", {"op": "probe"}, .6),
        ("node", {"op": "status", "include_stage3_diagnostics": True}, 3)]
