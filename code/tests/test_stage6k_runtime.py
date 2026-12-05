"""Actual workflow factory, policy enforcement and unchanged observation RPCs."""
import asyncio
from copy import deepcopy
import json

import pytest

from abobft.common import ProtocolRejected
from abobft.stage3.deployment import LocalDeployment
from abobft.stage6j.voting import ScopedReceiveReplica
from abobft.stage6k.intents import BatchIntentService
from abobft.stage6k.relay import AncestryRelayService
from abobft.stage6k.node import build_runtime
from abobft.stage6k import observer
from test_stage6g_runtime import StubDeployment


@pytest.mark.parametrize("value", [None, [], True, 1, {"batch_intents": 1},
    {"ancestry_first_debt": None}, {"batch_max_steps": True}, {"batch_max_steps": 1}, {"batch_max_steps": 9}])
def test_invalid_workflow_settings_reject_before_keys_or_journal(tmp_path, value):
    path = tmp_path / "never.sqlite"
    with pytest.raises(ProtocolRejected):
        build_runtime({"stage6k": value}, "node", tmp_path / "missing-key", path)
    assert not path.exists()


@pytest.mark.parametrize("batch,ancestry", [(False, False), (True, False), (False, True), (True, True)])
@pytest.mark.parametrize("history", [False, True])
def test_actual_factory_preserves_previous_settings_and_exposes_exact_workflow(tmp_path, batch, ancestry, history):
    deployment = LocalDeployment(tmp_path / "deployment", chains=("local-0",), ledger=True)
    node = deployment.nodes["local-0"][0]
    folder = deployment.directory / node.replace("/", "_")
    config = json.loads((deployment.directory / "local-0.config.json").read_text())
    config["stage5c"] = dict(compact_runtime=True)
    config["stage6f"] = dict(arm_idle_pending_timeout=True, active_voting_only=False)
    config["stage6g"] = dict(compact_receipts=True)
    config["stage6h"] = dict(pipelined_exports=False, pipeline_scheduler=True, native_restart_limit=1)
    config["stage6i"] = dict(atomic_proof_import=False)
    config["stage6j"] = dict(scoped_receive=history, paged_evidence=history)
    workflow = dict(batch_intents=batch, ancestry_first_debt=ancestry, batch_max_steps=4)
    config["stage6k"] = workflow
    runtime = build_runtime(config, node, folder / "private_fixture_key.hex", folder / "replica.sqlite")
    try:
        assert type(runtime.intents) is BatchIntentService and type(runtime.relay) is AncestryRelayService
        assert type(runtime.replica) is ScopedReceiveReplica
        assert runtime.replica.scoped_receive is history and runtime.evidence_book.paged_evidence is history
        assert runtime.replica._supported_context()
        assert runtime.intents.pipeline_scheduler is True and runtime.native_restart_limit == 1
        before = deepcopy(runtime.adapter.machine.application_state)
        result = asyncio.run(runtime.dispatch({"op": "status", "include_stage3_diagnostics": True}))
        diag = result["runtime"]["stage3_diagnostics"]
        assert diag["schema"] == "stage6k/upstream-diagnostics/v1"
        assert diag["workflow"]["settings"] == workflow
        assert diag["workflow"]["ledger_batch_schema"] == "abobft-ledger-batch/v1"
        assert diag["workflow"]["intent_counters"] == {}
        assert runtime.adapter.machine.application_state == before
        assert "stage3_diagnostics" not in asyncio.run(runtime.dispatch({"op": "status"}))["runtime"]
        assert asyncio.run(runtime.dispatch({"op": "evidence"})) == dict(records=[], cursor=0, total=0)
    finally:
        asyncio.run(runtime.close())


def test_observer_retains_periodic_requests_and_extends_only_existing_final_status():
    deployed = observer.diagnostic_deployment(StubDeployment, {"final_status_timeout_seconds": 3})(
        "unused", seed=1, trace_id="declared")
    assert deployed.commands["node"][2] == "abobft.stage6k.node"
    for request, timeout in [({"op": "status"}, .8), ({"op": "probe"}, .6), ({"op": "status"}, 3)]:
        asyncio.run(deployed.rpc("node", request, timeout))
    assert deployed.calls == [("node", {"op": "status"}, .8), ("node", {"op": "probe"}, .6),
        ("node", {"op": "status", "include_stage3_diagnostics": True}, 3)]
