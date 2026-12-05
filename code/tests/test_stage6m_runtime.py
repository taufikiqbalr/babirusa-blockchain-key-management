"""Actual negotiated-proof factory and unchanged observation contracts."""
import asyncio
from copy import deepcopy
import json

import pytest

from abobft.common import ProtocolRejected
from abobft.stage3.deployment import LocalDeployment
from abobft.stage6j.voting import ScopedReceiveReplica
from abobft.stage6k.intents import BatchIntentService
from abobft.stage6m.node import build_runtime
from abobft.stage6m.relay import NegotiatedRelayService
from abobft.stage6m.runtime import NegotiatedRuntime
from abobft.stage6m import observer
from test_stage6g_runtime import StubDeployment


@pytest.mark.parametrize("value", [None, [], True, 0, {"request_suffix": 1},
    {"request_suffix": "false"}, {"request_suffix": None}])
def test_invalid_request_settings_reject_before_keys_or_journal(tmp_path, value):
    path = tmp_path / "never.sqlite"
    with pytest.raises(ProtocolRejected):
        build_runtime({"stage6m": value}, "node", tmp_path / "missing-key", path)
    assert not path.exists()


@pytest.mark.parametrize("receipt", [False, True])
@pytest.mark.parametrize("request_enabled", [False, True])
@pytest.mark.parametrize("history", [False, True])
@pytest.mark.parametrize("workflow", [False, True])
def test_actual_factory_preserves_all_prior_flags_and_exact_diagnostics(tmp_path, receipt, request_enabled, history, workflow):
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
    expected_workflow = dict(batch_intents=workflow, ancestry_first_debt=workflow, batch_max_steps=4)
    config["stage6k"] = expected_workflow
    config["stage6l"] = dict(receipt_suffix=receipt)
    config["stage6m"] = dict(request_suffix=request_enabled)
    runtime = build_runtime(config, node, folder / "private_fixture_key.hex", folder / "replica.sqlite")
    try:
        assert type(runtime) is NegotiatedRuntime and type(runtime.relay) is NegotiatedRelayService
        assert type(runtime.intents) is BatchIntentService and type(runtime.replica) is ScopedReceiveReplica
        assert runtime.receipt_suffix is receipt and runtime.relay.receipt_suffix is receipt
        assert runtime.request_suffix is request_enabled and runtime.relay.request_suffix is request_enabled
        assert runtime.replica.scoped_receive is history and runtime.evidence_book.paged_evidence is history
        assert runtime.replica._supported_context()
        assert runtime.intents.pipeline_scheduler is True and runtime.native_restart_limit == 1
        before = deepcopy(runtime.adapter.machine.application_state)
        result = asyncio.run(runtime.dispatch({"op": "status", "include_stage3_diagnostics": True}))
        diag = result["runtime"]["stage3_diagnostics"]
        assert diag["schema"] == "stage6m/upstream-diagnostics/v1"
        assert diag["workflow"]["settings"] == expected_workflow
        assert diag["proof_suffix"]["settings"] == dict(receipt_suffix=receipt)
        assert diag["request_proof"]["settings"] == dict(request_suffix=request_enabled)
        assert diag["request_proof"]["counters"] == {}
        assert runtime.adapter.machine.application_state == before
        assert "stage3_diagnostics" not in asyncio.run(runtime.dispatch({"op": "status"}))["runtime"]
        assert asyncio.run(runtime.dispatch({"op": "evidence"})) == dict(records=[], cursor=0, total=0)
    finally:
        asyncio.run(runtime.close())


def test_observer_retains_periodic_requests_and_extends_only_existing_final_status():
    deployed = observer.diagnostic_deployment(StubDeployment, {"final_status_timeout_seconds": 3})(
        "unused", seed=1, trace_id="declared")
    assert deployed.commands["node"][2] == "abobft.stage6m.node"
    for request, timeout in [({"op": "status"}, .8), ({"op": "probe"}, .6), ({"op": "status"}, 3)]:
        asyncio.run(deployed.rpc("node", request, timeout))
    assert deployed.calls == [("node", {"op": "status"}, .8), ("node", {"op": "probe"}, .6),
        ("node", {"op": "status", "include_stage3_diagnostics": True}, 3)]
