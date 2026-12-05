"""Actual receipt-proof factory and unchanged observer/policy contracts."""
import asyncio
from copy import deepcopy
import json

import pytest

from abobft.common import ProtocolRejected
from abobft.stage3.deployment import LocalDeployment
from abobft.stage6j.voting import ScopedReceiveReplica
from abobft.stage6k.intents import BatchIntentService
from abobft.stage6l.node import build_runtime
from abobft.stage6l.relay import FrontierRelayService
from abobft.stage6l.runtime import FrontierRuntime
from abobft.stage6l import observer
from test_stage6g_runtime import StubDeployment


@pytest.mark.parametrize("value", [None, [], True, 0, {"receipt_suffix": 1},
    {"receipt_suffix": "false"}, {"receipt_suffix": None}])
def test_invalid_suffix_settings_reject_before_keys_or_journal(tmp_path, value):
    path = tmp_path / "never.sqlite"
    with pytest.raises(ProtocolRejected):
        build_runtime({"stage6l": value}, "node", tmp_path / "missing-key", path)
    assert not path.exists()


@pytest.mark.parametrize("suffix", [False, True])
@pytest.mark.parametrize("history", [False, True])
@pytest.mark.parametrize("workflow", [False, True])
def test_actual_factory_preserves_all_prior_settings_and_exact_diagnostics(tmp_path, suffix, history, workflow):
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
    config["stage6l"] = dict(receipt_suffix=suffix)
    runtime = build_runtime(config, node, folder / "private_fixture_key.hex", folder / "replica.sqlite")
    try:
        assert type(runtime) is FrontierRuntime
        assert type(runtime.intents) is BatchIntentService and type(runtime.relay) is FrontierRelayService
        assert runtime.receipt_suffix is suffix and runtime.relay.receipt_suffix is suffix
        assert type(runtime.replica) is ScopedReceiveReplica
        assert runtime.replica.scoped_receive is history and runtime.evidence_book.paged_evidence is history
        assert runtime.replica._supported_context()
        assert runtime.intents.pipeline_scheduler is True and runtime.native_restart_limit == 1
        before = deepcopy(runtime.adapter.machine.application_state)
        result = asyncio.run(runtime.dispatch({"op": "status", "include_stage3_diagnostics": True}))
        diag = result["runtime"]["stage3_diagnostics"]
        assert diag["schema"] == "stage6l/upstream-diagnostics/v1"
        assert diag["workflow"]["settings"] == expected_workflow
        assert diag["proof_suffix"]["settings"] == dict(receipt_suffix=suffix)
        assert diag["proof_suffix"]["counters"] == {}
        assert runtime.adapter.machine.application_state == before
        assert "stage3_diagnostics" not in asyncio.run(runtime.dispatch({"op": "status"}))["runtime"]
        assert asyncio.run(runtime.dispatch({"op": "evidence"})) == dict(records=[], cursor=0, total=0)
    finally:
        asyncio.run(runtime.close())


def test_observer_retains_periodic_requests_and_extends_only_existing_final_status():
    deployed = observer.diagnostic_deployment(StubDeployment, {"final_status_timeout_seconds": 3})(
        "unused", seed=1, trace_id="declared")
    assert deployed.commands["node"][2] == "abobft.stage6l.node"
    for request, timeout in [({"op": "status"}, .8), ({"op": "probe"}, .6), ({"op": "status"}, 3)]:
        asyncio.run(deployed.rpc("node", request, timeout))
    assert deployed.calls == [("node", {"op": "status"}, .8), ("node", {"op": "probe"}, .6),
        ("node", {"op": "status", "include_stage3_diagnostics": True}, 3)]


@pytest.mark.parametrize("suffix", [False, True])
def test_actual_outgoing_factory_keeps_network_guards_and_adds_only_transport_metadata(tmp_path, monkeypatch, suffix):
    deployment = LocalDeployment(tmp_path / "deployment", chains=("local-0",), ledger=True)
    node, peer = deployment.nodes["local-0"][:2]
    folder = deployment.directory / node.replace("/", "_")
    config = json.loads((deployment.directory / "local-0.config.json").read_text())
    config["stage6l"] = dict(receipt_suffix=suffix)
    runtime = build_runtime(config, node, folder / "private_fixture_key.hex", folder / "replica.sqlite")
    calls = []

    async def wire(address, request, **kwargs):
        calls.append(deepcopy(request))
        return {"pending": True}

    monkeypatch.setattr("abobft.stage3.runtime.rpc_call", wire)
    request = {"op": "relay_checkpoint", "checkpoint": {}, "records": []}
    original = deepcopy(request)
    before = deepcopy(runtime.adapter.machine.application_state)
    try:
        assert asyncio.run(runtime.call_peer(peer, request)) == {"pending": True}
        assert request == original and runtime.adapter.machine.application_state == before
        outgoing = calls.pop()
        assert outgoing.pop("source") == node
        if suffix:
            known = outgoing.pop("known_prefixes")
            assert known["schema"] == "abobft-known-prefixes/v1"
            assert set(known["chains"]) == {"local-0"}
            assert known["chains"]["local-0"]["sequence"] == 0
        assert outgoing == request
        runtime.transport.blocked_peers.add(peer)
        with pytest.raises(ConnectionError):
            asyncio.run(runtime.call_peer(peer, request))
        assert calls == []
        runtime.transport.blocked_peers.clear()
        if suffix:
            runtime.fatal_error = "injected fail-stop"
            with pytest.raises(ProtocolRejected, match="no durable prefix advertised"):
                asyncio.run(runtime.call_peer(peer, request))
            assert calls == []
            runtime.fatal_error = None
            runtime.stop_event.set()
            with pytest.raises(ProtocolRejected, match="no durable prefix advertised"):
                asyncio.run(runtime.call_peer(peer, request))
            assert calls == []
    finally:
        asyncio.run(runtime.close())
