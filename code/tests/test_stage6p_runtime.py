"""Exercise actual P factories and preserve all inherited mode contracts."""
import asyncio
from copy import deepcopy
import json

import pytest

from abobft.common import ProtocolRejected
from abobft.stage3.deployment import LocalDeployment
from abobft.stage6k.intents import BatchIntentService
from abobft.stage6o.voting import DigestVoteReplica
from abobft.stage6p import observer
from abobft.stage6p.node import build_runtime
from abobft.stage6p.proofs import P_LADDER_SCHEMA
from abobft.stage6p.relay import FrontierLadderRelayService
from abobft.stage6p.runtime import FrontierLadderRuntime
from test_stage6g_runtime import StubDeployment


@pytest.mark.parametrize("ladder", [False, True])
@pytest.mark.parametrize("digest_enabled", [False, True])
@pytest.mark.parametrize("receipt", [False, True])
@pytest.mark.parametrize("request_enabled", [False, True])
@pytest.mark.parametrize("history", [False, True])
@pytest.mark.parametrize("workflow", [False, True])
def test_actual_factory_and_readonly_diagnostics(tmp_path, ladder, digest_enabled, receipt,
                                                request_enabled, history, workflow):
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
    workflow_settings = dict(batch_intents=workflow, ancestry_first_debt=workflow, batch_max_steps=4)
    config["stage6k"] = workflow_settings
    config["stage6l"] = dict(receipt_suffix=receipt)
    config["stage6m"] = dict(request_suffix=request_enabled)
    config["stage6o"] = dict(digest_votes=digest_enabled)
    config["stage6p"] = dict(receipt_frontier_ladder=ladder)
    runtime = build_runtime(config, node, folder / "private_fixture_key.hex", folder / "replica.sqlite")
    try:
        assert type(runtime) is FrontierLadderRuntime
        assert type(runtime.relay) is FrontierLadderRelayService
        assert type(runtime.intents) is BatchIntentService and type(runtime.replica) is DigestVoteReplica
        assert runtime.receipt_frontier_ladder is ladder
        assert runtime.receipt_suffix is receipt and runtime.relay.receipt_suffix is receipt
        assert runtime.request_suffix is request_enabled and runtime.relay.request_suffix is request_enabled
        assert runtime.replica.scoped_receive is history and runtime.evidence_book.paged_evidence is history
        assert runtime.replica.digest_votes is digest_enabled
        assert runtime.intents.pipeline_scheduler is True and runtime.native_restart_limit == 1
        before = deepcopy(runtime.adapter.machine.application_state)
        result = asyncio.run(runtime.dispatch({"op": "status", "include_stage3_diagnostics": True}))
        diag = result["runtime"]["stage3_diagnostics"]
        assert diag["schema"] == "stage6p/upstream-diagnostics/v1"
        assert diag["workflow"]["settings"] == workflow_settings
        assert diag["proof_suffix"]["settings"] == dict(receipt_suffix=receipt)
        assert diag["request_proof"]["settings"] == dict(request_suffix=request_enabled)
        assert diag["digest_voting"]["settings"] == dict(digest_votes=digest_enabled)
        assert diag["digest_voting"]["journal_identity_pinned"] is True
        assert diag["receipt_frontier"]["settings"] == dict(receipt_frontier_ladder=ladder)
        assert diag["receipt_frontier"]["wire_schema"] == (P_LADDER_SCHEMA if ladder else "abobft-known-prefixes/v1")
        assert diag["receipt_frontier"]["counters"] == {}
        assert runtime.adapter.machine.application_state == before
        assert "stage3_diagnostics" not in asyncio.run(runtime.dispatch({"op": "status"}))["runtime"]
        assert asyncio.run(runtime.dispatch({"op": "evidence"})) == dict(records=[], cursor=0, total=0)
    finally:
        asyncio.run(runtime.close())


def test_observer_only_extends_the_existing_final_status():
    deployed = observer.diagnostic_deployment(StubDeployment, {"final_status_timeout_seconds": 3})(
        "unused", seed=1, trace_id="declared")
    assert deployed.commands["node"][2] == "abobft.stage6p.node"
    for request, timeout in [({"op": "status"}, .8), ({"op": "probe"}, .6), ({"op": "status"}, 3)]:
        asyncio.run(deployed.rpc("node", request, timeout))
    assert deployed.calls == [("node", {"op": "status"}, .8), ("node", {"op": "probe"}, .6),
        ("node", {"op": "status", "include_stage3_diagnostics": True}, 3)]


@pytest.mark.parametrize("value", [None, [], True, 0, {"receipt_frontier_ladder": 1},
                                   {"receipt_frontier_ladder": "false"}, {"receipt_frontier_ladder": None}])
def test_invalid_frontier_settings_reject_before_keys_or_journal(tmp_path, value):
    path = tmp_path / "never.sqlite"
    with pytest.raises(ProtocolRejected):
        build_runtime({"stage6p": value}, "node", tmp_path / "missing-key", path)
    assert not path.exists()
