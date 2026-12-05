"""Real factory and management-policy boundaries for history-work changes."""
import asyncio
from copy import deepcopy
import json

import pytest

from abobft.common import ProtocolRejected
from abobft.stage3.deployment import LocalDeployment
from abobft.stage5c.compaction import SealedSlotStore
from abobft.stage6h.intents import PipelineIntentService
from abobft.stage6i.application import AtomicProofAdapter
from abobft.stage6j.evidence import PagedEvidenceBook
from abobft.stage6j.node import build_runtime
from abobft.stage6j.runtime import HistoryWorkRuntime
from abobft.stage6j.voting import ScopedReceiveReplica
from abobft.stage6j import observer
from test_stage6g_runtime import StubDeployment


@pytest.mark.parametrize("value", [None, [], True, 1,
    {"scoped_receive": 1}, {"scoped_receive": "true"},
    {"paged_evidence": 1}, {"paged_evidence": None}])
def test_invalid_history_settings_are_rejected_before_opening_journal(tmp_path, value):
    path = tmp_path / "never.sqlite"
    with pytest.raises(ProtocolRejected, match="explicitly boolean"):
        build_runtime({"stage6j": value}, "node", tmp_path / "missing-key", path)
    assert not path.exists()


@pytest.mark.parametrize("scoped,paged", [(False, False), (True, False), (False, True), (True, True)])
@pytest.mark.parametrize("compact", [False, True])
def test_actual_factory_preserves_native_and_ledger_boundaries(tmp_path, scoped, paged, compact):
    deployment = LocalDeployment(tmp_path / "deployment", chains=("local-0",), ledger=True)
    node = deployment.nodes["local-0"][0]
    folder = deployment.directory / node.replace("/", "_")
    config = json.loads((deployment.directory / "local-0.config.json").read_text())
    config["stage5c"] = dict(compact_runtime=compact)
    config["stage6f"] = dict(arm_idle_pending_timeout=True, active_voting_only=False)
    config["stage6g"] = dict(compact_receipts=True)
    config["stage6h"] = dict(pipelined_exports=False, pipeline_scheduler=True, native_restart_limit=1)
    config["stage6i"] = dict(atomic_proof_import=False)
    config["stage6j"] = dict(scoped_receive=scoped, paged_evidence=paged)
    runtime = build_runtime(config, node, folder / "private_fixture_key.hex", folder / "replica.sqlite")
    try:
        assert type(runtime) is HistoryWorkRuntime
        assert type(runtime.replica) is ScopedReceiveReplica
        assert type(runtime.adapter) is AtomicProofAdapter
        assert runtime.adapter.atomic_proof_import is False
        assert type(runtime.evidence_book) is PagedEvidenceBook
        assert isinstance(runtime.replica.store, SealedSlotStore) is compact
        assert isinstance(runtime.intents, PipelineIntentService)
        assert runtime.intents.pipeline_scheduler is True
        assert runtime.native_restart_limit == 1
        assert runtime.replica.active_voting_only is False
        assert runtime.arm_idle_pending_timeout is True
        before = deepcopy(runtime.adapter.machine.application_state)
        state = asyncio.run(runtime.dispatch({"op": "status", "include_stage3_diagnostics": True}))
        diag = state["runtime"]["stage3_diagnostics"]
        assert diag["schema"] == "stage6j/upstream-diagnostics/v1"
        assert diag["history_work"]["settings"] == dict(scoped_receive=scoped, paged_evidence=paged)
        assert diag["atomic_import"]["atomic_proof_import"] is False
        assert runtime.adapter.machine.application_state == before
        assert "stage3_diagnostics" not in asyncio.run(runtime.dispatch({"op": "status"}))["runtime"]
        assert asyncio.run(runtime.dispatch({"op": "evidence"})) == dict(records=[], cursor=0, total=0)
        with pytest.raises(ProtocolRejected, match="cursor"):
            asyncio.run(runtime.dispatch({"op": "evidence", "after": 1}))
        peer = next(x for x in config["global_addresses"] if x != node)
        asyncio.run(runtime.dispatch({"op": "network_policy", "blocked": [peer]}))
        with pytest.raises(ProtocolRejected, match="source omitted"):
            asyncio.run(runtime.dispatch({"op": "evidence", "source": peer}))
        assert runtime.transport.counters["rejected_policy"] == 1
        for bad in ({"after": True}, {"after": -1}, {"limit": 0}, {"limit": 65}, {"limit": True}):
            with pytest.raises(ProtocolRejected, match="page bounds"):
                asyncio.run(runtime.dispatch({"op": "evidence", **bad}))
        runtime.fatal_error = "injected-test-failure"
        with pytest.raises(ProtocolRejected, match="node stopped"):
            asyncio.run(runtime.dispatch({"op": "evidence"}))
    finally:
        asyncio.run(runtime.close())


def test_observer_keeps_all_periodic_requests_and_only_extends_existing_final_status():
    deployed = observer.diagnostic_deployment(StubDeployment, {"final_status_timeout_seconds": 3})(
        "unused", seed=1, trace_id="declared")
    assert deployed.commands["node"][2] == "abobft.stage6j.node"
    for request, timeout in [({"op": "status"}, .8), ({"op": "probe"}, .6), ({"op": "status"}, 3)]:
        asyncio.run(deployed.rpc("node", request, timeout))
    assert deployed.calls == [("node", {"op": "status"}, .8), ("node", {"op": "probe"}, .6),
        ("node", {"op": "status", "include_stage3_diagnostics": True}, 3)]
