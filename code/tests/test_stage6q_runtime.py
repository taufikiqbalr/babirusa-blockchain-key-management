"""Exercise actual Q factories, independent factors and conservative defaults."""
import asyncio
from copy import deepcopy
import json

import pytest

from abobft.common import ProtocolRejected
from abobft.stage3.deployment import LocalDeployment
from abobft.stage6o.voting import DigestVoteReplica
from abobft.stage6p.runtime import FrontierLadderRuntime
from abobft.stage6q import observer
from abobft.stage6q.application import AnchorTrialAdapter
from abobft.stage6q.intents import AdministrativeIntentService
from abobft.stage6q.node import build_runtime
from abobft.validation import LedgerValidator
from test_stage6g_runtime import StubDeployment


@pytest.mark.parametrize("guard,admin,general", [
    (False,False,False), (True,False,False), (False,False,True),
    (False,True,False), (True,True,False)])
@pytest.mark.parametrize("other_modes", [False, True])
def test_actual_factory_and_readonly_status(tmp_path, guard, admin, general, other_modes):
    deployment = LocalDeployment(tmp_path / "deployment", chains=("local-0",), ledger=True)
    node = deployment.nodes["local-0"][0]
    folder = deployment.directory / node.replace("/", "_")
    config = json.loads((deployment.directory / "local-0.config.json").read_text())
    config["stage5c"] = dict(compact_runtime=True)
    config["stage6f"] = dict(arm_idle_pending_timeout=True, active_voting_only=False)
    config["stage6g"] = dict(compact_receipts=True)
    config["stage6h"] = dict(pipelined_exports=False, pipeline_scheduler=True, native_restart_limit=1)
    config["stage6i"] = dict(atomic_proof_import=other_modes)
    config["stage6j"] = dict(scoped_receive=other_modes, paged_evidence=other_modes)
    config["stage6k"] = dict(batch_intents=general, ancestry_first_debt=False, batch_max_steps=4)
    config["stage6l"] = dict(receipt_suffix=True)
    config["stage6m"] = dict(request_suffix=True)
    config["stage6o"] = dict(digest_votes=True)
    config["stage6p"] = dict(receipt_frontier_ladder=False)
    config["stage6q"] = dict(anchor_trial_guard=guard, admin_batch=admin)
    runtime = build_runtime(config, node, folder / "private_fixture_key.hex", folder / "replica.sqlite")
    try:
        assert type(runtime) is FrontierLadderRuntime
        assert type(runtime.adapter) is AnchorTrialAdapter
        assert type(runtime.intents) is AdministrativeIntentService
        assert type(runtime.replica) is DigestVoteReplica
        assert runtime.adapter.anchor_trial_guard is guard
        assert runtime.intents.admin_batch is admin
        assert runtime.intents.batch_intents is general
        assert runtime.replica.digest_votes is True
        assert runtime.intents.pipeline_scheduler is True
        assert runtime.receipt_frontier_ladder is False
        if not guard:
            assert type(runtime.adapter.history.machine._application_validator) is LedgerValidator
        before = deepcopy(runtime.adapter.machine.application_state)
        result = asyncio.run(runtime.dispatch({"op": "status", "include_stage3_diagnostics": True}))
        diag = result["runtime"]["stage3_diagnostics"]
        assert diag["schema"] == "stage6q/upstream-diagnostics/v1"
        assert diag["validation_batch"]["settings"] == config["stage6q"]
        assert diag["workflow"]["settings"] == config["stage6k"]
        assert "unsigned postcutoff" in diag["validation_batch"]["scope"]
        assert diag["digest_voting"]["journal_identity_pinned"] is True
        assert runtime.adapter.machine.application_state == before
        assert "stage3_diagnostics" not in asyncio.run(runtime.dispatch({"op": "status"}))["runtime"]
    finally:
        asyncio.run(runtime.close())


@pytest.mark.parametrize("value", [None, [], True, 0,
    {"anchor_trial_guard": 1}, {"anchor_trial_guard": "false"},
    {"admin_batch": None}, {"admin_batch": 1}])
def test_bad_q_settings_reject_before_opening_keys_or_journal(tmp_path, value):
    path = tmp_path / "never.sqlite"
    with pytest.raises(ProtocolRejected):
        build_runtime({"stage6q": value}, "node", tmp_path / "missing-key", path)
    assert not path.exists()


def test_conflicting_batch_policies_reject_before_opening_keys_or_journal(tmp_path):
    path = tmp_path / "never.sqlite"
    with pytest.raises(ProtocolRejected):
        build_runtime({"stage6q": {"admin_batch": True}, "stage6k": {"batch_intents": True}},
                      "node", tmp_path / "missing-key", path)
    assert not path.exists()


def test_observer_only_extends_existing_final_status():
    deployed = observer.diagnostic_deployment(StubDeployment, {"final_status_timeout_seconds": 3})(
        "unused", seed=1, trace_id="declared")
    assert deployed.commands["node"][2] == "abobft.stage6q.node"
    for request, timeout in [({"op": "status"}, .8), ({"op": "probe"}, .6), ({"op": "status"}, 3)]:
        asyncio.run(deployed.rpc("node", request, timeout))
    assert deployed.calls == [("node", {"op": "status"}, .8), ("node", {"op": "probe"}, .6),
        ("node", {"op": "status", "include_stage3_diagnostics": True}, 3)]
