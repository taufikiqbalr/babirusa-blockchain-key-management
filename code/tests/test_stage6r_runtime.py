"""Exercise actual gates, baseline modes and unchanged final-status scheduling."""
import asyncio
from copy import deepcopy
import json
from types import SimpleNamespace

import pytest

from abobft.common import ProtocolRejected
from abobft.stage3.deployment import LocalDeployment
from abobft.stage6q.application import AnchorTrialAdapter
from abobft.stage6q.intents import AdministrativeIntentService
from abobft.stage6r import node as worker, observer
from abobft.stage6r.relay import QueuedWorkRelayService
from test_stage6g_runtime import StubDeployment


@pytest.mark.parametrize("export,receipt,pipeline", [
    (False,False,False), (True,False,False), (False,True,False),
    (True,True,False), (False,False,True), (False,True,True)])
@pytest.mark.parametrize("history", [False,True])
def test_actual_runtime_modes_and_unsigned_readonly_snapshot(tmp_path, export, receipt, pipeline, history):
    deployment = LocalDeployment(tmp_path / "deployment", chains=("local-0",), ledger=True)
    identity = deployment.nodes["local-0"][0]
    folder = deployment.directory / identity.replace("/", "_")
    config = json.loads((deployment.directory / "local-0.config.json").read_text())
    config.update(stage5c=dict(compact_runtime=True),
        stage6f=dict(arm_idle_pending_timeout=True,active_voting_only=False),
        stage6g=dict(compact_receipts=True),
        stage6h=dict(pipelined_exports=pipeline,pipeline_scheduler=True,native_restart_limit=1),
        stage6i=dict(atomic_proof_import=history),stage6j=dict(scoped_receive=history,paged_evidence=history),
        stage6k=dict(batch_intents=True,ancestry_first_debt=False,batch_max_steps=4),
        stage6l=dict(receipt_suffix=True),stage6m=dict(request_suffix=True),
        stage6o=dict(digest_votes=True),stage6p=dict(receipt_frontier_ladder=False),
        stage6q=dict(anchor_trial_guard=False,admin_batch=False),
        stage6r=dict(queued_export_gate=export,queued_receipt_gate=receipt,native_context=True))
    runtime = worker.build_runtime(config,identity,folder/"private_fixture_key.hex",folder/"replica.sqlite")
    try:
        assert type(runtime.adapter) is AnchorTrialAdapter and runtime.adapter.anchor_trial_guard is False
        assert type(runtime.intents) is AdministrativeIntentService and runtime.intents.batch_intents is True
        assert runtime.intents.admin_batch is False
        assert type(runtime.relay) is QueuedWorkRelayService
        assert runtime.relay.queued_export_gate is export and runtime.relay.queued_receipt_gate is receipt
        assert runtime.relay.pipelined_exports is pipeline
        before = deepcopy(runtime.adapter.machine.application_state)
        raw = asyncio.run(runtime.dispatch({"op":"status","include_stage3_diagnostics":True}))
        diag = raw["runtime"]["stage3_diagnostics"]
        assert diag["schema"] == "stage6r/upstream-diagnostics/v1"
        assert diag["relay_work"]["settings"] == dict(queued_export_gate=export,queued_receipt_gate=receipt)
        assert diag["relay_work"]["counters"] == {}
        assert diag["native_context"]["enabled"] is True
        assert diag["native_context"]["recorded"] is False  # build-only is not an actual worker capture.
        assert diag["native_context"]["sha256"] is None
        assert runtime.adapter.machine.application_state == before
        assert "stage3_diagnostics" not in asyncio.run(runtime.dispatch({"op":"status"}))["runtime"]
    finally:
        asyncio.run(runtime.close())


@pytest.mark.parametrize("value", [None,[],True,1,{"queued_export_gate":1},
    {"queued_receipt_gate":"false"},{"native_context":None}])
def test_bad_settings_reject_before_journal_or_key(tmp_path,value):
    target = tmp_path/"absent.sqlite"
    with pytest.raises(ProtocolRejected):
        worker.build_runtime({"stage6r":value},"node",tmp_path/"missing.key",target)
    assert not target.exists()


def test_redundant_serial_gate_with_pipeline_rejects_before_journal(tmp_path):
    target = tmp_path/"absent.sqlite"
    with pytest.raises(ProtocolRejected):
        worker.build_runtime({"stage6r":{"queued_export_gate":True},
            "stage6h":{"pipelined_exports":True}},"node",tmp_path/"missing.key",target)
    assert not target.exists()


def test_observer_extends_only_existing_final_status():
    deployed = observer.diagnostic_deployment(StubDeployment,{"final_status_timeout_seconds":3})(
        "unused",seed=1,trace_id="declared")
    assert deployed.commands["node"][2] == "abobft.stage6r.node"
    for request,timeout in [({"op":"status"},.8),({"op":"probe"},.6),({"op":"status"},3)]:
        asyncio.run(deployed.rpc("node",request,timeout))
    assert deployed.calls == [("node",{"op":"status"},.8),("node",{"op":"probe"},.6),
        ("node",{"op":"status","include_stage3_diagnostics":True},3)]


def test_worker_context_precedes_journal_build_and_binds_runtime(tmp_path,monkeypatch):
    config = tmp_path/"config.json"
    config.write_text(json.dumps({"stage6r":{"native_context":True}}))
    events=[]
    context=dict(enabled=True,recorded=True,path="native_context_1_2.json",sha256="a"*64,scope="test")
    def capture(*_args):
        events.append("capture")
        return dict(context)
    def build(*_args):
        events.append("journal_build")
        return SimpleNamespace(native_context=None)
    async def runner(config_path,identity,private,db):
        runtime=build_runtime({},identity,private,db)
        assert runtime.native_context==context
    monkeypatch.setattr(worker,"write_context",capture)
    monkeypatch.setattr(worker,"build_runtime",build)
    monkeypatch.setattr(worker.previous,"run_node",runner)
    asyncio.run(worker.run_node(config,"node",tmp_path/"key",tmp_path/"db"))
    assert events==["capture","journal_build"]
