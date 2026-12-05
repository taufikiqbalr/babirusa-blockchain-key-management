"""Actual factory, validation ordering, provenance and observer integration."""
import asyncio
from copy import deepcopy
import json
from types import SimpleNamespace

import pytest

from abobft.common import ProtocolRejected, canonical
from abobft.stage3.deployment import LocalDeployment
from abobft.stage5b.telemetry import RuntimeTelemetry
from abobft.stage5c.compaction import SealedSlotStore
from abobft.stage6o.voting import DIGEST_SCHEMA, FULL_SCHEMA
from abobft.stage6q.application import AnchorTrialAdapter
from abobft.stage6q.intents import AdministrativeIntentService
from abobft.stage6r import node as legacy
from abobft.stage6r.relay import QueuedWorkRelayService
from abobft.stage6s import node as worker, observer
from abobft.stage6s.voting import DigestRoutingReplica
from test_stage6g_runtime import StubDeployment


def configured(tmp_path, *, digest=True, active=False, routing=False, history=False):
    deployment = LocalDeployment(tmp_path / "deployment", chains=("local-0",), ledger=True)
    identity = deployment.nodes["local-0"][0]
    folder = deployment.directory / identity.replace("/", "_")
    config = json.loads((deployment.directory / "local-0.config.json").read_text())
    config.update(stage5c=dict(compact_runtime=True),
        stage6f=dict(arm_idle_pending_timeout=True, active_voting_only=active),
        stage6g=dict(compact_receipts=True),
        stage6h=dict(pipelined_exports=False, pipeline_scheduler=True, native_restart_limit=1),
        stage6i=dict(atomic_proof_import=history),
        stage6j=dict(scoped_receive=history, paged_evidence=history),
        stage6k=dict(batch_intents=True, ancestry_first_debt=False, batch_max_steps=4),
        stage6l=dict(receipt_suffix=True), stage6m=dict(request_suffix=True),
        stage6o=dict(digest_votes=digest), stage6p=dict(receipt_frontier_ladder=False),
        stage6q=dict(anchor_trial_guard=False, admin_batch=False),
        stage6r=dict(queued_export_gate=False, queued_receipt_gate=False, native_context=True),
        stage6s=dict(digest_phase_routing=routing))
    return identity, folder, config


@pytest.mark.parametrize("digest,active,routing", [
    (False, False, False), (False, True, False), (True, False, False),
    (True, True, False), (True, True, True)])
@pytest.mark.parametrize("history", [False, True])
def test_actual_factory_modes_and_readonly_existing_status(tmp_path, digest, active, routing, history):
    identity, folder, config = configured(tmp_path, digest=digest, active=active,
                                        routing=routing, history=history)
    runtime = worker.build_runtime(config, identity, folder/"private_fixture_key.hex", folder/"replica.sqlite")
    try:
        assert type(runtime.replica) is DigestRoutingReplica
        assert runtime.replica.digest_votes is digest
        assert runtime.replica.active_voting_only is active
        assert runtime.replica.digest_phase_routing is routing
        assert isinstance(runtime.replica.store, SealedSlotStore)
        assert type(runtime.adapter) is AnchorTrialAdapter and not runtime.adapter.anchor_trial_guard
        assert type(runtime.intents) is AdministrativeIntentService
        assert runtime.intents.batch_intents and not runtime.intents.admin_batch
        assert type(runtime.relay) is QueuedWorkRelayService
        assert not runtime.relay.queued_export_gate and not runtime.relay.queued_receipt_gate
        assert not runtime.relay.pipelined_exports
        assert runtime.replica.scoped_receive is history
        assert runtime.evidence_book.paged_evidence is history
        pin = json.loads(runtime.replica.store.connection.execute(
            "SELECT value FROM metadata WHERE key='identity'").fetchone()[0])
        assert pin["phase_vote_schema"] == (DIGEST_SCHEMA if digest else FULL_SCHEMA)
        # Ordinary Replica.status creates its initial empty volatile slot.
        # Compare added diagnostics after that existing status behavior.
        asyncio.run(runtime.dispatch({"op":"status"}))
        before = canonical(runtime.replica.state)
        outbox = runtime.replica.store.outbound()
        state_rows = runtime.replica.store.connection.execute("SELECT * FROM state").fetchall()
        raw = asyncio.run(runtime.dispatch({"op":"status", "include_stage3_diagnostics":True}))
        diag = raw["runtime"]["stage3_diagnostics"]
        assert diag["schema"] == "stage6s/upstream-diagnostics/v1"
        assert diag["digest_routing"]["settings"] == dict(
            digest_phase_routing=routing, active_voting_only=active, digest_votes=digest)
        assert diag["digest_routing"]["counters"] == {}
        assert "not wire delivery" in diag["digest_routing"]["scope"]
        assert diag["relay_work"]["settings"] == dict(queued_export_gate=False, queued_receipt_gate=False)
        assert diag["native_context"]["enabled"] and not diag["native_context"]["recorded"]
        assert canonical(runtime.replica.state) == before
        assert runtime.replica.store.outbound() == outbox
        assert runtime.replica.store.connection.execute("SELECT * FROM state").fetchall() == state_rows
        assert "stage3_diagnostics" not in asyncio.run(runtime.dispatch({"op":"status"}))["runtime"]
    finally:
        asyncio.run(runtime.close())


def test_default_false_matches_actual_r_runtime_and_all_inherited_diagnostics(tmp_path):
    identity, folder, config = configured(tmp_path)
    config.pop("stage6s")
    original = legacy.build_runtime(config, identity, folder/"private_fixture_key.hex", folder/"old.sqlite")
    current = worker.build_runtime(config, identity, folder/"private_fixture_key.hex", folder/"new.sqlite")
    try:
        assert current.replica.digest_phase_routing is False
        assert canonical(current.replica.state) == canonical(original.replica.state)
        assert current.replica.store.outbound() == original.replica.store.outbound()
        old = asyncio.run(original.dispatch({"op":"status", "include_stage3_diagnostics":True}))
        new = asyncio.run(current.dispatch({"op":"status", "include_stage3_diagnostics":True}))
        diagnostic = new["runtime"]["stage3_diagnostics"]
        diagnostic.pop("digest_routing")
        diagnostic["schema"] = "stage6r/upstream-diagnostics/v1"
        # Independent observations have different wall/monotonic timestamps.
        for raw in (old, new):
            raw["runtime"].pop("uptime_seconds")
            raw["runtime"]["stage3_diagnostics"].pop("collected_ms")
        assert canonical(new) == canonical(old)
    finally:
        asyncio.run(current.close())
        asyncio.run(original.close())


@pytest.mark.parametrize("value", [None, [], True, 1,
    {"digest_phase_routing":None}, {"digest_phase_routing":0},
    {"digest_phase_routing":1}, {"digest_phase_routing":"false"}])
def test_invalid_settings_before_keys_journal_or_worker_capture(tmp_path, monkeypatch, value):
    target = tmp_path/"absent.sqlite"
    config = tmp_path/"config.json"
    config.write_text(json.dumps({"stage6s":value, "stage6r":{"native_context":True}}))
    called = []
    monkeypatch.setattr(worker, "write_context", lambda *_args: called.append("capture"))
    with pytest.raises(ProtocolRejected):
        worker.build_runtime(json.loads(config.read_text()), "node", tmp_path/"missing.key", target)
    with pytest.raises(ProtocolRejected):
        asyncio.run(worker.run_node(config, "node", tmp_path/"missing.key", target))
    assert not called and not target.exists()


@pytest.mark.parametrize("digest,active", [(False,False), (False,True), (True,False)])
def test_incompatible_routing_rejects_before_durable_or_native_work(tmp_path, monkeypatch, digest, active):
    target = tmp_path/"absent.sqlite"
    cfg = dict(stage6s=dict(digest_phase_routing=True), stage6o=dict(digest_votes=digest),
               stage6f=dict(active_voting_only=active), stage6r=dict(native_context=True))
    config = tmp_path/"config.json"
    config.write_text(json.dumps(cfg))
    called = []
    monkeypatch.setattr(worker, "write_context", lambda *_args: called.append("capture"))
    with pytest.raises(ProtocolRejected, match="requires digest votes"):
        worker.build_runtime(cfg, "node", tmp_path/"missing.key", target)
    with pytest.raises(ProtocolRejected, match="requires digest votes"):
        asyncio.run(worker.run_node(config, "node", tmp_path/"missing.key", target))
    assert not called and not target.exists()


@pytest.mark.parametrize("native", [False, True])
def test_worker_retains_exactly_one_capture_before_journal_and_tcp(tmp_path, monkeypatch, native):
    config = tmp_path/"config.json"
    config.write_text(json.dumps(dict(stage6r=dict(native_context=native),
        stage6s=dict(digest_phase_routing=True), stage6f=dict(active_voting_only=True),
        stage6o=dict(digest_votes=True))))
    events = []
    context = dict(enabled=True, recorded=True, path="native_context_1_2.json", sha256="a"*64, scope="test")
    def capture(*_args):
        events.append("capture")
        return dict(context)
    def build(*_args):
        events.append("journal_build")
        return SimpleNamespace(native_context=None)
    async def runner(config_path, identity, private, db):
        runtime = build_runtime({}, identity, private, db)
        if native:
            assert runtime.native_context == context
        else:
            assert runtime.native_context == worker.unavailable(False)
        events.append("tcp_start")
    monkeypatch.setattr(worker, "write_context", capture)
    monkeypatch.setattr(worker, "build_runtime", build)
    monkeypatch.setattr(worker.previous, "run_node", runner)
    asyncio.run(worker.run_node(config, "node", tmp_path/"key", tmp_path/"db"))
    assert events == (["capture"] if native else []) + ["journal_build", "tcp_start"]


def test_actual_factory_remains_compatible_with_existing_telemetry(tmp_path):
    identity, folder, config = configured(tmp_path, active=True, routing=True)
    runtime = worker.build_runtime(config, identity, folder/"private_fixture_key.hex", folder/"replica.sqlite")
    telemetry = RuntimeTelemetry(runtime, tmp_path/"observations.jsonl", "fixed-test")
    try:
        assert runtime.relay._queue_connection() is runtime.intents.connection
        raw = asyncio.run(runtime.dispatch({"op":"status", "include_stage3_diagnostics":True}))
        assert raw["runtime"]["stage3_diagnostics"]["digest_routing"]["settings"]["digest_phase_routing"]
        assert runtime.replica.digest_routing_counters == {}
    finally:
        asyncio.run(runtime.close())
        telemetry.recorder.close()


def test_observer_preserves_requests_timeouts_arguments_and_previous_globals():
    from abobft.stage6r import observer as old
    original_module, original_revision = old.NODE_MODULE, old.OBSERVER_REVISION
    deployed = observer.diagnostic_deployment(StubDeployment,{"final_status_timeout_seconds":3})(
        "unused", seed=1, trace_id="declared")
    assert deployed.commands["node"][2] == "abobft.stage6s.node"
    requests = [({"op":"status"}, .3), ({"op":"status"}, .8),
                ({"op":"probe"}, .6), ({"op":"status"}, 3)]
    for request, timeout in requests:
        before = deepcopy(request)
        assert asyncio.run(deployed.rpc("node", request, timeout)) == {"existing":"response"}
        assert request == before
    assert deployed.calls == [("node", {"op":"status"}, .3), ("node", {"op":"status"}, .8),
        ("node", {"op":"probe"}, .6), ("node", {"op":"status", "include_stage3_diagnostics":True}, 3)]
    assert (old.NODE_MODULE, old.OBSERVER_REVISION) == (original_module, original_revision)
    assert observer.OBSERVER_REVISION == "stage6s/v1_existing_final_status_digest_routing_diagnostics"


def test_worker_supervisor_uses_s_module_and_same_restart_contract(tmp_path, monkeypatch):
    from abobft.stage6p import supervisor
    config = tmp_path/"config.json"
    config.write_text(json.dumps({"stage6h":{"native_restart_limit":1}}))
    monkeypatch.setattr(worker.sys, "argv", ["node", "--config", str(config),
        "--node-id", "node", "--private-key", "not-read", "--db", str(tmp_path/"db.sqlite")])
    captured = {}
    def supervise(argv, **kwargs):
        captured.update(argv=argv, **kwargs)
        return 0
    monkeypatch.setattr(supervisor, "supervise_worker", supervise)
    with pytest.raises(SystemExit) as stopped:
        worker.main()
    assert stopped.value.code == 0
    assert captured["argv"][1:3] == ["-m", "abobft.stage6s.node"]
    assert captured["argv"][-1] == "--worker"
    assert captured["max_restarts"] == 1
    assert captured["shutdown_grace_seconds"] == 20
    assert captured["event_path"] == tmp_path/"native_supervision.jsonl"
