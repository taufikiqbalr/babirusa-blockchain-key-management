"""Real signatures and durable debt; the fixture assumes its ordered log.

These are scheduling/safety regressions, not live throughput measurements.
"""
import asyncio
from copy import deepcopy
import json
import sqlite3
from types import FunctionType

import pytest

from abobft.common import Certificate, ProtocolRejected, canonical, fixture_certificate
from abobft.continuity import EpochHistory
from abobft.harness import FixtureHierarchy
from abobft.keys import KeyOwner
from abobft.stage6g import receipts
from abobft.stage6h.relay import PipelineRelayService
from abobft.stage6p.relay import FrontierLadderRelayService
from abobft.stage6q.intents import AdministrativeIntentService
from abobft.stage6r.relay import MAX_QUEUED_WORK_ROWS, QueuedWorkRelayService
from test_stage3_relay import AssumedLogCluster


def create(cluster, export=False, receipt=False, pipeline=False, compact=True, service=True):
    runtime = cluster.relay("local-0").runtime
    config = deepcopy(cluster.config)
    config.update(stage6r=dict(queued_export_gate=export, queued_receipt_gate=receipt),
                  stage6h=dict(pipelined_exports=pipeline), stage6k=dict(batch_intents=True))
    runtime._core_call = lambda method, *args: method(*args)
    if service:
        runtime.intents = AdministrativeIntentService(runtime, config, compact_receipts=compact)
        runtime.submit_intent = runtime.intents.submit
    return QueuedWorkRelayService(runtime, config, clock=cluster.clock), config


def row_payloads(service):
    return service.connection.execute(
        "SELECT id,kind,payload,status,attempts,last_error FROM stage3_intents ORDER BY position").fetchall()


def retries(relay):
    return relay.connection.execute("SELECT * FROM stage3_relay_retry ORDER BY checkpoint").fetchall()


def add_raw(service, intent, identity="raw", encoded=None):
    with service.connection:
        position = service.connection.execute("SELECT COALESCE(MAX(position),0)+1 FROM stage3_intents").fetchone()[0]
        service.connection.execute("INSERT INTO stage3_intents(id,position,kind,payload,status) VALUES(?,?,?,?, 'queued')",
            (identity, position, intent["kind"], canonical(intent).decode() if encoded is None else encoded))


def export_candidate(cluster):
    order = Certificate.from_dict(cluster.fixture.orders[-1]["certificate"])
    return cluster.fixture.checkpoint("local-0", order)


def pending(cluster, owner=None, version=0, accepted=True):
    owner = owner or KeyOwner(2026149001, "local-0", 0)
    kind = "revoke" if version == 2 else None
    operation = owner.operation(f"op-{version}", version, kind)
    order = cluster.fixture.append_operations("local-0", [operation])
    checkpoint = cluster.fixture.checkpoint("local-0", order)
    cluster.fixture.queue(checkpoint)
    parent_order = cluster.fixture.deliver(checkpoint) if accepted else None
    return owner, checkpoint, parent_order


def receipt_intent(checkpoint, order):
    return dict(kind="parent_receipt", checkpoint_digest=checkpoint.digest, parent_order=order.to_dict())


@pytest.mark.parametrize("flag", ["queued_export_gate", "queued_receipt_gate"])
@pytest.mark.parametrize("value", [None, 0, 1, "true", [], {}])
def test_strict_flags_before_any_runtime_or_database_access(flag, value):
    with pytest.raises(ProtocolRejected, match="explicitly boolean"):
        QueuedWorkRelayService(None, {"stage6r": {flag: value}})


@pytest.mark.parametrize("pipeline", [False, True])
def test_disabled_matches_ordinary_P_requests_certificates_and_tick_lanes(pipeline):
    clusters = [AssumedLogCluster(), AssumedLogCluster()]
    old, new = clusters
    for cluster in clusters: cluster.append("registration")
    config = deepcopy(old.config); config["stage6h"] = dict(pipelined_exports=pipeline)
    ordinary = FrontierLadderRelayService(old.relay("local-0").runtime, config, clock=old.clock)
    upgraded, _ = create(new, pipeline=pipeline, service=False)

    async def scenario():
        for relay in (ordinary, upgraded):
            await relay.tick()
            if relay._creation_task is not None: await relay._creation_task
            if pipeline: await relay.tick()
            await relay.close()
        assert canonical(old.fixture.export()) == canonical(new.fixture.export())
        assert canonical(old.requests) == canonical(new.requests)
        assert not any(key.startswith("queued_work_") for key in upgraded.counters)
    try: asyncio.run(scenario())
    finally:
        for cluster in clusters: cluster.close()


def test_fresh_feasible_export_owns_collection_until_applied_then_new_rotation_revoke_export():
    cluster = AssumedLogCluster(); owner = KeyOwner(2026149002, "local-0", 0)
    original = owner.operation("register", 0)
    cluster.fixture.append_operations("local-0", [original])
    relay, _ = create(cluster, export=True)
    service = relay.runtime.intents

    async def scenario():
        await relay._create_export()
        rows = row_payloads(service); old_intent = json.loads(rows[0][2])
        old = Certificate.from_dict(old_intent["checkpoint"])
        rotate, revoke = owner.operation("rotate", 1), owner.operation("revoke", 2, "revoke")
        cluster.fixture.append_operations("local-0", [rotate, revoke])
        state = canonical(relay._ledger().snapshot()); calls = len(cluster.requests)
        await relay._create_export(); await relay._create_export()
        assert len(cluster.requests) == calls and row_payloads(service) == rows
        assert canonical(relay._ledger().snapshot()) == state
        assert relay.counters["queued_work_export_rounds_avoided"] == 2
        cluster.fixture.apply("local-0", service._candidate(old_intent)["state"])
        service._mark(rows[0][0], "done")
        await relay._create_export()
        newer = Certificate.from_dict(json.loads(row_payloads(service)[1][2])["checkpoint"])
        assert newer.body["previous_checkpoint"] == old.digest
        assert set(newer.body["operation_ids"]) == {original["operation_id"], rotate["operation_id"], revoke["operation_id"]}
        assert newer.digest not in relay._ledger().snapshot()["pending_exports"]
        cluster.fixture.apply("local-0", service._candidate(json.loads(row_payloads(service)[1][2]))["state"])
        assert newer.digest in relay._ledger().snapshot()["pending_exports"]
    try: asyncio.run(scenario())
    finally: cluster.close()


@pytest.mark.parametrize("attack", ["signature", "undersized", "epoch_bool", "epoch", "parent", "head", "configuration", "fields", "json", "missing_source"])
def test_bad_export_row_cannot_suppress_ordinary_signed_collection(attack):
    cluster = AssumedLogCluster(); cluster.append(); relay, _ = create(cluster, export=True)
    checkpoint = export_candidate(cluster); intent = dict(kind="queue_export", checkpoint=checkpoint.to_dict())
    raw = intent["checkpoint"]
    if attack == "signature": raw["signatures"][0]["signature"] = "00" * 64
    elif attack == "undersized": raw["signatures"] = raw["signatures"][:2]
    elif attack == "epoch_bool": raw["body"]["epoch"] = False
    elif attack == "epoch": raw["body"]["epoch"] = 1
    elif attack == "parent": raw["body"]["destination_chain"] = "global-0"
    elif attack == "head": raw["body"]["previous_checkpoint"] = "0" * 64
    elif attack == "configuration": raw["body"]["configuration"] = "0" * 64
    elif attack == "fields": intent["acknowledged"] = True
    elif attack == "missing_source": raw["body"]["source_order"] = "0" * 64
    add_raw(relay.runtime.intents, intent, encoded="{" if attack == "json" else None)
    before = row_payloads(relay.runtime.intents)[0]
    try:
        asyncio.run(relay._create_export())
        assert row_payloads(relay.runtime.intents)[0] == before
        assert relay.counters["queued_work_export_rounds_avoided"] == 0
        assert relay.counters["queue_export_intents"] == 1
        assert any(request["op"] == "checkpoint_vote" for _, request in cluster.requests)
    finally: cluster.close()


@pytest.mark.parametrize("compact", [False, True])
def test_queued_receipt_gate_freshly_authenticates_on_every_use_and_only_source_APPLY_discharges(compact, monkeypatch):
    cluster = AssumedLogCluster(); _, checkpoint, order = pending(cluster)
    relay, _ = create(cluster, receipt=True, compact=compact); service = relay.runtime.intents
    asyncio.run(service.submit(receipt_intent(checkpoint, order)))
    before_state = canonical(relay._ledger().snapshot()); before_rows = row_payloads(service)
    calls = []; original = receipts.verify_certificate
    def verify(*args, **kwargs): calls.append(args[0].digest); return original(*args, **kwargs)
    monkeypatch.setattr(receipts, "verify_certificate", verify)

    async def scenario():
        await relay._deliver_one(); before_retry = retries(relay)
        await relay._deliver_one()
        assert calls == [order.digest, order.digest]
        assert not cluster.requests and row_payloads(service) == before_rows
        assert retries(relay) == before_retry and before_retry[0][1:] == (0, 0.0, "", 0)
        assert canonical(relay._ledger().snapshot()) == before_state
        candidate = service._candidate(receipt_intent(checkpoint, order))
        assert checkpoint.digest in relay._ledger().snapshot()["pending_exports"]
        cluster.fixture.apply("local-0", candidate["state"])
        await relay._deliver_one()
        assert checkpoint.digest not in relay._ledger().snapshot()["pending_exports"]
        assert checkpoint.digest in relay._ledger().snapshot()["receipts"]
        assert not retries(relay)
    try: asyncio.run(scenario())
    finally: cluster.close()


@pytest.mark.parametrize("compact", [False, True])
@pytest.mark.parametrize("attack", ["bad_signature", "undersized", "unauthorized", "parent", "checkpoint", "fields", "json", "missing_history", "missing_anchor", "forged_stored_subset"])
def test_invalid_receipt_never_gates_and_unavailable_parent_retains_retry_debt(compact, attack):
    cluster = AssumedLogCluster(); _, checkpoint, order = pending(cluster, accepted=attack != "missing_anchor")
    if order is None:
        order = cluster.fixture.apply("regional-0", cluster.fixture.ledger("regional-0").snapshot())
    relay, _ = create(cluster, receipt=True, compact=compact); service = relay.runtime.intents
    intent = receipt_intent(checkpoint, order)
    if attack == "bad_signature": intent["parent_order"]["signatures"][0]["signature"] = "00" * 64
    elif attack == "undersized": intent["parent_order"]["signatures"] = intent["parent_order"]["signatures"][:2]
    elif attack == "unauthorized":
        intent["parent_order"] = fixture_certificate("ORDER", order.body, cluster.fixture.genesis["regional-0"],
            cluster.fixture.keys, signers=cluster.fixture.nodes["regional-0"][4:7]).to_dict()
    elif attack == "parent": intent["parent_order"]["body"]["chain"] = "global-0"
    elif attack == "checkpoint": intent["checkpoint_digest"] = "0" * 64
    elif attack == "fields": intent["finalized"] = True
    elif attack == "missing_history": relay.runtime.adapter.proofs = {"local-0": relay.runtime.adapter.history}
    elif attack == "forged_stored_subset":
        # Digest identity and byte equality to a corrupted stored certificate
        # cannot stand in for authenticating the actual supplied signer subset.
        intent["parent_order"]["signatures"][0]["signature"] = "00" * 64
        history = cluster.fixture.histories["regional-0"]
        history._applies[order.digest]["certificate"] = deepcopy(intent["parent_order"])
    add_raw(service, intent, encoded="{" if attack == "json" else None)
    cluster.blocked.update(cluster.fixture.nodes["regional-0"])
    state = canonical(relay._ledger().snapshot()); queue = row_payloads(service)
    try:
        asyncio.run(relay._deliver_one())
        assert relay.counters["delivery_attempts"] == 1 and relay.counters["queued_work_receipt_deliveries_avoided"] == 0
        assert relay.counters["delivery_failures"] == 1
        assert retries(relay)[0][1] == 1
        assert canonical(relay._ledger().snapshot()) == state and row_payloads(service) == queue
    finally: cluster.close()


def test_gated_debt_does_not_block_other_due_debt_or_change_any_retry_turn():
    cluster = AssumedLogCluster(); owner, first, parent_order = pending(cluster)
    _, second, _ = pending(cluster, owner, 1)
    relay, _ = create(cluster, receipt=True); service = relay.runtime.intents
    asyncio.run(service.submit(receipt_intent(first, parent_order)))
    state = relay._ledger().snapshot(); relay._record_retries(state["pending_exports"])
    with relay.connection:
        relay.connection.execute("UPDATE stage3_relay_retry SET turn=CASE checkpoint WHEN ? THEN 0 ELSE 1 END", (first.digest,))
    before = retries(relay); cluster.blocked.update(cluster.fixture.nodes["regional-0"])
    try:
        asyncio.run(relay._deliver_one())
        assert cluster.requests[0][1]["checkpoint"] == second.to_dict()
        assert next(row for row in retries(relay) if row[0] == first.digest) == next(row for row in before if row[0] == first.digest)
        assert next(row for row in retries(relay) if row[0] == second.digest)[1] == 1
        assert set(relay._ledger().snapshot()["pending_exports"]) == {first.digest, second.digest}
    finally: cluster.close()


@pytest.mark.parametrize("change", ["delete", "bad_signature", "done"])
def test_gate_is_recomputed_without_remembered_success_and_fallback_resumes_immediately(change):
    cluster = AssumedLogCluster(); _, checkpoint, order = pending(cluster)
    relay, _ = create(cluster, receipt=True); service = relay.runtime.intents
    asyncio.run(service.submit(receipt_intent(checkpoint, order)))
    cluster.blocked.update(cluster.fixture.nodes["regional-0"])
    async def scenario():
        await relay._deliver_one(); assert not cluster.requests
        with service.connection:
            if change == "delete": service.connection.execute("DELETE FROM stage3_intents")
            elif change == "done": service.connection.execute("UPDATE stage3_intents SET status='done'")
            else:
                raw = receipt_intent(checkpoint, order); raw["parent_order"]["signatures"][0]["signature"] = "00" * 64
                service.connection.execute("UPDATE stage3_intents SET payload=?", (canonical(raw).decode(),))
        await relay._deliver_one()
        assert relay.counters["delivery_attempts"] == 1 and retries(relay)[0][1] == 1
        assert checkpoint.digest in relay._ledger().snapshot()["pending_exports"]
    try: asyncio.run(scenario())
    finally: cluster.close()


def test_bounded_receipt_scan_never_suppresses_an_uninspected_row():
    cluster = AssumedLogCluster(); _, checkpoint, order = pending(cluster)
    relay, _ = create(cluster, receipt=True); service = relay.runtime.intents
    for index in range(MAX_QUEUED_WORK_ROWS):
        add_raw(service, dict(kind="parent_receipt", checkpoint_digest="0"*64, parent_order=order.to_dict()), str(index))
    add_raw(service, receipt_intent(checkpoint, order), "valid_beyond_bound")
    cluster.blocked.update(cluster.fixture.nodes["regional-0"])
    try:
        asyncio.run(relay._deliver_one())
        assert relay.counters["queued_work_receipt_rows_checked"] == MAX_QUEUED_WORK_ROWS
        assert relay.counters["delivery_attempts"] == 1
    finally: cluster.close()


def test_bounded_export_scan_and_valid_old_epoch_never_suppress_current_collection():
    cluster = AssumedLogCluster(); cluster.append(); relay, _ = create(cluster, export=True)
    service = relay.runtime.intents; checkpoint = export_candidate(cluster)
    for index in range(MAX_QUEUED_WORK_ROWS):
        add_raw(service, dict(kind="queue_export", checkpoint={}), str(index))
    add_raw(service, dict(kind="queue_export", checkpoint=checkpoint.to_dict()), "beyond_bound")
    try:
        asyncio.run(relay._create_export())
        assert relay.counters["queued_work_export_rows_checked"] == MAX_QUEUED_WORK_ROWS
        assert relay.counters["queue_export_intents"] == 1
        # Remove only this test's malformed fixtures. Keep the genuinely signed
        # old-epoch admission, then activate a disjoint new validator committee.
        with service.connection:
            service.connection.execute("DELETE FROM stage3_intents WHERE id!=?", ("beyond_bound",))
        cluster.fixture.prepare("local-0")
        cluster.fixture.activate("local-0", cluster.fixture.ready("local-0"))
        relay.runtime.node_id = relay.runtime.adapter.active.members[0]
        cluster.fixture.apply("local-0", relay._ledger().snapshot())
        asyncio.run(relay._create_export())
        latest = Certificate.from_dict(json.loads(row_payloads(service)[-1][2])["checkpoint"])
        assert latest.body["epoch"] == 1 and latest.body["configuration"] == relay.runtime.adapter.active.digest
        assert relay.counters["queued_work_export_rounds_avoided"] == 0
    finally: cluster.close()


def test_receipt_from_authorized_historical_parent_epoch_remains_freshly_valid_after_disjoint_activation():
    cluster = AssumedLogCluster(); _, checkpoint, order = pending(cluster)
    cluster.fixture.prepare("regional-0")
    cluster.fixture.activate("regional-0", cluster.fixture.ready("regional-0"))
    relay, _ = create(cluster, receipt=True)
    try:
        asyncio.run(relay.runtime.intents.submit(receipt_intent(checkpoint, order)))
        asyncio.run(relay._deliver_one())
        assert not cluster.requests and relay.counters["queued_work_receipt_deliveries_avoided"] == 1
        assert checkpoint.digest in relay._ledger().snapshot()["pending_exports"]
    finally: cluster.close()


@pytest.mark.parametrize("extension", ["service_hook", "service_subclass", "history_hook", "history_subclass", "different_connection", "unauthorized_parent"])
def test_unsupported_queue_context_falls_back_to_ordinary_delivery(extension):
    cluster = AssumedLogCluster(); _, checkpoint, order = pending(cluster)
    relay, config = create(cluster, receipt=True); runtime = relay.runtime; service = runtime.intents
    asyncio.run(service.submit(receipt_intent(checkpoint, order)))
    if extension == "service_hook": service._candidate = lambda intent: None
    elif extension == "service_subclass":
        class Custom(AdministrativeIntentService): pass
        runtime.intents = Custom(runtime, config, compact_receipts=True)
    elif extension == "history_hook": runtime.adapter.proofs["regional-0"].apply_record = lambda _: {}
    elif extension == "history_subclass":
        class CustomHistory(EpochHistory): pass
        runtime.adapter.proofs = dict(runtime.adapter.proofs)
        runtime.adapter.proofs["regional-0"] = CustomHistory(cluster.fixture.genesis["regional-0"], cluster.fixture.registry)
    elif extension == "different_connection": service.connection = cluster.relay("global-0").connection
    else: runtime.adapter.parents = {"local-0": "global-0"}
    cluster.blocked.update(cluster.fixture.nodes["regional-0"])
    try:
        asyncio.run(relay._deliver_one())
        assert relay.counters["delivery_attempts"] == 1 and relay.counters["queued_work_receipt_deliveries_avoided"] == 0
    finally: cluster.close()


def test_service_restart_retains_queue_debt_and_retries_then_source_finality_discharge(tmp_path):
    cluster = AssumedLogCluster(); _, checkpoint, order = pending(cluster)
    # Only this source's scheduling journal needs disk. The other23 assumed-log
    # fixture runtimes remain in memory; none is a production DurableStore.
    runtime = cluster.relay("local-0").runtime
    runtime.proof_journal.connection.close()
    database = tmp_path / "source.sqlite"
    runtime.proof_journal.connection = sqlite3.connect(database)
    relay, config = create(cluster, receipt=True); runtime = relay.runtime
    asyncio.run(runtime.intents.submit(receipt_intent(checkpoint, order)))
    try:
        asyncio.run(relay._deliver_one()); before = retries(relay)
        runtime.proof_journal.connection.close()
        runtime.proof_journal.connection = sqlite3.connect(database)
        # Independently replay genuine historic ORDER signatures under pinned
        # roots; scheduling rows themselves never reconstruct application debt.
        replay = FixtureHierarchy()
        for row in cluster.fixture.orders:
            replay.histories[row["chain"]].apply_order(Certificate.from_dict(row["certificate"]))
        replay.orders = deepcopy(cluster.fixture.orders)
        assert canonical(replay.ledger("local-0").snapshot()) == canonical(relay._ledger().snapshot())
        cluster.fixture = replay
        runtime.adapter.history = replay.histories["local-0"]
        runtime.adapter.proofs = replay.histories
        runtime.intents = AdministrativeIntentService(runtime, config, compact_receipts=True)
        restarted = QueuedWorkRelayService(runtime, config, clock=cluster.clock)
        asyncio.run(restarted._deliver_one())
        assert not cluster.requests and retries(restarted) == before
        assert checkpoint.digest in restarted._ledger().snapshot()["pending_exports"]
        cluster.fixture.apply("local-0", runtime.intents._candidate(receipt_intent(checkpoint, order))["state"])
        asyncio.run(restarted._deliver_one())
        assert checkpoint.digest in restarted._ledger().snapshot()["receipts"] and not retries(restarted)
    finally: cluster.close()


def test_pipeline_true_uses_original_H_export_gate_and_quorum_without_R_export_credit():
    cluster = AssumedLogCluster(); cluster.append(); relay, _ = create(cluster, export=True, pipeline=True)
    async def scenario():
        try:
            await relay._create_export(); calls = len(cluster.requests)
            await relay._create_export()
            assert len(cluster.requests) == calls
            assert relay.counters["queued_export_rounds_avoided"] == 1
            assert relay.counters["queued_work_export_rounds_avoided"] == 0
            checkpoint = Certificate.from_dict(json.loads(row_payloads(relay.runtime.intents)[0][2])["checkpoint"])
            assert len(checkpoint.signatures) == relay.runtime.adapter.active.quorum
        finally: await relay.close()
    try: asyncio.run(scenario())
    finally: cluster.close()


@pytest.mark.parametrize("pipeline", [False, True])
def test_original_serial_and_pipelined_async_lanes_pause_close_and_join(pipeline):
    cluster = AssumedLogCluster(); relay, _ = create(cluster, receipt=True, pipeline=pipeline)
    async def scenario():
        creation, delivery, release = asyncio.Event(), asyncio.Event(), asyncio.Event()
        async def collect(): creation.set(); await release.wait()
        async def deliver(): delivery.set()
        relay._create_export, relay._deliver_one = collect, deliver
        task = asyncio.create_task(relay.tick())
        await creation.wait()
        await asyncio.sleep(0)
        assert delivery.is_set() is pipeline
        release.set(); await task
        assert delivery.is_set()
        relay.paused = True; creation.clear(); await relay.tick(); assert not creation.is_set()
        await relay.close()
        assert relay._creation_task is None
        assert not [t for t in asyncio.all_tasks() if t.get_name().startswith("stage6h:") and not t.done()]
    try: asyncio.run(scenario())
    finally: cluster.close()


def production_runtime(tmp_path, fixture):
    """The actual R factory followed by the exact deployed instrumentation.

    No listener or service/timer task starts. Genuine fixture ORDER certificates
    supply the assumed ordered prefix; the test does not claim distributed BFT.
    """
    from cryptography.hazmat.primitives import serialization
    from abobft.stage5b.telemetry import RuntimeTelemetry
    from abobft.stage6r.node import build_runtime
    node=fixture.nodes['local-0'][0]
    addresses={chain:{peer:['127.0.0.1',0] for peer in nodes}
               for chain,nodes in fixture.nodes.items()}
    roots={chain:value.to_dict() for chain,value in fixture.genesis.items()}
    from abobft.continuity import ContinuityLedger
    initial={chain:ContinuityLedger(chain).snapshot() for chain in roots}
    config=dict(registry=fixture.registry,genesis=roots['local-0'],initial_state=initial['local-0'],
        genesis_by_chain=roots,initial_states=initial,parents=fixture.parents,ledger=True,
        addresses=addresses['local-0'],global_addresses={peer:address for group in addresses.values() for peer,address in group.items()},
        chain_addresses=addresses,stage5c=dict(compact_runtime=True),
        stage6f=dict(arm_idle_pending_timeout=True,active_voting_only=False),stage6g=dict(compact_receipts=True),
        stage6h=dict(pipelined_exports=False,pipeline_scheduler=True,native_restart_limit=1),
        stage6i=dict(atomic_proof_import=False),stage6j=dict(scoped_receive=False,paged_evidence=False),
        stage6k=dict(batch_intents=True,ancestry_first_debt=False,batch_max_steps=4),
        stage6l=dict(receipt_suffix=True),stage6m=dict(request_suffix=True),stage6o=dict(digest_votes=True),
        stage6p=dict(receipt_frontier_ladder=False),stage6q=dict(anchor_trial_guard=False,admin_batch=False),
        stage6r=dict(queued_export_gate=True,queued_receipt_gate=True,native_context=True))
    tmp_path.mkdir(parents=True,exist_ok=True)
    private=tmp_path/'own.hex'
    if not private.exists():
        private.write_text(fixture.keys[node].private_bytes(serialization.Encoding.Raw,
            serialization.PrivateFormat.Raw,serialization.NoEncryption()).hex())
        private.chmod(0o600)
    runtime=build_runtime(config,node,private,tmp_path/'replica.sqlite')
    if runtime.adapter.sequence==0:
        runtime.evidence_book.install([dict(chain=row['chain'],certificate=row['certificate']) for row in fixture.orders])
    telemetry=RuntimeTelemetry(runtime,tmp_path/'observations.jsonl','stage6r-gate-actual-factory-component')
    return runtime,telemetry


def test_actual_R_factory_and_deployed_telemetry_allow_fresh_queued_export(tmp_path):
    fixture=FixtureHierarchy()
    order=fixture.append_operations('local-0',[KeyOwner(2026141501,'local-0',0).operation('production-register',0)])
    checkpoint=fixture.checkpoint('local-0',order)
    runtime,telemetry=production_runtime(tmp_path,fixture)
    async def scenario():
        try:
            assert 'submit' in vars(runtime.intents)  # actual mandatory wrapper
            assert runtime.relay._queue_connection() is runtime.proof_journal.connection
            await runtime.submit_intent(dict(kind='queue_export',checkpoint=checkpoint.to_dict()))
            state=canonical(runtime.adapter.machine.application_state);rows=row_payloads(runtime.intents)
            async def no_network(*_):raise AssertionError('feasible queued export must own collection')
            runtime.call_peer=no_network
            await runtime.relay._create_export()
            assert runtime.relay.counters['queued_work_export_rounds_avoided']==1
            assert runtime.relay.counters['queued_work_export_rows_checked']==1
            assert runtime.relay.counters['queued_work_unsupported_contexts']==0
            assert canonical(runtime.adapter.machine.application_state)==state and row_payloads(runtime.intents)==rows
            assert checkpoint.digest not in runtime.adapter.machine.application_state['pending_exports']
        finally:
            await runtime.close();telemetry.close()
    asyncio.run(scenario())


def test_actual_R_factory_telemetry_and_cold_replay_gate_receipt_until_source_APPLY(tmp_path,monkeypatch):
    fixture=FixtureHierarchy()
    local=fixture.append_operations('local-0',[KeyOwner(2026141502,'local-0',0).operation('production-register',0)])
    checkpoint=fixture.checkpoint('local-0',local);fixture.queue(checkpoint);parent=fixture.deliver(checkpoint)
    original=receipts.verify_certificate;checks=[]
    def fresh(*args,**kwargs):checks.append(args[0].digest);return original(*args,**kwargs)
    monkeypatch.setattr(receipts,'verify_certificate',fresh)
    async def scenario():
        for generation in range(2):
            runtime,telemetry=production_runtime(tmp_path,fixture)
            try:
                assert runtime.relay._queue_connection() is runtime.proof_journal.connection
                if generation==0:await runtime.submit_intent(receipt_intent(checkpoint,parent))
                before=canonical(runtime.adapter.machine.application_state);rows=row_payloads(runtime.intents)
                async def no_network(*_):raise AssertionError('fresh queued receipt must own exact debt')
                runtime.call_peer=no_network
                await runtime.relay._deliver_one()
                assert runtime.relay.counters['queued_work_receipt_deliveries_avoided']==1
                assert runtime.relay.counters['queued_work_receipt_rows_checked']==1
                assert runtime.relay.counters['queued_work_unsupported_contexts']==0
                assert canonical(runtime.adapter.machine.application_state)==before and row_payloads(runtime.intents)==rows
                assert checks.count(parent.digest)>=generation+1
                assert checkpoint.digest in runtime.adapter.machine.application_state['pending_exports']
                if generation==1:
                    command=runtime.intents._candidate(receipt_intent(checkpoint,parent))
                    source=fixture.apply('local-0',command['state'])
                    runtime.evidence_book.install([dict(chain='local-0',certificate=source.to_dict())])
                    await runtime.relay._deliver_one()
                    assert checkpoint.digest not in runtime.adapter.machine.application_state['pending_exports']
                    assert checkpoint.digest in runtime.adapter.machine.application_state['receipts']
            finally:
                await runtime.close();telemetry.close()
    asyncio.run(scenario())


@pytest.mark.parametrize('kind',['queue_export','parent_receipt'])
def test_actual_factory_telemetry_recognition_does_not_authorize_a_forged_queued_quorum(tmp_path,kind):
    fixture=FixtureHierarchy()
    local=fixture.append_operations('local-0',[KeyOwner(2026141503,'local-0',0).operation('production-register',0)])
    checkpoint=fixture.checkpoint('local-0',local)
    if kind=='parent_receipt':fixture.queue(checkpoint);parent=fixture.deliver(checkpoint)
    runtime,telemetry=production_runtime(tmp_path,fixture)
    async def scenario():
        try:
            intent=(dict(kind='queue_export',checkpoint=checkpoint.to_dict()) if kind=='queue_export'
                    else receipt_intent(checkpoint,parent))
            field='checkpoint' if kind=='queue_export' else 'parent_order'
            intent[field]['signatures'][0]['signature']='00'*64
            await runtime.submit_intent(intent)
            before=canonical(runtime.adapter.machine.application_state);calls=[]
            if kind=='queue_export':
                async def unavailable_vote(peer,body):calls.append(peer);return None
                runtime.relay._checkpoint_vote=unavailable_vote
                await runtime.relay._create_export()
                assert len(calls)==len(runtime.adapter.active.members)
                assert runtime.relay.counters['queued_work_export_rounds_avoided']==0
                assert runtime.relay.counters['queued_work_export_unusable_rows']==1
            else:
                async def unavailable_parent(peer,request):calls.append(peer);raise ConnectionError('parent unavailable')
                runtime.call_peer=unavailable_parent
                await runtime.relay._deliver_one()
                assert len(calls)==1 and runtime.relay.counters['delivery_failures']==1
                assert runtime.relay.counters['queued_work_receipt_deliveries_avoided']==0
                assert runtime.relay.counters['queued_work_receipt_unusable_rows']==1
            assert canonical(runtime.adapter.machine.application_state)==before
            assert row_payloads(runtime.intents)[0][3]=='queued'
        finally:
            await runtime.close();telemetry.close()
    asyncio.run(scenario())


@pytest.mark.parametrize('mutation',['unknown_wrapper','copied_globals','wrong_runtime','wrong_original','wrong_owner'])
def test_actual_factory_telemetry_recognition_does_not_accept_custom_wrapper_provenance(tmp_path,mutation):
    fixture=FixtureHierarchy();runtime,telemetry=production_runtime(tmp_path,fixture)
    wrapper=runtime.intents.submit
    def cell(value):
        return (lambda:value).__closure__[0]
    try:
        assert runtime.relay._queue_connection() is not None
        if mutation=='unknown_wrapper':
            async def replacement(intent):return await wrapper(intent)
            runtime.intents.submit=replacement
        elif mutation=='copied_globals':
            runtime.intents.submit=FunctionType(wrapper.__code__,dict(wrapper.__globals__),closure=wrapper.__closure__)
        else:
            cells=dict(zip(wrapper.__code__.co_freevars,wrapper.__closure__))
            if mutation=='wrong_runtime':cells['runtime']=cell(object())
            elif mutation=='wrong_original':
                other=AdministrativeIntentService(runtime,{},compact_receipts=True)
                cells['original_submit']=cell(other.submit)
            else:cells['self']=cell(object())
            runtime.intents.submit=FunctionType(wrapper.__code__,wrapper.__globals__,
                closure=tuple(cells[name] for name in wrapper.__code__.co_freevars))
        assert runtime.relay._queue_connection() is None
    finally:
        asyncio.run(runtime.close());telemetry.close()
