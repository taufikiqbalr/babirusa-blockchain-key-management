"""Deterministic scheduling/certificate tests, not live performance evidence."""
import asyncio
from copy import deepcopy
import json
import sqlite3

import pytest

from abobft.common import Certificate, ProtocolRejected, canonical
from abobft.keys import KeyOwner
from abobft.stage3.intents import IntentService
from abobft.stage3.relay import RelayService
from abobft.stage6h.relay import PipelineRelayService
from test_stage3_relay import AssumedLogCluster


def create(cluster, enabled=True):
    runtime = cluster.relay("local-0").runtime
    config = deepcopy(cluster.config)
    config["stage6h"] = {"pipelined_exports": enabled}
    return PipelineRelayService(runtime, config, clock=cluster.clock)


def admit_only(runtime, config):
    runtime._core_call = lambda method, *args: method(*args)
    service = IntentService(runtime, config)
    runtime.intents = service
    runtime.submit_intent = service.submit
    return service


def queued(service):
    return [(identity, json.loads(payload), status) for identity, payload, status in
        service.connection.execute("SELECT id,payload,status FROM stage3_intents ORDER BY position")]


@pytest.mark.parametrize("value", [None, 0, 1, "true", [], {"pipelined_exports": {}}, {"pipelined_exports": 1},
                                  {"pipelined_exports": None}, {"pipelined_exports": []}])
def test_pipeline_requires_explicit_boolean(value):
    config = {"stage6h": value}
    with pytest.raises(ValueError, match="explicitly boolean"):
        PipelineRelayService(None, config)


def test_default_and_disabled_pipeline_use_exact_legacy_certificate_and_tick_order():
    first, second = AssumedLogCluster(), AssumedLogCluster()
    first.append("registration")
    second.append("registration")
    runtime = second.relay("local-0").runtime
    candidate = PipelineRelayService(runtime, second.config, clock=second.clock)

    async def scenario():
        try:
            assert candidate.pipelined_exports is False
            await first.relay("local-0").tick()
            await candidate.tick()
            assert canonical(first.fixture.export()) == canonical(second.fixture.export())
            assert canonical(first.requests) == canonical(second.requests)
            assert candidate._creation_task is None
        finally:
            await candidate.close()

    try:
        asyncio.run(scenario())
    finally:
        first.close()
        second.close()


def test_three_genuine_votes_finish_without_waiting_for_fourth_and_join_cancelled_call():
    cluster = AssumedLogCluster()
    cluster.append()
    relay = create(cluster)

    async def scenario():
        runtime = relay.runtime
        original = runtime.call_peer
        slow = runtime.adapter.active.members[-1]
        waiting, cancelled = asyncio.Event(), asyncio.Event()

        async def call(peer, request):
            if request["op"] == "checkpoint_vote" and peer == slow:
                waiting.set()
                try:
                    await asyncio.Event().wait()
                finally:
                    cancelled.set()
            return await original(peer, request)

        runtime.call_peer = call
        try:
            await asyncio.wait_for(relay._create_export(), .5)
            assert waiting.is_set() and cancelled.is_set()
            pending = cluster.fixture.ledger("local-0").snapshot()["pending_exports"]
            certificate = Certificate.from_dict(next(iter(pending.values()))["checkpoint"])
            assert len(certificate.signatures) == runtime.adapter.active.quorum
            assert slow not in {vote.node for vote in certificate.signatures}
            runtime.adapter.history.verify_checkpoint(certificate)
            assert not [task for task in asyncio.all_tasks()
                        if task.get_name().startswith("stage6h:checkpoint-vote:") and not task.done()]
        finally:
            await relay.close()

    try:
        asyncio.run(scenario())
    finally:
        cluster.close()


@pytest.mark.parametrize("malformed", [None, "signature", "body", "sender"])
def test_missing_or_malformed_votes_cannot_form_an_export_quorum(malformed):
    cluster = AssumedLogCluster()
    cluster.append()
    relay = create(cluster)
    members = relay.runtime.adapter.active.members
    cluster.blocked.add(members[-1])
    if malformed is None:
        cluster.blocked.add(members[-2])

    async def scenario():
        original = relay.runtime.call_peer

        async def call(peer, request):
            answer = await original(peer, request)
            if request["op"] == "checkpoint_vote" and peer == members[-2]:
                if malformed == "signature":
                    answer["vote"]["signature"] = "00" * 64
                elif malformed == "body":
                    answer["body"] = {**answer["body"], "payload_root": "0" * 64}
                elif malformed == "sender":
                    answer["vote"]["node"] = members[0]
            return answer

        relay.runtime.call_peer = call
        try:
            await relay._create_export()
            assert not cluster.fixture.ledger("local-0").snapshot()["pending_exports"]
            assert relay.counters["checkpoint_quorum_unavailable"] == 1
            assert relay.counters["checkpoint_vote_failures"] == 2
        finally:
            await relay.close()

    try:
        asyncio.run(scenario())
    finally:
        cluster.close()


def test_queued_feasible_export_suppresses_recollection_until_ordinary_apply_then_exports_new_lifecycles():
    cluster = AssumedLogCluster()
    owner = KeyOwner(2026139001, "local-0", 0)
    first = owner.operation("register", 0)
    cluster.fixture.append_operations("local-0", [first])
    relay = create(cluster)
    service = admit_only(relay.runtime, cluster.config)

    async def scenario():
        try:
            await relay._create_export()
            initial = queued(service)
            assert len(initial) == 1 and initial[0][2] == "queued"
            cp1 = Certificate.from_dict(initial[0][1]["checkpoint"])
            calls = len(cluster.requests)
            rotate = owner.operation("rotate", 1)
            revoke = owner.operation("revoke", 2, "revoke")
            cluster.fixture.append_operations("local-0", [rotate, revoke])
            before = cluster.fixture.ledger("local-0").snapshot()
            await relay._create_export()
            assert len(cluster.requests) == calls and queued(service) == initial
            assert not before["pending_exports"] and not before["receipts"]
            assert cluster.fixture.ledger("local-0").snapshot() == before
            assert relay.counters["queued_export_rounds_avoided"] == 1
            command = service._candidate(initial[0][1])
            cluster.fixture.apply("local-0", command["state"])
            assert service._candidate(initial[0][1]) is None
            service._mark(initial[0][0], "done")
            await relay._create_export()
            rows = queued(service)
            assert len(rows) == 2 and rows[1][2] == "queued"
            cp2 = Certificate.from_dict(rows[1][1]["checkpoint"])
            assert cp2.body["previous_checkpoint"] == cp1.digest
            assert cp2.body["operation_ids"] == sorted([first["operation_id"], rotate["operation_id"], revoke["operation_id"]])
            # Admission is still not an export or a receipt. Ordinary source
            # APPLY installs the second obligation and retains all originals.
            state = cluster.fixture.ledger("local-0").snapshot()
            assert cp2.digest not in state["pending_exports"]
            cluster.fixture.apply("local-0", service._candidate(rows[1][1])["state"])
            assert cp2.digest in cluster.fixture.ledger("local-0").snapshot()["pending_exports"]
        finally:
            await relay.close()

    try:
        asyncio.run(scenario())
    finally:
        cluster.close()


@pytest.mark.parametrize("mutation", ["signature", "parent", "epoch", "head", "configuration", "malformed_json"])
def test_unusable_admission_row_is_retained_and_does_not_gate_new_valid_export(mutation):
    cluster = AssumedLogCluster()
    cluster.append()
    relay = create(cluster)
    service = admit_only(relay.runtime, cluster.config)
    order = Certificate.from_dict(cluster.fixture.orders[-1]["certificate"])
    raw = cluster.fixture.checkpoint("local-0", order).to_dict()
    if mutation == "signature":
        raw["signatures"][0]["signature"] = "00" * 64
    elif mutation == "parent":
        raw["body"]["destination_chain"] = "global-0"
    elif mutation == "epoch":
        raw["body"]["epoch"] = 1
    elif mutation == "head":
        raw["body"]["previous_checkpoint"] = "0" * 64
    elif mutation == "configuration":
        raw["body"]["configuration"] = "0" * 64
    payload = "{" if mutation == "malformed_json" else canonical({"kind": "queue_export", "checkpoint": raw}).decode()
    with service.connection:
        service.connection.execute("INSERT INTO stage3_intents(id,position,kind,payload,status) "
            "VALUES('unusable',1,'queue_export',?,'queued')", (payload,))

    async def scenario():
        try:
            await relay._create_export()
            assert service.connection.execute("SELECT status,payload FROM stage3_intents WHERE id='unusable'").fetchone() == ("queued", payload)
            assert service.connection.execute("SELECT COUNT(*) FROM stage3_intents").fetchone() == (2,)
            assert relay.counters["queue_export_intents"] == 1
            assert any(request["op"] == "checkpoint_vote" for _, request in cluster.requests)
        finally:
            await relay.close()

    try:
        asyncio.run(scenario())
    finally:
        cluster.close()


def test_old_epoch_queued_export_does_not_suppress_current_epoch_generation():
    cluster = AssumedLogCluster()
    cluster.append()
    relay = create(cluster)
    service = admit_only(relay.runtime, cluster.config)

    async def scenario():
        try:
            await relay._create_export()
            old = queued(service)[0]
            cluster.fixture.prepare("local-0")
            cluster.fixture.activate("local-0", cluster.fixture.ready("local-0"))
            # This fixture's new leader becomes the current relay process.
            relay.runtime.node_id = relay.runtime.adapter.active.members[0]
            cluster.fixture.apply("local-0", cluster.fixture.ledger("local-0").snapshot())
            await relay._create_export()
            rows = queued(service)
            assert rows[0] == old and len(rows) == 2
            assert Certificate.from_dict(rows[1][1]["checkpoint"]).body["epoch"] == 1
        finally:
            await relay.close()

    try:
        asyncio.run(scenario())
    finally:
        cluster.close()


def test_durable_debt_delivery_proceeds_while_all_new_checkpoint_votes_are_blocked():
    cluster = AssumedLogCluster()
    cluster.append("old")
    source_order = Certificate.from_dict(cluster.fixture.orders[-1]["certificate"])
    old = cluster.fixture.checkpoint("local-0", source_order)
    cluster.fixture.queue(old)
    newer = KeyOwner(2026139002, "local-0", 0).operation("new-register", 1)
    cluster.fixture.append_operations("local-0", [newer])
    relay = create(cluster)

    async def scenario():
        original = relay.runtime.call_peer
        started = asyncio.Event()

        async def call(peer, request):
            if request["op"] == "checkpoint_vote":
                started.set()
                await asyncio.Event().wait()
            return await original(peer, request)

        relay.runtime.call_peer = call
        relay._creation_task = relay._start_creation()
        try:
            await started.wait()
            assert not relay._creation_task.done()
            await asyncio.wait_for(relay.tick(), .5)
            state = cluster.fixture.ledger("local-0").snapshot()
            assert old.digest not in state["pending_exports"] and old.digest in state["receipts"]
            assert not relay._creation_task.done()
            assert newer["operation_id"] in cluster.fixture.ledger("local-0").unexported_operation_ids("regional-0")
        finally:
            await relay.close()

    try:
        asyncio.run(scenario())
    finally:
        cluster.close()


def test_one_creation_and_one_delivery_are_bounded_across_concurrent_ticks():
    cluster = AssumedLogCluster()
    relay = create(cluster)

    async def scenario():
        creation_started, delivery_started, release = asyncio.Event(), asyncio.Event(), asyncio.Event()
        counts = {"creation": 0, "delivery": 0}

        async def collect():
            counts["creation"] += 1
            creation_started.set()
            await release.wait()

        async def deliver():
            counts["delivery"] += 1
            delivery_started.set()
            await release.wait()

        relay._create_export, relay._deliver_one = collect, deliver
        first = asyncio.create_task(relay.tick())
        try:
            await creation_started.wait()
            await delivery_started.wait()
            await asyncio.wait_for(relay.tick(), .5)
            assert counts == {"creation": 1, "delivery": 1}
            release.set()
            await first
        finally:
            release.set()
            await first
            await relay.close()

    try:
        asyncio.run(scenario())
    finally:
        cluster.close()


def test_close_cancels_and_joins_every_outstanding_vote_without_fatal_error():
    cluster = AssumedLogCluster()
    cluster.append()
    relay = create(cluster)

    async def scenario():
        started, stopped = set(), set()
        all_started = asyncio.Event()

        async def call(peer, request):
            started.add(peer)
            if len(started) == 4:
                all_started.set()
            try:
                await asyncio.Event().wait()
            finally:
                stopped.add(peer)

        relay.runtime.call_peer = call
        await relay.tick()
        await all_started.wait()
        await relay.close()
        assert stopped == started and len(stopped) == 4
        assert relay._creation_task is None and relay.runtime.fatal_error is None
        assert not [t for t in asyncio.all_tasks() if t.get_name().startswith("stage6h:") and not t.done()]
        await relay.tick()
        assert relay._creation_task is None

    try:
        asyncio.run(scenario())
    finally:
        cluster.close()


@pytest.mark.parametrize("boundary", ["pause", "epoch"])
def test_changed_boundary_during_attestation_cannot_enqueue_stale_export(boundary):
    cluster = AssumedLogCluster()
    cluster.append()
    relay = create(cluster)

    async def scenario():
        original = relay.runtime.call_peer
        release, started = asyncio.Event(), asyncio.Event()

        async def call(peer, request):
            # Capture an authentic old-boundary vote before deliberately delaying
            # its return, so the final ancestry/epoch check must reject it.
            answer = await original(peer, request)
            if request["op"] == "checkpoint_vote":
                started.set()
                await release.wait()
            return answer

        relay.runtime.call_peer = call
        task = asyncio.create_task(relay._create_export())
        try:
            await started.wait()
            if boundary == "pause":
                relay.paused = True
            else:
                cluster.fixture.prepare("local-0")
                cluster.fixture.activate("local-0", cluster.fixture.ready("local-0"))
            release.set()
            await task
            assert not cluster.fixture.ledger("local-0").snapshot()["pending_exports"]
            assert relay.counters["checkpoint_stale_candidates"] == 1
        finally:
            release.set()
            await asyncio.gather(task, return_exceptions=True)
            await relay.close()

    try:
        asyncio.run(scenario())
    finally:
        cluster.close()


@pytest.mark.parametrize("failure", [ProtocolRejected("unavailable prefix"), sqlite3.OperationalError("durability"), RuntimeError("unexpected")])
def test_creation_rejection_or_unexpected_failure_follows_supervised_stop_contract(failure):
    cluster = AssumedLogCluster()
    relay = create(cluster)

    async def scenario():
        async def fail():
            raise failure

        relay._create_export = fail
        try:
            await relay.tick()
            if isinstance(failure, ProtocolRejected):
                await relay._creation_task
                assert relay.counters["scheduling_rejections"] == 1
                assert relay.runtime.fatal_error is None and not relay.runtime.stop_event.is_set()
            else:
                with pytest.raises(type(failure)):
                    await relay._creation_task
                assert relay.runtime.stop_event.is_set() and type(failure).__name__ in relay.runtime.fatal_error
        finally:
            await relay.close()

    try:
        asyncio.run(scenario())
    finally:
        cluster.close()
