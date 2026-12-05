"""Check class fairness and certified-state boundaries, not throughput claims."""
import asyncio
from copy import deepcopy
import json

import pytest

from abobft.common import Certificate, canonical
from abobft.keys import KeyOwner
from abobft.stage3.intents import IntentService
from abobft.stage6h.intents import PipelineIntentService
from test_stage3_relay import AssumedLogCluster


def service(cluster, enabled):
    runtime = cluster.relay("local-0").runtime
    runtime._core_call = lambda method, *args: method(*args)
    config = deepcopy(cluster.config)
    config["stage6h"] = {"pipeline_scheduler": enabled}
    return PipelineIntentService(runtime, config)


@pytest.mark.parametrize("value", [None, 0, 1, "true", [], {}])
def test_flag_is_strict(value):
    with pytest.raises(ValueError, match="explicitly boolean"):
        PipelineIntentService(None, {"stage6h": {"pipeline_scheduler": value}})


def add_rows(svc):
    with svc.connection:
        for position in range(1, 31):
            kind = "key_update" if position <= 24 else svc.CLASSES[position-25]
            svc.connection.execute("INSERT INTO stage3_intents "
                "(id,position,kind,payload,status,attempts) VALUES(?,?,?,?,'queued',?)",
                (str(position), position, kind, json.dumps({"kind": kind}), position % 3))


def test_legacy_order_identical_and_frozen_controls_still_reachable():
    cluster = AssumedLogCluster()
    try:
        svc = service(cluster, False)
        add_rows(svc)
        base = IntentService(svc.runtime, cluster.config)
        assert svc._queued_rows(0) == base._queued_rows(0)
        assert svc._queued_rows(1) == base._queued_rows(1)
        svc.pipeline_scheduler = True
        assert svc._queued_rows(1) == base._queued_rows(1)
        assert json.loads(svc._queued_rows(1)[0][1])["kind"] == "control"
    finally:
        cluster.close()


def test_every_present_class_reaches_front_despite_deep_key_backlog_without_mutation():
    cluster = AssumedLogCluster()
    try:
        svc = service(cluster, True)
        add_rows(svc)
        before = svc.connection.execute("SELECT * FROM stage3_intents ORDER BY position").fetchall()
        ledger = deepcopy(svc.runtime.adapter.machine.application_state)
        selected = []
        for _ in svc.CLASSES:
            rows = svc._queued_rows(0)
            assert len(rows) == 16
            selected.append(json.loads(rows[0][1])["kind"])
            kind = selected[-1]
            ids = [identity for identity, encoded in rows if json.loads(encoded)["kind"] == kind]
            expected = [identity for identity, in svc.connection.execute(
                "SELECT id FROM stage3_intents WHERE kind=? AND status='queued' "
                "ORDER BY attempts,position LIMIT 16", (kind,))]
            assert ids == expected
        assert selected == list(svc.CLASSES)
        assert svc.connection.execute("SELECT * FROM stage3_intents ORDER BY position").fetchall() == before
        assert svc.runtime.adapter.machine.application_state == ledger
    finally:
        cluster.close()


def test_original_key_effect_needs_certified_apply_and_preserves_ordinary_candidate():
    cluster = AssumedLogCluster()
    try:
        svc = service(cluster, True)
        operation = KeyOwner(2026138301, "local-0", 1).operation("actual-registration", 0)
        intent = {"kind": "key_update", "operations": [operation]}
        before = deepcopy(svc.runtime.adapter.machine.application_state)
        admitted = asyncio.run(svc.submit(intent))
        candidate = svc._candidate(intent)
        base = IntentService(svc.runtime, cluster.config)
        assert canonical(candidate) == canonical(base._candidate(intent))
        assert not admitted["finalized"] and before == svc.runtime.adapter.machine.application_state
        svc._queued_rows(0)
        assert operation["operation_id"] not in svc.runtime.adapter.machine.application_state["operations"]
        cluster.fixture.apply("local-0", candidate["state"])
        assert svc._candidate(intent) is None
        assert svc.connection.execute("SELECT status FROM stage3_intents").fetchone() == ("queued",)
    finally:
        cluster.close()


def test_rotation_and_revocation_can_batch_across_an_unfinalized_export_without_losing_debt():
    cluster = AssumedLogCluster()
    try:
        owner = KeyOwner(2026138302, "local-0", 1)
        register = owner.operation("registration", 0)
        cluster.fixture.append_operations("local-0", [register])
        source = cluster.fixture.histories["local-0"]
        checkpoint = cluster.fixture.checkpoint("local-0", Certificate.from_dict(source.order_record(1)))
        rotate, revoke = owner.operation("rotation", 1), owner.operation("revocation", 2, "revoke")
        svc = service(cluster, True)
        for intent in ({"kind": "key_update", "operations": [rotate]},
                       {"kind": "queue_export", "checkpoint": checkpoint.to_dict()},
                       {"kind": "key_update", "operations": [revoke]}):
            asyncio.run(svc.submit(intent))
        svc._class_cursor = svc.CLASSES.index("key_update")
        rows = svc._queued_rows(0)
        first = json.loads(rows[0][1])
        merged, command = svc._ready_key_prefix(rows, 0, first, svc._candidate(first))
        assert [x["operation_id"] for x in merged["operations"]] == ["rotation", "revocation"]
        assert svc.runtime.adapter.machine.application_state["key_records"][owner.owner_id] == register
        assert all(row[0] == "queued" for row in svc.connection.execute("SELECT status FROM stage3_intents"))
        cluster.fixture.apply("local-0", command["state"])
        export = svc._candidate({"kind": "queue_export", "checkpoint": checkpoint.to_dict()})
        cluster.fixture.apply("local-0", export["state"])
        ledger = cluster.fixture.ledger("local-0")
        assert checkpoint.digest in ledger.snapshot()["pending_exports"]
        assert {"rotation", "revocation"} <= set(ledger.unexported_operation_ids("regional-0"))
        assert ledger.snapshot()["key_records"][owner.owner_id] == revoke
    finally:
        cluster.close()


@pytest.mark.parametrize("problem", ["conflicting_version", "batch_limit"])
def test_actual_voters_preserve_conflicts_and_bound_grouped_key_prefix(tmp_path, problem):
    from test_stage6c_key_batch import BatchCluster
    from test_stage6c_intent_progress import queue_rows

    async def scenario():
        cluster = BatchCluster(tmp_path)
        try:
            runtime = cluster.runtimes["a"]
            runtime.intents = PipelineIntentService(runtime, {"stage6h": {"pipeline_scheduler": True}})
            operations = [KeyOwner(2026138303, "local", slot).operation(f"operation-{slot}", 0)
                          for slot in range(33 if problem == "batch_limit" else 1)]
            if problem == "conflicting_version":
                operations.append(KeyOwner(2026138303, "local", 0).operation("conflicting", 0))
            groups = ([operations[:16], operations[16:32], operations[32:]]
                      if problem == "batch_limit" else [[op] for op in operations])
            for group in groups:
                await runtime.intents.submit({"kind": "key_update", "operations": group})
            await runtime.intents.submit({"kind": "checkpoint_refresh"})
            await runtime.intents.tick()
            expected = 32 if problem == "batch_limit" else 1
            proposed = runtime.replica._slot()["request"]["state"]
            assert len(proposed["operations"]) == expected
            assert runtime.adapter.sequence == 0
            assert all(row[4] == "queued" for row in queue_rows(runtime))
            cursor = runtime.intents._class_cursor
            await runtime.intents.tick()
            assert runtime.intents._class_cursor == cursor
            cluster.pump_captured()
            assert {r.adapter.sequence for r in cluster.runtimes.values()} == {1}
            assert all(len(r.adapter.machine.application_state["operations"]) == expected
                       for r in cluster.runtimes.values())
            if problem == "conflicting_version":
                assert "conflicting" not in runtime.adapter.machine.application_state["operations"]
                assert any(json.loads(row[3]).get("operations") == [operations[1]]
                           and row[4] == "queued" for row in queue_rows(runtime))
        finally:
            await cluster.close()
    asyncio.run(scenario())


def test_infeasible_preferred_class_cannot_starve_a_valid_key_request(tmp_path):
    from test_stage6c_key_batch import BatchCluster
    from test_stage6c_intent_progress import queue_rows

    async def scenario():
        cluster = BatchCluster(tmp_path)
        try:
            runtime = cluster.runtimes["a"]
            runtime.intents = PipelineIntentService(runtime, {"stage6h": {"pipeline_scheduler": True}})
            for index in range(16):
                # Well-formed envelope structure but unavailable source and no
                # quorum: admission is deliberately not checkpoint authority.
                checkpoint = Certificate("CHECKPOINT", canonical(
                    {"chain": "unavailable", "case": index}).decode(), ()).to_dict()
                await runtime.intents.submit({"kind": "queue_export", "checkpoint": checkpoint})
            operation = KeyOwner(2026138304, "local", 1).operation("valid-key", 0)
            await runtime.intents.submit({"kind": "key_update", "operations": [operation]})
            await runtime.intents.tick()
            assert runtime.adapter.sequence == 0 and not runtime.replica.status()["pending"]
            assert all(row[4] == "queued" for row in queue_rows(runtime))
            assert all(row[5] == 1 for row in queue_rows(runtime)[:16])
            await runtime.intents.tick()
            assert runtime.replica.status()["pending"]
            assert set(runtime.replica._slot()["request"]["state"]["operations"]) == {"valid-key"}
            cluster.pump_captured()
            assert all(r.adapter.machine.application_state["operations"]["valid-key"] == operation
                       for r in cluster.runtimes.values())
            assert all(row[4] == "queued" for row in queue_rows(runtime)[:16])
        finally:
            await cluster.close()
    asyncio.run(scenario())
