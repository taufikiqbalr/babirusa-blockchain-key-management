"""Generation and observer integration; assumed logs are not performance evidence."""
import asyncio
from copy import deepcopy
import json
from pathlib import Path

import pytest

from abobft.common import ProtocolRejected, canonical
from abobft.keys import KeyOwner
from abobft.stage3.deployment import LocalDeployment
from abobft.stage3.intents import IntentService
from abobft.stage5c.compaction import SealedSlotStore
from abobft.stage6 import pilot_v2
from abobft.stage6g import observer
from abobft.stage6g.intents import CompactIntentService
from abobft.stage6g.node import build_runtime
from abobft.stage6g.receipts import RECEIPT_SCHEMA
from test_stage3_relay import AssumedLogCluster


@pytest.mark.parametrize("value", [None, False, [], 1,
    {"compact_receipts": None}, {"compact_receipts": 0}, {"compact_receipts": 1},
    {"compact_receipts": "true"}, {"compact_receipts": []}])
def test_invalid_generation_flag_rejected_before_keys_or_storage(tmp_path, value):
    path = tmp_path / "must-not-exist.sqlite"
    with pytest.raises(ProtocolRejected, match="explicitly boolean"):
        build_runtime({"stage6g": value}, "node", tmp_path / "missing-key", path)
    assert not path.exists()


@pytest.mark.parametrize("compact", [False, True])
@pytest.mark.parametrize("routing", [False, True])
def test_factory_actual_intent_generation_flags_compaction_and_readonly_diagnostics(
        tmp_path, compact, routing):
    deployment = LocalDeployment(tmp_path / "deployment", chains=("local-0",), ledger=True)
    node = deployment.nodes["local-0"][0]
    folder = deployment.directory / node.replace("/", "_")
    config = json.loads((deployment.directory / "local-0.config.json").read_text())
    config["stage5c"] = {"compact_runtime": True}
    config["stage6f"] = dict(arm_idle_pending_timeout=True, active_voting_only=routing)
    config["stage6g"] = {"compact_receipts": compact}
    runtime = build_runtime(config, node, folder / "private_fixture_key.hex", folder / "replica.sqlite")
    try:
        assert isinstance(runtime.intents, CompactIntentService)
        assert runtime.intents.compact_receipts is compact
        assert runtime.arm_idle_pending_timeout is True
        assert runtime.replica.active_voting_only is routing
        assert isinstance(runtime.replica.store, SealedSlotStore)
        operation = KeyOwner(2026138201, "local-0", 0).operation("queued", 0)
        reply = asyncio.run(runtime.intents.submit({"kind": "key_update", "operations": [operation]}))
        assert not reply["finalized"]
        before = deepcopy(runtime.adapter.machine.application_state)
        rows = runtime.intents.connection.execute("SELECT * FROM stage3_intents").fetchall()
        status = asyncio.run(runtime.dispatch({"op": "status", "include_stage3_diagnostics": True}))
        diagnostics = status["runtime"]["stage3_diagnostics"]
        assert diagnostics["schema"] == "stage6g/upstream-diagnostics/v1"
        assert diagnostics["mechanisms"] == config["stage6f"]
        representation = diagnostics["receipt_representation"]
        assert representation["compact_generation"] is compact
        assert representation["reference_schema"] == RECEIPT_SCHEMA
        assert representation["ledger_canonical_bytes"] == len(canonical(before))
        assert representation["compact_receipts"] == representation["legacy_receipts"] == 0
        assert representation["other_receipts"] == representation["embedded_parent_certificate_bytes"] == 0
        assert diagnostics["intents"]["queued_key_updates"] == 1
        assert before == runtime.adapter.machine.application_state
        assert rows == runtime.intents.connection.execute("SELECT * FROM stage3_intents").fetchall()
        assert operation["operation_id"] not in before["operations"]
        assert "stage3_diagnostics" not in asyncio.run(runtime.dispatch({"op": "status"}))["runtime"]
    finally:
        asyncio.run(runtime.close())


@pytest.mark.parametrize("compact", [False, True])
def test_real_intent_admission_and_candidate_keep_source_debt_until_ordered_apply(compact):
    # The existing fixture explicitly assumes ORDER agreement. The independent
    # replay suite separately exercises twelve actual individual PBFT voters.
    cluster = AssumedLogCluster()
    try:
        operation = cluster.append("registration")
        runtime = cluster.relay("local-0").runtime
        fixture = cluster.fixture
        order = fixture.orders[-1]["certificate"]
        from abobft.common import Certificate
        checkpoint = fixture.checkpoint("local-0", Certificate.from_dict(order))
        fixture.queue(checkpoint)
        parent = fixture.deliver(checkpoint)
        runtime._core_call = lambda method, *args: method(*args)
        service = CompactIntentService(runtime, cluster.config, compact_receipts=compact)
        intent = {"kind": "parent_receipt", "checkpoint_digest": checkpoint.digest,
                  "parent_order": parent.to_dict()}
        before = fixture.ledger("local-0").snapshot()
        reply = asyncio.run(service.submit(intent))
        command = service._candidate(intent)
        assert not reply["finalized"] and command["type"] == "APPLY"
        assert checkpoint.digest in before["pending_exports"]
        assert before == fixture.ledger("local-0").snapshot()
        receipt = command["state"]["receipts"][checkpoint.digest]
        if compact:
            assert receipt["schema"] == RECEIPT_SCHEMA and "parent_certificate" not in receipt
        else:
            assert "parent_certificate" in receipt and "schema" not in receipt
            ordinary = IntentService(runtime, cluster.config)._candidate(intent)
            assert canonical(ordinary) == canonical(command)
        fixture.apply("local-0", command["state"])
        after = fixture.ledger("local-0").snapshot()
        assert not after["pending_exports"] and operation["operation_id"] in after["operations"]
        assert service._candidate(intent) is None
        # Queue completion remains a later ordinary tick's observation, not an
        # admission/RPC declaration of finality.
        assert service.connection.execute("SELECT status FROM stage3_intents").fetchone() == ("queued",)
    finally:
        cluster.close()


@pytest.mark.parametrize("value", [None, 0, 1, "true", [], {}])
def test_direct_intent_constructor_requires_boolean(value):
    with pytest.raises(ValueError, match="must be boolean"):
        CompactIntentService(None, compact_receipts=value)


class StubDeployment:
    def __init__(self, directory, *, seed, trace_id):
        self.calls = []
        self.commands = {"node": ["python", "-m", "abobft.stage5c.node"]}

    async def rpc(self, node, request, timeout=3):
        self.calls.append((node, deepcopy(request), timeout))
        return {"existing": "response"}


def test_new_observer_extends_only_existing_final_rpc_without_changing_requests():
    deployment = observer.diagnostic_deployment(StubDeployment, {"final_status_timeout_seconds": 3})(
        "unused", seed=1, trace_id="declared")
    assert deployment.commands["node"][2] == "abobft.stage6g.node"
    requests = [({"op": "status"}, .3), ({"op": "status"}, .8),
                ({"op": "probe"}, .6), ({"op": "status"}, 3)]
    for request, timeout in requests:
        before = deepcopy(request)
        assert asyncio.run(deployment.rpc("node", request, timeout)) == {"existing": "response"}
        assert request == before
    assert len(deployment.calls) == 4
    assert deployment.calls[:-1] == [("node", request, timeout) for request, timeout in requests[:-1]]
    assert deployment.calls[-1] == ("node", {"op": "status", "include_stage3_diagnostics": True}, 3)


def test_observer_revision_and_global_pilot_are_independent(monkeypatch):
    original_deployment, original_revision = pilot_v2.CalibrationDeployment, pilot_v2.OBSERVER_REVISION
    captured = {}

    async def tiny_original(directory, item):
        deployment = CalibrationDeployment(directory, seed=item["seed"], trace_id=item["trace_id"])
        await deployment.rpc("node", {"op": "status"}, timeout=.8)
        await deployment.rpc("node", {"op": "status"}, timeout=3)
        captured["calls"] = deployment.calls
        return {"observer_version": OBSERVER_REVISION}

    monkeypatch.setattr(pilot_v2, "run_pilot_case", tiny_original)
    item = dict(observer_revision=observer.OBSERVER_REVISION, seed=1, trace_id="declared",
                final_status_timeout_seconds=3)
    result = asyncio.run(observer.run_diagnostic_case(Path("unused"), item, deployment_class=StubDeployment))
    assert result["observer_version"] == observer.OBSERVER_REVISION
    assert captured["calls"] == [("node", {"op": "status"}, .8),
        ("node", {"op": "status", "include_stage3_diagnostics": True}, 3)]
    assert pilot_v2.CalibrationDeployment is original_deployment
    assert pilot_v2.OBSERVER_REVISION == original_revision
    with pytest.raises(ValueError, match="declared before execution"):
        asyncio.run(observer.run_diagnostic_case("unused", {"observer_revision": original_revision}))
