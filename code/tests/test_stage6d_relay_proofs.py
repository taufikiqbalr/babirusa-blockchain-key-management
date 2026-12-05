"""Stateless demand proofs preserve independently verified relay barriers.

ORDER fixtures assume agreed logs; the receiving EvidenceBook independently
replays genuine signatures and ledger dependencies under its own pinned roots.
"""
import asyncio
from copy import deepcopy

import pytest

from abobft.common import ProtocolRejected
from abobft.keys import KeyOwner
from abobft.stage2.tcp import RPCRejected
from abobft.stage3.relay import RelayService
from test_stage3_evidence import close_book, make_book
from test_stage3_relay import AssumedLogCluster


class IndependentReceiver:
    def __init__(self, path, *, proof_on_demand=True):
        self.cluster = AssumedLogCluster(settings={"relay_proof_on_demand": proof_on_demand})
        self.fixture = self.cluster.fixture
        self.source = self.cluster.relay("local-0")
        self.parent = self.cluster.relay("regional-0")
        self.book = make_book(path, self.fixture)
        runtime = self.parent.runtime
        runtime.adapter, runtime.replica = self.book.adapter, self.book.replica
        self.original_submit = runtime.submit_intent

        async def independent_install(records):
            self.book.install(records)

        async def certified_submit(intent):
            result = await self.original_submit(intent)
            self.book.install(runtime.evidence_records())
            return result

        self.certified_submit = certified_submit
        runtime.install_evidence = independent_install
        runtime.submit_intent = certified_submit
        self.source._parent_nodes = lambda: (runtime.node_id,)
        self.source_export_calls = 0
        original_export = self.source.runtime.evidence_records

        def source_export():
            self.source_export_calls += 1
            return original_export()

        self.source.runtime.evidence_records = source_export

    def prepare(self):
        operation = self.cluster.append()
        asyncio.run(self.source._create_export())
        self.source_export_calls = 0
        return operation

    def warm_parent(self):
        self.book.install(self.parent.runtime.evidence_records())

    def deliveries(self):
        return [request for _, request in self.cluster.requests if request["op"] == "relay_checkpoint"]

    def close(self):
        close_book(self.book)
        self.cluster.close()


def test_cold_receiver_falls_back_once_to_full_proof_and_finalizes_only_verified_receipt(tmp_path):
    case = IndependentReceiver(tmp_path / "cold.sqlite")
    try:
        operation = case.prepare()
        assert "local-0" not in case.book.adapter.proofs
        asyncio.run(case.source._deliver_one())
        requests = case.deliveries()
        assert len(requests) == 2 and requests[0]["records"] == [] and requests[1]["records"]
        assert case.source_export_calls == 1
        assert case.source.counters["delivery_attempts"] == 1
        assert case.source.counters["proof_probe_attempts"] == case.source.counters["proof_fallbacks"] == 1
        assert case.source.counters["proof_records_sent"] == len(requests[1]["records"])
        assert case.source.snapshot()["pending_exports"] == 0
        assert case.source.snapshot()["receipt_count"] == 1
        assert operation["operation_id"] in case.book.adapter.machine.application_state["operations"]
        assert case.book.adapter.sequence == 1
    finally:
        case.close()


@pytest.mark.parametrize("proof_on_demand,expected_full_reads", [(True, 0), (False, 1)])
def test_warm_verified_receiver_needs_no_retransmitted_history(tmp_path, proof_on_demand, expected_full_reads):
    case = IndependentReceiver(tmp_path / "warm.sqlite", proof_on_demand=proof_on_demand)
    try:
        operation = case.prepare()
        case.warm_parent()
        before = case.book.adapter.proofs["local-0"].to_dict()
        asyncio.run(case.source._deliver_one())
        requests = case.deliveries()
        assert len(requests) == 1
        assert bool(requests[0]["records"]) is (not proof_on_demand)
        assert case.source_export_calls == expected_full_reads
        assert case.source.counters["proof_fallbacks"] == 0
        assert case.book.adapter.proofs["local-0"].to_dict() == before
        state = case.book.adapter.machine.application_state
        assert operation["operation_id"] in state["operations"]
        assert case.source.snapshot()["receipt_count"] == 1
    finally:
        case.close()


def test_pending_admission_is_not_finality_and_does_not_request_full_proof(tmp_path):
    case = IndependentReceiver(tmp_path / "pending.sqlite")
    try:
        case.prepare()
        case.warm_parent()

        async def pending(intent):
            assert intent["kind"] == "accept_checkpoint"
            return {"pending": True}

        case.parent.runtime.submit_intent = pending
        asyncio.run(case.source._deliver_one())
        assert case.source.snapshot()["pending_exports"] == 1
        assert case.source.snapshot()["receipt_count"] == 0
        assert case.source_export_calls == 0
        assert case.source.counters["proof_fallbacks"] == 0
        assert case.source.counters["parent_pending_responses"] == 1
        recovered = RelayService(case.source.runtime, case.cluster.config, clock=case.cluster.clock)
        recovered._parent_nodes = case.source._parent_nodes
        assert recovered.snapshot()["pending_exports"] == 1
        assert recovered.snapshot()["retry_schedule"][0]["attempts"] == 1
        case.parent.runtime.submit_intent = case.certified_submit
        case.cluster.clock.advance()
        asyncio.run(recovered._deliver_one())
        assert recovered.snapshot()["receipt_count"] == 1
        assert recovered.counters["proof_fallbacks"] == 0
    finally:
        case.close()


@pytest.mark.parametrize("failure,expected_calls", [(RPCRejected("reject"), 2),
    (ProtocolRejected("direct rejection"), 2), (TimeoutError("timeout"), 1)])
def test_only_explicit_rejection_gets_one_fallback_and_never_discharges_debt(tmp_path, failure, expected_calls):
    case = IndependentReceiver(tmp_path / "failure.sqlite")
    try:
        case.prepare()
        calls = []

        async def reject(node, request):
            calls.append(deepcopy(request))
            raise failure

        case.source.runtime.call_peer = reject
        asyncio.run(case.source._deliver_one())
        assert len(calls) == expected_calls
        assert calls[0]["records"] == []
        assert case.source_export_calls == expected_calls - 1
        assert case.source.snapshot()["pending_exports"] == 1
        assert case.source.snapshot()["receipt_count"] == 0
        assert case.source.counters["delivery_failures"] == 1
        assert case.source.snapshot()["retry_schedule"][0]["attempts"] == 1
    finally:
        case.close()


@pytest.mark.parametrize("answer", [[], {"pending": False}, {"pending": True}])
def test_untrusted_response_cannot_force_fallback_or_receipt(tmp_path, answer):
    case = IndependentReceiver(tmp_path / "reply.sqlite")
    try:
        case.prepare()
        calls = []

        async def fabricated(node, request):
            calls.append(deepcopy(request))
            return answer

        case.source.runtime.call_peer = fabricated
        asyncio.run(case.source._deliver_one())
        assert len(calls) == 1 and case.source_export_calls == 0
        assert case.source.counters["proof_fallbacks"] == 0
        assert case.source.snapshot()["pending_exports"] == 1
        assert case.source.snapshot()["receipt_count"] == 0
    finally:
        case.close()


@pytest.mark.parametrize("attack", ["signature", "quorum"])
def test_cold_and_warm_attempts_never_bypass_checkpoint_crypto(tmp_path, attack):
    case = IndependentReceiver(tmp_path / "forged.sqlite")
    try:
        case.prepare()
        case.warm_parent()
        original_call = case.source.runtime.call_peer
        calls = []

        async def tampered(node, request):
            changed = deepcopy(request)
            signatures = changed["checkpoint"]["signatures"]
            if attack == "signature":
                signatures[0]["signature"] = "00" * 64
            else:
                changed["checkpoint"]["signatures"] = signatures[:1]
            calls.append(changed)
            return await original_call(node, changed)

        case.source.runtime.call_peer = tampered
        asyncio.run(case.source._deliver_one())
        assert len(calls) == 2 and calls[0]["records"] == [] and calls[1]["records"]
        assert case.book.adapter.sequence == 0
        assert case.book.adapter.machine.application_state["anchors"] == {}
        assert case.source.snapshot()["pending_exports"] == 1
        assert case.source.snapshot()["receipt_count"] == 0
    finally:
        case.close()


def test_existing_finalized_receipt_still_requires_exact_parent_anchor(tmp_path):
    case = IndependentReceiver(tmp_path / "anchor.sqlite")
    try:
        case.prepare()
        unrelated = case.fixture.apply("regional-0", case.fixture.ledger("regional-0").snapshot())
        answer = {"pending": False, "parent_order": unrelated.to_dict(),
                  "records": case.parent.runtime.evidence_records()}
        case.cluster.replies[case.parent.runtime.node_id] = answer
        asyncio.run(case.source._deliver_one())
        assert case.source.snapshot()["receipt_count"] == 0
        assert case.source.snapshot()["pending_exports"] == 1
        assert "does not contain" in case.source.snapshot()["last_error"]
    finally:
        case.close()


def test_three_owners_full_lifecycles_survive_mixed_cold_and_warm_proof_delivery(tmp_path):
    case = IndependentReceiver(tmp_path / "lifecycles.sqlite")
    try:
        owners = [KeyOwner(2026124200 + index, "local-0", index) for index in range(3)]
        all_operations = []
        for wave, kind in enumerate(("register", "rotate", "revoke")):
            operations = [owner.operation(f"{kind}-{index}", 1000 * wave + index, kind)
                          for index, owner in enumerate(owners)]
            all_operations.extend(operations)
            case.fixture.append_operations("local-0", operations)
            asyncio.run(case.source._create_export())
            if kind == "rotate":
                case.warm_parent()
            case.cluster.clock.advance()
            asyncio.run(case.source._deliver_one())
            assert case.source.snapshot()["pending_exports"] == 0
            assert case.source.snapshot()["receipt_count"] == wave + 1
            certified = case.book.adapter.machine.application_state
            assert certified["operations"] == {op["operation_id"]: op for op in all_operations}
            assert {op["kind"] for op in certified["key_records"].values()} == {kind}
        requests = case.deliveries()
        assert len(requests) == 5  # Cold register, warm rotation, cold revocation.
        assert [bool(request["records"]) for request in requests] == [False, True, False, False, True]
        assert case.source.counters["proof_probe_attempts"] == 3
        assert case.source.counters["proof_fallbacks"] == 2
        assert len(case.book.adapter.machine.application_state["operations"]) == 9
    finally:
        case.close()


@pytest.mark.parametrize("value", [0, 1, "yes", None])
def test_proof_policy_is_strict_boolean(value):
    cluster = AssumedLogCluster()
    try:
        with pytest.raises(ValueError):
            RelayService(cluster.relay("local-0").runtime,
                         {**cluster.config, "stage3": {"relay_proof_on_demand": value}})
    finally:
        cluster.close()
