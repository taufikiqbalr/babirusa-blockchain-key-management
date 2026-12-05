"""Cold-aware relay scheduling over genuine signed obligation/receipt proofs.

The log fixture assumes ORDER agreement. Independent EvidenceBooks verify the
actual certificates and pinned dependencies; request counts are deterministic
work accounting, not live BFT latency or optimizer-superiority evidence.
"""
import asyncio
from copy import deepcopy

import pytest

from abobft.common import Certificate, ProtocolRejected, canonical, fixture_certificate
from abobft.stage2.tcp import RPCRejected
from abobft.stage3.relay import RelayService
from test_stage3_evidence import close_book, make_book
from test_stage3_relay import AssumedLogCluster
from test_stage6d_relay_proofs import IndependentReceiver


POLICIES = [(False, True, [True, True, True], 3),
            (False, False, [True, True, True], 3),
            (True, False, [False, True, False, False], 1),
            (True, True, [True, False, False], 1)]
_UNSET = object()


def receiver(path, *, demand=True, initial=True, receipt=False):
    case = IndependentReceiver(path, proof_on_demand=demand)
    settings = dict(case.cluster.settings)
    settings.pop("relay_initial_full_proof", None)
    if initial is not _UNSET:
        settings["relay_initial_full_proof"] = initial
    settings["relay_receipt_proof_on_demand"] = receipt
    case.policy_config = {**case.cluster.config, "stage3": settings}
    case.source = RelayService(case.source.runtime, case.policy_config, clock=case.cluster.clock)
    case.source._parent_nodes = lambda: (case.parent.runtime.node_id,)
    return case


def withhold_parent(case):
    async def pending(intent):
        assert intent["kind"] == "accept_checkpoint"
        return {"pending": True}
    case.parent.runtime.submit_intent = pending


def independently_replayed_source(case, path):
    """Detach the sender from the fixture's automatically shared histories."""
    runtime = case.source.runtime
    book = make_book(path, case.fixture, chain="local-0")
    book.install(runtime.evidence_records())
    original_submit = runtime.submit_intent
    runtime.adapter, runtime.replica = book.adapter, book.replica
    runtime.proof_journal.connection.close()
    runtime.proof_journal = book.journal
    imports = []

    async def install(records):
        imports.append(deepcopy(records))
        book.install(records)

    async def submit(intent):
        result = await original_submit(intent)
        book.install(runtime.evidence_records())
        return result

    runtime.install_evidence = install
    runtime.submit_intent = submit
    case.source = RelayService(runtime, case.policy_config, clock=case.cluster.clock)
    case.source._parent_nodes = lambda: (case.parent.runtime.node_id,)
    case.source_export_calls = 0
    return book, imports


def certified_parent_reply(case):
    pending = next(iter(case.fixture.ledger("local-0").snapshot()["pending_exports"].values()))
    checkpoint = Certificate.from_dict(pending["checkpoint"])
    accepted = case.fixture.deliver(checkpoint)
    return {"pending": False, "parent_order": accepted.to_dict(),
            "records": case.parent.runtime.evidence_records()}


def test_explicit_first_full_supplies_cold_proof_without_probe_or_transport_ack_finality(tmp_path):
    case = receiver(tmp_path / "cold.sqlite")
    try:
        operation = case.prepare()
        assert "local-0" not in case.book.adapter.proofs
        withhold_parent(case)
        asyncio.run(case.source._deliver_one())
        requests = case.deliveries()
        assert len(requests) == 1 and requests[0]["records"]
        assert case.source.initial_full_proof is True
        assert case.source.counters["proof_initial_full_attempts"] == 1
        assert case.source.counters["proof_probe_attempts"] == 0
        assert case.source.counters["proof_fallbacks"] == 0
        assert case.source_export_calls == 1
        assert case.source.snapshot()["pending_exports"] == 1
        assert case.source.snapshot()["receipt_count"] == 0
        assert case.book.adapter.sequence == 0
        assert operation["operation_id"] not in case.book.adapter.machine.application_state["operations"]
        assert case.book.adapter.proofs["local-0"].sequence == 2
    finally:
        case.close()


def test_both_new_policies_default_to_legacy_behavior():
    cluster = AssumedLogCluster()
    try:
        relay = cluster.relay("local-0")
        assert relay.proof_on_demand is True
        assert relay.initial_full_proof is False
        assert relay.receipt_proof_on_demand is False
        assert relay.snapshot()["initial_full_proof"] is False
        assert relay.snapshot()["receipt_proof_on_demand"] is False
    finally:
        cluster.close()


@pytest.mark.parametrize("demand,initial,expected_full_reads", [(False, True, 1),
    (True, False, 0), (True, True, 1)])
def test_first_full_can_pay_redundant_proof_on_already_warm_parent(
        tmp_path, demand, initial, expected_full_reads):
    case = receiver(tmp_path / "warm.sqlite", demand=demand, initial=initial)
    try:
        case.prepare()
        case.warm_parent()
        before = case.book.adapter.proofs["local-0"].to_dict()
        asyncio.run(case.source._deliver_one())
        requests = case.deliveries()
        assert len(requests) == 1
        assert bool(requests[0]["records"]) is bool(expected_full_reads)
        assert case.source_export_calls == expected_full_reads
        assert case.book.adapter.proofs["local-0"].to_dict() == before
        assert case.source.snapshot()["receipt_count"] == 1
        assert case.source.counters["proof_fallbacks"] == 0
    finally:
        case.close()


@pytest.mark.parametrize("demand,initial,full_requests,full_reads", POLICIES)
def test_three_policies_same_cold_obligation_two_warm_retries_and_exact_receipt(
        tmp_path, demand, initial, full_requests, full_reads):
    case = receiver(tmp_path / "policies.sqlite", demand=demand, initial=initial)
    try:
        operation = case.prepare()
        withhold_parent(case)
        for attempt in range(2):
            asyncio.run(case.source._deliver_one())
            snapshot = case.source.snapshot()
            assert snapshot["pending_exports"] == 1 and snapshot["receipt_count"] == 0
            assert snapshot["retry_schedule"][0]["attempts"] == attempt + 1
            case.cluster.clock.advance()
        case.parent.runtime.submit_intent = case.certified_submit
        asyncio.run(case.source._deliver_one())
        requests = case.deliveries()
        assert [bool(request["records"]) for request in requests] == full_requests
        assert case.source_export_calls == full_reads
        assert case.source.counters["delivery_attempts"] == 3
        assert case.source.counters["proof_fallbacks"] == int(demand and not initial)
        assert case.source.counters["proof_full_attempts"] == (3 if not demand else int(initial))
        assert case.source.counters["proof_initial_full_attempts"] == int(demand and initial)
        assert case.source.counters["proof_records_sent"] == sum(len(r["records"]) for r in requests)
        assert case.source.snapshot()["pending_exports"] == 0
        assert case.source.snapshot()["receipt_count"] == 1
        assert case.book.adapter.machine.application_state["operations"] == {
            operation["operation_id"]: operation}
        assert case.book.adapter.sequence == 1
        assert len(case.fixture.ledger("local-0").snapshot()["receipts"]) == 1
        # Serialized proof work is counted from actual authenticated messages.
        assert sum(len(canonical(r["records"])) for r in requests) > 0
    finally:
        case.close()


def test_durable_retry_survives_restart_without_becoming_remembered_acceptance(tmp_path):
    case = receiver(tmp_path / "restart.sqlite")
    try:
        case.prepare()
        withhold_parent(case)
        asyncio.run(case.source._deliver_one())
        restarted = RelayService(case.source.runtime, case.policy_config, clock=case.cluster.clock)
        restarted._parent_nodes = case.source._parent_nodes
        assert restarted.snapshot()["retry_schedule"][0]["attempts"] == 1
        assert restarted.snapshot()["pending_exports"] == 1
        case.cluster.clock.advance()
        asyncio.run(restarted._deliver_one())
        assert [bool(r["records"]) for r in case.deliveries()] == [True, False]
        assert restarted.counters["proof_probe_attempts"] == 1
        assert restarted.snapshot()["receipt_count"] == 0
        assert restarted.snapshot()["retry_schedule"][0]["attempts"] == 2
        case.parent.runtime.submit_intent = case.certified_submit
        case.cluster.clock.advance()
        asyncio.run(restarted._deliver_one())
        assert restarted.snapshot()["receipt_count"] == 1
        assert restarted.snapshot()["pending_exports"] == 0
        assert case.source_export_calls == 1
    finally:
        case.close()


def test_retry_rotating_to_independent_cold_parent_falls_back_exactly_once(tmp_path):
    case = receiver(tmp_path / "first-parent.sqlite")
    second_book = None
    try:
        case.prepare()
        withhold_parent(case)
        second = case.cluster.relay("regional-0", 1)
        second_book = make_book(tmp_path / "second-parent.sqlite", case.fixture)
        second.runtime.adapter, second.runtime.replica = second_book.adapter, second_book.replica
        original_submit = second.runtime.submit_intent

        async def install(records):
            second_book.install(records)

        async def submit(intent):
            result = await original_submit(intent)
            second_book.install(second.runtime.evidence_records())
            return result

        second.runtime.install_evidence = install
        second.runtime.submit_intent = submit
        peers = (case.parent.runtime.node_id, second.runtime.node_id)
        case.source._parent_nodes = lambda: peers
        asyncio.run(case.source._deliver_one())
        assert "local-0" not in second_book.adapter.proofs
        assert case.source.snapshot()["receipt_count"] == 0
        case.cluster.clock.advance()
        asyncio.run(case.source._deliver_one())
        deliveries = [(node, request) for node, request in case.cluster.requests
                      if request["op"] == "relay_checkpoint"]
        assert [node for node, _ in deliveries] == [peers[0], peers[1], peers[1]]
        assert [bool(r["records"]) for _, r in deliveries] == [True, False, True]
        assert case.source.counters["proof_fallbacks"] == 1
        assert case.source_export_calls == 2
        assert case.source.snapshot()["pending_exports"] == 0
        assert case.source.snapshot()["receipt_count"] == 1
        assert case.book.adapter.sequence == 0
        assert second_book.adapter.sequence == 1
    finally:
        if second_book is not None:
            close_book(second_book)
        case.close()


def test_deleted_retry_row_reconstructs_full_first_attempt_without_losing_obligation(tmp_path):
    case = receiver(tmp_path / "deleted.sqlite")
    try:
        case.prepare()
        withhold_parent(case)
        asyncio.run(case.source._deliver_one())
        connection = case.source.connection
        with connection:
            connection.execute("DELETE FROM stage3_relay_retry")
        restarted = RelayService(case.source.runtime, case.policy_config, clock=case.cluster.clock)
        restarted._parent_nodes = case.source._parent_nodes
        assert restarted.snapshot()["pending_exports"] == 1
        assert restarted.snapshot()["retry_schedule"] == []
        asyncio.run(restarted._deliver_one())
        assert [bool(r["records"]) for r in case.deliveries()] == [True, True]
        assert restarted.counters["proof_initial_full_attempts"] == 1
        assert restarted.snapshot()["pending_exports"] == 1
        assert restarted.snapshot()["receipt_count"] == 0
    finally:
        case.close()


@pytest.mark.parametrize("attack", ["signature", "quorum", "proof_signature"])
def test_cold_and_retry_paths_recheck_crypto_and_never_discharge_forged_obligation(tmp_path, attack):
    case = receiver(tmp_path / "forged.sqlite")
    try:
        case.prepare()
        original_call = case.source.runtime.call_peer
        calls = []

        async def tamper(node, request):
            request = deepcopy(request)
            if attack == "proof_signature":
                if request["records"]:
                    request["records"][0]["certificate"]["signatures"][0]["signature"] = "00" * 64
            elif attack == "signature":
                request["checkpoint"]["signatures"][0]["signature"] = "00" * 64
            else:
                request["checkpoint"]["signatures"] = request["checkpoint"]["signatures"][:1]
            calls.append(request)
            return await original_call(node, request)

        case.source.runtime.call_peer = tamper
        asyncio.run(case.source._deliver_one())
        assert len(calls) == 1 and calls[0]["records"]
        case.cluster.clock.advance()
        asyncio.run(case.source._deliver_one())
        assert len(calls) == 3 and calls[1]["records"] == [] and calls[2]["records"]
        assert case.source.counters["proof_fallbacks"] == 1
        assert case.source.counters["delivery_failures"] == 2
        assert case.source.snapshot()["pending_exports"] == 1
        assert case.source.snapshot()["receipt_count"] == 0
        assert case.book.adapter.sequence == 0
        assert case.book.adapter.machine.application_state["anchors"] == {}
    finally:
        case.close()


@pytest.mark.parametrize("demand,initial", [(False, True), (True, False), (True, True)])
def test_unrelated_signed_parent_order_cannot_discharge_any_policy(tmp_path, demand, initial):
    case = receiver(tmp_path / "unrelated.sqlite", demand=demand, initial=initial)
    try:
        case.prepare()
        unrelated = case.fixture.apply("regional-0", case.fixture.ledger("regional-0").snapshot())
        case.cluster.replies[case.parent.runtime.node_id] = {
            "pending": False, "parent_order": unrelated.to_dict(),
            "records": case.parent.runtime.evidence_records()}
        asyncio.run(case.source._deliver_one())
        assert case.source.snapshot()["pending_exports"] == 1
        assert case.source.snapshot()["receipt_count"] == 0
        assert "does not contain" in case.source.snapshot()["last_error"]
        assert not any(intent["kind"] == "parent_receipt" for intent in case.source.runtime.intents)
    finally:
        case.close()


@pytest.mark.parametrize("failure,expected_retry_calls", [(RPCRejected("reject"), 2),
    (ProtocolRejected("direct rejection"), 2), (TimeoutError("timeout"), 1)])
def test_first_full_rejection_is_not_duplicated_and_only_explicit_retry_reject_gets_fallback(
        tmp_path, failure, expected_retry_calls):
    case = receiver(tmp_path / "reject.sqlite")
    try:
        case.prepare()
        calls = []

        async def reject(node, request):
            calls.append(deepcopy(request))
            raise failure

        case.source.runtime.call_peer = reject
        asyncio.run(case.source._deliver_one())
        assert len(calls) == 1 and calls[0]["records"]
        case.cluster.clock.advance()
        asyncio.run(case.source._deliver_one())
        assert len(calls) == 1 + expected_retry_calls
        assert calls[1]["records"] == []
        if expected_retry_calls == 2:
            assert calls[2]["records"]
        assert case.source_export_calls == expected_retry_calls
        assert case.source.snapshot()["pending_exports"] == 1
        assert case.source.snapshot()["receipt_count"] == 0
        assert case.source.snapshot()["retry_schedule"][0]["attempts"] == 2
    finally:
        case.close()


@pytest.mark.parametrize("answer", [[], {}, {"pending": False}, {"pending": True}])
def test_malformed_or_pending_response_cannot_force_extra_full_send_or_receipt(tmp_path, answer):
    case = receiver(tmp_path / "response.sqlite")
    try:
        case.prepare()
        calls = []

        async def fabricated(node, request):
            calls.append(deepcopy(request))
            return answer

        case.source.runtime.call_peer = fabricated
        for _ in range(2):
            asyncio.run(case.source._deliver_one())
            case.cluster.clock.advance()
        assert [bool(r["records"]) for r in calls] == [True, False]
        assert case.source_export_calls == 1
        assert case.source.counters["proof_fallbacks"] == 0
        assert case.source.snapshot()["pending_exports"] == 1
        assert case.source.snapshot()["receipt_count"] == 0
    finally:
        case.close()


@pytest.mark.parametrize("value", [0, 1, "yes", None, [], {}])
def test_initial_full_policy_requires_actual_boolean(value):
    cluster = AssumedLogCluster()
    try:
        with pytest.raises(ValueError, match="relay bounds"):
            RelayService(cluster.relay("local-0").runtime,
                {**cluster.config, "stage3": {"relay_initial_full_proof": value}})
    finally:
        cluster.close()


@pytest.mark.parametrize("receipt", [False, True])
@pytest.mark.parametrize("warm", [False, True])
def test_response_policy_uses_only_verified_exact_parent_order_or_imports_full_prefix(
        tmp_path, receipt, warm):
    case = receiver(tmp_path / "parent.sqlite", initial=False, receipt=receipt)
    source_book = None
    try:
        operation = case.prepare()
        source_book, imports = independently_replayed_source(case, tmp_path / "source.sqlite")
        answer = certified_parent_reply(case)
        if warm:
            source_book.install(answer["records"])
        else:
            assert "regional-0" not in source_book.adapter.proofs
        case.cluster.replies[case.parent.runtime.node_id] = answer
        asyncio.run(case.source._deliver_one())
        skip = receipt and warm
        assert len(imports) == int(not skip)
        assert case.source.counters["receipt_proof_skips"] == int(skip)
        assert case.source.counters["receipt_proof_imports"] == int(not skip)
        assert case.source.snapshot()["pending_exports"] == 0
        assert case.source.snapshot()["receipt_count"] == 1
        assert source_book.adapter.machine.application_state["operations"] == {operation["operation_id"]: operation}
        assert source_book.adapter.machine.application_state["receipts"] == case.fixture.ledger("local-0").snapshot()["receipts"]
    finally:
        if source_book is not None:
            close_book(source_book)
        case.close()


@pytest.mark.parametrize("extra", [[{"invalid": "unprocessed"}], None, "unused malformed attachment"])
def test_known_exact_receipt_with_uncertain_attachments_uses_full_legacy_import(tmp_path, extra):
    case = receiver(tmp_path / "known-parent.sqlite", initial=False, receipt=True)
    source_book = None
    try:
        case.prepare()
        source_book, imports = independently_replayed_source(case, tmp_path / "known-source.sqlite")
        answer = certified_parent_reply(case)
        source_book.install(answer["records"])
        before = source_book.export()
        answer["records"] = extra
        case.cluster.replies[case.parent.runtime.node_id] = answer
        asyncio.run(case.source._deliver_one())
        assert imports == [extra]
        assert case.source.counters["receipt_proof_skips"] == 0
        assert case.source.snapshot()["pending_exports"] == 1
        assert case.source.snapshot()["receipt_count"] == 0
        assert source_book.export() == before
    finally:
        if source_book is not None:
            close_book(source_book)
        case.close()


@pytest.mark.parametrize("attack", ["signature", "quorum", "wrong_anchor", "malformed"])
def test_warm_response_shortcut_cannot_accept_forged_or_unrelated_receipt(tmp_path, attack):
    case = receiver(tmp_path / "forged-parent.sqlite", receipt=True)
    source_book = None
    try:
        case.prepare()
        source_book, imports = independently_replayed_source(case, tmp_path / "forged-source.sqlite")
        if attack == "wrong_anchor":
            unrelated = case.fixture.apply("regional-0", case.fixture.ledger("regional-0").snapshot())
        answer = certified_parent_reply(case)
        source_book.install(answer["records"])
        if attack == "signature":
            answer["parent_order"]["signatures"][0]["signature"] = "00" * 64
        elif attack == "quorum":
            answer["parent_order"]["signatures"] = answer["parent_order"]["signatures"][:1]
        elif attack == "wrong_anchor":
            # This genuine, independently verified older APPLY has no anchor.
            answer["parent_order"] = unrelated.to_dict()
        else:
            answer["parent_order"] = {"invalid": True}
        case.cluster.replies[case.parent.runtime.node_id] = answer
        asyncio.run(case.source._deliver_one())
        assert len(imports) == 1
        assert case.source.counters["receipt_proof_skips"] == 0
        assert case.source.snapshot()["pending_exports"] == 1
        assert case.source.snapshot()["receipt_count"] == 0
        assert not any(intent["kind"] == "parent_receipt" for intent in case.source.runtime.intents)
    finally:
        if source_book is not None:
            close_book(source_book)
        case.close()


def test_known_content_with_valid_alternate_quorum_is_reverified_and_accepted(tmp_path):
    case = receiver(tmp_path / "alternate-parent.sqlite", receipt=True)
    source_book = None
    try:
        case.prepare()
        source_book, imports = independently_replayed_source(case, tmp_path / "alternate-source.sqlite")
        answer = certified_parent_reply(case)
        source_book.install(answer["records"])
        original = Certificate.from_dict(answer["parent_order"])
        alternate = fixture_certificate("ORDER", original.body, case.fixture.genesis["regional-0"],
            case.fixture.keys, signers=case.fixture.nodes["regional-0"][1:4])
        assert alternate.digest == original.digest
        assert alternate.to_dict() != original.to_dict()
        answer["parent_order"] = alternate.to_dict()
        case.cluster.replies[case.parent.runtime.node_id] = answer
        asyncio.run(case.source._deliver_one())
        assert imports == []
        assert case.source.counters["receipt_proof_skips"] == 1
        assert case.source.snapshot()["receipt_count"] == 1
        receipt = next(iter(case.source._ledger().snapshot()["receipts"].values()))
        assert receipt["parent_certificate"] == alternate.to_dict()
    finally:
        if source_book is not None:
            close_book(source_book)
        case.close()


@pytest.mark.parametrize("chain", ["local-0", "regional-0", "global-0"])
@pytest.mark.parametrize("forged", [False, True])
def test_known_receipt_preserves_advancing_own_or_foreign_order_and_rejects_invalid_signature(
        tmp_path, chain, forged):
    case = receiver(tmp_path / "tail-parent.sqlite", initial=False, receipt=True)
    source_book = None
    try:
        case.prepare()
        source_book, imports = independently_replayed_source(case, tmp_path / "tail-source.sqlite")
        if chain == "global-0":
            case.fixture.apply(chain, case.fixture.ledger(chain).snapshot())
        answer = certified_parent_reply(case)
        source_book.install(answer["records"])
        before_sequence = source_book.adapter.proofs[chain].sequence
        if chain == "local-0":
            operation = case.cluster.append("later-original", owner_seed=56)
            later = Certificate.from_dict(case.fixture.orders[-1]["certificate"])
            requests = source_book.replica.propose(later.body["command"])
            assert requests  # Own REQUEST is synchronously handled by _emit.
            assert source_book.replica.status()["pending"]
        else:
            later = case.fixture.apply(chain, case.fixture.ledger(chain).snapshot())
        later_row = {"chain": chain, "certificate": later.to_dict()}
        answer["records"] = case.parent.runtime.evidence_records()
        assert answer["records"][-1] == later_row
        if forged:
            answer["records"][-1]["certificate"]["signatures"][0]["signature"] = "00" * 64
        submitted = []

        async def admitted_only(intent):
            submitted.append(deepcopy(intent))
            return {"pending": True}

        case.source.runtime.submit_intent = admitted_only
        case.cluster.replies[case.parent.runtime.node_id] = answer
        asyncio.run(case.source._deliver_one())
        assert imports == [[answer["records"][-1]]]
        assert case.source.counters["receipt_proof_records_skipped"] == len(answer["records"]) - 1
        assert case.source.counters["receipt_proof_advancing_records"] == 1
        assert source_book.adapter.proofs[chain].sequence == before_sequence + int(not forged)
        if forged:
            assert submitted == []
            assert case.source.counters["delivery_failures"] == 1
        else:
            assert submitted[0]["kind"] == "parent_receipt"
        if chain == "local-0":
            state = source_book.adapter.machine.application_state
            assert (operation["operation_id"] in state["operations"]) is (not forged)
            assert source_book.replica.status()["pending"] is forged
        # A verified new prefix and an admitted receipt intent still cannot
        # discharge the original without the source receipt APPLY.
        assert case.source.snapshot()["pending_exports"] == 1
        assert case.source.snapshot()["receipt_count"] == 0
    finally:
        if source_book is not None:
            close_book(source_book)
        case.close()


def test_mixed_advancing_tail_keeps_original_dependency_order_and_duplicate_work(tmp_path):
    case = receiver(tmp_path / "mixed-parent.sqlite", receipt=True)
    source_book = None
    try:
        case.prepare()
        source_book, imports = independently_replayed_source(case, tmp_path / "mixed-source.sqlite")
        answer = certified_parent_reply(case)
        source_book.install(answer["records"])
        first = case.fixture.apply("local-0", case.fixture.ledger("local-0").snapshot())
        second = case.fixture.apply("regional-0", case.fixture.ledger("regional-0").snapshot())
        own_row = {"chain": "local-0", "certificate": first.to_dict()}
        parent_row = {"chain": "regional-0", "certificate": second.to_dict()}
        answer["records"] += [own_row, parent_row, deepcopy(own_row)]

        async def admitted_only(intent):
            return {"pending": True}

        case.source.runtime.submit_intent = admitted_only
        case.cluster.replies[case.parent.runtime.node_id] = answer
        asyncio.run(case.source._deliver_one())
        assert imports == [[own_row, parent_row, own_row]]
        assert source_book.adapter.sequence == first.body["sequence"]
        assert source_book.adapter.proofs["regional-0"].sequence == second.body["sequence"]
        assert case.source.counters["receipt_proof_advancing_records"] == 3
        assert case.source.snapshot()["pending_exports"] == 1
        assert case.source.snapshot()["receipt_count"] == 0
    finally:
        if source_book is not None:
            close_book(source_book)
        case.close()


@pytest.mark.parametrize("valid_alternate", [False, True])
def test_nonexact_historical_certificate_uses_complete_legacy_crypto_checks(tmp_path, valid_alternate):
    case = receiver(tmp_path / "historical-parent.sqlite", receipt=True)
    source_book = None
    try:
        case.prepare()
        source_book, imports = independently_replayed_source(case, tmp_path / "historical-source.sqlite")
        answer = certified_parent_reply(case)
        source_book.install(answer["records"])
        first = Certificate.from_dict(answer["records"][0]["certificate"])
        if valid_alternate:
            alternate = fixture_certificate("ORDER", first.body, case.fixture.genesis["local-0"],
                case.fixture.keys, signers=case.fixture.nodes["local-0"][1:4])
            assert alternate.digest == first.digest
            answer["records"][0]["certificate"] = alternate.to_dict()
        else:
            answer["records"][0]["certificate"]["signatures"][0]["signature"] = "00" * 64
        case.cluster.replies[case.parent.runtime.node_id] = answer
        asyncio.run(case.source._deliver_one())
        assert imports == [answer["records"]]
        assert case.source.counters["receipt_proof_records_skipped"] == 0
        assert case.source.counters["receipt_proof_skips"] == 0
        assert case.source.snapshot()["receipt_count"] == int(valid_alternate)
        assert case.source.snapshot()["pending_exports"] == int(not valid_alternate)
    finally:
        if source_book is not None:
            close_book(source_book)
        case.close()


@pytest.mark.parametrize("suffix", ["malformed", "forged_historical"])
def test_uncertain_suffix_falls_back_whole_batch_preserving_valid_advancing_prefix(tmp_path, suffix):
    case = receiver(tmp_path / "suffix-parent.sqlite", receipt=True)
    source_book = None
    try:
        case.prepare()
        source_book, imports = independently_replayed_source(case, tmp_path / "suffix-source.sqlite")
        answer = certified_parent_reply(case)
        source_book.install(answer["records"])
        operation = case.cluster.append("surviving-prefix", owner_seed=57)
        advancing = deepcopy(case.fixture.orders[-1])
        answer["records"].append({"chain": advancing["chain"], "certificate": advancing["certificate"]})
        if suffix == "malformed":
            bad = {"invalid": True}
        else:
            bad = deepcopy(answer["records"][0])
            bad["certificate"]["signatures"][0]["signature"] = "00" * 64
        answer["records"].append(bad)
        case.cluster.replies[case.parent.runtime.node_id] = answer
        asyncio.run(case.source._deliver_one())
        assert imports == [answer["records"]]
        assert source_book.adapter.sequence == advancing["certificate"]["body"]["sequence"]
        assert operation["operation_id"] in source_book.adapter.machine.application_state["operations"]
        assert case.source.counters["receipt_proof_records_skipped"] == 0
        assert case.source.counters["delivery_failures"] == 1
        assert case.source.snapshot()["pending_exports"] == 1
        assert case.source.snapshot()["receipt_count"] == 0
        assert not any(intent["kind"] == "parent_receipt" for intent in case.source.runtime.intents)
    finally:
        if source_book is not None:
            close_book(source_book)
        case.close()


@pytest.mark.parametrize("changed_epoch", [False, 0.0])
def test_python_equal_but_json_distinct_historical_metadata_is_not_an_exact_copy(tmp_path, changed_epoch):
    case = receiver(tmp_path / "type-parent.sqlite", receipt=True)
    source_book = None
    try:
        case.prepare()
        source_book, imports = independently_replayed_source(case, tmp_path / "type-source.sqlite")
        answer = certified_parent_reply(case)
        source_book.install(answer["records"])
        original = deepcopy(answer["records"][0])
        answer["records"][0]["certificate"]["body"]["epoch"] = changed_epoch
        assert answer["records"][0] == original
        assert canonical(answer["records"][0]) != canonical(original)
        case.cluster.replies[case.parent.runtime.node_id] = answer
        asyncio.run(case.source._deliver_one())
        assert imports == [answer["records"]]
        assert case.source.counters["receipt_proof_records_skipped"] == 0
        assert case.source.snapshot()["pending_exports"] == 1
        assert case.source.snapshot()["receipt_count"] == 0
        assert case.source.counters["delivery_failures"] == 1
    finally:
        if source_book is not None:
            close_book(source_book)
        case.close()


def test_response_verified_prefix_survives_restart_but_rpc_ack_still_needs_source_apply(tmp_path):
    case = receiver(tmp_path / "restart-parent.sqlite", receipt=True)
    source_book = None
    try:
        case.prepare()
        source_path = tmp_path / "restart-source.sqlite"
        source_book, imports = independently_replayed_source(case, source_path)
        answer = certified_parent_reply(case)
        source_book.install(answer["records"])
        runtime = case.source.runtime

        async def admitted_only(intent):
            assert intent["kind"] == "parent_receipt"
            return {"pending": True}

        runtime.submit_intent = admitted_only
        case.cluster.replies[case.parent.runtime.node_id] = answer
        asyncio.run(case.source._deliver_one())
        assert imports == []
        assert case.source.snapshot()["pending_exports"] == 1
        assert case.source.snapshot()["receipt_count"] == 0
        assert case.source.snapshot()["retry_schedule"][0]["attempts"] == 1
        close_book(source_book)
        source_book = make_book(source_path, case.fixture, chain="local-0")
        runtime.adapter, runtime.replica, runtime.proof_journal = source_book.adapter, source_book.replica, source_book.journal
        restarted = RelayService(runtime, case.policy_config, clock=case.cluster.clock)
        restarted._parent_nodes = case.source._parent_nodes
        assert restarted.snapshot()["pending_exports"] == 1
        assert restarted.snapshot()["retry_schedule"][0]["attempts"] == 1
        case.cluster.clock.advance()
        asyncio.run(restarted._deliver_one())
        assert restarted.counters["receipt_proof_skips"] == 1
        assert restarted.snapshot()["pending_exports"] == 1
        assert restarted.snapshot()["receipt_count"] == 0
    finally:
        if source_book is not None:
            close_book(source_book)
        case.close()


@pytest.mark.parametrize("value", [0, 1, "yes", None, [], {}])
def test_receipt_proof_policy_requires_actual_boolean(value):
    cluster = AssumedLogCluster()
    try:
        with pytest.raises(ValueError, match="relay bounds"):
            RelayService(cluster.relay("local-0").runtime,
                {**cluster.config, "stage3": {"relay_receipt_proof_on_demand": value}})
    finally:
        cluster.close()
