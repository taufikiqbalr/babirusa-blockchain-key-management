"""Adversarial coordinator checks; fixtures are assumed certified test logs.

These tests do not turn fixture signatures into distributed-consensus evidence.
Actual-process authority and conservation are checked by the Stage 4 workflow
and the independent saved-journal auditor.
"""
import asyncio
from copy import deepcopy
import json
import time

import pytest

from abobft.common import (Certificate, Configuration, ProtocolRejected, canonical,
                           digest, fixture_certificate, sign_vote)
from abobft.harness import FixtureHierarchy
from abobft.keys import KeyOwner
from abobft.stage4.controller import AdaptiveController
from abobft.stage4.audit import audit_search_result, _audit_service_observations
from abobft.stage4.selection import optimize


def controller_fixture(tmp_path, *, rpc=None, settings=None, fixture=None):
    fixture = fixture or FixtureHierarchy(seed=202610310401)
    config = {
        "registry": fixture.registry,
        "genesis_by_chain": {chain: genesis.to_dict() for chain, genesis in fixture.genesis.items()},
        "initial_states": {chain: history.machine.application_state
                           for chain, history in fixture.histories.items()},
        "parents": fixture.parents,
        "addresses_by_chain": {chain: {node: ["127.0.0.1", 0] for node in nodes}
                               for chain, nodes in fixture.nodes.items()},
        "global_addresses": {node: ["127.0.0.1", 0]
                             for nodes in fixture.nodes.values() for node in nodes},
        "stage4": {"readiness_timeout_ms": 10000, **(settings or {})},
    }
    return fixture, config, AdaptiveController(config, tmp_path / "controller.sqlite", rpc=rpc)


def persist_decision(controller, fixture, candidate, *, transition="test-transition",
                     status="preparing", created_ms=None):
    active = fixture.genesis["local-0"]
    created_ms = time.time()*1000 if created_ms is None else created_ms
    search = {"candidate": candidate.to_dict()}
    cursor = controller.connection.execute(
        "INSERT INTO stage4_decisions(chain,active,snapshot,policy,search,acceptance,"
        "transition_id,status,created_ms,updated_ms,last_error) VALUES(?,?,?,?,?,?,?,?,?,?,?)",
        ("local-0", canonical(active.to_dict()).decode(), "{}", "{}", canonical(search).decode(),
         "{}", transition, status, created_ms, created_ms, ""))
    controller.connection.commit()
    return (cursor.lastrowid, "local-0", canonical(active.to_dict()).decode(),
            canonical(search).decode(), transition, status, created_ms)


def prepared_fixture(tmp_path, *, rpc=None, settings=None):
    fixture, config, controller = controller_fixture(tmp_path, rpc=rpc, settings=settings)
    candidate = fixture.candidate("local-0")
    preparation = fixture.prepare("local-0", candidate, "test-transition")
    controller.evidence.install([{"chain": "local-0", "certificate": preparation.to_dict()}])
    row = persist_decision(controller, fixture, candidate)
    return fixture, config, controller, candidate, row


def test_forged_certified_prefix_cannot_advance_controller_state(tmp_path):
    fixture, _, controller = controller_fixture(tmp_path)
    try:
        before = controller.evidence.histories["local-0"].to_dict()
        cert = fixture.apply("local-0", fixture.ledger("local-0").snapshot())
        forged = cert.to_dict()
        forged["signatures"] = forged["signatures"][:2]
        with pytest.raises(ProtocolRejected):
            controller.evidence.install([{"chain": "local-0", "certificate": forged}])
        assert controller.evidence.histories["local-0"].to_dict() == before
        assert controller.connection.execute("SELECT COUNT(*) FROM stage4_evidence").fetchone()[0] == 0
    finally:
        controller.close()


@pytest.mark.parametrize("sequence", [0, -1, True, "1", None])
def test_unsigned_malformed_prefix_is_rejected_without_crashing_controller(tmp_path, sequence):
    fixture, _, controller = controller_fixture(tmp_path)
    try:
        history = controller.evidence.histories["local-0"]
        body = history.machine.order_content({"type": "APPLY", "state": history.machine.application_state})
        body["sequence"] = sequence
        malicious = Certificate("ORDER", canonical(body).decode(), ()).to_dict()
        with pytest.raises(ProtocolRejected):
            controller.evidence.install([{"chain": "local-0", "certificate": malicious}])
        assert history.sequence == 0
        assert controller.connection.execute("SELECT COUNT(*) FROM stage4_evidence").fetchone()[0] == 0
    finally:
        controller.close()


def test_peer_status_cannot_install_an_optimizer_proposal(tmp_path):
    async def scenario():
        calls = []
        async def liar(peer, request):
            calls.append(request["op"])
            return {"records": [], "cursor": 0, "total": 0}
        fixture, _, controller = controller_fixture(tmp_path, rpc=liar)
        try:
            await controller.refresh()
            assert calls and set(calls) == {"evidence"}
            assert all(history.sequence == 0 for history in controller.evidence.histories.values())
            assert controller.evidence.histories["local-0"].active == fixture.genesis["local-0"]
        finally:
            controller.close()
    asyncio.run(scenario())


@pytest.mark.parametrize("attack", ["partial", "wrong_snapshot", "duplicate_identity"])
def test_partial_or_mismatched_incoming_readiness_never_activates(tmp_path, attack):
    async def scenario():
        fixture, _, controller, candidate, row = prepared_fixture(tmp_path)
        calls = []
        body = controller.evidence.histories["local-0"].machine.ready_content()
        async def responders(peer, request):
            calls.append((peer, request["op"]))
            if request["op"] != "ready":
                raise AssertionError("subquorum readiness must not submit a control intent")
            if attack == "partial" and peer in candidate.members[2:]:
                raise ConnectionError("declared missing incoming responder")
            offered = deepcopy(body)
            if attack == "wrong_snapshot":
                offered["snapshot"] = "0"*64
            signer = candidate.members[0] if attack == "duplicate_identity" else peer
            return {"body": offered,
                    "vote": sign_vote("READY", offered, signer, fixture.keys[signer]).to_dict()}
        controller.rpc_override = responders
        try:
            await controller.resume_transition(row)
            history = controller.evidence.histories["local-0"]
            assert history.active == fixture.genesis["local-0"]
            assert history.machine.phase == "PREPARING"
            assert history.sequence == 1
            state = controller.connection.execute("SELECT status FROM stage4_decisions WHERE id=?", (row[0],)).fetchone()[0]
            assert state == "preparing"
            assert {op for _, op in calls} == {"ready"}
            event = controller.connection.execute("SELECT payload FROM stage4_events WHERE kind='readiness_pending'").fetchone()
            assert json.loads(event[0])["valid_votes"] < candidate.quorum
        finally:
            controller.close()
    asyncio.run(scenario())


def test_full_readiness_and_queue_ack_are_not_activation_authority(tmp_path):
    async def scenario():
        fixture, _, controller, candidate, row = prepared_fixture(tmp_path)
        history = controller.evidence.histories["local-0"]
        requests = []
        async def honest(peer, request):
            if request["op"] == "ready":
                body = history.machine.ready_content()
                return {"body": body,
                        "vote": sign_vote("READY", body, peer, fixture.keys[peer]).to_dict()}
            if request["op"] == "status":
                return {"configuration": history.active.digest, "sequence": history.sequence}
            if request["op"] == "intent":
                requests.append(request["intent"]["command"])
                return {"status": "queued", "finalized": False}
            raise AssertionError(request)
        controller.rpc_override = honest
        try:
            await controller.resume_transition(row)
            assert len(requests) == 1 and requests[0]["type"] == "ACTIVATE"
            assert controller.connection.execute("SELECT status FROM stage4_decisions WHERE id=?", (row[0],)).fetchone()[0] == "activating"
            assert history.active.epoch == 0 and history.machine.phase == "PREPARING"
            ready = Certificate.from_dict(requests[0]["ready"])
            activation = fixture.activate("local-0", ready)
            controller.evidence.install([{"chain": "local-0", "certificate": activation.to_dict()}])
            current = (*row[:5], "activating", row[6])
            await controller.resume_transition(current)
            assert history.active == candidate
            assert controller.connection.execute("SELECT status FROM stage4_decisions WHERE id=?", (row[0],)).fetchone()[0] == "activated"
        finally:
            controller.close()
    asyncio.run(scenario())


def test_stale_selected_configuration_is_superseded_without_rpc(tmp_path):
    async def scenario():
        fixture, _, controller = controller_fixture(tmp_path)
        stale = fixture.candidate("local-0", offset=8)
        row = persist_decision(controller, fixture, stale, transition="stale-plan", status="planned")
        prep = fixture.prepare("local-0", transition_id="other-plan")
        activate = fixture.activate("local-0", fixture.ready("local-0"))
        controller.evidence.install([{"chain": "local-0", "certificate": cert.to_dict()}
                                     for cert in (prep, activate)])
        async def forbidden(*args):
            raise AssertionError("stale configuration must not contact a control endpoint")
        controller.rpc_override = forbidden
        try:
            await controller.resume_transition(row)
            assert controller.connection.execute("SELECT status FROM stage4_decisions WHERE id=?", (row[0],)).fetchone()[0] == "superseded"
            assert controller.evidence.histories["local-0"].active.epoch == 1
        finally:
            controller.close()
    asyncio.run(scenario())


def test_controller_restart_reconstructs_preparation_and_cannot_timeout_rollback(tmp_path):
    async def scenario():
        fixture, config, original, candidate, row = prepared_fixture(tmp_path,
            settings={"readiness_timeout_ms": 0})
        original.close()
        controls = []
        async def unavailable(peer, request):
            if request["op"] == "ready":
                raise ConnectionError("all incoming replicas unavailable")
            if request["op"] == "status":
                return {"configuration": fixture.genesis["local-0"].digest, "sequence": 1}
            if request["op"] == "intent":
                controls.append(request["intent"]["command"])
                return {"status": "queued", "finalized": False}
            raise AssertionError(request)
        recovered = AdaptiveController(config, tmp_path / "controller.sqlite", rpc=unavailable)
        try:
            assert recovered.evidence.histories["local-0"].machine.pending_transition["candidate"] == candidate.to_dict()
            await recovered.resume_transition(row)
            assert controls == [{"type": "ABORT", "transition_id": "test-transition"}]
            assert recovered.evidence.histories["local-0"].machine.phase == "PREPARING"
            assert recovered.evidence.histories["local-0"].active.epoch == 0
            assert recovered.connection.execute("SELECT status FROM stage4_decisions WHERE id=?", (row[0],)).fetchone()[0] == "aborting"
        finally:
            recovered.close()
    asyncio.run(scenario())


@pytest.mark.parametrize("resolution", ["activating", "aborting"])
def test_admitted_resolution_remains_stable_after_controller_restart(tmp_path, resolution):
    async def scenario():
        fixture, config, original, candidate, row = prepared_fixture(tmp_path,
            settings={"readiness_timeout_ms": 0})
        body = original.evidence.histories["local-0"].machine.ready_content()
        ready = fixture_certificate("READY", body, candidate, fixture.keys)
        if resolution == "activating":
            original._event(row[0], "incoming_readiness", ready.to_dict())
        original._update(row[0], resolution)
        original.close()
        requests = []
        async def old_quorum(peer, request):
            if request["op"] == "ready":
                raise AssertionError("chosen resolution must not be reopened by late READY outcomes")
            if request["op"] == "status":
                return {"configuration": fixture.genesis["local-0"].digest, "sequence": 1}
            if request["op"] == "intent":
                requests.append(request["intent"]["command"])
                return {"status": "queued", "finalized": False}
            raise AssertionError(request)
        recovered = AdaptiveController(config, tmp_path / "controller.sqlite", rpc=old_quorum)
        try:
            await recovered.resume_transition((*row[:5], resolution, row[6]))
            assert len(requests) == 1
            assert requests[0]["type"] == ("ACTIVATE" if resolution == "activating" else "ABORT")
            assert recovered.evidence.histories["local-0"].machine.phase == "PREPARING"
            assert recovered.evidence.histories["local-0"].active.epoch == 0
        finally:
            recovered.close()
    asyncio.run(scenario())


def test_zero_search_budget_has_one_paid_retention_assessment_and_no_transition(tmp_path):
    async def scenario():
        fixture, _, controller = controller_fixture(tmp_path,
            settings={"fixed_budget": 0, "minimum_residence_ms": 0})
        async def unchanged_evidence():
            return None
        async def observation(chain):
            return {"chain": chain, "observed_at_ms": time.time()*1000,
                "nodes": [{"node": node, "domain": index % 4, "available": True,
                           "rtt_ms": 10, "failure_rate": 0, "observations": 1}
                          for index, node in enumerate(fixture.nodes[chain])],
                "parent": {"available": True, "rtt_ms": 20, "pending_originals": 0},
                "pending_originals": 1, "offered_operations": 1, "oldest_age_ms": 0,
                "state_bytes": 1000, "ledger_available": True}
        controller.refresh = unchanged_evidence
        controller.monitor.collect = observation
        try:
            await controller.tick()
            rows = controller.connection.execute("SELECT policy,search,status FROM stage4_decisions").fetchall()
            assert len(rows) == 3
            for encoded_policy, encoded_search, status in rows:
                policy, search = json.loads(encoded_policy), json.loads(encoded_search)
                assert policy["requested_search_budget"] == 0
                assert policy["budget"] == 1
                assert search["method"] == "retain" and search["evaluations"] == 1
                assert search["changed"] is False and search["installed"] is False
                assert status == "retained"
            assert all(history.sequence == 0 for history in controller.evidence.histories.values())
        finally:
            controller.close()
    asyncio.run(scenario())


def test_no_old_quorum_keeps_abort_stalled_instead_of_restoring_active_state(tmp_path):
    async def scenario():
        fixture, _, controller, _, row = prepared_fixture(tmp_path,
            settings={"readiness_timeout_ms": 0})
        async def no_quorum(peer, request):
            raise ConnectionError("declared unavailable authorizing quorum")
        controller.rpc_override = no_quorum
        try:
            with pytest.raises(ProtocolRejected, match="no responsive member"):
                await controller.resume_transition(row)
            assert controller.evidence.histories["local-0"].machine.phase == "PREPARING"
            assert controller.evidence.histories["local-0"].active == fixture.genesis["local-0"]
            assert controller.connection.execute("SELECT status FROM stage4_decisions WHERE id=?", (row[0],)).fetchone()[0] == "aborting"
        finally:
            controller.close()
    asyncio.run(scenario())


def paid_fixture(method="babirusa"):
    active = Configuration("local-0", 0, ("n0", "n1", "n2", "n3"), "n0")
    snapshot = {"chain": "local-0", "observed_at_ms": 10000,
        "nodes": [{"node": f"n{i}", "domain": i % 4, "available": True,
                   "rtt_ms": (70 if i < 4 else 8)+i, "failure_rate": .03} for i in range(8)],
        "parent": {"available": True, "rtt_ms": 30, "pending_originals": 20},
        "pending_originals": 20, "offered_operations": 30,
        "oldest_age_ms": 40, "state_bytes": 4096}
    policy = {"budget": 40}
    search = optimize(snapshot, active, policy, 552, method)
    return search, snapshot, active, policy


@pytest.mark.parametrize("method", ["babirusa", "greedy", "local", "retain"])
def test_independent_paid_audit_does_not_call_search_or_its_forecast(monkeypatch, method):
    search, snapshot, active, policy = paid_fixture(method)
    def forbidden(*args, **kwargs):
        raise AssertionError("independent auditor must not reuse search/forecast implementation")
    monkeypatch.setattr("abobft.stage4.selection.optimize", forbidden)
    monkeypatch.setattr("abobft.stage4.selection.forecast", forbidden)
    summary = audit_search_result(search, snapshot, active, policy)
    assert summary["evaluations"] == search["evaluations"]
    assert summary["distinct_paid_choices"]+summary["repeated_paid_evaluations"] == search["evaluations"]
    if method == "babirusa":
        assert summary["family_donation_calls"] > 0
        assert summary["effective_retained_family_transfers"] > 0


@pytest.mark.parametrize("attack", ["future_parent", "fake_transfer", "fake_credit",
    "free_cpu", "hidden_call", "false_objective", "unpaid_selection"])
def test_independent_audit_rejects_mutated_family_and_accounting_evidence(attack):
    search, snapshot, active, policy = paid_fixture()
    donation = next(row for row in search["evaluation_log"] if row["operator"] == "family_donation")
    if attack == "future_parent":
        donation["parent_call_ids"][1] = donation["call_id"]
    elif attack == "fake_transfer":
        donation["donated_nodes"] = ["not-a-paid-donor-member"]
    elif attack == "fake_credit":
        donation["operator_credit_after"] += 1
    elif attack == "free_cpu":
        search["cpu_ms"] = 0
    elif attack == "hidden_call":
        search["evaluations"] -= 1
    elif attack == "false_objective":
        search["evaluation_log"][0]["forecast"]["local_work_orders"] -= 1
    else:
        search["selected_call_id"] = len(search["evaluation_log"])
    with pytest.raises(ProtocolRejected):
        audit_search_result(search, snapshot, active, policy)


def test_independent_audit_checks_per_original_ages_instead_of_reusing_oldest():
    _, snapshot, active, policy = paid_fixture()
    snapshot["pending_operation_ids"] = [f"operation-{index:02}" for index in range(20)]
    snapshot["pending_ages_ms"] = [index*100. for index in range(20)]
    snapshot["oldest_age_ms"] = 1900.
    search = optimize(snapshot, active, policy, 552)
    summary = audit_search_result(search, snapshot, active, policy)
    assert summary["evaluations"] == 40
    assert search["forecast"]["deadline_age_scope"] == "one_observed_age_per_original_common_batch_completion"
    snapshot["pending_ages_ms"].pop()
    with pytest.raises(ProtocolRejected, match="one age per"):
        audit_search_result(search, snapshot, active, policy)


def service_fixture(tmp_path):
    fixture, config, controller = controller_fixture(tmp_path)
    controller.close()
    operation = KeyOwner(202610310411, "local-0", 0).operation("observed-original", 10000.)
    local = fixture.append_operations("local-0", [operation])
    checkpoint = fixture.checkpoint("local-0", local)
    fixture.queue(checkpoint)
    regional = fixture.deliver(checkpoint)
    checkpoint = fixture.checkpoint("regional-0", regional)
    fixture.queue(checkpoint)
    root = fixture.deliver(checkpoint)
    events = []
    for index, (chain, cert) in enumerate((("local-0", local), ("regional-0", regional), ("global-0", root))):
        events.append({"chain": chain, "operation_id": operation["operation_id"],
            "operation_digest": digest(operation), "issued_ms": operation["issued_ms"],
            "observed_at_ms": 11000.+index*1000, "observing_node": fixture.nodes[chain][1],
            "verified_sequence_upper_bound": cert.body["sequence"], "observed_head": cert.digest,
            "interpretation": "first successful driver poll; upper bound on visibility"})
    return {"original_operations": [operation], "orders": fixture.orders,
            "service_observations": events}, config


def test_polling_visibility_audit_links_each_original_to_actual_certified_prefix(tmp_path):
    case, config = service_fixture(tmp_path)
    report = _audit_service_observations(case, config)
    assert report["service_observation_count"] == 3
    assert report["service_observation_latency_upper_bounds_ms"]["global-0"]["mean"] == 3000.


@pytest.mark.parametrize("attack", ["wrong_head", "unfinalized_prefix", "changed_payload",
                                  "duplicate_cohort", "missing_cohort", "future_issue"])
def test_polling_visibility_audit_rejects_changed_or_incomplete_observations(tmp_path, attack):
    case, config = service_fixture(tmp_path)
    event = case["service_observations"][0]
    if attack == "wrong_head":
        event["observed_head"] = "0"*64
    elif attack == "unfinalized_prefix":
        event["verified_sequence_upper_bound"] = 9999
    elif attack == "changed_payload":
        event["operation_digest"] = "0"*64
    elif attack == "duplicate_cohort":
        case["service_observations"].append(deepcopy(event))
    elif attack == "missing_cohort":
        case["service_observations"].pop()
    else:
        event["observed_at_ms"] = event["issued_ms"]-1
    with pytest.raises(ProtocolRejected):
        _audit_service_observations(case, config)


@pytest.mark.parametrize("method", ["babirusa", "greedy", "local", "retain"])
def test_native_forecast_accounting_matches_actual_calls_outside_paid_budget(monkeypatch, method):
    import abobft.stage4.selection as selection
    _, snapshot, active, policy = paid_fixture(method)
    calls = []
    actual_forecast = selection.forecast
    def counted(*args, **kwargs):
        calls.append((args[2], args[3]))
        return actual_forecast(*args, **kwargs)
    monkeypatch.setattr(selection, "forecast", counted)
    result = selection.optimize(snapshot, active, policy, 552, method)
    accounting = result["native_forecast_accounting"]
    assert accounting["paid_candidate_calls"] == result["evaluations"]
    assert accounting["retention_assessments"] == 1
    assert accounting["report_assessments"] == 1
    assert accounting["total_calls"] == len(calls) == result["evaluations"]+2
    audit_search_result(result, snapshot, active, policy, require_forecast_accounting=True)
    # The independent audit uses its own arithmetic, not more implementation
    # forecast calls that would otherwise hide report-time objective work.
    assert accounting["total_calls"] == len(calls)


@pytest.mark.parametrize("field", ["paid_candidate_calls", "retention_assessments", "report_assessments", "total_calls", "missing"])
def test_independent_audit_rejects_hidden_counterfactual_or_report_assessments(field):
    search, snapshot, active, policy = paid_fixture()
    if field == "missing":
        del search["native_forecast_accounting"]
    else:
        search["native_forecast_accounting"][field] -= 1
    with pytest.raises(ProtocolRejected):
        audit_search_result(search, snapshot, active, policy, require_forecast_accounting=True)
