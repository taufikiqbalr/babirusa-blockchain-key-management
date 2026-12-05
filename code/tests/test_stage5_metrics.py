"""Endpoint attacks: unfinished requests must remain visible in the statistics."""
from copy import deepcopy

import pytest

from abobft.common import ProtocolRejected, digest
from abobft.keys import KeyOwner
from abobft.stage5.metrics import evaluate_run, paired_seed_summary


def originals():
    owner = KeyOwner(55, "local-0", 0)
    return [owner.operation("register", 1000), owner.operation("rotate", 1100),
            owner.operation("revoke", 1200, "revoke")]


def event(operation, observed, tier="global"):
    return {"chain": tier+"-0", "tier": tier, "operation_id": operation["operation_id"],
            "operation_digest": digest(operation), "issued_ms": operation["issued_ms"],
            "observed_at_ms": observed}


def evaluate(cohort=None, observations=None, **changes):
    return evaluate_run(originals() if cohort is None else cohort, observations or [],
                        **{**dict(offered_start_ms=1000, observation_end_ms=2000,
                                  drain_end_ms=3000, deadline_ms=500), **changes})


def test_unadmitted_requests_remain_in_denominator_and_are_censored():
    ops = originals()
    result = evaluate(ops, [event(ops[0], 1200)])
    global_ = result["tiers"]["global"]
    assert result["offered_count"] == 3
    assert global_["observed_timely_fraction_all_offered"] == pytest.approx(1/3)
    assert global_["observed"] == 1 and global_["right_censored"] == 2
    assert global_["median_ms"] is None and global_["p95_ms"] is None
    assert result["key_change_exposure"]["revoke"]["mean_capped_exposure_ms_all_offered"] == 1800


def test_absent_global_has_no_completed_only_latency():
    result = evaluate()
    assert result["tiers"]["global"]["p95_ms"] is None
    assert result["tiers"]["global"]["right_censored"] == 3
    assert all(not row["tiers"]["global"]["event_observed"] for row in result["originals"])


def test_deadline_boundary_inclusive_and_goodput_drain_separate():
    ops = originals()
    result = evaluate(ops, [event(ops[0], 1500), event(ops[1], 2000), event(ops[2], 2500)])
    global_ = result["tiers"]["global"]
    assert global_["observed_timely"] == 1
    assert global_["observed_during_window"] == 2
    assert global_["observed_during_drain"] == 1
    assert global_["window_goodput_originals_s"] == 2
    assert global_["inclusive_goodput_originals_s"] == 1.5
    assert global_["drain_goodput_originals_s"] == 1
    assert global_["p95_ms"] == 1300


def test_zero_drain_does_not_divide_by_zero():
    result = evaluate(drain_end_ms=2000)
    assert result["tiers"]["global"]["drain_goodput_originals_s"] is None


def test_recent_issue_deadline_not_matured_is_explicit():
    result = evaluate(deadline_ms=1900)
    assert result["deadlines_matured_by_cutoff"] == 2
    assert result["deadlines_not_matured_by_cutoff"] == 1


def test_poll_order_across_tiers_is_not_false_causal_requirement():
    ops = originals()
    result = evaluate(ops, [event(ops[0], 1300), event(ops[0], 1400, "local")])
    assert result["tiers"]["global"]["observed"] == 1


@pytest.mark.parametrize("mutation", [
    lambda ops, events: events.append(deepcopy(events[0])),
    lambda ops, events: events[0].update(operation_digest="0"*64),
    lambda ops, events: events[0].update(operation_id="not-offered"),
    lambda ops, events: events[0].update(observed_at_ms=999),
    lambda ops, events: events[0].update(observed_at_ms=3001),
    lambda ops, events: events[0].update(issued_ms=1001),
    lambda ops, events: events[0].update(tier="local"),
    lambda ops, events: ops.append(deepcopy(ops[0])),
    lambda ops, events: ops[0].update(kind="revoke"),
])
def test_malformed_or_favorable_endpoint_edits_rejected(mutation):
    ops = originals()
    events = [event(ops[0], 1200)]
    mutation(ops, events)
    with pytest.raises(ProtocolRejected):
        evaluate(ops, events)


@pytest.mark.parametrize("changes", [
    {"offered_start_ms": 2000}, {"drain_end_ms": 1999}, {"observation_end_ms": 1100},
    {"deadline_ms": -1}, {"deadline_ms": float("nan")}, {"drain_end_ms": True},
])
def test_invalid_windows_rejected(changes):
    with pytest.raises(ProtocolRejected):
        evaluate(**changes)


def test_source_chain_cannot_be_labeled_another_local_chain():
    ops = originals()
    wrong = event(ops[0], 1200, "local")
    wrong["chain"] = "local-1"
    with pytest.raises(ProtocolRejected):
        evaluate(ops, [wrong])


def test_survival_tie_events_precede_censoring():
    owner = KeyOwner(56, "local-0", 0)
    a, b = owner.operation("a", 1000), owner.operation("b", 1000)
    result = evaluate([a,b], [event(a, 3000)])
    curve = result["tiers"]["global"]["curve"]
    assert curve == [{"elapsed_ms": 2000, "at_risk": 2, "events": 1,
                      "right_censored": 1, "survival": .5}]


def test_paired_cases_are_averaged_within_seed_before_interval():
    rows = []
    for seed, contrasts in ((1, (1, 3)), (2, (5, 7))):
        for case, contrast in zip(("nominal", "outage"), contrasts):
            rows += [dict(seed=seed, case=case, arm="greedy", value=1),
                     dict(seed=seed, case=case, arm="babirusa", value=1+contrast)]
    result = paired_seed_summary(rows, reference="greedy", metric="timely_fraction")
    contrast = result["contrasts"]["babirusa"]
    assert contrast["mean_difference"] == 4
    assert contrast["seed_differences"] == {"1": 2., "2": 6.}
    assert contrast["independent_seeds"] == 2


def test_incomplete_pairs_cannot_be_silently_removed():
    rows = [dict(seed=1, case="a", arm="x", value=1),
            dict(seed=1, case="a", arm="greedy", value=1),
            dict(seed=2, case="a", arm="greedy", value=1)]
    with pytest.raises(ProtocolRejected):
        paired_seed_summary(rows, reference="greedy", metric="q")


def test_single_seed_does_not_invent_confidence_interval():
    rows = [dict(seed=1, case="a", arm="x", value=1),
            dict(seed=1, case="a", arm="greedy", value=1)]
    result = paired_seed_summary(rows, reference="greedy", metric="q")
    assert result["contrasts"]["x"]["confidence_interval"] == [None, None]


@pytest.fixture
def stopped_partial_run(tmp_path):
    """Real individual voting, one lagging peer, one unadmitted original."""
    from collections import deque
    import json
    from abobft.common import Configuration, fixture_keys, public_registry
    from abobft.continuity import ContinuityLedger
    from abobft.stage2.application import Stage2Adapter
    from abobft.stage2.node import ProofJournal
    from abobft.stage2.voting import Replica

    names = tuple(f"local-0_v{i:02d}" for i in range(4))
    keys = fixture_keys(names, 80)
    registry = public_registry(keys)
    genesis = Configuration("local-0", 0, names, names[0])
    initial = ContinuityLedger("local-0").snapshot()
    roots, initials = {"local-0": genesis.to_dict()}, {"local-0": initial}
    config = {"genesis": genesis.to_dict(), "registry": registry,
              "addresses": {node: ["127.0.0.1", 17000+i] for i, node in enumerate(names)},
              "initial_state": initial, "ledger": True, "parents": {},
              "genesis_by_chain": roots, "initial_states": initials}
    (tmp_path/"local-0.config.json").write_text(json.dumps(config))
    journals, replicas = {}, {}
    for node in names:
        db_path = tmp_path/node/"replica.sqlite"
        journals[node] = ProofJournal(db_path, roots, initials)
        adapter = Stage2Adapter(genesis, registry, initial, ledger=True,
                                parents={}, admitted_nodes=names)
        replicas[node] = Replica(node, keys[node], registry, adapter, db_path)
    owner = KeyOwner(80, "local-0", 0)
    ops = [owner.operation("admitted", 1000), owner.operation("never-admitted", 1100)]
    state = ContinuityLedger("local-0", initial).candidate_operations([ops[0]])
    pending = deque(replicas[names[0]].propose({"type": "APPLY", "state": state}))
    while pending:
        recipient, message = pending.popleft()
        if recipient == names[-1] or message["sender"] == names[-1]:
            continue
        pending.extend(replicas[recipient].receive(message))
    assert replicas[names[-1]].status()["sequence"] == 0
    assert replicas[names[0]].status()["sequence"] == 1
    poll = {**event(ops[0], 1500, "local"), "observing_node": names[0],
            "verified_sequence_upper_bound": 1,
            "observed_head": replicas[names[0]].status()["log_head"],
            "interpretation": "first poll; upper bound on finalization"}
    case = {"completed": True, "seed": 80, "public_registry": registry,
            "cohort": ops, "service_observations": [poll], "offered_start_ms": 1000,
            "observation_end_ms": 2000, "drain_end_ms": 3000, "deadline_ms": 500}
    for replica in replicas.values():
        replica.close()
    for journal in journals.values():
        journal.connection.close()
    return case, tmp_path, names


def test_saved_prefix_audit_accepts_lagging_peer_and_unfinished_cohort(stopped_partial_run):
    from abobft.stage5.audit import audit_case
    case, directory, names = stopped_partial_run
    result = audit_case(case, directory)
    assert result["actual_finalized_orders"] == 1
    assert result["replayed_order_instances"] == 3
    assert result["replicas"][names[-1]]["sequence"] == 0
    assert result["metrics"]["offered_count"] == 2
    assert result["metrics"]["tiers"]["global"]["right_censored"] == 2


def test_saved_prefix_audit_rejects_poll_head_relabeling(stopped_partial_run):
    from abobft.stage5.audit import audit_case
    case, directory, _ = stopped_partial_run
    case["service_observations"][0]["observed_head"] = "f"*64
    with pytest.raises(ProtocolRejected, match="poll head"):
        audit_case(case, directory)


def test_saved_prefix_audit_rejects_nonfinalized_original_poll(stopped_partial_run):
    from abobft.stage5.audit import audit_case
    case, directory, _ = stopped_partial_run
    case["service_observations"][0].update(
        operation_id=case["cohort"][1]["operation_id"],
        operation_digest=digest(case["cohort"][1]), issued_ms=1100)
    with pytest.raises(ProtocolRejected, match="original absent"):
        audit_case(case, directory)


def test_saved_prefix_audit_rejects_deleted_signer_evidence(stopped_partial_run):
    import json
    import sqlite3
    from abobft.stage5.audit import audit_case
    case, directory, names = stopped_partial_run
    with sqlite3.connect(directory/names[1]/"replica.sqlite") as db:
        rows = db.execute("SELECT id,message FROM outbound").fetchall()
        db.executemany("DELETE FROM outbound WHERE id=?", [(identity,) for identity, encoded in rows
            if json.loads(encoded)["kind"] == "ORDER_VOTE"])
    with pytest.raises(ProtocolRejected, match="journaled quorum|own stable vote"):
        audit_case(case, directory)


def test_early_failed_run_audits_evidence_without_invented_follow_up(stopped_partial_run):
    from abobft.stage5.audit import audit_case
    case, directory, _ = stopped_partial_run
    case.update(completed=False, metrics=None, administratively_observed_until_ms=1600)
    result = audit_case(case, directory)
    assert result["actual_finalized_orders"] == 1
    assert result["metrics"] is None
    assert result["fixed_window_endpoints_withheld_for_failed_execution"] is True


def test_trace_hash_cannot_hide_changed_offered_schedule(stopped_partial_run):
    from abobft.stage5.audit import audit_case
    case, directory, _ = stopped_partial_run
    plan = {"seed": 80, "case": "stable", "issues": [
        {"offset_ms": 0, "kind": "register"}, {"offset_ms": 101, "kind": "rotate"}],
        "offered_window_ms": 1000, "drain_ms": 1000, "deadline_ms": 500}
    case.update(case="stable", trace_plan=plan, trace_id=digest(plan))
    with pytest.raises(ProtocolRejected, match="planned issue offset"):
        audit_case(case, directory)
