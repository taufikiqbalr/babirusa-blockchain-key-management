"""Read-only Stage 4 trace and actual-process evidence audit.

This module never runs search, issues a vote or uses a private key. Numeric
forecasts are recomputed independently of selection.forecast; their agreement
checks accounting, not calibration or measured service superiority.
"""
from __future__ import annotations

from collections import Counter
import json
import math
from pathlib import Path
import sqlite3

from abobft.common import Certificate, Configuration, ProtocolRejected, digest, verify_certificate
from abobft.continuity import EpochHistory
from abobft.validation import LedgerValidator
from abobft.stage3.audit import audit_case as audit_stage3_case
from .selection import DEFAULT_POLICY


def _require(condition, explanation):
    if not condition:
        raise ProtocolRejected("stage-four saved evidence: " + explanation)


def _number(value, explanation):
    _require(type(value) in (int, float) and math.isfinite(value) and value >= 0, explanation)
    return float(value)


def _equal(actual, expected, explanation):
    _number(actual, explanation)
    _require(math.isclose(actual, expected, rel_tol=1e-10, abs_tol=1e-8), explanation)


def _forecast(snapshot, active, members, leader, policy, *, switching=False, cpu_ms=0):
    """Explicit independent arithmetic for the declared forecast, not its oracle."""
    p = {**DEFAULT_POLICY, **policy}
    rows = {row["node"]: row for row in snapshot["nodes"]}
    n, q = len(members), active.quorum
    fallback = p["unavailable_penalty_ms"]
    live = {node: node in rows and rows[node]["available"] for node in members}
    rtt = {node: rows[node]["rtt_ms"] if live[node] else fallback for node in members}
    success = {node: 1-rows[node]["failure_rate"] if live[node] else 0 for node in members}
    masses = [1.0] + [0.0]*(n-1)
    used = 0
    for node in members:
        if node == leader:
            continue
        probability = success[node]
        for count in range(used+1, -1, -1):
            masses[count] = masses[count]*(1-probability) + (masses[count-1]*probability if count else 0)
        used += 1
    probability = success[leader]*sum(masses[q-1:])
    qrtt = sorted(rtt.values())[q-1]
    processing = p["fixed_processing_ms"] + snapshot["state_bytes"]*p["state_byte_ms"]
    message = p["message_ms"]*(2*n*(n-1)+3*(n-1))
    attempt = p["stable_order_round_trips"]*qrtt + .5*rtt[leader]+processing+message
    missing = sum(not value for value in live.values())
    local = (attempt+p["timeout_ms"]*(1-probability))/max(.01, probability)+missing*fallback
    parent = snapshot["parent"]
    has_parent = not ("chain" in parent and parent["chain"] is None)
    parent_ms = 0.
    if has_parent:
        parent_ms = parent["rtt_ms"]+p["parent_forward_factor"]*rtt[leader]
        parent_ms += parent["pending_originals"]/p["checkpoint_batch"]*parent["rtt_ms"]
        if not parent["available"]:
            parent_ms += p["horizon_ms"]+fallback
    # Cumulative observations do not represent new future demand. An original
    # already pending is counted once, irrespective of cumulative history size.
    work = snapshot["pending_originals"]
    orders = (math.ceil(work/p["block_operations"])+(2*math.ceil(work/p["checkpoint_batch"]) if has_parent else 0)) if work else 0
    reference_orders = p["idle_probe_orders"] if not orders else 0
    replacement = len(set(members)-set(active.members))
    switching_ms = p["switch_base_ms"]+replacement*p["replacement_ms"]+snapshot["state_bytes"]*p["state_transfer_byte_ms"] if switching else 0
    visibility = (orders+reference_orders)*local+parent_ms+switching_ms+cpu_ms
    def late_fraction(age):
        return min(1., max(0., (age+visibility-p["deadline_ms"])/p["horizon_ms"]))
    if not work:
        late, age_scope = 0., "no_observed_outstanding_originals"
    elif "pending_ages_ms" in snapshot:
        late = math.fsum(late_fraction(age) for age in snapshot["pending_ages_ms"])/work
        age_scope = "one_observed_age_per_original_common_batch_completion"
    else:
        late, age_scope = late_fraction(snapshot["oldest_age_ms"]), "legacy_oldest_age_repeated_for_all_originals"
    weighted = visibility
    deadline = p["deadline_weight"]*p["horizon_ms"]*late
    return dict(score_ms=weighted+deadline, local_order_ms=local, attempt_ms=attempt,
        quorum_success_probability=probability, quorum_rtt_ms=qrtt, processing_ms=processing,
        message_ms=message, parent_ms=parent_ms, visibility_ms=visibility,
        weighted_visibility_ms=weighted, predicted_late_fraction=late, deadline_loss_ms=deadline,
        deadline_age_scope=age_scope, observed_original_age_count=len(snapshot.get("pending_ages_ms", [])),
        switching_ms=switching_ms, search_cpu_ms=cpu_ms, unavailable_members=missing,
        original_records=work, observed_cumulative_originals=snapshot["offered_operations"],
        local_work_orders=orders, reference_capacity_orders=reference_orders,
        total_assessed_orders=orders+reference_orders, has_configured_parent=has_parent,
        outstanding_originals_known=snapshot.get("pending_originals_known", True),
        reference_capacity_reason=(("zero_observed_backlog_capacity_reference"
            if snapshot.get("pending_originals_known", True) else "unknown_backlog_capacity_reference")
            if reference_orders else None),
        configuration_size=n,
        stable_order_round_trips=p["stable_order_round_trips"])


def _check_forecast(actual, expected):
    _require(isinstance(actual, dict), "forecast must retain numeric components")
    for name, value in expected.items():
        if value is None or type(value) in (bool, str):
            _require(actual.get(name) == value and type(actual.get(name)) is type(value),
                     "forecast metadata component differs: " + name)
        else:
            _equal(actual.get(name), value, "forecast component differs: " + name)


def audit_search_result(search, snapshot, active, policy, *, require_forecast_accounting=False):
    """Validate one retained paid trace without invoking the search implementation."""
    active = active if isinstance(active, Configuration) else Configuration.from_dict(active)
    _require(isinstance(search, dict) and isinstance(snapshot, dict), "search/snapshot shape")
    _require(snapshot.get("chain") == active.chain, "search snapshot chain")
    rows = snapshot.get("nodes")
    _require(isinstance(rows, list) and rows, "search node observations")
    nodes = {row["node"]: row for row in rows}
    _require(len(nodes) == len(rows), "duplicate observed identity")
    _require(type(snapshot["pending_originals"]) is int and snapshot["pending_originals"] >= 0,
             "outstanding original count")
    if "pending_ages_ms" in snapshot:
        ages = snapshot["pending_ages_ms"]
        _require(isinstance(ages, list) and len(ages) == snapshot["pending_originals"], "one age per outstanding original")
        for age in ages:
            _number(age, "outstanding original age")
    if "pending_operation_ids" in snapshot:
        identities = snapshot["pending_operation_ids"]
        _require(isinstance(identities, list) and all(isinstance(identity, str) and identity for identity in identities)
                 and identities == sorted(set(identities)) and len(identities) == snapshot["pending_originals"],
                 "unique outstanding original identities")
    p = {**DEFAULT_POLICY, **policy}
    paid = search.get("evaluation_log")
    _require(isinstance(paid, list) and type(search.get("evaluations")) is int
             and len(paid) == search["evaluations"], "paid evaluation count")
    _require(0 <= len(paid) <= p["budget"], "paid evaluation budget ceiling")
    accounting = search.get("native_forecast_accounting")
    _require(not require_forecast_accounting or accounting is not None,
             "native forecast-call accounting is required")
    if accounting is not None:
        expected_accounting = {"paid_candidate_calls": len(paid), "retention_assessments": 1,
            "report_assessments": int(bool(paid)), "total_calls": len(paid)+1+int(bool(paid))}
        _require(accounting == expected_accounting and all(type(value) is int for value in accounting.values()),
                 "native forecast-call accounting differs from paid/counterfactual/report calls")
    _require(search.get("method") in {"babirusa", "greedy", "local", "retain"}, "selector identity")
    _require(search.get("installed", False) is False, "search cannot install a configuration")
    cpu, wall = _number(search.get("cpu_ms"), "search CPU measurement"), _number(search.get("wall_ms"), "search elapsed measurement")
    invocation_cpu = _number(search.get("invocation_cpu_ms", cpu), "external invocation CPU measurement")
    _require(invocation_cpu+1e-7 >= cpu, "external invocation CPU is smaller than native search CPU")
    objective_cpu = _number(search.get("paid_objective_cpu_ms"), "paid objective CPU")
    _require(objective_cpu <= cpu+1e-7, "objective CPU exceeds total measured CPU")
    _check_forecast(search["retain_forecast"], _forecast(snapshot, active, active.members, active.leader, p))
    _equal(search["baseline_score"], search["retain_forecast"]["score_ms"], "retained baseline score")
    operators, distinct, donation_calls, effective_donations = Counter(), set(), 0, 0
    credits = dict(scout=1., family_donation=1., tusk_refinement=1., island_hop=1.)
    for index, row in enumerate(paid):
        _require(type(row.get("call_id")) is int and row["call_id"] == index, "paid call identity/order")
        members, leader = row.get("members"), row.get("leader")
        _require(isinstance(members, list) and len(members) == len(active.members)
                 and members == sorted(set(members)) and leader in members, "paid fixed-size committee")
        _require(all(node in nodes and nodes[node]["available"] is True for node in members), "paid unavailable/unobserved member")
        domains = Counter(nodes[node]["domain"] for node in members)
        _require(max(domains.values()) <= p["domain_cap"], "paid domain capacity")
        parents = row.get("parent_call_ids")
        _require(isinstance(parents, list) and all(type(parent) is int and 0 <= parent < index for parent in parents),
                 "paid offspring references unpaid/current/future parent")
        _require(isinstance(row.get("operator"), str), "paid operator name")
        operators[row["operator"]] += 1
        distinct.add((tuple(members), leader))
        changed = tuple(members) != active.members or leader != active.leader
        expected = _forecast(snapshot, active, members, leader, p, switching=changed)
        _check_forecast(row["forecast"], expected)
        _equal(row.get("score_ms"), expected["score_ms"], "paid objective differs")
        if row["operator"] == "family_donation":
            donation_calls += 1
            _require(len(parents) == 2 and parents[0] != parents[1], "donation requires two distinct paid parents")
            recipient, donor = paid[parents[0]], paid[parents[1]]
            family, donor_family = row.get("family_id"), row.get("donor_family_id")
            _require(type(family) is int and type(donor_family) is int and family >= 0 and donor_family >= 0
                     and family != donor_family, "donation family identities")
            _require(recipient["family_id"] == family and donor["family_id"] == donor_family,
                     "donation parents do not belong to declared families")
            transferred = sorted((set(members)&set(donor["members"]))-set(recipient["members"]))
            _require(row.get("donated_nodes") == transferred, "donation does not match retained donor members")
            leader_transfer = leader == donor["leader"] and leader != recipient["leader"]
            effective_donations += int(bool(transferred) or leader_transfer)
        else:
            _require(row.get("donated_nodes") == [], "non-donation recorded donor transfer")
        if row["operator"] == "scout":
            _require(not parents, "independent scout references a paid parent")
        if row["operator"] in {"tusk_refinement", "local_refinement"}:
            _require(len(parents) == 1 and len(set(members)-set(paid[parents[0]]["members"])) <= 1,
                     "local refinement exceeds one-member neighbourhood")
        if "operator_credit_before" in row:
            operator = row["operator"]
            centre = row.get("family_center_call_id")
            _require(operator in credits and type(centre) is int and 0 <= centre < index,
                     "operator credit lacks a previous paid family centre")
            _require(paid[centre]["family_id"] == row["family_id"], "credit family-centre identity")
            improvement = max(0., paid[centre]["score_ms"]-row["score_ms"])/max(1., abs(paid[centre]["score_ms"]))
            _equal(row["operator_credit_before"], credits[operator], "operator credit prior value")
            _equal(row["normalized_parent_improvement"], improvement, "operator credit unpaid improvement")
            credits[operator] = .8*credits[operator]+improvement
            _equal(row["operator_credit_after"], credits[operator], "operator credit update")
            _require(row.get("adaptive_schedule") is p["adaptive_schedule"], "operator schedule ablation setting")
    if search["method"] == "babirusa" and paid:
        _require(search.get("operator_credits") == credits, "final operator credits differ from paid improvements")
    _require(search.get("operator_counts") == dict(operators), "operator count differs from paid trace")
    candidate = search.get("candidate")
    if not paid:
        _require(candidate is None and search.get("changed") is False, "unpaid selected candidate")
    else:
        selected = search.get("selected_call_id")
        _require(type(selected) is int and 0 <= selected < len(paid), "selected candidate is unpaid")
        best = paid[selected]
        _equal(search.get("selected_score"), min(row["score_ms"] for row in paid), "selection not best paid objective")
        _equal(search["selected_score"], best["score_ms"], "selected call objective")
        candidate = Configuration.from_dict(candidate)
        _require(candidate.chain == active.chain and candidate.epoch == active.epoch+1 and candidate.previous == active.digest,
                 "candidate ancestry")
        _require(candidate.members == tuple(best["members"]) and candidate.leader == best["leader"], "selected candidate differs from paid call")
        changed = candidate.members != active.members or candidate.leader != active.leader
        _require(search.get("changed") is changed, "changed flag differs from selected configuration")
        _check_forecast(search["forecast"], _forecast(snapshot, active, candidate.members, candidate.leader,
                                                     p, switching=changed, cpu_ms=cpu))
    return dict(evaluations=len(paid), distinct_paid_choices=len(distinct),
                repeated_paid_evaluations=len(paid)-len(distinct), operator_counts=dict(operators),
                family_donation_calls=donation_calls, effective_retained_family_transfers=effective_donations,
                measured_cpu_ms=cpu, measured_wall_ms=wall,
                measured_invocation_cpu_ms=invocation_cpu,
                native_forecast_accounting_verified=accounting is not None,
                native_forecast_calls=None if accounting is None else accounting["total_calls"],
                scope="independent_paid_trace_and_forecast_accounting_not_service_performance")


def _audit_service_observations(case, config):
    """Check polling records against certified prefixes, without inventing clocks."""
    operations = case.get("original_operations", [])
    events = case.get("service_observations", [])
    if not operations and not events:
        return dict(service_observation_count=0, service_observation_latency_upper_bounds_ms={})
    originals = {operation["operation_id"]: operation for operation in operations}
    _require(len(originals) == len(operations), "duplicate original workload identity")
    by_position = {(row["chain"], row["certificate"]["body"]["sequence"]): Certificate.from_dict(row["certificate"])
                   for row in case["orders"]}
    first = {}
    for row in case["orders"]:
        cert = Certificate.from_dict(row["certificate"])
        command = cert.body["command"]
        if command.get("type") != "APPLY":
            continue
        for identity, operation in command["state"]["operations"].items():
            if identity in originals:
                _require(operation == originals[identity], "service workload original payload changed")
                first.setdefault((row["chain"], identity), cert.body["sequence"])
    _require(isinstance(events, list), "service observation container")
    cohorts, latencies = set(), {}
    for event in events:
        chain, identity = event["chain"], event["operation_id"]
        _require(chain in config["genesis_by_chain"] and identity in originals, "service observation workload cohort")
        key = (chain, identity)
        _require(key not in cohorts, "duplicate first-visibility observation")
        cohorts.add(key)
        operation = originals[identity]
        _require(event["operation_digest"] == digest(operation), "service observation payload digest")
        _require(event["issued_ms"] == operation["issued_ms"], "service observation changed owner issue time")
        observed = _number(event["observed_at_ms"], "service observation wall time")
        issued = _number(event["issued_ms"], "service workload issue time")
        _require(observed >= issued, "service observation precedes owner issue")
        _require(event["observing_node"] in config["addresses_by_chain"][chain], "service observer chain admission")
        position = event["verified_sequence_upper_bound"]
        _require(type(position) is int and position > 0 and (chain, position) in by_position,
                 "service observation certified prefix position")
        _require(event["observed_head"] == by_position[(chain, position)].digest,
                 "service observed head differs from actual certified position")
        _require(key in first and first[key] <= position, "original not finalized by reported observation prefix")
        _require("upper bound" in event.get("interpretation", ""), "polling time misrepresented as exact consensus time")
        latencies.setdefault(chain, []).append(observed-issued)
    expected = {(chain, identity) for chain in config["genesis_by_chain"] for identity in originals}
    _require(cohorts == expected, "incomplete chain-by-original service observation cohorts")
    return dict(service_observation_count=len(events),
        service_observation_latency_upper_bounds_ms={chain: {
            "count": len(values), "mean": math.fsum(values)/len(values), "minimum": min(values), "maximum": max(values)}
            for chain, values in sorted(latencies.items())},
        service_observation_scope="first successful driver polls; timestamps are not signed or exact commit times; not a paired performance comparison")


def audit_case(case, directory, *, controller_journal=None, require_forecast_accounting=False):
    """Replay actual-process evidence, then audit external controller decisions."""
    base = audit_stage3_case(case, directory)
    directory = Path(directory)
    path = Path(controller_journal) if controller_journal is not None else directory / "controller" / "controller.sqlite"
    _require(path.is_file(), "controller journal is absent")
    config_path = path.parent / "public.config.json"
    _require(config_path.is_file(), "controller public configuration is absent")
    config = json.loads(config_path.read_text())
    require_forecast_accounting = require_forecast_accounting or config.get("stage4", {}).get("require_forecast_accounting", False) is True
    service = _audit_service_observations(case, config)
    known = {Certificate.from_dict(row["certificate"]).digest: row for row in case["orders"]}
    actual_controls = {}
    for cert_digest, row in known.items():
        command = row["certificate"]["body"]["command"]
        if command.get("type") in {"PREPARE", "ACTIVATE", "ABORT"}:
            actual_controls[(row["chain"], command["transition_id"], command["type"])] = (cert_digest, command)
    with sqlite3.connect(path.resolve().as_uri()+"?mode=ro", uri=True) as db:
        db.execute("BEGIN")
        metadata = dict(db.execute("SELECT key,value FROM stage4_metadata"))
        _require(metadata.get("configuration") == digest(config), "controller pinned configuration identity")
        decisions = db.execute("SELECT id,chain,active,snapshot,policy,search,acceptance,transition_id,status,"
                               "created_ms,updated_ms,last_error FROM stage4_decisions ORDER BY id").fetchall()
        evidence = db.execute("SELECT id,chain,sequence,certificate FROM stage4_evidence ORDER BY id").fetchall()
        histories = {}
        for chain, genesis in config["genesis_by_chain"].items():
            histories[chain] = EpochHistory(Configuration.from_dict(genesis), config["registry"],
                application_state=config["initial_states"][chain],
                application_validator=LedgerValidator(chain, histories, config["parents"]))
        def context():
            return {chain: {"chain": chain, "configuration": history.active.digest,
                            "sequence": history.sequence, "log_head": history.log_head}
                    for chain, history in histories.items()}
        contexts = {0: context()}
        ready_bodies = {}
        for evidence_id, chain, sequence, encoded in evidence:
            cert = Certificate.from_dict(json.loads(encoded))
            _require(cert.digest in known and known[cert.digest]["chain"] == chain
                     and cert.body["sequence"] == sequence, "controller retained unknown actual ORDER")
            histories[chain].apply_order(cert)
            if cert.body["command"].get("type") == "PREPARE":
                ready_bodies[(chain, cert.body["command"]["transition_id"])] = histories[chain].machine.ready_content()
            contexts[evidence_id] = context()
        summaries, statuses = [], Counter()
        for identity, chain, encoded_active, encoded_snapshot, encoded_policy, encoded_search, encoded_acceptance, transition, status, created, updated, error in decisions:
            active, snapshot, policy, search, acceptance = (json.loads(value) for value in
                (encoded_active, encoded_snapshot, encoded_policy, encoded_search, encoded_acceptance))
            active = Configuration.from_dict(active)
            _require(active.chain == chain, "decision chain/configuration")
            _number(created, "decision creation time")
            _number(updated, "decision update time")
            _require(updated >= created, "decision timestamps regress")
            _require(isinstance(error, str) and len(error) <= 512, "decision error bounds")
            _require(status in {"retained", "rejected", "planned", "preparing", "activating", "aborting",
                                "activated", "aborted", "superseded"}, "decision lifecycle status")
            summary = audit_search_result(search, snapshot, active, policy,
                                          require_forecast_accounting=require_forecast_accounting)
            certified = search.get("certified_context")
            _require(isinstance(certified, dict), "decision certified prefix boundary absent")
            boundary = certified.get("evidence_id")
            _require(type(boundary) is int and boundary in contexts, "decision certified evidence boundary")
            expected_context = {**contexts[boundary][chain], "evidence_id": boundary}
            _require(certified == expected_context and certified["configuration"] == active.digest,
                     "decision did not use its pinned certified prefix")
            expected_transition = digest({"controller": digest(config), "chain": chain,
                "active": active.digest, "candidate": search["candidate"], "decision_ms": created})
            _require(transition == expected_transition, "decision transition identity does not bind candidate/context")
            expected_seed = int(config.get("stage4", {}).get("seed", 2026103104))+1009*sum(
                item["sequence"] for item in contexts[boundary].values())
            _require(search.get("seed") == expected_seed, "decision seed differs from predeclared certified-prefix schedule")
            _require(all(node["node"] in config["addresses_by_chain"][chain] for node in snapshot["nodes"]),
                     "monitor observed an identity outside pinned chain admission")
            _require(type(acceptance.get("accept")) is bool, "acceptance decision missing")
            gate_calls = acceptance.get("forecast_evaluations")
            _require(not require_forecast_accounting or gate_calls is not None,
                     "policy forecast-call accounting is required")
            if gate_calls is not None:
                _require(type(gate_calls) is int and 0 <= gate_calls <= 2, "invalid policy forecast-call count")
                if acceptance.get("retained_forecast") is not None:
                    _require(gate_calls == 2, "scored policy must record both counterfactual forecast calls")
                elif not acceptance.get("reason", "").startswith("forecast unavailable or nonfinite"):
                    _require(gate_calls == 0, "guard-rejected policy unexpectedly records forecast calls")
            summary["policy_forecast_calls"] = gate_calls
            if status in {"retained", "rejected"}:
                _require(acceptance["accept"] is False, "retained/rejected decision records an accepted transition")
            if acceptance.get("retained_forecast") is not None:
                cpu = search.get("invocation_cpu_ms", search["cpu_ms"])
                _equal(acceptance.get("observed_search_cpu_ms"), cpu, "acceptance invocation CPU charge")
                candidate = Configuration.from_dict(search["candidate"])
                before = _forecast(snapshot, active, active.members, active.leader, policy, cpu_ms=cpu)
                after = _forecast(snapshot, active, candidate.members, candidate.leader, policy,
                                  switching=True, cpu_ms=cpu)
                _check_forecast(acceptance["retained_forecast"], before)
                _check_forecast(acceptance["candidate_forecast"], after)
                _equal(acceptance["retained_cost"], before["score_ms"], "retained all-inclusive cost")
                _equal(acceptance["candidate_cost"], after["score_ms"], "candidate all-inclusive cost")
                margin = before["score_ms"]-after["score_ms"]
                required = max(policy.get("min_gain_ms", 1), policy.get("min_relative_gain", .01)*before["score_ms"])
                _require(math.isclose(acceptance["forecast_margin_ms"], margin, rel_tol=1e-10, abs_tol=1e-8), "forecast improvement margin")
                _equal(acceptance["required_margin_ms"], required, "switch hysteresis")
                _require(acceptance["accept"] == (margin > required), "acceptance differs from gain threshold")
            if status in {"planned", "preparing", "activating", "aborting", "activated", "aborted"}:
                _require(acceptance["accept"], "transition scheduled without accepted advisory decision")
            prep = actual_controls.get((chain, transition, "PREPARE"))
            if prep is not None:
                prep_order = known[prep[0]]["certificate"]["body"]
                _require(prep[1]["candidate"] == search["candidate"] and prep_order["configuration"] == active.digest,
                         "actual PREPARE differs from decision candidate or authorizing configuration")
            if status in {"activated", "aborted"}:
                _require(prep is not None and prep[1]["candidate"] == search["candidate"], "resolved candidate lacks actual PREPARE")
                resolution = "ACTIVATE" if status == "activated" else "ABORT"
                _require((chain, transition, resolution) in actual_controls, "controller resolution lacks certified ORDER")
                _require((chain, transition, "ABORT" if resolution == "ACTIVATE" else "ACTIVATE") not in actual_controls,
                         "controller transition has opposite certified resolutions")
            statuses[status] += 1
            summaries.append({"decision_id": identity, "chain": chain, "method": search["method"],
                              "status": status, "transition_id": transition, **summary})
        by_id = {row["decision_id"]: row for row in summaries}
        decision_candidates = {row[0]: json.loads(row[5]).get("candidate") for row in decisions}
        events = db.execute("SELECT decision_id,kind,payload,created_ms FROM stage4_events ORDER BY id").fetchall()
        ready_events = 0
        for decision_id, kind, encoded, created in events:
            _require(decision_id in by_id, "event names an unknown decision")
            _number(created, "controller event creation time")
            if kind == "incoming_readiness":
                candidate = Configuration.from_dict(decision_candidates[decision_id])
                ready = Certificate.from_dict(json.loads(encoded))
                verify_certificate(ready, candidate, config["registry"], "READY")
                decision = by_id[decision_id]
                _require(ready.body == ready_bodies.get((decision["chain"], decision["transition_id"])),
                         "controller READY event differs from certified prepared snapshot")
                ready_events += 1
        cycles = db.execute("SELECT cpu_ms,wall_ms,created_ms FROM stage4_cycles ORDER BY id").fetchall()
        for cpu, wall, created in cycles:
            _number(cpu, "controller inclusive cycle CPU")
            _number(wall, "controller inclusive cycle elapsed time")
            _number(created, "controller cycle creation time")
    return {**base, **service, "controller_decisions": summaries, "controller_status_counts": dict(statuses),
            "controller_evidence_orders": len(evidence),
            "controller_paid_evaluations": sum(row["evaluations"] for row in summaries),
            "controller_family_donation_calls": sum(row["family_donation_calls"] for row in summaries),
            "controller_effective_family_transfers": sum(row["effective_retained_family_transfers"] for row in summaries),
            "controller_measured_search_cpu_ms": sum(row["measured_cpu_ms"] for row in summaries),
            "controller_native_forecast_calls_recorded": sum(row["native_forecast_calls"] or 0 for row in summaries),
            "controller_policy_forecast_calls_recorded": sum(row["policy_forecast_calls"] or 0 for row in summaries),
            "controller_forecast_accounting_complete": all(row["native_forecast_accounting_verified"]
                and row["policy_forecast_calls"] is not None for row in summaries),
            "controller_measured_invocation_cpu_ms": sum(row["measured_invocation_cpu_ms"] for row in summaries),
            "controller_inclusive_cycle_cpu_ms": sum(row[0] for row in cycles),
            "controller_inclusive_cycle_wall_ms": sum(row[1] for row in cycles),
            "controller_completed_cycles": len(cycles), "controller_verified_readiness_events": ready_events,
            "scope": "saved_adaptive_controller_and_actual_process_replay_not_superiority_or_complete_proof"}
