"""Read-only timing extraction and paired intervention rows.

No complete duration is constructed from an unfinished protocol stage. Every
offered original appears at every tier, including right-censored originals.
The paired endpoint captures handover delays experienced by the cohort. It is
not total transition resource cost; adding its wall duration again is unsound.
"""
from __future__ import annotations

from hashlib import sha256
import json
import math
from pathlib import Path
import sqlite3
import shutil
import tempfile

from abobft.common import Certificate, Configuration, ProtocolRejected, digest, verify_certificate
from abobft.stage5b.measurements import extract_case as extract_stage_components

from .calibration_service import ENGINE, KERNEL, TARGET


WORKLOAD_ID = "register0_rotate3000_revoke6000_decision3000_no_fault_v1"
HANDOVER_KIND = "disjoint_v00_03_to_v04_07"


def declared_scope(runtime_id):
    return dict(engine_id=ENGINE, runtime_id=runtime_id, target_tier="global",
        committee_size=4, candidate_size=4, workload_id=WORKLOAD_ID,
        horizon_ms=8000, handover_kind=HANDOVER_KIND)


def _require(value, text):
    if not value:
        raise ProtocolRejected("stage6 measurement: " + text)


def _number(value, name):
    _require(type(value) in (float, int) and math.isfinite(value), "finite " + name)
    return float(value)


def _load_case(directory):
    path = Path(directory) / "case.json"
    value = json.loads(path.read_text())
    _require(value.get("schema") == "stage6/paired-calibration-case/v1", "case schema")
    _require(value.get("engine") == ENGINE and value.get("kernel") == KERNEL, "engine/runtime identity")
    return value


def extract_case(directory):
    """Keep original stage observations and explicit per-original tier censoring."""
    directory = Path(directory)
    case = _load_case(directory)
    stages = extract_stage_components(directory)
    cutoff = _number(case["administratively_observed_until_ms"], "cutoff")
    operation_ids = [row["operation_id"] for row in case["cohort"]]
    _require(len(operation_ids) == len(set(operation_ids)), "distinct original operation IDs")
    first = {}
    for event in case["service_observations"]:
        at = _number(event["observed_at_ms"], "visibility time")
        _require(at <= cutoff, "late poll survived administrative cutoff")
        key = event["tier"], event["operation_id"]
        _require(event["operation_id"] in operation_ids, "unknown observed original")
        if key not in first or at < first[key]["observed_at_ms"]:
            first[key] = event
    cohort = []
    for operation in case["cohort"]:
        issued = _number(operation["issued_ms"], "planned issue")
        for tier in ("local", "regional", "global"):
            event = first.get((tier, operation["operation_id"]))
            complete = event is not None
            planned_after_stop = issued > cutoff
            # Early-failed execution before an original's planned issue has
            # no follow-up. Its row stays present with an explicit null.
            duration = None if planned_after_stop else (cutoff if event is None else event["observed_at_ms"]) - issued
            _require(duration is None or duration >= 0, "negative original follow-up")
            cohort.append(dict(operation_id=operation["operation_id"], kind=operation["kind"], tier=tier,
                issued_ms=issued, visible_ms=None if event is None else event["observed_at_ms"],
                duration_ms=duration, event_observed=complete, censor_at_ms=None if complete else cutoff,
                planned_after_stop=planned_after_stop, scope="first_poll_upper_bound" if complete else "administrative_right_censor",
                observing_node=None if event is None else event["observing_node"]))
    recovery = []
    for index, boundary in enumerate(case.get("recovery_boundaries", [])):
        started = _number(boundary["fault_started_ms"], "recovery start")
        completed = boundary.get("recovery_observed_ms")
        applicable = boundary.get("leader_fault_applies") is True
        if completed is not None:
            completed = _number(completed, "recovery observation")
            _require(completed >= started, "negative recovery duration")
        observed = applicable and completed is not None and completed <= cutoff
        recovery.append(dict(observation_id=f"{case['trace_id']}:view_recovery:{index}",
            chain=boundary["chain"], component="view_recovery", event_observed=observed,
            applicable=applicable, duration_ms=None if not applicable else (completed if observed else cutoff) - started,
            start_ms=started, end_ms=completed if observed else None, censor_at_ms=None if observed else cutoff,
            before_sequence=boundary["before_sequence"], before_view=boundary["before_view"],
            after_sequence=boundary.get("after_sequence"), after_view=boundary.get("after_view"),
            scope="crash-start to first observer sequence and view advance; includes waiting for offered work",
            warning="unsigned observer interval, not isolated timeout-recovery CPU or a safety guarantee"))
    overlap = []
    for transition in case.get("prescribed_transitions", []):
        begin = transition["prepare_submitted_ms"]
        end = min(cutoff, transition.get("activate_observed_ms", cutoff))
        for operation in case["cohort"]:
            global_event = first.get(("global", operation["operation_id"]))
            overlap.append(dict(transition_id=transition["transition_id"], operation_id=operation["operation_id"],
                planned_issue_during_observed_transition=begin <= operation["issued_ms"] <= end,
                global_visibility_observed_before_prepare=global_event is not None and global_event["observed_at_ms"] < begin,
                global_visibility_observed_during_transition=global_event is not None and begin <= global_event["observed_at_ms"] <= end,
                phase_start_ms=begin, phase_end_or_censor_ms=end,
                scope="descriptive offer/poll overlap; does not identify a causal stall or charge idle handover resources"))
    return dict(schema="stage6/derived-measurements/v1", trace_id=case["trace_id"], pair_id=case["pair_id"],
        arm=case["arm"], split=case["split"], completed=case["completed"], cutoff_ms=cutoff,
        stage_measurements=stages, original_tier_observations=cohort, view_recovery_observations=recovery,
        handover_cohort_overlap=overlap,
        all_offered_count=len(operation_ids), source_case_sha256=sha256((directory / "case.json").read_bytes()).hexdigest(),
        limits=["timing is unsigned; public signed-prefix audit is separate and mandatory",
            "late shutdown observations never extend administrative follow-up",
            "a missing phase is retained as partial, never fitted as zero latency",
            "first-poll visibility is an upper bound; observer interval includes polling"])


def _probe_features(snapshot, decision_at_ms):
    rows = {row["node"]: row for row in snapshot["nodes"]}
    _require(len(rows) == len(snapshot["nodes"]), "distinct public node rows")
    result = {}
    for prefix, name in (("retain", "active_configuration"), ("candidate", "candidate_configuration")):
        config = Configuration.from_dict(snapshot[name])
        _require(config.chain == TARGET and len(config.members) == 4, "global N4 public feature scope")
        available = [node for node in config.members if rows.get(node, {}).get("available") is True]
        quorum_available = len(available) >= 3
        leader_available = rows.get(config.leader, {}).get("available") is True
        rtts = sorted(_number(rows[node]["rtt_ms"], "public probe RTT") for node in available)
        _require(all(value >= 0 for value in rtts), "nonnegative public probe RTT")
        result.update({prefix + "_quorum_available": quorum_available,
            prefix + "_leader_available": leader_available,
            prefix + "_quorum_rtt_ms": rtts[2] if quorum_available else None,
            prefix + "_leader_rtt_ms": _number(rows[config.leader]["rtt_ms"], "public leader RTT") if leader_available else None})
    decision_at_ms = _number(decision_at_ms, "actual public decision time")
    _require(decision_at_ms >= snapshot["observed_at_ms"], "decision precedes completed public snapshot")
    result["observation_age_ms"] = decision_at_ms - snapshot["started_ms"]
    return result


def _read_history_copy(path):
    """Open only byte copies: even SQLite read-only WAL reads can touch SHM."""
    path = Path(path)
    originals = [p for p in (path, Path(str(path) + "-wal"), Path(str(path) + "-shm")) if p.exists()]
    inventory = {p: sha256(p.read_bytes()).hexdigest() for p in originals}
    with tempfile.TemporaryDirectory(prefix="stage6-transition-audit-") as temporary:
        target = Path(temporary) / path.name
        for original in originals:
            shutil.copyfile(original, Path(temporary) / original.name)
        with sqlite3.connect(target.resolve().as_uri() + "?mode=ro", uri=True) as db:
            state = json.loads(db.execute("SELECT value FROM state WHERE id=1").fetchone()[0])
    _require(all(p.exists() and sha256(p.read_bytes()).hexdigest() == expected for p, expected in inventory.items()),
        "transition extraction modified original journal bytes")
    _require([p for p in (path, Path(str(path) + "-wal"), Path(str(path) + "-shm")) if p.exists()] == originals,
        "transition extraction created original SQLite sidecars")
    return state["history"]


def _certified_transition(directory, case):
    if case["arm"] == "retain":
        _require(not case["prescribed_transitions"], "retain arm contains a prescribed transition")
        return dict(attempted=False, certified=False, duration_ms=None, event_observed=False)
    transitions = case["prescribed_transitions"]
    _require(len(transitions) <= 1, "only one prescribed global transition")
    if not transitions:
        return dict(attempted=bool(case.get("intervention_attempts")), certified=False, duration_ms=None, event_observed=False)
    transition = transitions[0]
    if "candidate" not in transition:
        return dict(attempted=True, certified=False, duration_ms=None, event_observed=False)
    active = Configuration.from_dict(transition["active"])
    candidate = Configuration.from_dict(transition["candidate"])
    expected_members = tuple(f"global-0/v{i:02}" for i in range(4, 8))
    _require(active.chain == TARGET and active.epoch == 0 and active.members == tuple(f"global-0/v{i:02}" for i in range(4)),
        "prescribed transition active authority")
    _require(candidate.chain == active.chain and candidate.epoch == active.epoch + 1
        and candidate.previous == active.digest and candidate.members == expected_members
        and candidate.leader == expected_members[0], "candidate must extend exact prescribed active authority")
    activated = transition.get("activate_observed_ms")
    observed = activated is not None and activated <= case["administratively_observed_until_ms"]
    prepares, activations = {}, {}
    for path in sorted(Path(directory).glob("global-0_v*/replica.sqlite")):
        for raw in _read_history_copy(path):
            certificate = Certificate.from_dict(raw)
            command = certificate.body["command"]
            if command.get("transition_id") != transition["transition_id"]:
                continue
            if command.get("type") not in {"PREPARE", "ACTIVATE"}:
                continue
            verify_certificate(certificate, active, case["public_registry"], "ORDER")
            if command.get("type") == "PREPARE":
                _require(set(command) == {"type", "transition_id", "candidate"}
                    and command["candidate"] == candidate.to_dict(), "certified PREPARE names another candidate")
                prepares[certificate.digest] = certificate
            elif command.get("type") == "ACTIVATE":
                _require(set(command) == {"type", "transition_id", "ready"}, "ACTIVATE command fields")
                ready = Certificate.from_dict(command["ready"])
                verify_certificate(ready, candidate, case["public_registry"], "READY")
                _require(ready.body.get("transition_id") == transition["transition_id"]
                    and ready.body.get("previous_configuration") == active.digest,
                    "READY must identify this transition and old authority")
                activations[certificate.digest] = certificate
    _require(len(prepares) <= 1 and len(activations) <= 1, "conflicting certified transition contents")
    for certificate in activations.values():
        ready = Certificate.from_dict(certificate.body["command"]["ready"])
        _require(ready.body.get("prepare") in prepares, "READY is not bound to retained certified PREPARE")
        prepare = prepares[ready.body["prepare"]]
        _require(certificate.body.get("previous") == prepare.digest
            and certificate.body.get("sequence") == prepare.body["sequence"] + 1,
            "ACTIVATE must extend frozen PREPARE position")
    found_certified = bool(prepares and activations)
    _require(not observed or found_certified, "claimed observed activation absent from signed ORDER history")
    # An ACTIVATE first found during shutdown is not evidence of visibility by
    # the administrative cutoff. The row's intervention is unsupported then.
    certified = found_certified and observed
    duration = None if not observed else activated - transition["started_ms"]
    _require(duration is None or duration >= 0, "negative transition duration")
    return dict(attempted=True, certified=certified, duration_ms=duration, event_observed=observed)


def paired_observation(directories, *, first_arm, plan=None):
    """One paired block; first arm selection comes from frozen execution order."""
    _require(set(directories) == {"retain", "switch"} and first_arm in directories, "both paired arm paths and frozen first arm")
    cases = {name: _load_case(path) for name, path in directories.items()}
    first = cases[first_arm]
    _require(all(case["pair_id"] == first["pair_id"] and case["seed"] == first["seed"] and case["split"] == first["split"]
                 and case["runtime_id"] == first["runtime_id"]
                 for case in cases.values()), "same independently paired block")
    _require(all(case["completed"] for case in cases.values()), "failed execution cannot furnish a fixed-window paired endpoint")
    snapshots = first["decision_snapshots"]
    _require(len(snapshots) == 1 and snapshots[0]["chain"] == TARGET, "one pre-intervention target snapshot in frozen first arm")
    snapshot = snapshots[0]
    _require(snapshot["observed_at_ms"] >= snapshot["started_ms"], "ordered public snapshot boundaries")
    for transition in first["prescribed_transitions"]:
        _require(transition["prepare_submitted_ms"] >= snapshot["observed_at_ms"], "public features precede treatment")
    arms = {}
    identities = None
    evidence = dict(first_executed_arm=first_arm, public_snapshot_digest=digest(snapshot),
        decision_feature_at_ms=first["decision_feature_at_ms"],
        freshness_scope="earliest probe start to actual PREPARE submission, or retain decision; includes refresh gap",
        public_snapshot=snapshot, cases={}, endpoint="all-offered planned-issue to capped first-global-poll latency; only cohort-experienced handover delays included")
    for name, case in cases.items():
        item = case["prespecified_item"]
        decision_origin = case["offered_start_ms"] + item["decision_offset_ms"]
        cutoff = case["administratively_observed_until_ms"]
        _require(item["target_chain"] == TARGET and item["fault_start_ms"] is None, "no future fault in calibrated construct")
        _require([row["offset_ms"] for row in item["issues"]] == [0, 3000, 6000], "fixed offered schedule")
        global_first = {}
        for event in case["service_observations"]:
            if event["tier"] == "global" and event["observed_at_ms"] <= cutoff:
                key = event["operation_id"]
                global_first[key] = min(global_first.get(key, float("inf")), event["observed_at_ms"])
        operations = [dict(operation_id=op["operation_id"], offered_ms=op["issued_ms"] - decision_origin,
            global_visible_ms=None if op["operation_id"] not in global_first else global_first[op["operation_id"]] - decision_origin)
            for op in case["cohort"]]
        signature = [(op["operation_id"], round(op["offered_ms"], 6)) for op in operations]
        _require(identities is None or signature == identities, "paired all-offered identities and relative schedule")
        identities = signature
        _require(all(cutoff - decision_origin >= op["offered_ms"] + 8000 for op in operations), "every original has mature H8 follow-up")
        arms[name] = dict(arm_id=case["trace_id"], observed_until_ms=cutoff - decision_origin,
            operations=operations, transition=_certified_transition(directories[name], case))
        evidence["cases"][name] = dict(directory=str(Path(directories[name])), case_sha256=sha256((Path(directories[name]) / "case.json").read_bytes()).hexdigest())
    if plan is not None:
        declared = [item for item in plan["runs"] if item["pair_id"] == first["pair_id"]]
        _require(len(declared) == 2 and declared[0]["arm"] == first_arm, "first executed arm differs from frozen plan")
        for name, case in cases.items():
            _require(case["prespecified_item"] == next(item for item in declared if item["arm"] == name), "case changed from frozen predeclared item")
    return dict(schema="stage6/paired-switch-observation/v1", pair_id=first["pair_id"], block_id=first["pair_id"],
        seed=first["seed"], split=first["split"], scope=declared_scope(first["runtime_id"]),
        features=_probe_features(snapshot, first["decision_feature_at_ms"]), arms=arms, evidence=evidence)
