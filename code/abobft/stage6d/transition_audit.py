"""Bind a diagnostic's signed epoch change to its exact paid selection.

This changes the extraction contract for selector diagnostics, whose feasible
committee may mix incumbent and incoming members. It changes no consensus
authority or runtime rule. Historical prescribed-arm studies retain their
original, fixed-candidate extractor.
"""
from __future__ import annotations

from pathlib import Path

from ..common import Certificate, Configuration, ProtocolRejected, digest, verify_certificate
from ..stage4 import selection
from ..stage6.calibration_service import TARGET
from ..stage6.measurements import _certified_transition as fixed_transition
from ..stage6.measurements import _read_history_copy
from .search import audit_trace, feasible


def _require(value, description):
    if not value:
        raise ProtocolRejected("stage6d transition audit: " + description)


def _paid_candidate(case):
    assessments = case.get("selector_assessments", [])
    _require(isinstance(assessments, list) and len(assessments) <= 1,
             "one preserved paid selector assessment")
    if not assessments or assessments[0].get("invoked") is not True:
        _require(not case["prescribed_transitions"] and not case.get("intervention_attempts"),
                 "uninvoked selector cannot authorize a transition")
        return None
    assessment = assessments[0]
    _require(assessment.get("schema") == "stage6d/paid-public-selection/v1",
             "paid assessment schema")
    active = Configuration.from_dict(assessment["active"])
    expected = Configuration(TARGET, 0, tuple(f"global-0/v{i:02}" for i in range(4)),
                             "global-0/v00")
    _require(active == expected, "paid selection active authority")
    snapshots = case.get("public_samples", [])
    _require(isinstance(snapshots, list) and len(snapshots) == 1
             and assessment["snapshot_digest"] == digest(snapshots[0])
             and snapshots[0].get("active_configuration") == active.to_dict()
             and assessment["assessed_at_ms"] == case.get("decision_feature_at_ms"),
             "paid selection differs from preserved public snapshot or decision boundary")
    item = case.get("prespecified_item", {})
    _require(assessment["method"] == item.get("selector_method") == case["arm"],
             "paid method differs from its declared diagnostic arm")
    rows, policy = selection._inputs(assessment["model_snapshot"], active, assessment["policy"])
    _require(policy["domain_cap"] == 1 and set(rows) == {f"global-0/v{i:02}" for i in range(8)}
             and all(type(row["domain"]) is int and row["domain"] == int(node[-2:]) % 4
                     for node, row in rows.items()), "pinned public node/domain pool and cap one")
    result = assessment["result"]
    _require(result["method"] == assessment["method"]
             and result["budget"] == assessment["budget"] == item.get("selector_budget")
             and result["seed"] == assessment["seed"] == item.get("selector_seed"),
             "paid search method, ceiling and seed differ from declaration")
    structural = audit_trace(result, rows, active, domain_cap=1)
    _require(structural == assessment["structural_audit"] and structural["valid"]
             and assessment["paid_calls"] == result["evaluations"], "native paid-trace audit")
    _require(assessment["candidate"] == result["candidate"], "assessment changed its paid candidate")
    if result["candidate"] is None:
        _require(not case["prescribed_transitions"] and not case.get("intervention_attempts"),
                 "unchanged paid selection cannot authorize a transition")
        return None
    candidate = Configuration.from_dict(result["candidate"])
    _require(candidate.chain == active.chain and candidate.epoch == active.epoch + 1
             and candidate.previous == active.digest
             and feasible(candidate.members, candidate.leader, rows, len(active.members), 1),
             "selected candidate must extend paid authority and be feasible")
    return active, candidate


def certified_transition(directory, case):
    """Read signed evidence from copies; observations alone are insufficient."""
    if ("selector_assessments" not in case
            and case.get("prespecified_item", {}).get("scenario") != "selector_diagnostic"):
        return fixed_transition(directory, case)
    try:
        selected = _paid_candidate(case)
        if selected is None:
            return dict(attempted=False, certified=False, duration_ms=None, event_observed=False)
        selected_active, selected_candidate = selected
        transitions = case["prescribed_transitions"]
        _require(len(transitions) <= 1, "only one prescribed global transition")
        if not transitions:
            return dict(attempted=bool(case.get("intervention_attempts")), certified=False,
                        duration_ms=None, event_observed=False)
        transition = transitions[0]
        if "candidate" not in transition:
            return dict(attempted=True, certified=False, duration_ms=None, event_observed=False)
        active = Configuration.from_dict(transition["active"])
        candidate = Configuration.from_dict(transition["candidate"])
        _require(active == selected_active and candidate == selected_candidate,
                 "prescribed transition differs from exact paid selected candidate or authority")
        # The remaining proof and observation checks preserve the historical
        # extractor's PREPARE/READY/ACTIVATE verification contract verbatim.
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
                             and command["candidate"] == candidate.to_dict(),
                             "certified PREPARE names another candidate")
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
        certified = found_certified and observed
        duration = None if not observed else activated - transition["started_ms"]
        _require(duration is None or duration >= 0, "negative transition duration")
        return dict(attempted=True, certified=certified, duration_ms=duration, event_observed=observed)
    except (KeyError, TypeError, ValueError, AttributeError, IndexError) as exc:
        if isinstance(exc, ProtocolRejected):
            raise
        raise ProtocolRejected("stage6d transition audit: malformed paid selection or signed transition") from exc


audit_transition = certified_transition
