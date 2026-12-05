"""Cheap public-observation checks before advisory search.

These checks do not authorize a BFT transition, classify a validator as honest,
or claim a general upper bound on the usefulness of committee selection. The
healthy-view bound applies only to the explicitly named Stage 5b objective:
its only committee-dependent healthy-path benefit is an RTT projection, and
its gain rule charges that entire projected improvement as uncertainty.
"""
from __future__ import annotations

from collections import defaultdict

from abobft.common import Configuration, ProtocolRejected
from abobft.stage5b.calibration import _current_committee


FROZEN_MEASURED_OBJECTIVE = "stage5b_measured_v1"
FROZEN_MEASURED_SOURCE_SHA256 = "185ea03ab4898a3de416d55080cac274d0b6be46632d87cbbd237357ced08ec2"


def invocation_guard(complete_path, active, *, objective_model=FROZEN_MEASURED_OBJECTIVE):
    """Return a fresh, auditable decision about invoking an advisory search.

    The caller must supply a newly collected path and certified configurations;
    the helper retains no state or fitness values. A different objective model
    deliberately disables the Stage 5b structural bound. Its source digest is
    recorded as provenance, not used as cryptographic authorization.
    """
    active = active if isinstance(active, Configuration) else Configuration.from_dict(active)
    result = dict(invoke=False, reason="incomplete_public_path", objective_model=objective_model,
        target_chain=active.chain, configuration=active.digest,
        global_outstanding_ids=[], pending_export_count=0,
        scope="advisory invocation only; current observations are not certified honesty or future workload")
    if not isinstance(complete_path, dict):
        return result
    snapshots, parents = complete_path.get("snapshots"), complete_path.get("parents")
    configs = complete_path.get("active_by_chain", {})
    if not isinstance(snapshots, dict) or not isinstance(parents, dict) or not isinstance(configs, dict):
        return result
    leaf = complete_path.get("leaf_chain")
    path = []
    while leaf is not None:
        if leaf not in snapshots or leaf in path:
            return result
        path.append(leaf)
        leaf = parents.get(leaf)
    if active.chain not in path or not path or set(path) != set(snapshots):
        return result
    observed, all_ids = {}, set()
    pending_exports = 0
    for chain in path:
        snapshot = snapshots[chain]
        if not isinstance(snapshot, dict) or snapshot.get("ledger_available") is not True:
            return result
        try:
            configuration = Configuration.from_dict(configs[chain])
        except (KeyError, TypeError, ValueError, ProtocolRejected):
            return result
        if configuration.chain != chain or chain == active.chain and configuration.digest != active.digest:
            return dict(result, reason="certified_context_mismatch")
        ids, pending = snapshot.get("observed_operation_ids"), snapshot.get("pending_operation_ids")
        if (not isinstance(ids, list) or not isinstance(pending, list)
                or any(not isinstance(identity, str) for identity in ids + pending)
                or len(set(ids)) != len(ids)):
            return result
        observed[chain] = set(ids)
        all_ids.update(ids)
        all_ids.update(pending)
        exports = snapshot.get("pending_exports")
        if not isinstance(exports, dict):
            return result
        for row in exports.values():
            if not isinstance(row, dict):
                return result
            destination = row.get("destination_chain", parents.get(chain))
            if chain not in parents or destination != parents[chain]:
                return dict(result, reason="export_hierarchy_mismatch")
            pending_exports += 1
    outstanding = sorted(all_ids - observed[path[-1]])
    result.update(global_outstanding_ids=outstanding, pending_export_count=pending_exports,
        observed_path=path)
    if not outstanding and not pending_exports:
        return dict(result, reason="no_observed_forward_or_receipt_work")
    if objective_model != FROZEN_MEASURED_OBJECTIVE:
        return dict(result, invoke=True, reason="work_present_model_specific_assessment_required")
    target = snapshots[active.chain]
    nodes = target.get("nodes")
    if (not isinstance(nodes, list) or any(not isinstance(row, dict)
            or row.get("status") is not None and not isinstance(row["status"], dict)
            for row in nodes)):
        return dict(result, reason="invalid_public_current_view")
    try:
        current = _current_committee(target, active)
    except (KeyError, TypeError, ValueError, ProtocolRejected):
        return dict(result, reason="invalid_public_current_view")
    result.update(current_view=current, model_source_sha256=FROZEN_MEASURED_SOURCE_SHA256)
    if (current["quorum_observed_current_view"] and current["quorum_available"]
            and current["leader_available"]):
        return dict(result, reason="frozen_model_has_no_positive_healthy_view_gain",
            conservative_service_gain_upper_bound_ms=0.,
            bound_scope="Stage 5b measured objective only: equal work multiplicities; 100% RTT projection allowance; nonnegative stage and switching costs")
    return dict(result, invoke=True, reason="current_view_unsettled_or_unavailable_assessment_required")
