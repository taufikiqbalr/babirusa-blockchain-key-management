"""Paid search on one supported public snapshot for an integration diagnostic.

The unchanged Stage 4 scalar is an engineering proxy, not a calibrated
complete-path forecast. A prescribed diagnostic may install its best feasible
paid proposal; this module never authorizes or installs any epoch.
"""
from __future__ import annotations

from time import perf_counter, process_time

from ..common import Configuration, ProtocolRejected, canonical, digest
from ..stage4 import selection
from ..stage6.telemetry_v2 import summarize_snapshot
from .search import audit_trace, optimize


METHODS = ("retain", "greedy", "local", "babirusa")


def assess_snapshot(snapshot, active, *, method, budget, seed, at_ms, max_age_ms):
    cpu_start, wall_start = process_time(), perf_counter()
    if method not in METHODS or not isinstance(active, Configuration):
        raise ProtocolRejected("declared diagnostic selector and verified authority required")
    summary = summarize_snapshot(snapshot, max_age_ms=max_age_ms, at_ms=at_ms)
    if not summary["supported"] or snapshot["active_configuration"] != active.to_dict():
        raise ProtocolRejected("unsupported or changed public selection context")
    rows = []
    for row in summary["nodes"]:
        node = row["node"]
        try:
            suffix = int(node.rsplit('/v', 1)[1])
        except (IndexError, ValueError):
            raise ProtocolRejected("diagnostic requires its pinned node/domain mapping") from None
        if (not row["knowledge_supported"] or row["median_rtt_ms"] is None
                or row["valid_rounds"] != row["observed_rounds"]):
            raise ProtocolRejected("diagnostic requires complete supported candidate probes")
        rows.append(dict(node=node, domain=suffix % 4, available=True,
            rtt_ms=row["median_rtt_ms"], failure_rate=0.0))
    metadata = summary["public_ledger_metadata"]
    if metadata is None:
        raise ProtocolRejected("diagnostic requires recorded public ledger metadata")
    model_snapshot = dict(chain=active.chain, observed_at_ms=at_ms, nodes=rows,
        state_bytes=metadata["state_bytes"], offered_operations=metadata["operations_count"],
        pending_originals=0, pending_originals_known=False, oldest_age_ms=0,
        parent=dict(chain=None, available=True, rtt_ms=0.0, pending_originals=0))
    policy = dict(budget=budget, domain_cap=1, family_count=3,
        horizon_ms=8000.0, deadline_ms=8000.0)
    checked_rows, policy = selection._inputs(model_snapshot, active, policy)
    forecasts = []
    original = active.members, active.leader

    def objective(members, leader):
        value = selection.forecast(model_snapshot, active, members, leader, policy,
            switching=(members, leader) != original)
        forecasts.append(value)
        return value["score_ms"]

    result = optimize(objective, checked_rows, active, budget=budget, seed=seed,
        method=method, domain_cap=1, family_count=3)
    audit = audit_trace(result, checked_rows, active, domain_cap=1)
    if result["evaluations"] != len(forecasts) or any(not row["objective_ok"] for row in result["evaluation_log"]):
        raise ProtocolRejected("paid diagnostic forecast accounting mismatch")
    selected = result["selected"]
    report = None
    if selected is not None:
        members, leader = tuple(selected["members"]), selected["leader"]
        report = selection.forecast(model_snapshot, active, members, leader, policy,
            switching=(members, leader) != original)
    assessment = dict(schema="stage6d/paid-public-selection/v1", method=method, invoked=True,
        seed=seed, budget=budget, active=active.to_dict(), snapshot_digest=digest(snapshot),
        assessed_at_ms=at_ms, model_snapshot=model_snapshot, policy=policy,
        result=result, structural_audit=audit, candidate=result["candidate"],
        paid_calls=len(forecasts), report_calls=int(report is not None),
        total_forecast_calls=len(forecasts)+int(report is not None),
        paid_forecasts=forecasts, selected_forecast=report,
        installed=False, installation_policy="prescribed best paid feasible candidate if changed; fresh authority checks and certified PREPARE/READY/ACTIVATE still required",
        scope="uncalibrated engineering proxy on fresh measured RTT; zero backlog explicitly unknown, reference capacity only; no fault schedule, future load or service-outcome labels")
    canonical(assessment)
    assessment["external_cpu_ms"] = 1000*(process_time()-cpu_start)
    assessment["external_wall_ms"] = 1000*(perf_counter()-wall_start)
    assessment["cpu_charged_proxy_ms"] = None if report is None else report["score_ms"]+assessment["external_cpu_ms"]
    return assessment
