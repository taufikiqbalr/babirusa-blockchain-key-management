"""Reporting must preserve all assigned cells and the frozen expansion gate."""
from copy import deepcopy
import importlib.util
from pathlib import Path


_path=Path(__file__).resolve().parents[1]/"scripts"/"report_stage5_service.py"
_spec=importlib.util.spec_from_file_location("stage5_service_report",_path)
report=importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(report)


def mock():
    from abobft.stage5.service import trace_plan
    plan=dict(run_count=32,runs=[],expansion_gate=dict(minimum_disruption_mean_fraction_advantage=.1,
        comparators=["greedy","local"],policy="continuity",positive_in_every_development_seed=True,
        maximum_stable_mean_fraction_loss=.05,no_lower_mean_global_observation_fraction_at_drain=True,
        all_runs_audited_and_full_windows=True))
    rows=[]
    for seed in (1,2):
        for case in ("stable","hierarchical_disruption"):
            for policy in report.POLICIES:
                for method in report.METHODS:
                    item=dict(seed=seed,case=case,method=method,reference_policy=policy,index=len(rows))
                    plan["runs"].append(item)
                    rows.append(dict(**item,arm=report.arm_of(item),completed=True,audit_passed=True,case_hash_matches=True,
                        metrics=dict(offered_count=3,tiers=dict(global_=None)),controller={}))
                    score=.9 if case=="stable" else (.8 if method=="babirusa" else .5)
                    rows[-1]["metrics"]["tiers"]={"global":dict(observed_timely_fraction_all_offered=score,observed=3)}
    receipt=dict(completed_declared_matrix=True,all_windows_complete=True,all_prefix_audits_passed=True,sources_unchanged=True)
    return plan,receipt,rows


def test_gate_is_exact_and_negative_results_fail_without_replacement():
    plan,receipt,rows=mock()
    assert report.expansion_gate(plan,receipt,rows,[])["passed"]
    altered=deepcopy(rows)
    next(row for row in altered if row["seed"]==1 and row["case"]=="hierarchical_disruption"
         and row["reference_policy"]=="continuity" and row["method"]=="babirusa")["metrics"]["tiers"]["global"]["observed_timely_fraction_all_offered"]=.4
    assert not report.expansion_gate(plan,receipt,altered,[])["passed"]


def test_missing_or_failed_audit_and_source_change_cannot_pass():
    plan,receipt,rows=mock()
    assert not report.expansion_gate(plan,receipt,rows[:-1],[plan["runs"][-1]])["passed"]
    rows[0]["audit_passed"]=False
    assert not report.expansion_gate(plan,receipt,rows,[])["passed"]
    rows[0]["audit_passed"]=True
    receipt["sources_unchanged"]=False
    assert not report.expansion_gate(plan,receipt,rows,[])["passed"]


def test_drain_condition_is_checked_separately_for_each_case():
    plan,receipt,rows=mock()
    bab=next(row for row in rows if row["seed"]==1 and row["case"]=="stable" and row["reference_policy"]=="continuity" and row["method"]=="babirusa")
    bab["metrics"]["tiers"]["global"]["observed"]=2
    gate=report.expansion_gate(plan,receipt,rows,[])
    assert not gate["passed"]
    assert all(not item["checks"]["no_lower_mean_global_observation_fraction_at_drain"] for item in gate["results"]["comparator_checks"])
