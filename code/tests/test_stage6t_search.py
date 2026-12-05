"""Optimizer accounting and paid family attribution, without a live chain."""
from copy import deepcopy

import pytest

from abobft.common import Configuration, ProtocolRejected
from abobft.stage6d import search as previous
from abobft.stage6t.search import NEW_METHODS, audit_trace, optimize


def fixture():
    rows=[dict(node=f"n{i}",domain=i%4,available=True,rtt_ms=float(2+i),failure_rate=0.0)
          for i in range(8)]
    active=Configuration("global",0,tuple(f"n{i}" for i in range(4)),"n0")
    return rows,active


def scalar(members,leader):
    # Unit fixture only: the benchmark retains independently generated models.
    return float(sum(int(n[1:]) for n in members)+.3*int(leader[1:]))


@pytest.mark.parametrize("method",NEW_METHODS)
@pytest.mark.parametrize("budget",[1,2,7,40,120])
def test_paid_budget_ancestry_and_first_best(method,budget):
    rows,active=fixture();calls=[]
    def objective(members,leader):
        calls.append((members,leader));return scalar(members,leader)
    before=deepcopy(rows)
    result=optimize(objective,rows,active,budget=budget,seed=902,method=method)
    assert rows==before and result["installed"] is False
    assert result["evaluations"]==len(calls)<=budget
    assert calls==[(tuple(r["members"]),r["leader"]) for r in result["evaluation_log"]]
    assert result["selected_score"]==min(scalar(*x) for x in calls)
    assert audit_trace(result,rows,active)["valid"]
    assert result["objective_cpu_ms"]<=result["cpu_ms"]


@pytest.mark.parametrize("method",NEW_METHODS)
def test_fixed_evaluation_proposals_do_not_depend_on_measured_cpu(method):
    rows,active=fixture()
    a=optimize(scalar,rows,active,budget=80,seed=15,method=method)
    b=optimize(scalar,rows,active,budget=80,seed=15,method=method)
    def stripped(result):
        return [{k:v for k,v in row.items() if k!="objective_cpu_ms"} for row in result["evaluation_log"]]
    assert stripped(a)==stripped(b)
    assert a["auditions"]==b["auditions"]


def test_family_auditions_share_one_paid_parent_and_update_at_pair_boundary():
    rows,active=fixture()
    result=optimize(lambda m,l:100-scalar(m,l),rows,active,budget=120,seed=7)
    pairs=[p for p in result["auditions"] if p["complete"]]
    assert pairs
    trace=result["evaluation_log"]
    for pair in pairs:
        solo,other=[trace[pair[key]] for key in ("solo_call_id","cooperative_call_id")]
        assert solo["parent_call_ids"][0]==other["parent_call_ids"][0]==pair["parent_call_id"]
        assert solo["family_center_before_call_id"]==other["family_center_before_call_id"]
        assert solo["family_update_to_call_id"] is None
        parent=trace[pair["parent_call_id"]]
        assert pair["incremental_credit"]==max(0,min(parent["score"],solo["score"])-other["score"])/2
    assert audit_trace(result,rows,active)["valid"]


def test_structural_screening_does_not_reuse_a_score_and_control_repeats_are_paid():
    rows,active=fixture()
    for method in ("babirusa","paired_shake","no_screening"):
        calls=[]
        def objective(m,l):calls.append((m,l));return 1.0
        result=optimize(objective,rows,active,budget=180,seed=11,method=method)
        assert len(calls)==result["evaluations"]
        assert audit_trace(result,rows,active)["valid"]
        if method!="no_screening":
            for row in result["evaluation_log"]:
                if row["operator"] not in {"incumbent","feasible_repair","shared_greedy_setup"}:
                    assert row["duplicate_of_call_id"] is None
        else:
            assert result["evaluations"]==180 and result["duplicates"]>0


@pytest.mark.parametrize("method",["no_cooperation","paired_shake"])
def test_generic_controls_never_claim_a_donor(method):
    rows,active=fixture();result=optimize(scalar,rows,active,budget=80,seed=5,method=method)
    assert all(row["donor_family_id"] is None for row in result["evaluation_log"])
    assert audit_trace(result,rows,active)["genuine_donation_calls"]==0


def test_all_failed_calls_are_paid_without_unpaid_retention_endpoint():
    rows,active=fixture();calls=[]
    def objective(m,l):calls.append((m,l));raise ValueError("unavailable objective")
    result=optimize(objective,rows,active,budget=21,seed=8)
    assert len(calls)==result["evaluations"]==result["failed_objective_calls"]
    assert result["selected"] is None and result["candidate"] is None
    assert result["selected_call_id"] is None and result["selected_score"] is None
    assert audit_trace(result,rows,active)["valid"]


def test_no_feasible_rows_have_no_objective_call():
    rows,active=fixture()
    for row in rows:row["available"]=False
    result=optimize(lambda *_:pytest.fail("unpaid fallback"),rows,active,budget=30,seed=8)
    assert result["evaluations"]==0 and result["selected"] is None
    assert audit_trace(result,rows,active)["valid"]


def test_cpu_stop_does_not_fabricate_a_paid_first_choice():
    rows,active=fixture()
    result=optimize(scalar,rows,active,budget=100,seed=8,cpu_limit_ms=1e-12)
    assert result["cpu_boundary_stop"] and result["evaluations"]==0
    assert result["selected_score"] is None and result["cpu_overshoot_ms"]>=0
    assert audit_trace(result,rows,active)["valid"]


@pytest.mark.parametrize("method,mapped",[("babirusa_d","babirusa"),("local","local"),
    ("multi_start_local","multi_start_local"),("greedy","greedy"),("ga","ga"),("retain","retain")])
def test_historical_controls_preserve_paid_choice_sequence(method,mapped):
    rows,active=fixture()
    a=optimize(scalar,rows,active,budget=40,seed=1,method=method)
    b=previous.optimize(scalar,rows,active,budget=40,seed=1,method=mapped)
    assert [(r["members"],r["leader"],r["score"]) for r in a["evaluation_log"]]==[
        (r["members"],r["leader"],r["score"]) for r in b["evaluation_log"]]
    assert a["selected_call_id"]==b["selected_call_id"]
    assert audit_trace(a,rows,active)["valid"]


@pytest.mark.parametrize("field,value",[("budget",0),("budget",True),("seed",None),
    ("domain_cap",False),("family_count",0),("cpu_limit_ms",float("nan"))])
def test_invalid_parameters_reject_before_objective(field,value):
    rows,active=fixture();kwargs=dict(budget=20,seed=1);kwargs[field]=value
    with pytest.raises(ProtocolRejected):optimize(lambda *_:pytest.fail("called"),rows,active,**kwargs)


@pytest.mark.parametrize("mutation",["selected","duplicate","parent","credit","boundary"])
def test_auditor_rejects_corrupted_accounting(mutation):
    rows,active=fixture();result=optimize(scalar,rows,active,budget=50,seed=1)
    if mutation=="selected":result["selected_call_id"]=999
    elif mutation=="duplicate":result["evaluation_log"][0]["duplicate_of_call_id"]=0
    elif mutation=="parent":result["evaluation_log"][-1]["parent_call_ids"]=[999]
    elif mutation=="credit":result["auditions"][0]["incremental_credit"]+=1
    else:result["evaluation_log"][0]["family_center_before_call_id"]=0
    with pytest.raises(ProtocolRejected):audit_trace(result,rows,active)


@pytest.mark.parametrize("mutation",["donated_genes","stale_recipient","forced_update",
    "selected_geometry","installed","credit_after","counts","operator","final_credit"])
def test_auditor_rejects_mislabeled_family_attribution(mutation):
    rows,active=fixture()
    result=optimize(lambda m,l:100-scalar(m,l),rows,active,budget=120,seed=7)
    trace=result["evaluation_log"]
    donations=[row for row in trace if row["donor_family_id"] is not None]
    assert donations and result["auditions"]
    if mutation=="donated_genes":donations[0]["donated_nodes"]=[]
    elif mutation=="stale_recipient":donations[0]["parent_call_ids"][0]=0
    elif mutation=="forced_update":
        row=next(r for r in trace if r["family_update_to_call_id"] is None)
        row["family_update_to_call_id"]=row["call_id"]
        row["family_update_reason"]="paid_explorer_reseed"
    elif mutation=="selected_geometry":
        result["selected"]["leader"]=next(n for n in result["selected"]["members"] if n!=result["selected"]["leader"])
    elif mutation=="installed":result["installed"]=True
    elif mutation=="credit_after":result["auditions"][0]["credit_after"]+=1
    elif mutation=="counts":result["operator_counts"]["true_family_donation"]+=1
    elif mutation=="operator":donations[0]["operator"]="solo_honing"
    else:result["family_credits"]["0"]+=1
    with pytest.raises(ProtocolRejected):audit_trace(result,rows,active)


def test_finite_extreme_scores_do_not_overflow_the_paid_credit():
    rows,active=fixture()
    def extreme(members,leader):
        return -1e308 if sum(int(n[1:]) for n in members)>15 else 1e308
    result=optimize(extreme,rows,active,budget=100,seed=7)
    assert result["auditions"]
    assert all(0<=p["incremental_credit"]<=1e308 for p in result["auditions"])
    assert audit_trace(result,rows,active)["valid"]


def test_expired_unpaid_scout_does_not_reset_paid_family_credit(monkeypatch):
    from itertools import combinations
    from abobft.stage6t import search
    rows,active=fixture();clock=[0.];draws=[0];paid=[]
    original_draw=search.base._draw
    def draw(*args,**kwargs):
        draws[0]+=1
        if draws[0]==4:
            # Expire between the scout draw and its pre-objective CPU check.
            options=[(m,l) for m in combinations([r["node"] for r in rows],4) for l in m
                     if search.feasible(m,l,{r["node"]:r for r in rows},4,1) and (m,l) not in paid]
            assert options
            clock[0]=1.
            return options[0]
        return original_draw(*args,**kwargs)
    def objective(members,leader):
        paid.append((members,leader))
        return 100. if len(paid)<11 else 90.-len(paid)
    monkeypatch.setattr(search,"process_time",lambda:clock[0])
    monkeypatch.setattr(search.base,"_draw",draw)
    result=search.optimize(objective,rows,active,budget=100,seed=7,cpu_limit_ms=.5)
    assert draws[0]==4 and result["cpu_boundary_stop"]
    assert result["auditions"] and any(p["incremental_credit"]>0 for p in result["auditions"])
    assert result["evaluation_log"][-1]["operator"]!="independent_scout"
    assert result["evaluations"]==len(paid)
    assert search.audit_trace(result,rows,active)["valid"]
