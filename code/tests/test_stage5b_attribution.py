"""Controlled variation accounting and null controls, not superiority tests."""
from copy import deepcopy
import json
import math

import pytest

from abobft.common import Configuration, ProtocolRejected, canonical, digest
from abobft.stage4.selection import forecast, _neighbors
from abobft.stage5b import operator_attribution as study


def fixture():
    active=Configuration("local-0",0,("n0","n1","n2","n3"),"n0")
    snapshot=dict(chain="local-0",observed_at_ms=10000,
        nodes=[dict(node=f"n{i}",domain=i%4,available=True,rtt_ms=10+3*i,
            failure_rate=.01*(i%3)) for i in range(12)],
        parent=dict(chain="regional-0",available=True,rtt_ms=20,pending_originals=2),
        pending_originals=4,pending_ages_ms=[0,100,200,300],oldest_age_ms=300,
        offered_operations=4,state_bytes=4096)
    policy=dict(budget=120)
    context=study.prepare_context(snapshot,active,policy,557,opportunities=160)
    return snapshot,active,policy,context


OPERATORS=[operator for operators in study.GROUPS.values() for operator in operators]


@pytest.mark.parametrize("operator",OPERATORS)
def test_counts_provenance_feasibility_and_gains_include_every_failed_improvement(operator):
    snapshot,active,policy,context=fixture()
    original_snapshot,original_context=deepcopy(snapshot),deepcopy(context)
    result=study.run_operator_pair(snapshot,active,policy,context,557,operator,paid_budget=40)
    assert snapshot==original_snapshot and context==original_context
    assert result["evaluations"]==40
    assert result["paid_counts"]["parent_assessment"]==3
    assert result["offspring_calls"]==(33 if operator in study.GROUPS["relocation"] else 37)
    trace=result["evaluation_log"]
    rows={r["node"]:r for r in snapshot["nodes"]}
    best=math.inf
    for i,row in enumerate(trace):
        assert row["call_id"]==i
        assert row["members"]==sorted(set(row["members"]))
        assert len(row["members"])==4 and row["leader"] in row["members"]
        assert len({rows[n]["domain"] for n in row["members"]})==4
        assert all(parent<i for parent in row["parent_call_ids"])
        changed=(tuple(row["members"]),row["leader"])!=(active.members,active.leader)
        assert row["forecast"]==forecast(snapshot,active,row["members"],row["leader"],policy,switching=changed)
        if i:
            assert row["best_paid_before_ms"]==best
            assert row["best_ever_gain_ms"]==max(0,best-row["score_ms"])
        best=min(best,row["score_ms"])
        assert row["best_paid_after_ms"]==best
        if row["role"]=="offspring":
            first,second=row["parent_call_ids"]
            assert first<3 and second<3 and first!=second
            assert row["matched_recipient"]["score_ms"]==trace[first]["score_ms"]
            assert row["matched_donor"]["members"]==trace[second]["members"]
            assert row["realized_recipient_gain_ms"]==trace[first]["score_ms"]-row["score_ms"]
            assert row["positive_recipient_gain_ms"]==max(0,row["realized_recipient_gain_ms"])
    assert result["selected_score_ms"]==best
    assert trace[result["selected_call_id"]]["score_ms"]==best
    assert result["extra_objective_calls"]==0
    assert result["cpu_ms"]>=result["objective_cpu_ms"]>0
    canonical(result)


def test_family_arms_have_identical_scored_parents_and_per_opportunity_context():
    snapshot,active,policy,context=fixture()
    arms=[study.run_operator_pair(snapshot,active,policy,context,557,operator,paid_budget=40)
        for operator in study.GROUPS["family"]]
    def comparable(row):
        return {k:row[k] for k in ("call_id","members","leader","score_ms","forecast")}
    assert all([comparable(r) for r in a["evaluation_log"][:3]]==[
        comparable(r) for r in arms[0]["evaluation_log"][:3]] for a in arms)
    for i in range(3,40):
        rows=[a["evaluation_log"][i] for a in arms]
        assert len({r["opportunity_id"] for r in rows})==1
        assert len({r["opportunity_seed"] for r in rows})==1
        assert all(r["matched_recipient"]==rows[0]["matched_recipient"] for r in rows)
        assert all(r["matched_donor"]==rows[0]["matched_donor"] for r in rows)


def test_donation_reports_real_donor_exclusive_import_and_not_chance_overlap_as_donation():
    snapshot,active,policy,context=fixture()
    donated=study.run_operator_pair(snapshot,active,policy,context,557,"family_donation",paid_budget=120)
    offspring=[r for r in donated["evaluation_log"] if r["role"]=="offspring"]
    assert any(r["donated_nodes"] for r in offspring)
    for r in offspring:
        expected=sorted(set(r["members"]) & (set(r["matched_donor"]["members"])-set(r["matched_recipient"]["members"])))
        assert r["donated_nodes"]==r["donor_imported_nodes"]==expected
    independent=study.run_operator_pair(snapshot,active,policy,context,557,"recipient_only_neighbor",paid_budget=120)
    for r in independent["evaluation_log"]:
        if r["role"]=="offspring":
            assert not r["variation"]["uses_donor"]
            assert r["donated_nodes"]==r["donor_imported_nodes"]==[]


def test_tusk_is_identical_to_matched_uniform_feasible_neighbor_control():
    snapshot,active,policy,context=fixture()
    one=study.run_operator_pair(snapshot,active,policy,context,557,"tusk_refinement",paid_budget=120)
    two=study.run_operator_pair(snapshot,active,policy,context,557,"uniform_feasible_neighbor",paid_budget=120)
    for a,b in zip(one["evaluation_log"],two["evaluation_log"]):
        assert (a["members"],a["leader"],a["score_ms"],a["parent_call_ids"])==(
            b["members"],b["leader"],b["score_ms"],b["parent_call_ids"])
        if a["role"]=="offspring":
            parent=(tuple(a["matched_recipient"]["members"]),a["matched_recipient"]["leader"])
            assert (tuple(a["members"]),a["leader"]) in list(_neighbors(parent,
                {r["node"]:r for r in snapshot["nodes"]},1))
    assert one["selected_score_ms"]==two["selected_score_ms"]


def test_relocation_and_scout_share_paid_stagnation_state_and_no_unpaid_fitness_probes():
    snapshot,active,policy,context=fixture()
    calls=[]
    def objective(*args,**kwargs):
        calls.append((args[2],args[3]))
        return forecast(*args,**kwargs)
    arms=[study.run_operator_pair(snapshot,active,policy,context,557,name,paid_budget=40,objective=objective)
        for name in study.GROUPS["relocation"]]
    assert len(calls)==80
    for arm in arms:
        trace=arm["evaluation_log"]
        assert [r["role"] for r in trace[:7]]==["parent_assessment"]*3+["stagnation_repeat"]*4
        assert all(r["best_ever_gain_ms"]==0 for r in trace[3:7])
        assert all(r["duplicate_of_call_id"] is not None for r in trace[3:7])
        assert arm["paid_counts"]["stagnation_repeat"]==4
    for a,b in zip(arms[0]["evaluation_log"],arms[1]["evaluation_log"]):
        if a["role"]=="offspring":
            assert a["matched_recipient"]==b["matched_recipient"]
            assert a["opportunity_seed"]==b["opportunity_seed"]
            assert 1<=a["variation"]["generated_candidates"]<=21
            assert b["variation"]["generated_candidates"]==1


@pytest.mark.parametrize("operator",OPERATORS)
def test_duplicates_are_re_evaluated_and_cpu_exhaustion_does_not_invent_parent_scores(operator):
    snapshot,active,policy,context=fixture()
    calls=[]
    def flat(*args,**kwargs):
        calls.append(True)
        return {"score_ms":100.0}
    result=study.run_operator_pair(snapshot,active,policy,context,557,operator,paid_budget=40,objective=flat)
    assert len(calls)==40 and result["evaluations"]==40
    assert result["successful_offspring"]==0
    assert result["offspring_success_fraction"]==0
    assert all(r["best_ever_gain_ms"]==0 for r in result["evaluation_log"])
    calls.clear()
    stopped=study.run_operator_pair(snapshot,active,policy,context,557,operator,
        budget_kind="cpu",paid_budget=519,cpu_limit_ms=1e-12,objective=flat)
    assert calls==[]
    assert stopped["evaluations"]==0
    assert stopped["operator_sample_valid"] is False
    assert stopped["selected_score_ms"] is None
    assert stopped["mean_signed_recipient_gain_ms"] is None
    assert stopped["cpu_boundary_stop"] is True
    assert stopped["cpu_overshoot_ms"]>0


@pytest.mark.parametrize("operator",OPERATORS)
def test_cpu_stop_has_completed_paid_prefix_and_keeps_any_invalid_microtrial_raw(operator):
    snapshot,active,policy,context=fixture()
    result=study.run_operator_pair(snapshot,active,policy,context,557,operator,
        budget_kind="cpu",paid_budget=519,cpu_limit_ms=2)
    assert result["cpu_ms"]>=2
    assert result["cpu_boundary_stop"] is True
    trace=result["evaluation_log"]
    assert result["evaluations"]==len(trace)<519
    if trace:
        assert result["selected_score_ms"]==min(r["score_ms"] for r in trace)
    else:
        assert result["selected_score_ms"] is None


def test_context_binding_and_bad_offspring_objective_are_rejected():
    snapshot,active,policy,context=fixture()
    broken=deepcopy(context)
    broken["opportunities"][0]["donor_family"]=broken["opportunities"][0]["recipient_family"]
    with pytest.raises(ProtocolRejected,match="opportunity"):
        study.run_operator_pair(snapshot,active,policy,broken,557,"family_donation")
    snapshot["state_bytes"]+=1
    with pytest.raises(ProtocolRejected,match="does not bind"):
        study.run_operator_pair(snapshot,active,policy,context,557,"family_donation")
    snapshot["state_bytes"]-=1
    with pytest.raises(ProtocolRejected,match="finite score"):
        study.run_operator_pair(snapshot,active,policy,context,557,"family_donation",
            objective=lambda *a,**k:{"score_ms":float("nan")})


def test_plan_uses_fresh_development_seeds_and_prepares_context_without_objectives(monkeypatch):
    monkeypatch.setattr(study.selection,"forecast",lambda *a,**k:(_ for _ in ()).throw(
        AssertionError("plan generation must not assess an objective")))
    plan=study.attribution_plan(seeds=study.PUBLIC_SEEDS[:1],profiles=("stable_16_n4",))
    assert plan["public_seeds"]==[2026110401]
    assert plan["invocation_count"]==28
    assert plan["plan_before_outcomes"] is True
    assert plan["objective_bonus_for_biological_labels"] is False
    assert len(plan["cases"][0]["parent_context"]["opportunities"])==512
    with pytest.raises(ValueError,match="reserved"):
        study.attribution_plan(seeds=(2026110101,))


def test_runner_freezes_plan_handles_custom_objective_and_refuses_overwrite(tmp_path):
    snapshot,active,policy,context=fixture()
    case=dict(case_id="unit_hand_fixture",profile="unit_only",public_seed=1,snapshot=snapshot,
        active=active.to_dict(),policy=policy,parent_context=context,context_seed=557)
    plan=dict(objective_label="unit_flat",cases=[case],regimes=[dict(kind="evaluations",value=12)],
        cpu_paid_ceiling=167,invocation_count=7,scope="unit_test_not_research")
    checks=[]
    def flat(*args,**kwargs):
        assert (tmp_path/"case"/"plan.json").exists()
        checks.append(True)
        return {"score_ms":100.0}
    output=tmp_path/"case"
    receipt=study.run_attribution_study(output,plan,objective=flat,objective_label="unit_flat")
    assert receipt["completed"] and receipt["invocations"]==7
    assert len(checks)==84
    assert json.loads((output/"plan.json").read_text())==plan
    endpoints=json.loads((output/"endpoints.json").read_text())
    assert all(r["evaluations"]==12 for r in endpoints)
    assert all(r["selected_score_ms"]==100 for r in endpoints)
    summary=json.loads((output/"summary.json").read_text())
    assert summary["invalid_operator_sample_arms"]==0
    assert all(r["paired_ties"]==1 for r in summary["paired_contrasts"])
    assert receipt["plan_hash"]==digest(plan)
    with pytest.raises(FileExistsError):
        study.run_attribution_study(output,plan,objective=flat,objective_label="unit_flat")
    with pytest.raises(ValueError,match="differs"):
        study.run_attribution_study(tmp_path/"bad",plan,objective=flat)


def test_failure_keeps_plan_and_raw_partial_artifacts(tmp_path):
    snapshot,active,policy,context=fixture()
    plan=dict(objective_label="injected_failure",cases=[dict(case_id="unit",profile="unit",public_seed=1,
        snapshot=snapshot,active=active.to_dict(),policy=policy,parent_context=context,context_seed=557)],
        regimes=[dict(kind="evaluations",value=12)],cpu_paid_ceiling=167,invocation_count=7,scope="unit_test")
    output=tmp_path/"failed"
    def fail(*a,**k):
        raise RuntimeError("injected research call failure")
    with pytest.raises(RuntimeError,match="injected research"):
        study.run_attribution_study(output,plan,objective=fail,objective_label="injected_failure")
    assert (output/"plan.json").exists() and (output/"traces.jsonl").exists()
    error=json.loads((output/"failure.json").read_text())
    assert error["completed"] is False and error["completed_invocations"]==0
    assert not (output/"receipt.json").exists()
