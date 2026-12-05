"""Scientific accounting checks, not tests asserting Babirusa wins."""
from copy import deepcopy
import json

import pytest

from abobft.common import Configuration, digest
from abobft.stage4.selection import optimize
from abobft.stage5.benchmarks import (METHODS, PROFILES, PUBLIC_SEEDS, _signflip_pvalue,
    _validate_trace, enumerate_reference, make_case, run_study, study_plan, summarize_rows)


def test_plan_is_method_independent_and_predeclares_all_conditions():
    plan=study_plan()
    assert plan["invocation_count"]==8*12*14*4
    assert len(plan["cases"])==96
    assert plan["budgets"]==[{"kind":"evaluations","value":40},{"kind":"evaluations","value":120},
                              {"kind":"cpu","value":2.0},{"kind":"cpu","value":5.0}]
    assert plan["forecast_is_not_service"] is True
    for case in plan["cases"]:
        assert case["snapshot_hash"]==digest(case["snapshot"])
    smaller=study_plan(methods=["babirusa"])
    assert smaller["cases"]==plan["cases"]


@pytest.mark.parametrize("profile",[profile[0] for profile in PROFILES])
def test_snapshot_determinism_and_input_validation(profile):
    case=make_case(profile,PUBLIC_SEEDS[0])
    assert case==make_case(profile,PUBLIC_SEEDS[0])
    assert case["snapshot"]["chain"]==case["active"]["chain"]
    result=optimize(case["snapshot"],Configuration.from_dict(case["active"]),dict(case["policy"],budget=5),21)
    _validate_trace(result,case,"babirusa",5)


def test_exact_reference_contains_all_64_states_and_no_search_input():
    case=make_case(PROFILES[0][0],PUBLIC_SEEDS[0])
    before=deepcopy(case)
    reference=enumerate_reference(case)
    assert reference["state_count"]==64
    assert len({(tuple(row["members"]),row["leader"]) for row in reference["states"]})==64
    assert reference["optimum"]["score_ms"]==min(row["score_ms"] for row in reference["states"])
    assert case==before
    assert enumerate_reference(make_case(PROFILES[1][0],PUBLIC_SEEDS[0])) is None


def test_trace_validator_rejects_inconsistent_scores_counts_and_parents():
    case=make_case(PROFILES[0][0],PUBLIC_SEEDS[0])
    result=optimize(case["snapshot"],Configuration.from_dict(case["active"]),dict(case["policy"],budget=5),21)
    for mutate in (lambda value:value.update(evaluations=1),
                   lambda value:value["evaluation_log"][0].update(score_ms=1),
                   lambda value:value["evaluation_log"][0].update(parent_call_ids=[0])):
        altered=deepcopy(result)
        mutate(altered)
        with pytest.raises(ValueError):
            _validate_trace(altered,case,"babirusa",5)


def test_seed_block_comparison_averages_profiles_and_retains_losses():
    rows=[]
    for seed in range(3):
        for profile in range(2):
            for method,score in (("babirusa",12),("greedy",10)):
                rows.append(dict(case_id=f"{seed}:{profile}",public_seed=seed,method=method,
                    budget_kind="evaluations",budget_value=40,selected_score_ms=score,
                    external_cpu_ms=1,evaluations=4,unique_evaluations=3,
                    exact_relative_gap=None,cpu_overrun_ms=0))
    summary=summarize_rows(rows)
    pair=summary["paired_babirusa_comparisons"][0]
    assert pair["seed_blocks"]==3
    assert pair["paired_case_losses"]==6
    assert pair["mean_seed_block_relative_improvement"]==pytest.approx(-.2)
    assert pair["two_sided_exact_signflip_p"]==.25
    assert pair["holm_adjusted_p_within_budget_family"]==.25
    assert all(row["within_block_rank"]==2 for row in rows if row["method"]=="babirusa")
    assert _signflip_pvalue([0,0,0])==1


def test_runner_preserves_raw_duplicates_refuses_overwrite_and_audits_after_search(tmp_path):
    plan=study_plan(seeds=PUBLIC_SEEDS[:1],profiles=[PROFILES[0][0]],methods=["babirusa","greedy"],
                    budgets=[dict(kind="evaluations",value=5)])
    calls=[]
    def search(snapshot,active,policy,seed,method,**kwargs):
        assert "offline_reference" not in snapshot
        calls.append(method)
        return optimize(snapshot,active,policy,seed,method)
    output=tmp_path/"study"
    receipt=run_study(output,plan,search=search)
    assert receipt["completed"] and receipt["invocations"]==2
    assert receipt["offline_reference_states"]==64
    traces=[json.loads(line) for line in (output/"traces.jsonl").read_text().splitlines()]
    assert len(traces)==2
    assert len(calls)==2
    assert all(row["result"]["evaluations"]==len(row["result"]["evaluation_log"]) for row in traces)
    with pytest.raises(FileExistsError):
        run_study(output,plan,search=search)


def test_invalid_budget_and_method_rejected():
    with pytest.raises(ValueError):
        study_plan(methods=["desired_winner"])
    with pytest.raises(ValueError):
        study_plan(budgets=[dict(kind="cpu",value=float("nan"))])
