"""Fresh-plan integrity and accounting compatibility with frozen benchmarks."""
from copy import deepcopy
import json

import pytest

from abobft.common import Configuration, digest
from abobft.stage4 import selection
from abobft.stage5 import benchmarks
from abobft.stage5c import search_study as study


def case():
    # Unit-only fixture seed, outside the predeclared research seed series.
    return benchmarks.make_case("reference_degraded_8_n4", 11)


def test_fresh_plan_keeps_all_profiles_methods_resource_targets_and_no_selected_winners():
    plan = study.study_plan()
    assert plan["public_seeds"] == list(range(2026111501,2026111513))
    assert len(plan["cases"]) == 96 and plan["invocation_count"] == 4992
    assert len(plan["methods"]) == 13 and plan["methods"] == list(study.METHODS)
    assert plan["profiles"] == [p[0] for p in benchmarks.PROFILES]
    assert plan["budgets"] == list(benchmarks.BUDGETS)
    assert plan["cpu_candidate_ceiling"] == 10000 and plan["plan_before_outcomes"]
    assert all(c["snapshot_hash"] == digest(c["snapshot"]) for c in plan["cases"])
    assert plan["prior_primary_source_links"] == study.previous.PRIMARY_SOURCES
    assert study.study_plan(methods=["local"])["cases"] == plan["cases"]
    study.validate_plan(plan)
    for change in (lambda p:p["cases"][0]["snapshot"].update(state_bytes=0),
            lambda p:p.update(cpu_candidate_ceiling=100000),
            lambda p:p["prior_method_mapping"].update(pso="gwo")):
        altered = deepcopy(plan)
        change(altered)
        with pytest.raises(ValueError):
            study.validate_plan(altered)
    with pytest.raises(ValueError, match="fresh"):
        study.study_plan(seeds=[2026110101])


@pytest.mark.parametrize("method", study.METHODS)
def test_adapter_exposes_all_fresh_forecast_calls_and_preserves_feasible_paid_trace(monkeypatch, method):
    context, calls = case(), []
    forecast = selection.forecast
    def counted(*args, **kwargs):
        calls.append((args,kwargs))
        return forecast(*args, **kwargs)
    monkeypatch.setattr(selection, "forecast", counted)
    active, policy = Configuration.from_dict(context["active"]), dict(context["policy"],budget=12)
    result = study.run_search(context["snapshot"],active,policy,13,method)
    accounting = result["native_forecast_accounting"]
    assert len(calls) == accounting["total_calls"] == result["evaluations"]+result["nonsearch_forecast_calls"]
    assert accounting["retention_assessments"] == 1 and accounting["report_assessments"] == 1
    assert result["method"] == method and result["cpu_ms"] >= result["paid_objective_cpu_ms"]
    assert result["candidate"] is not None
    # Remove the counter before offline validation; audit calls are separate
    # from measured invocation resources and cannot inflate its accounting.
    monkeypatch.setattr(selection,"forecast",forecast)
    assert benchmarks._validate_trace(result,context,method,12) >= 1
    assert study.audit_result(result,context)["valid"]


@pytest.mark.parametrize("method", study.METHODS)
def test_cpu_prefix_can_be_empty_without_fabricated_paid_score(monkeypatch, method):
    context, calls = case(), []
    forecast = selection.forecast
    def counted(*args,**kwargs):
        calls.append(True)
        return forecast(*args,**kwargs)
    monkeypatch.setattr(selection,"forecast",counted)
    # Frozen AST instrumentation intentionally holds a private globals copy.
    # Instrument that copy as well when counting its actual forecast calls.
    monkeypatch.setitem(study.previous._NATIVE_CPU.__globals__,"forecast",counted)
    result = study.run_search(context["snapshot"],Configuration.from_dict(context["active"]),
        dict(context["policy"],budget=10000),13,method,budget_kind="cpu",cpu_limit_ms=1e-12)
    assert result["evaluations"] == 0 and result["evaluation_log"] == []
    assert result["selected_score"] == result["baseline_score"]
    assert result["native_forecast_accounting"]["total_calls"] == len(calls) == 1
    assert result["candidate"] is None and result["cpu_boundary_stop"]
    if method not in study.OLD_METHODS:
        assert result["stage5c_native_endpoint"]["selected_score"] is None
        assert result["selected"] is None and result["empty_prefix_retention_fallback"]
    monkeypatch.setattr(selection,"forecast",forecast)
    assert study.audit_result(result,context)["valid"]


def test_unchanged_choice_has_explicit_passive_and_hypothetical_configuration():
    context = case()
    result = study.run_search(context["snapshot"],Configuration.from_dict(context["active"]),
        dict(context["policy"],budget=40),13,"retain")
    assert result["changed"] is False
    assert result["candidate"] is not None and result["stage5c_native_endpoint"]["candidate"] is None
    assert result["hypothetical_candidate_for_benchmark_only"] is True
    assert study.audit_result(result,context)["valid"]


@pytest.mark.parametrize("profile", [p[0] for p in benchmarks.PROFILES])
def test_revised_family_search_handles_both_committee_sizes_parent_cases_and_ineligible_incumbents(profile):
    context = benchmarks.make_case(profile, 11)
    result = study.run_search(context["snapshot"],Configuration.from_dict(context["active"]),
        dict(context["policy"],budget=40),13,"babirusa")
    assert result["evaluations"] == 40
    assert benchmarks._validate_trace(result,context,"babirusa",40) >= 1
    assert study.audit_result(result,context)["valid"]


def test_runner_freezes_plan_before_scores_retains_all_endpoints_and_enumerates_only_after_search(monkeypatch,tmp_path):
    # The small execution uses an explicitly unit-only seed. Research seeds
    # are not consumed to obtain a favourable test result.
    monkeypatch.setattr(study,"PUBLIC_SEEDS",(11,))
    plan = study.study_plan(seeds=(11,),profiles=["reference_degraded_8_n4"],
        methods=["babirusa","no_donation","local","ga","babirusa_v1","pso"],
        budgets=[dict(kind="evaluations",value=6)])
    original, seen, reference_calls = study.run_search, [], []
    def search(*args,**kwargs):
        assert (tmp_path/"run"/"plan.json").exists()
        assert reference_calls == []
        seen.append(args[4])
        return original(*args,**kwargs)
    original_reference = benchmarks.enumerate_reference
    def reference(context):
        assert len(seen) == 6
        reference_calls.append(context["case_id"])
        return original_reference(context)
    monkeypatch.setattr(study,"run_search",search)
    monkeypatch.setattr(benchmarks,"enumerate_reference",reference)
    receipt = study.run_study(tmp_path/"run",plan)
    assert receipt["completed"] and receipt["structural_audit"]["invocations"] == 6
    assert receipt["frozen_runner_receipt"]["offline_reference_states"] == 64
    raw = [json.loads(line) for line in (tmp_path/"run"/"traces.jsonl").read_text().splitlines()]
    assert len(raw) == 6 and set(r["method"] for r in raw) == set(plan["methods"])
    summary = json.loads((tmp_path/"run"/"summary.json").read_text())
    assert {r["baseline"] for r in summary["paired_babirusa_comparisons"]} == set(plan["methods"])-{"babirusa"}
    assert all("holm_adjusted_p_within_budget_family" in r for r in summary["paired_babirusa_comparisons"])
    with pytest.raises(FileExistsError):
        study.run_study(tmp_path/"run",plan)
