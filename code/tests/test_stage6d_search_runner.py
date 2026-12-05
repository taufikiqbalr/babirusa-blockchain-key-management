"""Accounting and frozen-design contracts; these are not performance trials."""
import importlib.util
from copy import deepcopy
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
spec = importlib.util.spec_from_file_location("stage6d_search_runner_test", ROOT / "scripts/run_stage6d_search.py")
runner = importlib.util.module_from_spec(spec)
spec.loader.exec_module(runner)


def test_disjoint_frozen_design_and_complete_method_family():
    development, validation = runner.study_plan("development"), runner.study_plan("validation")
    assert set(development["public_seeds"]).isdisjoint(validation["public_seeds"])
    assert development["invocation_count"] == 936
    assert validation["invocation_count"] == 5616
    assert len(validation["primary_profiles"]) == 8
    assert len(validation["supplemental_profiles"]) == 1
    assert len(validation["methods"]) == 13
    assert "multi_start_local" in validation["methods"]


@pytest.mark.parametrize("field", ["methods", "public_seeds", "primary_profiles", "budgets"])
def test_rejects_design_mutation(field):
    plan = runner.study_plan("validation")
    plan[field] = plan[field][:-1]
    with pytest.raises(ValueError, match="predeclared"):
        runner.validate_plan(plan)


def test_supplemental_reference_has_independent_input_without_objective_change():
    a = runner.make_case("degraded_16_n4", 2026133999)
    b = runner.make_case("reference_degraded_16_n4", 2026133999)
    assert a["public_seed"] == b["public_seed"]
    assert a["policy"] == b["policy"]
    assert a["snapshot_hash"] != b["snapshot_hash"]
    assert b["pool_size"] == 16 and b["committee_size"] == 4


@pytest.mark.parametrize("method", runner.METHODS)
def test_common_forecast_paid_provenance_and_nonsearch_call_cost(method):
    case = runner.make_case("reference_degraded_8_n4", 2026133999)
    result = runner.run_method(case, method, dict(kind="evaluations", value=8))
    assert runner.audit_result(result, case, method, 8) >= 1
    counts = result["native_forecast_accounting"]
    assert counts["paid_candidate_calls"] == result["evaluations"]
    assert counts["retention_assessments"] == 1
    assert counts["report_assessments"] == 1
    assert counts["total_calls"] == result["evaluations"] + 2


def test_score_and_selected_trace_tampering_rejected():
    case = runner.make_case("reference_degraded_8_n4", 2026133999)
    result = runner.run_method(case, "babirusa", dict(kind="evaluations", value=8))
    bad = deepcopy(result)
    bad["evaluation_log"][0]["score_ms"] += 1
    with pytest.raises(ValueError, match="paid score"):
        runner.audit_result(bad, case, "babirusa", 8)
    bad = deepcopy(result)
    bad["selected_call_id"] = len(bad["evaluation_log"])
    with pytest.raises(ValueError, match="selected endpoint"):
        runner.audit_result(bad, case, "babirusa", 8)


@pytest.mark.parametrize("method", runner.METHODS)
def test_cpu_expiry_never_credits_unpaid_retention_as_optimizer_success(method):
    case = runner.make_case("reference_degraded_8_n4", 2026133999)
    result = runner.run_method(case, method, dict(kind="cpu", value=1e-9))
    assert result["evaluations"] == 0
    assert result["selected_call_id"] is None
    assert result["native_forecast_accounting"]["retention_assessments"] == 1
    assert result["native_forecast_accounting"]["report_assessments"] == 0
    assert runner.audit_result(result, case, method, 10000) == 0


def test_validation_requires_preserved_completed_development(tmp_path):
    with pytest.raises(ValueError, match="development receipt"):
        runner.run_study(tmp_path / "not_started", runner.study_plan("validation"))
    assert not (tmp_path / "not_started").exists()


def test_exact_reference_count_and_best_state():
    # The small oracle verifies enumeration machinery without opening the
    # validation reference or optimizing any validation seed.
    case = runner.make_case("reference_degraded_8_n4", 2026133999)
    reference = runner.reference(case)
    assert reference["state_count"] == 64
    assert reference["optimum"]["score_ms"] == min(r["score_ms"] for r in reference["states"])
