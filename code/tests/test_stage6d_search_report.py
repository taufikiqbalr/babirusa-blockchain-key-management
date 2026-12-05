"""Every denominator and multiplicity slot survives missing optimizer output."""
import importlib.util
from copy import deepcopy
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
spec = importlib.util.spec_from_file_location("stage6d_search_report_test", ROOT / "scripts/report_stage6d_search.py")
reporter = importlib.util.module_from_spec(spec)
spec.loader.exec_module(reporter)


def fixture():
    plan = dict(split="validation", primary_profiles=["p"], supplemental_profiles=["s"],
        public_seeds=[1, 2, 3, 4], methods=["babirusa", "greedy", "retain"],
        budgets=[dict(kind="evaluations", value=40)],
        cases=[dict(case_id=f"{profile}{seed}", profile=profile, public_seed=seed)
            for seed in (1, 2, 3, 4) for profile in ("p", "s")])
    rows = []
    for case in plan["cases"]:
        for method in plan["methods"]:
            # Supplemental effect is deliberately reversed; it must never
            # leak into the primary seed-block test or primary rank summary.
            score = (1 if method == "babirusa" else 2) if case["profile"] == "p" else (100 if method == "babirusa" else 1)
            rows.append(dict(**case, method=method, budget_kind="evaluations", budget_value=40,
                assessed_endpoint=True, selected_score_ms=score, charged_score_ms=score+1,
                evaluations=1, unique_evaluations=1, external_cpu_ms=1., cpu_overrun_ms=0.,
                exact_relative_gap=None))
    return plan, rows


def test_primary_seed_block_inference_excludes_supplemental_profile():
    plan, rows = fixture()
    result = reporter.summarize(plan, rows)
    greedy = next(r for r in result["paired_comparisons"] if r["baseline"] == "greedy")
    assert greedy["mean_relative_improvement"] == .5
    assert greedy["seed_block_differences"] == [.5]*4
    assert greedy["two_sided_signflip_p"] == .125
    assert greedy["holm_adjusted_p"] == .25
    assert greedy["paired_case_wins"] == 4


def test_missing_paid_prefix_closes_test_without_shrinking_holm_family():
    plan, rows = fixture()
    row = next(r for r in rows if r["case_id"] == "p1" and r["method"] == "retain")
    row.update(assessed_endpoint=False, selected_score_ms=None, charged_score_ms=None, evaluations=0, unique_evaluations=0)
    result = reporter.summarize(plan, rows)
    retain = next(r for r in result["paired_comparisons"] if r["baseline"] == "retain")
    greedy = next(r for r in result["paired_comparisons"] if r["baseline"] == "greedy")
    assert retain["mean_relative_improvement"] is None
    assert retain["two_sided_signflip_p"] is None
    assert retain["missing_case_pairs"] == 1
    assert greedy["holm_adjusted_p"] == .25
    assert greedy["planned_family_size"] == 2
    summary = next(r for r in result["summary"] if r["method"] == "retain")
    assert summary["planned_primary_rows"] == 4 and summary["assessed_primary_rows"] == 3


@pytest.mark.parametrize("mutation", ["duplicate", "missing", "unpaid"])
def test_rejects_matrix_and_identification_errors(mutation):
    plan, rows = fixture()
    if mutation == "duplicate":
        rows.append(deepcopy(rows[0]))
    elif mutation == "missing":
        rows.pop()
    else:
        rows[0]["assessed_endpoint"] = False
    with pytest.raises(ValueError):
        reporter.summarize(plan, rows)


def test_ties_and_losses_remain_in_comparison():
    plan, rows = fixture()
    for row in rows:
        if row["profile"] == "p" and row["method"] == "babirusa":
            row["selected_score_ms"] = 2 if row["public_seed"] <= 2 else 3
    result = reporter.summarize(plan, rows)
    greedy = next(r for r in result["paired_comparisons"] if r["baseline"] == "greedy")
    assert (greedy["paired_case_wins"], greedy["paired_case_ties"], greedy["paired_case_losses"]) == (0, 2, 2)
    assert greedy["mean_relative_improvement"] == -.25
