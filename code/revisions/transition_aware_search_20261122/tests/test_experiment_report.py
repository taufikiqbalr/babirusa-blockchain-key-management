"""Statistical calculations and the independent-case aggregation rule."""
from pathlib import Path
import importlib.util
import pytest

path = Path(__file__).resolve().parents[1] / 'analysis/experiment_report.py'
spec = importlib.util.spec_from_file_location('experiment_report_tested', path)
report = importlib.util.module_from_spec(spec)
spec.loader.exec_module(report)


def test_holm_corrected_values_preserve_original_order():
    assert report.holm([.04, .01, .03]) == pytest.approx([.06, .03, .06])


def test_sign_flip_all_ties_and_strong_effect():
    assert report.sign_flip([0.] * 12, 1, draws=999) == 1.
    assert report.sign_flip([1.] * 20, 1, draws=9999) < .001


def test_bootstrap_constant_paired_effect():
    result = report.paired_interval([10.] * 12, [12.] * 12, 1, draws=1000)
    assert result['reduction_ci_low_ms'] == result['reduction_ci_high_ms'] == 2.
    assert result['reduction_ci_low_pct'] == pytest.approx(100./6.)


def test_two_workloads_form_one_case_without_record_weighting():
    rows = []
    for workload, value in (('ordinary', 10.), ('boundary_burst', 30.)):
        rows.append(dict(block=0, arm='babirusa', allowance='evaluation', workload=workload,
            profile='balanced', site_count=8, duration_ms=12000., replicate=0,
            **{key: value for key in report.METRICS}))
    result = report.aggregate_cases(rows)
    assert len(result) == 1 and result[0]['global_H8_ms'] == 20.
    with pytest.raises(RuntimeError, match='Complete paired workloads'):
        report.aggregate_cases(rows[:1])
