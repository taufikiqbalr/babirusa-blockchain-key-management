"""The planned policy denominator and missing follow-up survive reporting."""
import importlib.util
import json
from pathlib import Path

import pytest


@pytest.fixture
def report_module(monkeypatch):
    path = Path(__file__).resolve().parents[1] / 'scripts/report_stage6e_service.py'
    monkeypatch.syspath_prepend(str(path.parent))
    spec = importlib.util.spec_from_file_location('stage6e_policy_report_contract', path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_worker_failure_preserves_every_planned_policy_comparison_and_original(tmp_path, monkeypatch, report_module):
    root = tmp_path / 'input'
    root.mkdir()
    policies = {key: {} for key in ('full_all', 'empty_first', 'coldaware_first_full', 'duplex_empty_first')}
    runs = [dict(index=index, seed=123, revision='revised', scenario='relay_policy', pair_id='block123', arm=policy,
        issues=[dict(cohort='postdecision', kind=kind) for kind in ('register', 'rotate', 'revoke') for _ in range(3)])
        for index, policy in enumerate(policies)]
    (root / 'plan.json').write_text(json.dumps(dict(runs=runs, run_count=4, policies=policies,
        reference_policy='empty_first', same_runtime_for_all_arms=True)))
    (root / 'receipt.json').write_text(json.dumps(dict(completed=False, source_dependencies_unchanged=True,
        optimizer_executed=False, plan_sha256=report_module.sha(root / 'plan.json'), runs=[dict(name='00_123_revised_full_all', completed=False,
            prefix_audit_passed=False, extraction_passed=False, error='worker failed before startup')])) )
    monkeypatch.setattr(report_module, 'plots', lambda *args: None)
    output = tmp_path / 'report'
    report_module.report(root, output)
    summaries = json.loads((output / 'arm_tier_kind_summaries.json').read_text())
    assert len(summaries) == 4 * 2 * 3 * 4
    global_rows = [r for r in summaries if (r['endpoint'], r['tier'], r['kind']) == ('active_committee_qc', 'global', 'all')]
    assert len(global_rows) == 4
    assert {r['arm'] for r in global_rows} == set(policies)
    for row in global_rows:
        assert row['planned'] == row['unidentified_cost'] == 9 and row['h8_mean_ms'] is None
        assert row['endpoint_rows'] == row['dispatched'] == row['admission_acknowledged'] == 0
    assert sum(r['executed'] for r in global_rows) == 1
    contrasts = json.loads((output / 'policy_contrasts.json').read_text())
    assert len(contrasts) == 3 * 2 * 3
    assert all(r['reference_policy'] == 'empty_first' and r['restricted_cost_reduction_ms'] is None
        and not r['complete_pair'] for r in contrasts)
    aggregate = json.loads((output / 'policy_aggregate.json').read_text())
    assert all(r['h8_mean_ms'] is None for r in aggregate)
    assert 'unidentified' in (output / 'REPORT.md').read_text()


def test_one_missing_block_keeps_entire_policy_mean_unidentified(report_module):
    plan = dict(policies={'empty_first': {}}, reference_policy='empty_first')
    rows = []
    for ep in report_module.ENDPOINTS:
        for tier in report_module.TIERS:
            for kind in ('all',) + report_module.KINDS:
                planned = 9 if kind == 'all' else 3
                for missing in (False, False, True):
                    rows.append(dict(arm='empty_first', endpoint=ep, tier=tier, kind=kind, completed=not missing,
                        planned=planned, endpoint_rows=0 if missing else planned,
                        dispatched=0 if missing else planned, admission_acknowledged=0, observed=0, timely=0,
                        late_observed=0, mature_censored=0 if missing else planned,
                        planned_after_stop=0, unidentified_cost=planned if missing else 0,
                        h8_mean_ms=None if missing else 8000.0))
    result = report_module.policy_aggregate(plan, rows)
    assert len(result) == 2 * 3 * 4
    for row in result:
        assert row['blocks'] == 3 and row['completed_arms'] == 2 and row['h8_mean_ms'] is None
        assert row['unidentified_cost'] == (9 if row['kind'] == 'all' else 3)
        assert row['mature_censored'] == 2 * row['unidentified_cost']


def test_mature_censor_cap_and_late_event_do_not_turn_into_timely_success(report_module):
    endpoint = lambda observed, duration: dict(event_observed=observed, duration_ms=duration, horizon_ms=8000,
        mature_followup=True, planned_after_stop=False, restricted_cost_ms=8000)
    summary = report_module.summarize([endpoint(True, 9000), endpoint(False, 10000)],
        planned=2, dispatched=2, acknowledged=0)
    assert summary['h8_mean_ms'] == 8000 and summary['timely'] == 0
    assert summary['observed'] == summary['late_observed'] == summary['mature_censored'] == 1
    assert summary['admission_acknowledged'] == 0


def test_administrative_completion_with_failed_audit_is_not_a_complete_comparison(report_module):
    plan = dict(runs=[dict(seed=123)], reference_policy='empty_first',
                policies={'empty_first': {}, 'duplex_empty_first': {}})
    rows = []
    for ep in report_module.ENDPOINTS:
        for tier in report_module.TIERS:
            for policy in plan['policies']:
                rows.append(dict(seed=123, arm=policy, endpoint=ep, tier=tier, kind='all',
                    completed=True, prefix_audit_passed=policy == 'empty_first',
                    execution_error=None if policy == 'empty_first' else 'signed audit failed',
                    h8_mean_ms=7500 if policy == 'empty_first' else None, timely=0, observed=0, planned=9))
    comparisons = report_module.policy_contrasts(plan, rows)
    assert len(comparisons) == 2 * 3
    assert all(not r['complete_pair'] and r['restricted_cost_reduction_ms'] is None for r in comparisons)
