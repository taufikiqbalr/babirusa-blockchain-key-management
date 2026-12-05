"""The planned policy denominator and missing follow-up survive reporting."""
import importlib.util
import json
from pathlib import Path

import pytest


@pytest.fixture
def report_module(monkeypatch):
    path = Path(__file__).resolve().parents[1] / 'scripts/report_stage6g_service.py'
    monkeypatch.syspath_prepend(str(path.parent))
    spec = importlib.util.spec_from_file_location('stage6g_policy_report_contract', path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_worker_failure_preserves_every_planned_policy_comparison_and_original(tmp_path, monkeypatch, report_module):
    root = tmp_path / 'input'
    root.mkdir()
    policies = {'idle_legacy': dict(arm_idle_pending_timeout=True, active_voting_only=False),
                'idle_compact': dict(arm_idle_pending_timeout=True, active_voting_only=False),
                'combined_legacy': dict(arm_idle_pending_timeout=True, active_voting_only=True),
                'combined_compact': dict(arm_idle_pending_timeout=True, active_voting_only=True)}
    runs = [dict(index=index, seed=123, revision='revised', scenario='relay_policy', pair_id='block123', arm=policy, mechanism_settings=policies[policy], compact_receipts=policy.endswith('compact'),
        issues=[dict(cohort='postdecision', kind=kind) for kind in ('register', 'rotate', 'revoke') for _ in range(3)])
        for index, policy in enumerate(policies)]
    (root / 'plan.json').write_text(json.dumps(dict(runs=runs, run_count=4, policies=policies,
        reference_policy='idle_legacy', same_runtime_for_all_arms=True)))
    (root / 'receipt.json').write_text(json.dumps(dict(completed=False, source_dependencies_unchanged=True,
        optimizer_executed=False, plan_sha256=report_module.sha(root / 'plan.json'), runs=[dict(name='00_123_revised_idle_legacy', completed=False,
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
    assert len(contrasts) == 3 * 2 * 3 * 4
    assert all(r['reference_policy'] == 'idle_legacy' and r['restricted_cost_reduction_ms'] is None
        and not r['complete_pair'] for r in contrasts)
    aggregate = json.loads((output / 'policy_aggregate.json').read_text())
    assert all(r['h8_mean_ms'] is None for r in aggregate)
    assert 'unidentified' in (output / 'REPORT.md').read_text()


def test_one_missing_block_keeps_entire_policy_mean_unidentified(report_module):
    plan = dict(policies={'idle_legacy': {}}, reference_policy='idle_legacy')
    rows = []
    for ep in report_module.ENDPOINTS:
        for tier in report_module.TIERS:
            for kind in ('all',) + report_module.KINDS:
                planned = 9 if kind == 'all' else 3
                for missing in (False, False, True):
                    rows.append(dict(arm='idle_legacy', endpoint=ep, tier=tier, kind=kind, completed=not missing,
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
    plan = dict(runs=[dict(seed=123)], reference_policy='idle_legacy',
                policies={'idle_legacy': {}, 'combined_compact': {}})
    rows = []
    for ep in report_module.ENDPOINTS:
        for tier in report_module.TIERS:
            for policy in plan['policies']:
                rows.append(dict(seed=123, arm=policy, endpoint=ep, tier=tier, kind='all',
                    completed=True, prefix_audit_passed=policy == 'idle_legacy',
                    execution_error=None if policy == 'idle_legacy' else 'signed audit failed',
                    h8_mean_ms=7500 if policy == 'idle_legacy' else None, timely=0, observed=0, planned=9))
    comparisons = report_module.policy_contrasts(plan, rows)
    assert len(comparisons) == 2 * 3
    assert all(not r['complete_pair'] and r['restricted_cost_reduction_ms'] is None for r in comparisons)


def test_missing_diagnostics_stay_unknown_and_zero_counters_remain_measured_zero(report_module):
    metadata = dict(name='case', index=0, seed=123, arm='combined_compact')
    item = dict(mechanism_settings=dict(arm_idle_pending_timeout=True, active_voting_only=True), compact_receipts=True)
    node = 'local-0/v00'
    raw = dict(schema='stage6g/upstream-diagnostics/v1', collected_ms=123456., node=node,
        chain='local-0', mechanisms=item['mechanism_settings'], routing_counters={},
        receipt_representation=dict(compact_generation=True, reference_schema='abobft-parent-receipt/v2',
            ledger_canonical_bytes=1234,compact_receipts=2,legacy_receipts=0,other_receipts=0,embedded_parent_certificate_bytes=0),
        consensus=dict(active=True, pending=True, sequence=7, view=2),
        intents=dict(queued_total=0, queued_key_updates=0, queued_checkpoint_work=0,
                     queued_control=0, queued_by_kind={}, counters={}),
        relay=dict(pending_exports=0, counters={}))
    case = dict(actual_stop_started_ms=123400., drain_end_ms=123300.,
                statuses={node: dict(runtime=dict(stage3_diagnostics=raw))})
    rows = report_module.diagnostic_rows(metadata, case, item)
    assert len(rows) == 24 and sum(row['diagnostics_recorded'] for row in rows) == 1
    known = next(row for row in rows if row['node'] == node)
    assert known['collected_ms'] == 123456. and known['queued_total'] == 0
    assert known['collected_after_observation_stop'] and known['collected_after_declared_cutoff']
    assert known['pending'] and known['sequence'] == 7 and known['view'] == 2
    assert known['routing_counters'] == known['relay_counters'] == {}
    assert known['raw_diagnostics'] == raw
    for missing in rows[1:]:
        assert missing['queued_total'] is missing['relay_counters'] is missing['collected_ms'] is None
        assert missing['recorded_mechanisms'] is None
        assert not missing['diagnostics_recorded']


def test_recorded_diagnostics_cannot_claim_another_assigned_policy(report_module):
    item = dict(mechanism_settings=dict(arm_idle_pending_timeout=True, active_voting_only=True), compact_receipts=True)
    raw = dict(schema='stage6g/upstream-diagnostics/v1', node='local-0/v00', chain='local-0',
               mechanisms=dict(arm_idle_pending_timeout=False, active_voting_only=True))
    with pytest.raises(AssertionError):
        report_module.diagnostic_rows({}, dict(statuses={'local-0/v00': {
            'runtime': {'stage3_diagnostics': raw}}}), item)


def test_factorial_reductions_retain_single_factor_losses_and_missing_block(report_module):
    plan = dict(runs=[dict(seed=123), dict(seed=124)], primary_alternative='idle_compact')
    rows = []
    costs = {'idle_legacy': 7500., 'idle_compact': 7000., 'combined_legacy': 7600., 'combined_compact': 6500.}
    for seed in (123, 124):
        for ep in report_module.ENDPOINTS:
            for tier in report_module.TIERS:
                for arm, cost in costs.items():
                    rows.append(dict(seed=seed, endpoint=ep, tier=tier, kind='all', arm=arm,
                        completed=True, prefix_audit_passed=True, execution_error=None,
                        h8_mean_ms=None if seed == 124 and arm == 'idle_compact' else cost))
    result = report_module.factorial_contrasts(plan, rows)
    assert len(result) == 12
    for row in result:
        if row['seed'] == 123:
            assert row['combined_cost_reduction_ms'] == 1000.
            assert row['compact_factor_cost_reduction_ms'] == 800.
            assert row['routing_factor_cost_reduction_ms'] == 200.
            assert row['interaction_cost_reduction_ms'] == 600.
            assert row['combined_legacy_h8_mean_ms'] == 7600.
        else:
            assert not row['all_costs_identified']
            assert row['combined_cost_reduction_ms'] is row['compact_factor_cost_reduction_ms'] is None


def test_diagnostic_collected_before_observation_stop_is_rejected(report_module):
    mechanisms = dict(arm_idle_pending_timeout=True, active_voting_only=True)
    raw = dict(schema='stage6g/upstream-diagnostics/v1', node='local-0/v00', chain='local-0',
               mechanisms=mechanisms, collected_ms=999.)
    case = dict(actual_stop_started_ms=1000., statuses={'local-0/v00': {
        'runtime': {'stage3_diagnostics': raw}}})
    with pytest.raises(AssertionError, match='predates observation shutdown'):
        report_module.diagnostic_rows({}, case, dict(mechanism_settings=mechanisms, compact_receipts=True))


def test_all_three_primary_block_contrasts_remain_including_negative_and_unknown(report_module):
    seeds = (2026128001, 2026128002, 2026128003)
    policies = ('idle_legacy', 'idle_compact', 'combined_legacy', 'combined_compact')
    plan = dict(runs=[dict(seed=seed) for seed in seeds], policies={p: {} for p in policies},
                reference_policy='idle_legacy', primary_alternative='idle_compact')
    rows = []
    for seed in seeds:
        for ep in report_module.ENDPOINTS:
            for tier in report_module.TIERS:
                for arm in policies:
                    cost = 7500. if arm == 'idle_legacy' else 7600.
                    if seed == seeds[-1] and arm == 'idle_compact':
                        cost = None
                    rows.append(dict(seed=seed, endpoint=ep, tier=tier, kind='all', arm=arm,
                        h8_mean_ms=cost, timely=0, observed=0, planned=9, completed=True,
                        prefix_audit_passed=True, execution_error=None))
    contrasts = report_module.policy_contrasts(plan, rows)
    primary = [row for row in contrasts if row['primary_comparison']]
    assert len(contrasts) == 3 * 2 * 3 * 3 and len(primary) == 3 * 2 * 3
    assert {row['seed'] for row in primary} == set(seeds)
    assert all(row['restricted_cost_reduction_ms'] == -100. for row in primary if row['seed'] != seeds[-1])
    assert all(row['restricted_cost_reduction_ms'] is None and not row['complete_pair']
               for row in primary if row['seed'] == seeds[-1])


def test_compaction_is_paired_with_the_same_routing_and_preserves_every_lifecycle(report_module):
    policies = ('idle_legacy', 'idle_compact', 'combined_legacy', 'combined_compact')
    plan = dict(runs=[dict(seed=123)], policies={p: {} for p in policies},
                reference_policy='idle_legacy', primary_alternative='idle_compact')
    rows = []
    for ep in report_module.ENDPOINTS:
        for tier in report_module.TIERS:
            for kind in ('all',) + report_module.KINDS:
                for policy, cost in zip(policies, (7000., 6800., 6500., 6900.)):
                    rows.append(dict(seed=123, endpoint=ep, tier=tier, kind=kind, arm=policy,
                        h8_mean_ms=None if kind == 'revoke' and policy == 'combined_compact' else cost,
                        timely=1, observed=2, planned=9 if kind == 'all' else 3,
                        completed=True, prefix_audit_passed=True, execution_error=None))
    pairs = report_module.compact_pair_contrasts(plan, rows)
    assert len(pairs) == 2 * 2 * 3 * 4
    assert {(r['reference_policy'], r['alternative_policy']) for r in pairs} == {
        ('idle_legacy', 'idle_compact'), ('combined_legacy', 'combined_compact')}
    assert {r['kind'] for r in pairs} == {'all', 'register', 'rotate', 'revoke'}
    for r in pairs:
        if not r['active_voting_only']:
            assert r['restricted_cost_reduction_ms'] == 200. and r['primary_comparison']
        elif r['kind'] == 'revoke':
            assert r['restricted_cost_reduction_ms'] is None and not r['complete_pair']
        else:
            assert r['restricted_cost_reduction_ms'] == -400. and not r['primary_comparison']
    factorial = report_module.factorial_contrasts(plan, rows)
    assert len(factorial) == 2 * 3 * 4
    for r in factorial:
        if r['kind'] == 'revoke':
            assert not r['all_costs_identified'] and r['compact_factor_cost_reduction_ms'] is None
        else:
            assert r['compact_factor_cost_reduction_ms'] == -100.
            assert r['routing_factor_cost_reduction_ms'] == 200.
            assert r['interaction_cost_reduction_ms'] == -600.


def test_partial_postcutoff_representation_data_never_becomes_a_population_zero(report_module):
    plan = dict(policies={'idle_compact': {}})
    rows = [dict(arm='idle_compact', tier=tier, diagnostics_recorded=known, active=True,
        ledger_canonical_bytes=100 if known else None,
        compact_receipt_count=2 if known else None, legacy_receipt_count=0 if known else None,
        other_receipt_count=0 if known else None,
        embedded_parent_certificate_bytes=0 if known else None)
        for tier in report_module.TIERS for known in (True, False)]
    result = report_module.receipt_diagnostic_aggregate(plan, rows)
    assert len(result) == 3
    for r in result:
        assert r['planned_node_snapshots'] == 2 and r['recorded_node_snapshots'] == r['missing_node_snapshots'] == 1
        assert r['compact_receipt_count_sum'] is r['legacy_receipt_count_sum'] is None
        assert r['embedded_parent_certificate_bytes_sum'] is r['ledger_canonical_bytes_mean'] is None
    for row in rows:
        row.update(diagnostics_recorded=True, ledger_canonical_bytes=100, compact_receipt_count=2,
                   legacy_receipt_count=0,other_receipt_count=0,embedded_parent_certificate_bytes=0)
    complete = report_module.receipt_diagnostic_aggregate(plan, rows)
    assert all(r['compact_receipt_count_sum'] == 4 and r['legacy_receipt_count_sum'] == 0
               and r['ledger_canonical_bytes_mean'] == 100 for r in complete)


@pytest.mark.parametrize('field,value', [('compact_generation', False), ('compact_generation', 1),
    ('ledger_canonical_bytes', -1), ('compact_receipts', True), ('reference_schema', 'unknown')])
def test_wrong_or_malformed_receipt_representation_diagnostics_are_rejected(report_module, field, value):
    item = dict(mechanism_settings=dict(arm_idle_pending_timeout=True, active_voting_only=False), compact_receipts=True)
    representation = dict(compact_generation=True, reference_schema='abobft-parent-receipt/v2',
        ledger_canonical_bytes=1234, compact_receipts=2, legacy_receipts=0, other_receipts=0,
        embedded_parent_certificate_bytes=0)
    representation[field] = value
    raw = dict(schema='stage6g/upstream-diagnostics/v1', collected_ms=1001.,node='local-0/v00',chain='local-0',
               mechanisms=item['mechanism_settings'],receipt_representation=representation)
    case = dict(actual_stop_started_ms=1000.,statuses={'local-0/v00':{'runtime':{'stage3_diagnostics':raw}}})
    with pytest.raises(AssertionError):
        report_module.diagnostic_rows({},case,item)


def test_archive_report_binds_actual_worker_node_configs_and_frozen_observer_before_using_results(
        tmp_path, monkeypatch, report_module):
    """No process starts; an incomplete fixture may have no measured outcomes."""
    from abobft.stage6g import observer
    scripts = Path(__file__).resolve().parents[1] / 'scripts'
    spec = importlib.util.spec_from_file_location('stage6g_worker_report_fixture', scripts/'run_stage6g_service.py')
    runner = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(runner)
    plan = runner.make_plan()
    item = plan['runs'][0]
    root = tmp_path / 'input'
    root.mkdir()
    name = f"{item['index']:02d}_{item['seed']}_{item['revision']}_{item['arm']}"
    closed = root / name
    itempath = tmp_path / 'item.json'
    itempath.write_text(json.dumps(item))

    async def stopped_fixture(directory, actual_item, *, deployment_class):
        deployment = observer.diagnostic_deployment(deployment_class, actual_item)(
            directory,seed=actual_item['seed'],trace_id=actual_item['trace_id'])
        assert not deployment.processes
        return {'all_processes_stopped':True,'completed':False}

    monkeypatch.setattr(observer,'run_diagnostic_case',stopped_fixture)
    monkeypatch.setattr(report_module,'plots',lambda *args:None)
    runner.worker(runner.common.ROOT,itempath,closed)
    case=dict(prespecified_item=item,prescribed_transitions=[],observer_version=plan['observer_revision'],
              cohort=[],cohort_tags={},events=[],statuses={})
    (closed/'case.json').write_text(json.dumps(case))
    (root/'plan.json').write_text(json.dumps(plan))
    receipt=dict(completed=False,source_dependencies_unchanged=True,optimizer_executed=False,
        plan_sha256=report_module.sha(root/'plan.json'),runs=[dict(name=name,completed=False,
        extraction_passed=False,prefix_audit_passed=False,case_sha256=report_module.sha(closed/'case.json'),
        error='fixture deliberately has no certified extraction')])
    (root/'receipt.json').write_text(json.dumps(receipt))
    report_module.report(root,tmp_path/'valid_report')
    configs=json.loads((tmp_path/'valid_report/assigned_configurations.json').read_text())
    assert len(configs)==3 and all(r['node_module']=='abobft.stage6g.node' for r in configs)
    assert all(r['compact_receipts']==item['compact_receipts'] for r in configs)
    summaries=json.loads((tmp_path/'valid_report/arm_tier_kind_summaries.json').read_text())
    assert all(r['h8_mean_ms'] is None for r in summaries)
    path=closed/'local-0.config.json'
    original=path.read_text()
    tampered=json.loads(original)
    tampered['stage6g']['compact_receipts']=not item['compact_receipts']
    path.write_text(json.dumps(tampered))
    with pytest.raises(AssertionError,match='configuration changed'):
        report_module.report(root,tmp_path/'tampered_config_report')
    path.write_text(original)
    worker_path=closed/'worker_receipt.json'
    worker=json.loads(worker_path.read_text())
    worker['observer_sha256']='0'*64
    worker_path.write_text(json.dumps(worker))
    with pytest.raises(AssertionError):
        report_module.report(root,tmp_path/'tampered_observer_report')
