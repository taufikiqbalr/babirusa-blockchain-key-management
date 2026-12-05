"""Mechanism and audit tests; these are not performance measurements."""
from copy import deepcopy
import json
from time import process_time

import pytest
from abobft.common import ProtocolRejected, digest
from abobft.stage6ad import architecture, model
from abobft.stage6ak import adapter, service_model
import bulk_forecast
import controller_modes as modes
import paid_controller as historical
import transition_controller as control
import transition_objective as objective
import warm_start
from service_gate import waiting_cost


@pytest.fixture
def public_context():
    case = service_model.with_public_assumptions(architecture.make_case(7712))
    installed = architecture.decode(case, architecture.initial_vector(case))
    chains = installed['local_chains'] + installed['regional_chains'] + [installed['global_chain']]
    release = dict(schema='level2/causal-release-state/v1', now_ms=0., network=[],
        chains=[dict(chain=row['chain'], tier=row['tier'], active=None, ready=[], pending=[],
            unexported_originals=0, app_blocks=0, app_flush_due_ms=None,
            export_flush_due_ms=None, debts=[]) for row in chains])
    obs = dict(installed_plan_digest=digest(installed), public_case_digest=digest(case),
        now_ms=0., horizon_ms=3000., network_inflight_packets=0, chains=[], release_state=release)
    return case, installed, obs


def paid(public_context):
    case, installed, obs = public_context
    with adapter.context():
        rows = [control._pilot_pay(case, installed, spec, i, process_time())
            for i, spec in enumerate(modes.pilot_specs(case, installed))]
    prepared = bulk_forecast.prepare(case, rows[0], obs)
    return rows, prepared


@pytest.mark.parametrize('method', control.METHODS)
@pytest.mark.parametrize('variant', objective.VARIANTS)
def test_every_selector_same_context_paid_budget_and_independent_audit(public_context, method, variant):
    case, installed, obs = public_context
    result = control.make_controller(method, variant, budget=24, cpu_limit_ms=None, seed=91)(case, installed, obs)
    result = json.loads(json.dumps(result, allow_nan=False))
    native = result['native_audit']
    assert native['pilot_calls'] == 7
    assert native['total_paid_calls'] == native['pilot_calls'] + native['engine_calls'] <= 24
    engine = native['engine_result']
    assert engine is not None
    assert engine['evaluation_log'][0]['plan'] == installed
    snapshot_digest = digest(native['search_objective_snapshot'])
    for row in engine['evaluation_log']:
        if row['error'] is None:
            if variant == 'transition':
                details = row['evaluation_result']['transition_search']
                assert details['snapshot_digest'] == snapshot_digest
                if details['applied']:
                    assert row['score'] == details['steady_score'] + details['recovery_wait_ms']
            else:
                assert 'transition_search' not in row['evaluation_result']
    assert control.audit_decision(case, installed, obs, result)['valid']
    assert adapter.restored() and modes.restored() and warm_start.restored() and objective.restored()


def test_same_inherited_family_configuration_and_donation_only_ablation():
    for method in ('babirusa', 'greedy', 'matched_local'):
        assert control._engine_definition(method) == historical._engine_definition(method)
    original = control._engine_definition('babirusa')[1]['config']
    disabled = control._engine_definition('babirusa_no_donation')[1]['config']
    assert {key for key in original if original[key] != disabled[key]} == {'cooperation'}
    assert original['cooperation'] is True and disabled['cooperation'] is False


def test_exact_gate_cost_plus_resource_penalty_at_same_frozen_time(public_context):
    case, installed, obs = public_context
    rows, prepared = paid(public_context)
    wall = 23.5
    snapshot = objective.prepare(case, prepared, wall)
    options = bulk_forecast.prepare_candidates(case, rows, prepared)
    gate = bulk_forecast.choose(case, rows, prepared, wall, candidates=options)
    by_id = {row['call_id']: row for row in rows}
    for option in gate['candidate_assessments']:
        row = by_id[option['call_id']]
        value = objective.score(case, row['plan'], row['evaluation_result'], installed, snapshot)
        resource = row['evaluation_result']['components']['resource_penalty_ms']
        assert value['score'] == pytest.approx(option['predicted_cost_ms'] + resource)
        assert value['metrics'] == row['evaluation_result']['metrics']
        assert value['components'] == row['evaluation_result']['components']
        assert value['feasible'] == row['evaluation_result']['feasible']


def test_repeat_candidates_are_recomputed_and_context_restores_on_exception(public_context, monkeypatch):
    case, installed, _ = public_context
    rows, prepared = paid(public_context)
    snapshot = objective.prepare(case, prepared, 12.)
    calls = []
    original = service_model.evaluate
    def counted(case, plan, *, config=None):
        calls.append(digest(plan))
        return original(case, plan, config=config)
    monkeypatch.setattr(service_model, 'evaluate', counted)
    with pytest.raises(RuntimeError):
        with adapter.context(), objective.context(case, prepared, snapshot, 'transition'):
            first = model.evaluate(case, installed)
            second = model.evaluate(case, installed)
            assert first == second
            raise RuntimeError('fixture interruption')
    assert calls == [digest(installed), digest(installed)]
    assert adapter.restored() and objective.restored()


def test_snapshot_is_stationary_and_rejects_stale_context(public_context):
    case, installed, obs = public_context
    rows, prepared = paid(public_context)
    snapshot = objective.prepare(case, prepared, 12.)
    assert objective.prepare(case, prepared, 12.) == snapshot
    with adapter.context(), objective.context(case, prepared, snapshot, 'transition'):
        a = model.evaluate(case, rows[1]['plan'])
        b = model.evaluate(case, rows[2]['plan'])
        c = model.evaluate(case, rows[1]['plan'])
        assert a == c
        with pytest.raises(ProtocolRejected, match='one public case'):
            model.evaluate(deepcopy(case), installed)
    tampered = deepcopy(snapshot); tampered['horizon_ms'] += 1.
    with pytest.raises(ProtocolRejected, match='unmodified public-state'):
        with adapter.context(), objective.context(case, prepared, tampered, 'transition'):
            pass
    for field in ('installed_plan_digest', 'public_case_digest'):
        bad = deepcopy(obs); bad[field] = 'incorrect'
        with pytest.raises(ProtocolRejected):
            control.make_controller('babirusa', budget=7, cpu_limit_ms=None)(case, installed, bad)
    bad = deepcopy(obs); bad['release_state']['now_ms'] = 100.
    with pytest.raises(ProtocolRejected):
        control.make_controller('babirusa', budget=7, cpu_limit_ms=None)(case, installed, bad)


def test_finite_horizon_transition_cost_can_reverse_steady_preference(public_context):
    case, installed, _ = public_context
    rows, prepared = paid(public_context)
    snapshot = objective.prepare(case, prepared, 0.)
    # Controlled arithmetic fixture isolates the mechanism, not empirical gain.
    keep = deepcopy(rows[0]['evaluation_result'])
    keep.update(feasible=True, score=100.)
    keep['metrics'].update(forecast_global_ms=90., max_utilization=0.)
    keep['components']['resource_penalty_ms'] = 10.
    change = deepcopy(keep); change['score'] = 99.9; change['metrics']['forecast_global_ms'] = 89.9
    candidate = next(row['plan'] for row in rows if row['plan'] != installed)
    kept = objective.score(case, installed, keep, installed, snapshot)
    switched = objective.score(case, candidate, change, installed, snapshot)
    assert change['score'] < keep['score']
    assert switched['score'] > kept['score']
    assert switched['transition_search']['handover_ms'] > 0
    long = deepcopy(snapshot); long['horizon_ms'] *= 1000.
    distant = objective.score(case, candidate, change, installed, long)
    assert distant['transition_search']['recovery_wait_ms'] < switched['transition_search']['recovery_wait_ms']


def test_infeasibility_is_preserved_without_free_transition_work(public_context, monkeypatch):
    case, installed, _ = public_context
    rows, prepared = paid(public_context)
    snapshot = objective.prepare(case, prepared, 1.)
    def forbidden(*args, **kwargs):
        pytest.fail('Infeasible candidate must not incur a handover calculation')
    monkeypatch.setattr(objective.deployment, 'handover', forbidden)
    value = dict(feasible=False, score=1e9, metrics={}, components={}, violations=['fixture'])
    out = objective.score(case, installed, value, installed, snapshot)
    assert not out['feasible'] and out['score'] == value['score']
    assert out['transition_search']['applied'] is False


@pytest.mark.parametrize('corruption', ('snapshot', 'engine_score', 'metadata', 'variant'))
def test_audit_rejects_edited_scores_snapshot_and_variant(public_context, corruption):
    case, installed, obs = public_context
    result = control.make_controller('babirusa', 'transition', budget=16, cpu_limit_ms=None)(case, installed, obs)
    native = result['native_audit']
    assert native['engine_result'] is not None
    if corruption == 'snapshot': native['search_objective_snapshot']['switch_base_pause_ms'] += 1
    if corruption == 'engine_score': native['engine_result']['evaluation_log'][0]['score'] += 1
    if corruption == 'metadata': result['decision_metadata']['variant'] = 'steady'
    if corruption == 'variant': native['configuration']['variant'] = 'steady'
    with pytest.raises(ProtocolRejected):
        control.audit_decision(case, installed, obs, result)


def test_tiny_cpu_and_expired_horizon_remain_paid_retention(public_context):
    case, installed, obs = public_context
    for budget in (.001, 80.):
        observation = deepcopy(obs)
        if budget == 80.: observation['horizon_ms'] = .00001
        result = control.make_controller('babirusa', cpu_limit_ms=budget)(case, installed, observation)
        native = result['native_audit']
        assert native['pilot_calls'] >= 1
        assert native['engine_result'] is None
        assert result['action'] == 'retain' and result['candidate_plan'] == installed
        assert control.audit_decision(case, installed, observation, result)['valid']


def test_failed_engine_transition_calls_are_paid_and_auditable(public_context, monkeypatch):
    case, installed, obs = public_context
    original = objective.score
    def fail_changed(case, plan, evaluation, installed_plan, snapshot):
        if plan != installed_plan:
            raise RuntimeError('controlled transition forecast failure')
        return original(case, plan, evaluation, installed_plan, snapshot)
    monkeypatch.setattr(objective, 'score', fail_changed)
    result = control.make_controller('ga', budget=24, cpu_limit_ms=None)(case, installed, obs)
    native = result['native_audit']; engine = native['engine_result']
    failures = [row for row in engine['evaluation_log'] if row['error'] is not None]
    assert failures and all(row['model_called'] and not row['feasible'] for row in failures)
    assert native['total_paid_calls'] == 24
    assert native['total_model_calls'] == 24
    assert control.audit_decision(case, installed, obs, result)['valid']


def test_final_gate_uses_measured_later_time_not_search_snapshot(public_context):
    case, installed, obs = public_context
    result = control.make_controller('babirusa', budget=24, cpu_limit_ms=None)(case, installed, obs)
    native = result['native_audit']; snapshot = native['search_objective_snapshot']
    assert snapshot['search_start_wall_ms'] == native['timing']['search_decision_wall_ms']
    assert native['final_gate']['selection_wall_at_gate_ms'] > snapshot['search_start_wall_ms']
    assert native['final_gate']['selection_wall_at_gate_ms'] == native['timing']['final_gate_snapshot_wall_ms']
    assert control.audit_decision(case, installed, obs, result)['valid']
