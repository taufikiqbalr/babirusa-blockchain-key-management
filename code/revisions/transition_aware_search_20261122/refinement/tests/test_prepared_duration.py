"""Exact original-ledger equivalence and independently audited common controls."""
from copy import deepcopy
import json
import random
from time import process_time

import pytest
from abobft.common import ProtocolRejected, digest
from abobft.stage6ad import architecture, model
from abobft.stage6ak import adapter, service_model
import bulk_forecast
import controller_modes as modes
import deployment
import prepared_handover as handover
import refined_controller as control
import refined_objective as objective
import transition_objective as prior_objective
import warm_start


def fixture(seed=7712, profile='balanced', sites=8):
    case = service_model.with_public_assumptions(architecture.make_case(seed, profile, sites))
    installed = architecture.decode(case, architecture.initial_vector(case))
    chains = installed['local_chains'] + installed['regional_chains'] + [installed['global_chain']]
    release = dict(schema='level2/causal-release-state/v1', now_ms=0., network=[],
        chains=[dict(chain=row['chain'], tier=row['tier'], active=None, ready=[], pending=[],
            unexported_originals=0, app_blocks=0, app_flush_due_ms=None,
            export_flush_due_ms=None, debts=[]) for row in chains])
    obs = dict(installed_plan_digest=digest(installed), public_case_digest=digest(case),
        now_ms=0., horizon_ms=3000., network_inflight_packets=0, chains=[], release_state=release)
    return case, installed, obs


def paid(case, installed, obs):
    with adapter.context():
        rows = [control._pilot_pay(case, installed, spec, i, process_time())
            for i, spec in enumerate(modes.pilot_specs(case, installed))]
    return rows, bulk_forecast.prepare(case, rows[0], obs)


@pytest.mark.parametrize('sites',(8,16))
@pytest.mark.parametrize('profile',('balanced','hotspot','mobile'))
def test_full_ledger_equivalence_across_profiles_sizes_and_structural_moves(sites, profile):
    case, installed, obs = fixture(7712, profile, sites)
    prepared = handover.prepare(case, installed)
    candidates = [architecture.decode(case, spec['vector']) for spec in modes.pilot_specs(case, installed)]
    rng = random.Random(2026112209)
    candidates += [architecture.decode(case, [rng.random() for _ in range(architecture.dimensions(case))]) for _ in range(48)]
    before = digest((case, installed, candidates))
    for candidate in candidates:
        result = handover.duration(prepared, candidate)
        assert handover.verify_against_full(prepared, candidate, result)['valid']
        assert result['duration_ms'] == sum(result['phases'].values()) or result['duration_ms'] == pytest.approx(sum(result['phases'].values()))
    assert digest((case, installed, candidates)) == before
    unchanged = handover.duration(prepared, installed)
    assert unchanged['duration_ms'] == 0 and not unchanged['changed']
    assert not unchanged['changed_sites'] and unchanged['transfer_state_bytes'] == 0


@pytest.mark.parametrize('corruption',('size','leader','assignment','resource'))
def test_invalid_candidates_rejected_by_both_full_and_fast_paths(corruption):
    case, installed, obs = fixture()
    prepared = handover.prepare(case, installed)
    bad = deepcopy(installed)
    if corruption == 'size': bad['global_chain']['n'] = 3
    if corruption == 'leader': bad['global_chain']['leader'] = 'not-a-member'
    if corruption == 'assignment': bad['site_to_shard'][0] = 999
    if corruption == 'resource': bad['resource_units'] = -1
    with pytest.raises(ProtocolRejected): deployment.handover(case, installed, bad)
    with pytest.raises(ProtocolRejected): handover.duration(prepared, bad)


def test_preparation_detaches_inputs_and_does_not_store_candidate_results():
    case, installed, obs = fixture()
    prepared = handover.prepare(case, installed)
    original_case, original_plan = deepcopy(case), deepcopy(installed)
    case['parameters']['bandwidth_bytes_per_ms'] *= 2
    installed['global_chain']['leader'] = 'modified-external-object'
    assert prepared.case == original_case and prepared.installed == original_plan
    before = digest(vars(prepared))
    candidates = [architecture.decode(original_case, spec['vector']) for spec in modes.pilot_specs(original_case, original_plan)]
    first = handover.duration(prepared, candidates[1])
    handover.duration(prepared, candidates[2])
    assert handover.duration(prepared, candidates[1]) == first
    assert digest(vars(prepared)) == before


def test_exact_objective_scalar_components_and_no_mutation():
    case, installed, obs = fixture()
    rows, forecast = paid(case, installed, obs)
    snapshot = objective.prepare(case, forecast, 16.)
    prepared = handover.prepare(case, installed)
    for row in rows:
        if row['error'] is not None:continue
        base = row['evaluation_result']; before = deepcopy(base)
        fast = objective._score(row['plan'], base, prepared, snapshot, digest(snapshot), audit_full=True)
        full = prior_objective.score(case, row['plan'], base, installed, snapshot)
        assert fast['score'] == full['score']
        assert base == before
        assert {k:v for k,v in fast.items() if k!='transition_search'} == {k:v for k,v in full.items() if k!='transition_search'}
        details = dict(fast['transition_search']); details.pop('schema'); details.pop('handover_evaluation',None)
        previous = dict(full['transition_search']); previous.pop('schema'); previous.pop('transition_digest',None)
        assert details == previous


@pytest.mark.parametrize('method',control.METHODS)
@pytest.mark.parametrize('variant',objective.VARIANTS)
def test_all_methods_full_original_transition_audit_and_paid_accounting(method, variant, monkeypatch):
    case, installed, obs = fixture()
    result = control.make_controller(method, variant, budget=24, cpu_limit_ms=None, seed=91)(case, installed, obs)
    result = json.loads(json.dumps(result, allow_nan=False))
    native = result['native_audit']; engine = native['engine_result']
    assert engine is not None and engine['evaluation_log'][0]['plan'] == installed
    assert native['total_paid_calls'] <= 24
    assert native['total_paid_calls'] == native['pilot_calls'] + native['engine_calls']
    calls = []
    verify = handover.verify_against_full
    def counted(prepared, candidate, calculated=None):
        calls.append(digest(candidate))
        return verify(prepared, candidate, calculated)
    monkeypatch.setattr(handover, 'verify_against_full', counted)
    assert control.audit_decision(case, installed, obs, result)['valid']
    expected = [row for row in engine['evaluation_log'] if row['feasible'] and row['plan'] != installed]
    if variant == 'transition': assert len(calls) >= len(expected)
    else: assert not calls
    assert adapter.restored() and modes.restored() and warm_start.restored() and objective.restored()


def test_audit_uses_original_transition_not_only_fast_self_consistency(monkeypatch):
    case, installed, obs = fixture()
    result = control.make_controller('ga', budget=24, cpu_limit_ms=None)(case, installed, obs)
    real = deployment.handover
    def corrupt(case, old, new, config=None):
        result = real(case, old, new, config)
        result['duration_ms'] += 1
        return result
    monkeypatch.setattr(deployment, 'handover', corrupt)
    with pytest.raises(ProtocolRejected): control.audit_decision(case, installed, obs, result)


def test_repeated_calls_recompute_candidate_transfer_schedule(monkeypatch):
    case, installed, obs = fixture()
    rows, forecast = paid(case, installed, obs)
    snapshot = objective.prepare(case, forecast, 12.)
    candidate = next(row['plan'] for row in rows if row['plan'] != installed)
    calls = []
    original = deployment._transfer_schedule
    def counted(*args, **kwargs):
        calls.append(1)
        return original(*args, **kwargs)
    monkeypatch.setattr(deployment, '_transfer_schedule', counted)
    with adapter.context(), objective.context(case, forecast, snapshot, 'transition'):
        first = model.evaluate(case, candidate)
        second = model.evaluate(case, candidate)
    assert first == second and len(calls) == 2
    assert adapter.restored() and objective.restored()


def test_shared_preparation_is_charged_before_remaining_engine_allocation(monkeypatch):
    case, installed, obs = fixture()
    starts=[]
    original = handover.prepare
    def counted(*args, **kwargs):
        starts.append(process_time())
        return original(*args, **kwargs)
    monkeypatch.setattr(handover, 'prepare', counted)
    for variant in objective.VARIANTS:
        result = control.make_controller('babirusa', variant, budget=16, cpu_limit_ms=1000.)(case, installed, obs)
        native = result['native_audit']
        assert native['engine_result'] is not None
        assert native['engine_budget_checkpoint_cpu_ms'] > native['timing']['search_decision_cpu_ms']
        assert native['engine_parameters']['cpu_limit_ms'] == 1000.-native['engine_budget_checkpoint_cpu_ms']
    assert len(starts) == 2
