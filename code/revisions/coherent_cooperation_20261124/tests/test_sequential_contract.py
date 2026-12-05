"""Paid sequential-cooperation contracts; correctness fixtures, no performance claims."""
from copy import deepcopy
from pathlib import Path
import sys

import pytest

ROOT = Path(__file__).resolve().parents[3]
for path in (ROOT / 'src', ROOT / 'revisions/architecture_neighborhood_20261114',
        ROOT / 'revisions/nature_actions_20261124',
        ROOT / 'revisions/family_cooperation_20261124/engine',
        ROOT / 'revisions/coherent_cooperation_20261124/engine'):
    sys.path.insert(0, str(path))

from abobft.common import ProtocolRejected
from abobft.stage6ad import architecture
import coherent_family_search as search


def flat_evaluate(case, plan):
    architecture.validate_plan(case, plan)
    return dict(feasible=True, score=1000., metrics={'toy_fixture': True}, components={}, violations=[])


def donation_weights(self, *, donors, exploration):
    return dict(honing=0. if donors else 1., donation=1. if donors else 0., scout=0., swim=0.)


@pytest.fixture
def case(monkeypatch):
    monkeypatch.setattr(search.model, 'evaluate', flat_evaluate)
    monkeypatch.setattr(search.Efficiency, 'weights', donation_weights)
    return architecture.make_case(17003, profile='balanced', site_count=8)


@pytest.mark.parametrize('mode', search.COOPERATION_MODES)
def test_paid_prefix_exact_parent_sequence_and_replay(case, monkeypatch, mode):
    calls = []
    def counted(case, plan):
        calls.append(search.digest(plan))
        return flat_evaluate(case, plan)
    monkeypatch.setattr(search.model, 'evaluate', counted)
    original_case = deepcopy(case)
    result = search.optimize(case, budget=128, seed=17004,
        config=search.configuration(cooperation_mode=mode))
    trace = result['evaluation_log']
    assert result['actual_model_calls'] == result['objective_calls'] == result['evaluations'] == len(calls) == 128
    assert case == original_case and result['fitness_cache'] is False
    assert result['paired_auditions'] == []
    private = 0
    for row in trace:
        private += int(row.get('family_id') not in (None, 0))
        assert 5 * private <= row['call_id'] + 1
        assert all(parent < row['call_id'] for parent in row['parent_call_ids'])
    episodes = result['cooperation_episodes']
    assert episodes and all(episode['complete'] for episode in episodes)
    for episode, clock in zip(episodes, result['episode_clock_observations']):
        first, second = [trace[key] for key in episode['call_ids']]
        assert first['call_id'] + 1 == second['call_id']
        assert first['episode']['member'] == 'first_local'
        assert second['episode']['member'] == 'second'
        assert all(row['episode']['complete'] for row in (first, second))
        original = trace[episode['initial_recipient_call_id']]
        assert first['parent_call_ids'] == [original['call_id']]
        # The constant objective exercises the deterministic tie rule.
        assert episode['intermediate_parent_call_id'] == original['call_id']
        assert second['parent_call_ids'][0] == original['call_id']
        assert episode['normalized_allocation_gain'] == 0.
        credit = next(item for item in result['efficiency_observations']
            if item['action'] == 'donation' and item['call_ids'] == episode['call_ids'])
        assert credit['normalized_gain'] == 0. and credit['paid_evaluations'] == 2
        assert credit['reason'] == 'realized_second_step_allocation_gain_not_causal_donor_credit'
        assert clock['first_stage_cpu_ms'] >= first['objective_cpu_ms']
        assert clock['second_stage_cpu_ms'] >= second['objective_cpu_ms']
        assert clock['cpu_ms'] == pytest.approx(sum(clock[key] for key in
            ('first_stage_cpu_ms', 'second_stage_cpu_ms', 'completion_cpu_ms')), abs=1e-9)
        if episode['second_kind'] == 'donor':
            assert mode == 'sequential_donor'
            assert second['genuine_trait_transfer'] and episode['genuine_trait_transfer']
            assert second['cooperation_structural_valid']
            assert len(second['proposal']['chain_ids']) == 1
            assert second['donor_family_id'] != second['family_id']
            assert second['same_plan_first_call_id'] is None
        else:
            assert not episode['genuine_trait_transfer'] and not second['genuine_trait_transfer']
            assert second['operator'] == 'family_honing'
        if mode == 'sequential_local':
            assert episode['second_kind'] == 'local_control'
    if mode == 'sequential_donor':
        assert any(episode['second_kind'] == 'donor' for episode in episodes)
    else:
        assert result['cooperation_events'] == []
    assert search.audit_result(result, case)['valid']
    assert len(calls) == 256


def test_improving_first_local_becomes_actual_second_parent(case, monkeypatch):
    reference = search.optimize(case, budget=128, seed=17004)
    first_id = reference['cooperation_episodes'][0]['call_ids'][0]
    target = reference['evaluation_log'][first_id]['plan_key']
    assert target not in {row['plan_key'] for row in reference['evaluation_log'][:first_id]}
    def selected_improvement(case, plan):
        result = flat_evaluate(case, plan)
        result['score'] = 900. if search.digest(plan) == target else 1000.
        return result
    monkeypatch.setattr(search.model, 'evaluate', selected_improvement)
    result = search.optimize(case, budget=128, seed=17004)
    episode = result['cooperation_episodes'][0]
    first, second = [result['evaluation_log'][key] for key in episode['call_ids']]
    assert episode['intermediate_parent_call_id'] == first['call_id']
    assert second['parent_call_ids'][0] == first['call_id']
    assert first['score'] < result['evaluation_log'][episode['initial_recipient_call_id']]['score']
    assert search.audit_result(result, case)['valid']


def test_closed_donor_admission_pays_local_continuation(case, monkeypatch):
    monkeypatch.setattr(search.linked, 'descriptors', lambda *args, **kwargs: [])
    result = search.optimize(case, budget=128, seed=17004)
    assert result['cooperation_episodes']
    assert all(episode['second_kind'] == 'local_fallback' for episode in result['cooperation_episodes'])
    assert all(len(episode['call_ids']) == 2 for episode in result['cooperation_episodes'])
    assert not any(episode['genuine_trait_transfer'] for episode in result['cooperation_episodes'])
    assert search.audit_result(result, case)['valid']


@pytest.mark.parametrize('mode', search.COOPERATION_MODES)
def test_interruption_after_paid_first_stage_retains_cost_without_credit(case, monkeypatch, mode):
    config = search.configuration(cooperation_mode=mode)
    reference = search.optimize(case, config=config, budget=128, seed=17004)
    target = reference['cooperation_episodes'][0]['call_ids'][0] + 1
    clock = {'now': 0., 'stop': False, 'paid': 0}
    def cpu():
        clock['now'] += .000001 + (.1 if clock['stop'] else 0.)
        return clock['now']
    def evaluated(case, plan):
        clock['paid'] += 1
        if clock['paid'] == target:
            clock['stop'] = True
        return flat_evaluate(case, plan)
    monkeypatch.setattr(search, 'process_time', cpu)
    monkeypatch.setattr(search.model, 'evaluate', evaluated)
    result = search.optimize(case, config=config, budget=128, cpu_limit_ms=50., seed=17004)
    assert result['evaluations'] == target
    episode = result['cooperation_episodes'][-1]
    assert not episode['complete'] and len(episode['call_ids']) == 1
    assert episode['second_kind'] is None and episode['normalized_allocation_gain'] is None
    assert not any(set(episode['call_ids']) & set(item['call_ids']) for item in result['efficiency_observations'])
    assert result['episode_clock_observations'][-1]['second_stage_cpu_ms'] > 0.
    assert search.audit_result(result, case)['valid']


@pytest.mark.parametrize('corruption', ('objective', 'target', 'parent', 'knowledge_claim', 'allocation_credit',
    'intermediate_parent', 'stage_order', 'screening_evidence', 'exclusive_cpu', 'call_clock'))
def test_replay_rejects_corrupted_sequential_evidence(case, corruption):
    result = search.optimize(case, budget=128, seed=17004)
    modified = deepcopy(result)
    donor = next(row for row in modified['evaluation_log'] if row['operator'] == 'family_donation')
    if corruption == 'objective': donor['score'] -= 1.
    elif corruption == 'target': donor['proposal']['targets'][0] = .987654321
    elif corruption == 'parent': donor['parent_call_ids'][0] = donor['parent_call_ids'][1]
    elif corruption == 'knowledge_claim': donor['genuine_trait_transfer'] = False
    elif corruption == 'allocation_credit': modified['cooperation_episodes'][0]['normalized_allocation_gain'] += .1
    elif corruption == 'intermediate_parent': modified['cooperation_episodes'][0]['intermediate_parent_call_id'] = modified['cooperation_episodes'][0]['call_ids'][-1]
    elif corruption == 'stage_order': donor['episode']['member'] = 'first_local'
    elif corruption == 'screening_evidence': modified['cooperation_events'][0]['descriptor_checks'] += 1
    elif corruption == 'exclusive_cpu': modified['episode_clock_observations'][0]['second_stage_cpu_ms'] += .1
    elif corruption == 'call_clock': modified['clock_observations'][0]['first_call_id'] += 1
    with pytest.raises(ProtocolRejected): search.audit_result(modified, case)


@pytest.mark.parametrize('config', (
    {'cooperation_mode': 'unknown'},
    {'cooperation_geometry': 'linked'},
    {'donor_selection': 'context_compatible'},
    {'archive_mode': 'quality_diversity'},
))
def test_config_rejects_undeclared_mixed_interventions(config):
    with pytest.raises(ProtocolRejected): search.configuration(**config)


@pytest.mark.parametrize('mode', search.COOPERATION_MODES)
def test_second_step_credit_uses_observed_paid_improvement_in_both_arms(case, monkeypatch, mode):
    config = search.configuration(cooperation_mode=mode)
    reference = search.optimize(case, budget=128, seed=17004, config=config)
    episode = reference['cooperation_episodes'][0]
    second_id = episode['call_ids'][1]
    target = reference['evaluation_log'][second_id]['plan_key']
    assert target not in {row['plan_key'] for row in reference['evaluation_log'][:second_id]}
    def selected_improvement(case, plan):
        result = flat_evaluate(case, plan)
        result['score'] = 900. if search.digest(plan) == target else 1000.
        return result
    monkeypatch.setattr(search.model, 'evaluate', selected_improvement)
    result = search.optimize(case, budget=128, seed=17004, config=config)
    episode = result['cooperation_episodes'][0]
    assert episode['normalized_allocation_gain'] == pytest.approx(.1)
    credit = next(row for row in result['efficiency_observations']
        if row['action'] == 'donation' and row['call_ids'] == episode['call_ids'])
    assert credit['normalized_gain'] == pytest.approx(.1)
    assert episode['genuine_trait_transfer'] is (mode == 'sequential_donor')
    assert search.audit_result(result, case)['valid']


def test_interruption_during_unpaid_second_screen_retains_pure_cpu_and_replays(case, monkeypatch):
    original_descriptors = search.linked.descriptors
    clock = {'now': 0., 'stop': False}
    def cpu():
        clock['now'] += .000001 + (.1 if clock['stop'] else 0.)
        return clock['now']
    def stopping_descriptors(*args, **kwargs):
        result = original_descriptors(*args, **kwargs)
        clock['stop'] = True
        return result
    monkeypatch.setattr(search, 'process_time', cpu)
    monkeypatch.setattr(search.linked, 'descriptors', stopping_descriptors)
    result = search.optimize(case, budget=128, seed=17004, cpu_limit_ms=50.)
    episode = result['cooperation_episodes'][-1]
    assert not episode['complete'] and episode['second_kind'] is None
    assert result['cooperation_events'] == []
    assert result['diagnostic_counters']['donation_screen_attempts'] > 0
    assert result['episode_clock_observations'][-1]['second_stage_cpu_ms'] >= 50.
    # Audit reproduces the paid prefix; it does not invent the screened score.
    assert search.audit_result(result, case)['valid']


def test_disabled_cooperation_preserves_previous_paid_trajectory(case, monkeypatch):
    import family_cooperation_search as previous
    monkeypatch.setattr(previous.Efficiency, 'weights', donation_weights)
    reference = previous.optimize(case, budget=128, seed=17004,
        config=previous.configuration(cooperation=False))
    result = search._run(case, config=search.configuration(cooperation=False), method=search.METHOD,
        budget=128, seed=17004, cpu_limit_ms=None, initial_vector=None,
        replay_clocks=reference['clock_observations'], audit_paid_ceiling=128)
    for actual, old in zip(result['evaluation_log'], reference['evaluation_log']):
        assert {key:actual[key] for key in old if key not in search.ROW_CLOCKS} == {
            key:value for key,value in old.items() if key not in search.ROW_CLOCKS}
    for key in ('family_events','efficiency_observations','final_family_state','selected_plan','selected_score'):
        assert result[key] == reference[key]
    assert result['cooperation_episodes'] == []
