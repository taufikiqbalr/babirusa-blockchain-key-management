"""Small complete lifecycle smoke test, not a performance experiment."""
import pytest
from abobft.stage6ad import architecture
import experiment_study as study


@pytest.fixture(scope='module')
def public_fixture():
    base, cases, futures, epochs = study.stress_scenarios.make_inputs(7713, 'balanced', 8, 12000.)
    return dict(base=base, cases=cases, epochs=epochs), futures['ordinary']


@pytest.mark.parametrize('arm', tuple(study.ARMS))
def test_all_arms_complete_hierarchical_lifecycles_and_exact_audit(public_fixture, arm):
    public, future = public_fixture
    assignment = dict(index=0, block=0, arm=arm, **study.ARMS[arm], workload='ordinary',
        allowance='smoke', budget=24, cpu_limit_ms=None, seed=7714)
    controller = study.controller_module().make_controller(assignment['method'],
        variant=assignment['variant'], budget=24, cpu_limit_ms=None, seed=7714)
    initial = architecture.decode(public['base'], architecture.initial_vector(public['base']))
    result = study.observed_service.replay_online(public['base'], initial, future,
        study.requests(public, future['offered_ms']), controller)
    assert result['metrics']['offered'] == len(future['records'])
    assert {row['kind'] for row in result['records']} == {'register', 'rotate', 'revoke'}
    assert result['metrics']['measured_selection_wall_ms'] > 0
    receipt = study.audit_episode(dict(assignment=assignment, outcome=result), public, future)
    assert receipt['valid'] and receipt['exact_saved_clock_service_replay']
