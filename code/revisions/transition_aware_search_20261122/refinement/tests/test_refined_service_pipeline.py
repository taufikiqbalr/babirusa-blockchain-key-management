"""End-to-end service/audit smoke tests for the prepared-duration dispatch."""
import pytest
from abobft.stage6ad import architecture
import experiment_study as study
import refined_controller


@pytest.fixture(scope='module')
def public_fixture():
    base,cases,futures,epochs=study.stress_scenarios.make_inputs(7713,'balanced',8,12000.)
    return dict(base=base,cases=cases,epochs=epochs),futures['ordinary']


@pytest.mark.parametrize('arm',tuple(study.ARMS))
def test_refined_all_arms_exact_service_audit(public_fixture,arm,monkeypatch):
    monkeypatch.setattr(study,'controller_module',lambda:refined_controller)
    public,future=public_fixture
    assignment=dict(index=0,block=0,arm=arm,**study.ARMS[arm],workload='ordinary',
        allowance='smoke',budget=24,cpu_limit_ms=None,seed=7714)
    controller=refined_controller.make_controller(assignment['method'],variant=assignment['variant'],
        budget=24,cpu_limit_ms=None,seed=7714)
    initial=architecture.decode(public['base'],architecture.initial_vector(public['base']))
    outcome=study.observed_service.replay_online(public['base'],initial,future,
        study.requests(public,future['offered_ms']),controller)
    assert outcome['metrics']['offered']==len(future['records'])
    assert outcome['metrics']['measured_selection_wall_ms']>0
    receipt=study.audit_episode(dict(assignment=assignment,outcome=outcome),public,future)
    assert receipt['valid'] and receipt['exact_saved_clock_service_replay']
