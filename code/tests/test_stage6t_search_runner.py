"""T study accounting/design tests; small fixed fixtures are not validation trials."""
from copy import deepcopy
import importlib
from pathlib import Path
import pytest

@pytest.fixture(scope='module')
def runner():
    import sys
    sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'scripts'))
    return importlib.import_module('run_stage6t_search')

def test_fresh_complete_design_two_cohorts_and_global_multiplicity(runner):
    dev,val=runner.study_plan('development'),runner.study_plan('validation')
    assert len(dev['public_seeds'])==4 and len(val['public_seeds'])==16
    assert dev['public_seeds']==list(range(2026141951,2026141955))
    assert val['public_seeds']==list(range(2026142101,2026142117))
    assert set(dev['public_seeds']).isdisjoint(dev['plan_amendment']['prior_development_seeds'])
    assert set(val['public_seeds']).isdisjoint(val['plan_amendment']['prior_validation_seeds'])
    assert dev['plan_amendment']['prior_attempts_preserved'] and not val['plan_amendment']['prior_validation_is_confirmation']
    assert set(dev['public_seeds']).isdisjoint(val['public_seeds'])
    assert set(val['public_seeds']).isdisjoint(runner.old.VALIDATION_SEEDS)
    assert dev['invocation_count']==1408 and val['invocation_count']==11264
    assert len(val['cohorts']['legacy']['primary_profiles'])==8
    assert len(val['cohorts']['legacy']['supplemental_profiles'])==1
    assert len(val['cohorts']['legacy']['methods'])==16 and len(val['cohorts']['topology']['methods'])==8
    assert val['planned_comparator_slots_per_budget']==22
    assert val['principal_contrast']=='legacy:babirusa_vs_multi_start_local:evaluations:120'
    assert len(val['cases'])==16*13

@pytest.mark.parametrize('field',['public_seeds','cohorts','budgets','primary_contrasts','principal_contrast','planned_comparator_slots_per_budget'])
def test_plan_mutation_rejected(runner,field):
    plan=runner.study_plan('development')
    if field=='planned_comparator_slots_per_budget':plan[field]=21
    elif field=='cohorts':plan[field]['topology']['methods'].append('pso')
    else:plan[field]=plan[field][:-1]
    with pytest.raises(ValueError,match='predeclared'):runner.validate_plan(plan)

def test_legacy_case_values_unchanged_except_explicit_identity(runner):
    for profile in runner.old.PROFILES:
        a=runner.old.make_case(profile,2026141899);b=runner.make_case('legacy',profile,2026141899)
        assert a['snapshot']==b['snapshot'] and a['policy']==b['policy'] and a['active']==b['active']
        assert b['case_id'].startswith('legacy:')

@pytest.mark.parametrize('cohort,method',[('legacy',m) for m in ('babirusa','no_cooperation','random_cooperation','fixed_schedule','no_screening','paired_shake','babirusa_d','local','multi_start_local','greedy','ga','retain','pso','gwo','hba','ssa')]+[('topology',m) for m in ('babirusa','no_cooperation','fixed_schedule','paired_shake','babirusa_d','local','multi_start_local','greedy')])
def test_small_paid_provenance_and_explicit_nonsearch_accounting(runner,cohort,method):
    profile='reference_degraded_8_n4' if cohort=='legacy' else 'uniform'
    case=runner.make_case(cohort,profile,2026141899)
    result=runner.run_method(case,method,dict(kind='evaluations',value=8))
    assert runner.audit_result(result,case,method,8)>=1
    assert result['native_forecast_accounting']==dict(paid_candidate_calls=result['evaluations'],retention_assessments=1,report_assessments=1,total_calls=result['evaluations']+2)
    assert result['cohort']==cohort

@pytest.mark.parametrize('method',['babirusa','babirusa_d','local','pso','gwo'])
def test_expired_cpu_never_receives_unpaid_endpoint(runner,method):
    case=runner.make_case('legacy','reference_degraded_8_n4',2026141899)
    result=runner.run_method(case,method,dict(kind='cpu',value=1e-9))
    assert result['evaluations']==0 and result['selected_call_id'] is None
    assert result['native_forecast_accounting']['report_assessments']==0
    assert runner.audit_result(result,case,method,10000)==0

@pytest.mark.parametrize('damage',['score','parent','selected','accounting'])
def test_saved_paid_trace_tampering_rejected(runner,damage):
    case=runner.make_case('legacy','reference_degraded_8_n4',2026141899)
    result=runner.run_method(case,'babirusa',dict(kind='evaluations',value=8));bad=deepcopy(result)
    if damage=='score':bad['evaluation_log'][0]['score_ms']+=1
    elif damage=='parent':bad['evaluation_log'][0]['parent_call_ids']=[0]
    elif damage=='selected':bad['selected_call_id']=len(bad['evaluation_log'])
    else:bad['native_forecast_accounting']['total_calls']+=1
    with pytest.raises(ValueError):runner.audit_result(bad,case,'babirusa',8)

def test_oracle_only_explicit_and_counted(runner,monkeypatch):
    calls=[]
    case=runner.make_case('topology','uniform',2026141899)
    # The independent model owner tests real scalar values. Here verify feasible enumeration/count without costly objective sweeps.
    monkeypatch.setattr(runner,'scalar',lambda c,m,l:calls.append((m,l)) or float(m.index(l)))
    ref=runner.reference(case)
    assert ref['state_count']==len(calls)==1024 and ref['optimum']['score_ms']==0


def test_validation_receipt_required_before_creating_output(runner,tmp_path):
    with pytest.raises(ValueError,match='development receipt'):runner.run_study(tmp_path/'none',runner.study_plan('validation'))
    assert not (tmp_path/'none').exists()

def test_topology_has_no_unplanned_nature_adapter(runner):
    case=runner.make_case('topology','uniform',2026141899)
    with pytest.raises(ValueError,match='not assigned'):runner.run_method(case,'pso',dict(kind='evaluations',value=8))

def test_incomplete_pair_kept_with_nullable_paid_call_ids(runner):
    result=dict(evaluation_log=[dict(operator='solo_honing',score_ms=5.,objective_ok=True,donor_family_id=None,duplicate_of_call_id=None)],auditions=[dict(pair_id=0,parent_call_id=0,solo_call_id=0,cooperative_call_id=None,complete=False,incremental_credit=0.)])
    summary,pairs=runner.attribution(result,dict(cohort='legacy'))
    assert summary['incomplete_auditions']==1 and summary['complete_auditions']==0
    assert pairs[0]['cooperative_call_id'] is None

def test_signed_same_parent_loss_survives_clamped_credit_and_failures_unknown(runner):
    trace=[dict(operator='parent',score_ms=10.,objective_ok=True),dict(operator='solo_honing',score_ms=8.,objective_ok=True),dict(operator='cooperation',score_ms=12.,objective_ok=True),dict(operator='cooperation',score_ms=None,objective_ok=False)]
    result=dict(evaluation_log=trace,auditions=[dict(pair_id=0,parent_call_id=0,solo_call_id=1,cooperative_call_id=2,complete=True,incremental_credit=0.),dict(pair_id=1,parent_call_id=0,solo_call_id=1,cooperative_call_id=3,complete=True,incremental_credit=0.)])
    _,pairs=runner.attribution(result,{})
    assert pairs[0]['same_parent_signed_advantage_ms']==-4.
    assert pairs[0]['signed_advantage_per_two_paid_calls']==-2.
    assert pairs[1]['same_parent_signed_advantage_ms'] is None
