"""Cohort isolation, joint22-slot correction and honest FE/paid-family records."""
from copy import deepcopy
import importlib
from pathlib import Path
import pytest

@pytest.fixture(scope='module')
def modules():
    import sys
    sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'scripts'))
    return importlib.import_module('report_stage6t_search'),importlib.import_module('run_stage6t_search')

def fixture(runner):
    specs={'legacy':dict(profiles=['p','s'],primary_profiles=['p'],supplemental_profiles=['s'],methods=list(runner.METHODS)), 'topology':dict(profiles=['t'],primary_profiles=['t'],supplemental_profiles=[],methods=list(runner.TOPOLOGY_METHODS))}
    seeds=[1,2,3,4];cases=[dict(case_id=f'{cohort}:{profile}:{seed}',cohort=cohort,profile=profile,public_seed=seed) for seed in seeds for cohort,spec in specs.items() for profile in spec['profiles']]
    plan=dict(split='validation',public_seeds=seeds,cohorts=specs,cases=cases,budgets=[dict(kind='evaluations',value=40)],primary_contrasts=['legacy:babirusa_vs_multi_start_local'])
    rows=[]
    for c in cases:
        for method in specs[c['cohort']]['methods']:
            a,b=(1.,2.) if c['cohort']=='legacy' and c['profile']=='p' else (4.,2.)
            score=a if method=='babirusa' else b
            rows.append(dict(c,method=method,budget_kind='evaluations',budget_value=40,assessed_endpoint=True,selected_score_ms=score,charged_score_ms=score+1,evaluations=1,unique_evaluations=1,external_cpu_ms=1.,cpu_overrun_ms=0.,exact_relative_gap=None))
    return plan,rows

def test_cohorts_and_legacy_supplement_not_pooled(modules):
    report,runner=modules;plan,rows=fixture(runner);result=report.summarize(plan,rows)
    assert len(result['paired_comparisons'])==22
    l=next(r for r in result['paired_comparisons'] if r['cohort']=='legacy' and r['baseline']=='multi_start_local')
    t=next(r for r in result['paired_comparisons'] if r['cohort']=='topology' and r['baseline']=='multi_start_local')
    assert l['mean_relative_improvement']==.5 and t['mean_relative_improvement']==-1
    assert l['seed_block_differences']==[.5]*4 and t['seed_block_differences']==[-1]*4
    assert l['planned_family_size']==t['planned_family_size']==22 and l['holm_adjusted_p']==1
    assert l['primary_comparison'] and not t['primary_comparison']

def test_missing_endpoint_closes_one_test_and_retains22slots(modules):
    report,runner=modules;plan,rows=fixture(runner)
    r=next(r for r in rows if r['cohort']=='legacy' and r['profile']=='p' and r['public_seed']==1 and r['method']=='retain');r.update(assessed_endpoint=False,selected_score_ms=None,charged_score_ms=None,evaluations=0,unique_evaluations=0)
    result=report.summarize(plan,rows)
    pair=next(r for r in result['paired_comparisons'] if r['cohort']=='legacy' and r['baseline']=='retain')
    assert pair['two_sided_signflip_p'] is None and pair['missing_case_pairs']==1
    assert all(r['planned_family_size']==22 for r in result['paired_comparisons'])

@pytest.mark.parametrize('damage',['missing','duplicate','wrong_cohort','unpaid'])
def test_endpoint_matrix_and_identification_rejected(modules,damage):
    report,runner=modules;plan,rows=fixture(runner)
    if damage=='missing':rows.pop()
    elif damage=='duplicate':rows.append(deepcopy(rows[0]))
    elif damage=='wrong_cohort':rows[0]['cohort']='topology'
    else:rows[0]['assessed_endpoint']=False
    with pytest.raises(ValueError):report.summarize(plan,rows)

def test_adverse_tied_cases_preserved(modules):
    report,runner=modules;plan,rows=fixture(runner)
    for r in rows:
        if r['cohort']=='legacy' and r['profile']=='p' and r['method']=='babirusa':r['selected_score_ms']=2. if r['public_seed']<=2 else 3.
    result=report.summarize(plan,rows)
    r=next(r for r in result['paired_comparisons'] if r['cohort']=='legacy' and r['baseline']=='greedy')
    assert (r['paired_case_wins'],r['paired_case_ties'],r['paired_case_losses'])==(0,2,2)
    assert r['mean_relative_improvement']==-.25

def test_FE_curves_plateau_only_existing_paid_choice_and_unknown_stays_unknown(modules):
    report,_=modules
    plan=dict(public_seeds=[1],cohorts={'legacy':dict(primary_profiles=['p'])})
    base=dict(cohort='legacy',case_id='x',profile='p',public_seed=1,budget_kind='evaluations',budget_value=4)
    endpoints=[dict(base,method='greedy',evaluations=1,assessed_endpoint=True,selected_score_ms=5.),dict(base,method='babirusa',evaluations=0,assessed_endpoint=False,selected_score_ms=None)]
    curves=[dict(base,method='greedy',best_paid_prefix_scores_ms=[5.]),dict(base,method='babirusa',best_paid_prefix_scores_ms=[])]
    out=report.convergence_rows(plan,curves,endpoints)
    assert [r['mean_relative_gap'] for r in out if r['method']=='greedy']==[0.]*4
    assert all(r['mean_relative_gap'] is None for r in out if r['method']=='babirusa')
    bad=deepcopy(curves);bad[0]['best_paid_prefix_scores_ms'].append(4.)
    with pytest.raises(ValueError,match='paid prefix'):report.convergence_rows(plan,bad,endpoints)

def test_family_paid_credit_incomplete_unknowns_and_actual_denominators(modules):
    report,_=modules
    plan=dict(cohorts={'legacy':dict(primary_profiles=['p'],methods=['babirusa'])},cases=[dict(case_id='x',cohort='legacy')],budgets=[dict(kind='evaluations',value=40)])
    meta=dict(cohort='legacy',case_id='x',profile='p',public_seed=1,method='babirusa',budget_kind='evaluations',budget_value=40)
    rows=[dict(meta,donor_calls=2,donor_repeated_calls=1,donor_new_global_bests=1,duplicate_calls=1,evaluations=5)]
    pairs=[dict(meta,complete=True,incremental_credit=0.5,same_parent_signed_advantage_ms=1.),dict(meta,complete=True,incremental_credit=0.,same_parent_signed_advantage_ms=-2.),dict(meta,complete=False,incremental_credit=0.,same_parent_signed_advantage_ms=None)]
    r=report.family_summary(plan,rows,pairs)[0]
    assert r['complete_paid_auditions']==2 and r['incomplete_paid_auditions']==1
    assert r['mean_incremental_credit']==.25 and r['recorded_incremental_credits']==2
    assert r['second_better']==1 and r['second_worse']==1 and r['unidentified_same_parent_auditions']==1
    assert r['mean_signed_same_parent_advantage_ms']==-.5
    assert r['donor_repeated_calls']==1 and r['donor_calls']==2
    with pytest.raises(ValueError,match='incomplete'):report.family_summary(plan,[],pairs)

def test_full_small_harness_report_path_preserves_sources_and_all_controls(modules,tmp_path,monkeypatch):
    report,runner=modules
    specs={'legacy':dict(profiles=['reference_degraded_8_n4'],primary_profiles=['reference_degraded_8_n4'],supplemental_profiles=[],methods=list(runner.METHODS)),
           'topology':dict(profiles=['uniform'],primary_profiles=['uniform'],supplemental_profiles=[],methods=list(runner.TOPOLOGY_METHODS))}
    cases=[runner.make_case(c,spec['profiles'][0],2026141899) for c,spec in specs.items()]
    plan=dict(split='development',public_seeds=[2026141899],cohorts=specs,cases=cases,budgets=[dict(kind='evaluations',value=8)],invocation_count=24,cpu_candidate_ceiling=10000,primary_contrasts=['legacy:babirusa_vs_multi_start_local'])
    monkeypatch.setattr(runner,'validate_plan',lambda p:None)
    monkeypatch.setattr(runner,'source_manifest',lambda:{})
    monkeypatch.setattr(runner,'copy_sources',lambda *args:None)
    monkeypatch.setattr(runner,'reference',lambda c:None)
    monkeypatch.setattr(report,'charts',lambda *args:None)
    result=runner.run_study(tmp_path/'run',plan)
    assert result['completed'] and result['invocations']==24 and result['source_unchanged']
    rendered=report.report(tmp_path/'run',tmp_path/'report')
    assert rendered['paired_contrasts']==22 and rendered['cohort_endpoint_rows']=={'legacy':16,'topology':8}
    import json
    summary=json.loads((tmp_path/'report/summary.json').read_text())
    assert len(summary['summary'])==24
    assert all(r['planned_family_size']==22 for r in summary['paired_comparisons'])
