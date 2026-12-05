"""Routing assignment/omission provenance and unknown-preserving S comparisons; no service execution."""
from copy import deepcopy
import importlib,json
from pathlib import Path
import pytest
from test_stage6s_service_runner import install_small_template
from test_stage6r_service_report import diagnostic as old_diagnostic

@pytest.fixture
def modules(monkeypatch):
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[1]/'scripts'))
    runner=importlib.import_module('run_stage6s_service');install_small_template(monkeypatch,runner)
    return importlib.import_module('report_stage6s_service'),runner

def diagnostic(item):
    raw=old_diagnostic(item);raw['schema']='stage6s/upstream-diagnostics/v1'
    raw['digest_routing']=dict(settings=dict(item['routing_settings'],active_voting_only=item['mechanism_settings']['active_voting_only'],digest_votes=True),counters={},scope='unsigned postcutoff omission counts, not wire or finality')
    return raw

def input_fixture(tmp_path,report,plan):
    root=tmp_path/'input';root.mkdir();(root/'plan.json').write_text(json.dumps(plan));(root/'receipt.json').write_text(json.dumps(dict(completed=False,source_dependencies_unchanged=True,optimizer_executed=False,plan_sha256=report.sha(root/'plan.json'),runs=[])))
    return root

def test_all_missing_assignments_preserve_216cells_and_27revocations_perendpoint(tmp_path,modules,monkeypatch):
    report,runner=modules;plan=runner.make_plan();root=input_fixture(tmp_path,report,plan)
    monkeypatch.setattr(report,'plots',lambda *args:None);report.report(root,tmp_path/'out')
    load=lambda n:json.loads((tmp_path/'out'/(n+'.json')).read_text())
    assert len(load('arm_tier_kind_summaries'))==216 and len(load('policy_contrasts'))==216
    assert len(load('policy_aggregate'))==72 and len(load('assignment_status'))==9
    assert len(load('postcutoff_diagnostics'))==len(load('native_assignment_coverage'))==len(load('reaped_child_resources'))==216
    assert len(load('finalized_workflow_batches'))==27 and len(load('phase_vote_audits'))==9
    assert all(r['h8_mean_ms'] is None and r['unidentified_cost']==r['planned'] for r in load('arm_tier_kind_summaries'))
    assert all(r['restricted_cost_reduction_ms'] is None and not r['complete_pair'] for r in load('policy_contrasts'))
    assert all(r['recorded_digest_routing'] is None for r in load('postcutoff_diagnostics'))
    assert all(r['planned']==9 for r in load('policy_aggregate') if r['kind']=='revoke' and r['tier']=='global')
    text=(tmp_path/'out/REPORT.md').read_text();assert 'Three policies' in text and 'three predeclared contrasts' in text and 'Stage6s' in text

@pytest.mark.parametrize('damage',['wrong_flag','integer_flag','wrong_active','integer_active','missing_settings','missing_route','negative','boolean_count','fractional_count','missing_scope','wrong_vote','counter_alias','phase_exceeds_total'])
def test_diagnostic_cannot_misstate_actual_routing_or_unsigned_counts(modules,damage):
    report,runner=modules;item=next(r for r in runner.make_plan()['runs'] if r['arm']=='digest_active');raw=diagnostic(item);routing=raw['digest_routing']
    if damage=='wrong_flag':routing['settings']['digest_phase_routing']=False
    elif damage=='integer_flag':routing['settings']['digest_phase_routing']=1
    elif damage=='wrong_active':routing['settings']['active_voting_only']=False
    elif damage=='integer_active':routing['settings']['active_voting_only']=1
    elif damage=='missing_settings':routing.pop('settings')
    elif damage=='missing_route':raw.pop('digest_routing')
    elif damage=='negative':routing['counters']['omitted_PREPARE']=-1
    elif damage=='boolean_count':routing['counters']['omitted_PREPARE']=True
    elif damage=='fractional_count':routing['counters']['omitted_COMMIT']=0.5
    elif damage=='missing_scope':routing.pop('scope')
    elif damage=='wrong_vote':routing['settings']['digest_votes']=False
    elif damage=='counter_alias':routing['counters']['omitted_inactive_envelopes']=1
    else:
        routing['counters'].update(omitted_PREPARE=2,omitted_inactive_envelopes=1)
        raw['routing_counters']=dict(routing['counters'])
    case=dict(actual_stop_started_ms=1000.,drain_end_ms=999.,statuses={'local-0/v00':{'runtime':{'stage3_diagnostics':raw}}})
    with pytest.raises((AssertionError,KeyError)):report.diagnostic_rows({},case,item)

@pytest.mark.parametrize('arm',['general_batch','legacy_active','digest_active'])
def test_valid_flags_keep_missing_nodes_unknown_and_counterzeros_real(modules,arm):
    report,runner=modules;item=next(r for r in runner.make_plan()['runs'] if r['arm']==arm);raw=diagnostic(item)
    if arm=='digest_active':
        raw['digest_routing']['counters']=dict(omitted_PREPARE=4,omitted_COMMIT=4,omitted_inactive_envelopes=8)
        raw['routing_counters']=dict(raw['digest_routing']['counters'])
    case=dict(actual_stop_started_ms=1000.,drain_end_ms=999.,statuses={'local-0/v00':{'runtime':{'stage3_diagnostics':raw}}})
    rows=report.diagnostic_rows({},case,item);assert len(rows)==24 and rows[0]['recorded_digest_routing']==raw['digest_routing']
    assert all(r['recorded_digest_routing'] is None and not r['diagnostics_recorded'] for r in rows[1:])

@pytest.mark.parametrize('arm',['general_batch','legacy_active'])
def test_disabled_digest_compatibility_cannot_claim_phase_omissions(modules,arm):
    report,runner=modules;item=next(r for r in runner.make_plan()['runs'] if r['arm']==arm);raw=diagnostic(item)
    raw['digest_routing']['counters']={'omitted_PREPARE':1,'omitted_inactive_envelopes':1}
    case=dict(actual_stop_started_ms=1000.,statuses={'local-0/v00':{'runtime':{'stage3_diagnostics':raw}}})
    with pytest.raises(AssertionError):report.diagnostic_rows({},case,item)

@pytest.mark.parametrize('damage',['seed','order','routing_flag','routing_integer','active_flag','pipeline','Rgate','primary','schema'])
def test_misassigned_plan_rejected_before_output(tmp_path,modules,damage):
    report,runner=modules;plan=runner.make_plan();item=plan['runs'][0]
    if damage=='seed':item['seed']=2026140001
    elif damage=='order':plan['runs'][0],plan['runs'][1]=plan['runs'][1],plan['runs'][0]
    elif damage=='routing_flag':item['routing_settings']['digest_phase_routing']=not item['routing_settings']['digest_phase_routing']
    elif damage=='routing_integer':item['routing_settings']['digest_phase_routing']=int(item['routing_settings']['digest_phase_routing'])
    elif damage=='active_flag':item['mechanism_settings']['active_voting_only']=not item['mechanism_settings']['active_voting_only']
    elif damage=='pipeline':item['pipeline_settings']['pipelined_exports']=True
    elif damage=='Rgate':item['relay_gate_settings']['queued_receipt_gate']=True
    elif damage=='primary':plan['primary_alternative']='general_batch'
    else:plan['schema']='old'
    root=input_fixture(tmp_path,report,plan)
    with pytest.raises(AssertionError):report.report(root,tmp_path/'out')
    assert not (tmp_path/'out').exists()

def test_every_contrast_keeps_adverse_zero_and_unidentified_costs(modules):
    report,runner=modules;plan=runner.make_plan();rows=[]
    for item in plan['runs']:
        for ep in report.ENDPOINTS:
            for tier in report.TIERS:
                for kind in ('all',)+report.KINDS:
                    cost={'general_batch':7000.,'legacy_active':6800.,'digest_active':6500.}[item['arm']]
                    if item['seed']==2026141002:cost=14000-cost
                    missing=item['seed']==2026141003 and item['arm']=='digest_active' and kind=='revoke'
                    rows.append(dict(seed=item['seed'],arm=item['arm'],endpoint=ep,tier=tier,kind=kind,h8_mean_ms=None if missing else cost,
                        timely=0,observed=0,planned=9 if kind=='all' else 3,completed=not missing,prefix_audit_passed=True,execution_error=None))
    contrasts=report.policy_contrasts(plan,rows);assert len(contrasts)==216
    for row in contrasts:
        assert row['primary_comparison'] is (row['contrast_role']=='digest_compatibility')
        if row['seed']==2026141003 and row['kind']=='revoke' and row['alternative_policy']=='digest_active':
            assert row['restricted_cost_reduction_ms'] is None and not row['complete_pair']
        elif row['seed']==2026141002:assert row['restricted_cost_reduction_ms']<0
        else:assert row['restricted_cost_reduction_ms']>0
