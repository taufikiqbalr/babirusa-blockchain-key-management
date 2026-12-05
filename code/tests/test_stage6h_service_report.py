"""Incomplete native lifetimes and all optimizer-independent outcomes stay visible."""
import importlib.util,json
from pathlib import Path
import pytest


@pytest.fixture
def modules(monkeypatch):
    scripts=Path(__file__).resolve().parents[1]/'scripts';monkeypatch.syspath_prepend(str(scripts))
    result=[]
    for name in ('report_stage6h_service','run_stage6h_service'):
        spec=importlib.util.spec_from_file_location(name+'_test_contract',scripts/(name+'.py'))
        module=importlib.util.module_from_spec(spec);spec.loader.exec_module(module);result.append(module)
    return result


def test_failed_or_unexecuted_arms_keep_every_planned_denominator(tmp_path,monkeypatch,modules):
    report,runner=modules;root=tmp_path/'input';root.mkdir();plan=runner.make_plan()
    (root/'plan.json').write_text(json.dumps(plan));(root/'receipt.json').write_text(json.dumps(dict(
        completed=False,source_dependencies_unchanged=True,optimizer_executed=False,
        plan_sha256=report.sha(root/'plan.json'),runs=[])))
    monkeypatch.setattr(report,'plots',lambda *args:None);report.report(root,tmp_path/'output')
    rows=json.loads((tmp_path/'output/arm_tier_kind_summaries.json').read_text())
    assert len(rows)==12*2*3*4
    assert all(r['h8_mean_ms'] is None and r['unidentified_cost']==r['planned'] for r in rows)
    assert all(not r['executed'] for r in rows)
    pairs=json.loads((tmp_path/'output/policy_contrasts.json').read_text());assert len(pairs)==216
    assert all(not r['complete_pair'] and r['restricted_cost_reduction_ms'] is None for r in pairs)
    matched=json.loads((tmp_path/'output/matched_scheduling_contrasts.json').read_text());assert len(matched)==288
    statuses=json.loads((tmp_path/'output/assignment_status.json').read_text());assert len(statuses)==12
    assert all(r['status']=='not executed' and r['unexpected_native_exit_count'] is None for r in statuses)
    diagnostics=json.loads((tmp_path/'output/postcutoff_diagnostics.json').read_text());assert len(diagnostics)==288
    assert all(not r['diagnostics_recorded'] and r['recorded_pipeline_settings'] is None for r in diagnostics)
    assert 'Global revocations planned' in (tmp_path/'output/REPORT.md').read_text()


def comparisons(report):
    rows=[];policies=('pipeline_legacy','relay_only','fair_only','pipeline_combined')
    for seed in (1,2):
        for ep in report.ENDPOINTS:
            for tier in report.TIERS:
                for kind in ('all',)+report.KINDS:
                    for arm,cost in zip(policies,(7500.,7000.,7600.,6500.)):
                        rows.append(dict(seed=seed,endpoint=ep,tier=tier,kind=kind,arm=arm,
                            h8_mean_ms=None if seed==2 and arm=='pipeline_combined' else cost,
                            timely=2 if arm=='pipeline_combined' else 1,observed=3 if arm=='pipeline_combined' else 2,
                            planned=9 if kind=='all' else 3,completed=not(seed==2 and arm=='pipeline_combined'),
                            prefix_audit_passed=True,execution_error=None))
    plan=dict(runs=[dict(seed=1),dict(seed=2)],policies={p:{} for p in policies},
              reference_policy='pipeline_legacy',primary_alternative='pipeline_combined')
    return plan,rows


def test_primary_revocations_and_both_individual_controls_retain_losses_and_missing_pairs(modules):
    report,_=modules;plan,rows=comparisons(report);pairs=report.policy_contrasts(plan,rows)
    assert len(pairs)==2*2*3*4*3
    assert {r['kind'] for r in pairs}=={'all','register','rotate','revoke'}
    primary=[r for r in pairs if r['primary_comparison'] and r['tier']=='global' and r['kind']=='revoke']
    assert len(primary)==4
    assert all(r['restricted_cost_reduction_ms']==1000 and r['observed_count_change']==1 and r['timely_count_change']==1 for r in primary if r['seed']==1)
    assert all(r['restricted_cost_reduction_ms'] is None and not r['complete_pair'] for r in primary if r['seed']==2)
    losses=[r for r in pairs if r['seed']==1 and r['alternative_policy']=='fair_only']
    assert losses and all(r['restricted_cost_reduction_ms']==-100 for r in losses)
    matched=report.matched_scheduling_contrasts(plan,rows);assert len(matched)==2*2*3*4*4
    assert {(r['factor'],r['other_factor_enabled']) for r in matched}=={('relay',False),('relay',True),('fair',False),('fair',True)}
    factorial=report.factorial_contrasts(plan,rows)
    for r in factorial:
        if r['seed']==1:
            assert r['relay_factor_cost_reduction_ms']==800 and r['fair_factor_cost_reduction_ms']==200
            assert r['interaction_cost_reduction_ms']==600
        else:assert not r['all_costs_identified'] and r['relay_factor_cost_reduction_ms'] is None


def diagnostic(item):
    return dict(schema='stage6h/upstream-diagnostics/v1',collected_ms=1001.,node='local-0/v00',chain='local-0',
        mechanisms=item['mechanism_settings'],pipeline_settings=item['pipeline_settings'],native_settings=item['native_settings'],
        receipt_representation=dict(compact_generation=True,reference_schema='abobft-parent-receipt/v2',
            ledger_canonical_bytes=2000,compact_receipts=1,legacy_receipts=0,other_receipts=0,embedded_parent_certificate_bytes=0),
        consensus=dict(active=True,pending=False,sequence=3,view=0),routing_counters={},
        pipeline=dict(creation_in_flight=False,class_cursor=2,fault_traceback_enabled=True))


def test_actual_pipeline_flags_preserve_unknown_snapshots_and_zero_counts(modules):
    report,runner=modules;item=runner.make_plan()['runs'][0];raw=diagnostic(item)
    case=dict(actual_stop_started_ms=1000.,drain_end_ms=999.,statuses={'local-0/v00':{'runtime':{'stage3_diagnostics':raw}}})
    rows=report.diagnostic_rows({},case,item);assert len(rows)==24
    assert rows[0]['recorded_pipeline_settings']==item['pipeline_settings'] and rows[0]['legacy_receipt_count']==0
    assert rows[0]['raw_pipeline_diagnostics']['fault_traceback_enabled'] is True
    assert all(r['recorded_pipeline_settings'] is None for r in rows[1:])


@pytest.mark.parametrize('mutation',['wrong_flag','integer_flag','wrong_restart','integer_bool_restart','precutoff'])
def test_unassigned_pipeline_or_native_settings_cannot_be_reported_as_compliant(modules,mutation):
    report,runner=modules;item=runner.make_plan()['runs'][0];raw=diagnostic(item)
    raw['pipeline_settings']=dict(raw['pipeline_settings']);raw['native_settings']=dict(raw['native_settings'])
    if mutation=='wrong_flag':raw['pipeline_settings']['pipelined_exports']=not item['pipeline_settings']['pipelined_exports']
    elif mutation=='integer_flag':raw['pipeline_settings']['pipelined_exports']=int(item['pipeline_settings']['pipelined_exports'])
    elif mutation=='wrong_restart':raw['native_settings']['native_restart_limit']=2
    elif mutation=='integer_bool_restart':raw['native_settings']['native_restart_limit']=True
    else:raw['collected_ms']=999.
    case=dict(actual_stop_started_ms=1000.,drain_end_ms=999.,statuses={'local-0/v00':{'runtime':{'stage3_diagnostics':raw}}})
    with pytest.raises(AssertionError):report.diagnostic_rows({},case,item)


def test_archive_provenance_and_recovered_native_failure_remain_incomplete(tmp_path,modules,monkeypatch):
    report,runner=modules;monkeypatch.setenv('PYTHONFAULTHANDLER','1')
    from abobft.stage6h import observer
    plan=runner.make_plan();item=plan['runs'][0];root=tmp_path/'input';root.mkdir()
    name=f"{item['index']:02d}_{item['seed']}_{item['revision']}_{item['arm']}";closed=root/name
    ip=tmp_path/'item.json';ip.write_text(json.dumps(item))
    async def fixture(directory,actual,*,deployment_class):
        d=observer.diagnostic_deployment(deployment_class,actual)(directory,seed=actual['seed'],trace_id=actual['trace_id']);assert not d.processes
        for node in d.commands:
            path=Path(directory)/node.replace('/','_')/'native_supervision.jsonl'
            path.parent.mkdir(parents=True,exist_ok=True)
            common=dict(schema='stage6h/native-supervision/v1',generation=0)
            exits=[dict(common,kind='child_start',faulthandler_enabled=True)]
            fault=node=='regional-0/v00'
            exits.append(dict(common,kind='child_exit',returncode=-11 if fault else 0,native_signal=11 if fault else None,native_exit=fault,unexpected_native_exit=fault))
            exits.append(dict(common,kind='supervisor_exit',returncode=0))
            path.write_text(''.join(json.dumps(e)+'\n' for e in exits))
        return dict(completed=True,all_processes_stopped=True,runtime_errors=[],metrics={'offered':12},
            prespecified_item=actual,prescribed_transitions=[],observer_version=plan['observer_revision'],
            cohort=[],cohort_tags={},events=[],statuses={})
    monkeypatch.setattr(observer,'run_diagnostic_case',fixture);monkeypatch.setattr(report,'plots',lambda *args:None)
    runner.worker(runner.common.ROOT,ip,closed)
    case=json.loads((closed/'case.json').read_text());assert not case['completed']
    (root/'plan.json').write_text(json.dumps(plan));(root/'receipt.json').write_text(json.dumps(dict(completed=False,
        source_dependencies_unchanged=True,optimizer_executed=False,plan_sha256=report.sha(root/'plan.json'),
        runs=[dict(name=name,completed=False,extraction_passed=False,prefix_audit_passed=False,
        case_sha256=report.sha(closed/'case.json'),error=None)])))
    report.report(root,tmp_path/'report')
    status=json.loads((tmp_path/'report/assignment_status.json').read_text());assert status[0]['status']=='native failure'
    assert status[0]['unexpected_native_exit_count']==1
    journals=json.loads((tmp_path/'report/native_supervision.json').read_text());assert len(journals)==24
    assert all(not r['complete_pair'] for r in json.loads((tmp_path/'report/policy_contrasts.json').read_text()))
    path=closed/'local-0.config.json';config=json.loads(path.read_text());config['stage6h']['pipeline_scheduler']=not item['pipeline_settings']['pipeline_scheduler'];path.write_text(json.dumps(config))
    with pytest.raises(AssertionError,match='configuration changed'):report.report(root,tmp_path/'bad_config')


def test_supervisor_parent_cpu_keeps_unexecuted_nodes_unknown_and_zero_measured(modules):
    report,_=modules;plan=dict(runs=[dict(index=0,seed=1,arm='pipeline_legacy'),dict(index=1,seed=1,arm='relay_only')])
    rows=[dict(index=0,node='local-0/v00',events=[dict(kind='child_exit',native_signal=11),
        dict(kind='supervisor_exit',supervisor_cpu_ms=12.5,supervisor_maxrss_kib=12345)]),
        dict(index=0,node='local-0/v01',events=[dict(kind='supervisor_exit',supervisor_cpu_ms=0.)])]
    result=report.supervisor_resources(plan,rows)
    assert len(result)==48
    first=next(r for r in result if r['index']==0 and r['node']=='local-0/v00')
    assert first['supervisor_parent_cpu_ms']==12.5 and first['supervisor_maxrss_kib']==12345
    zero=next(r for r in result if r['index']==0 and r['node']=='local-0/v01')
    assert zero['supervisor_cpu_identified'] and zero['supervisor_parent_cpu_ms']==0
    unknown=[r for r in result if r['index']==1]
    assert len(unknown)==24 and all(r['supervisor_parent_cpu_ms'] is None and not r['supervisor_cpu_identified'] for r in unknown)
