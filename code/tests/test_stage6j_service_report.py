"""Incomplete native lifetimes and all optimizer-independent outcomes stay visible."""
import importlib.util,json,hashlib
from pathlib import Path
import pytest


@pytest.fixture
def modules(monkeypatch):
    scripts=Path(__file__).resolve().parents[1]/'scripts';monkeypatch.syspath_prepend(str(scripts))
    result=[]
    for name in ('report_stage6j_service','run_stage6j_service'):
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
    assert len(rows)==9*2*3*4
    assert all(r['h8_mean_ms'] is None and r['unidentified_cost']==r['planned'] for r in rows)
    assert all(not r['executed'] for r in rows)
    pairs=json.loads((tmp_path/'output/policy_contrasts.json').read_text());assert len(pairs)==216
    assert all(not r['complete_pair'] and r['restricted_cost_reduction_ms'] is None for r in pairs)
    assert not (tmp_path/'output/matched_scheduling_contrasts.json').exists()
    assert not (tmp_path/'output/factorial_contrasts.json').exists()
    assert not hasattr(report,'factorial_contrasts')
    statuses=json.loads((tmp_path/'output/assignment_status.json').read_text());assert len(statuses)==9
    assert all(r['status']=='not executed' and r['unexpected_native_exit_count'] is None for r in statuses)
    diagnostics=json.loads((tmp_path/'output/postcutoff_diagnostics.json').read_text());assert len(diagnostics)==216
    assert all(not r['diagnostics_recorded'] and r['recorded_pipeline_settings'] is None for r in diagnostics)
    coverage=json.loads((tmp_path/'output/native_assignment_coverage.json').read_text());assert len(coverage)==216
    assert all(r['unexpected_native_exit_count'] is None and not r['complete_lifetime_coverage'] for r in coverage)
    assert 'Global revocations planned' in (tmp_path/'output/REPORT.md').read_text()
    assert 'Run completed:' in (tmp_path/'output/REPORT.md').read_text()
    assert 'All three arms pay the same instrumentation.' in (tmp_path/'output/REPORT.md').read_text()


def test_paired_contrasts_keep_losses_unknown_lifecycles_and_observed_counts(modules):
    report,_=modules
    policies=('copy_legacy','receive_only','receive_paged')
    plan=dict(runs=[dict(seed=1),dict(seed=2)],policies={p:{} for p in policies},
        reference_policy='copy_legacy',primary_alternative='receive_paged',comparisons=[
        dict(reference='copy_legacy',alternative='receive_only',role='receive_increment',primary=False),
        dict(reference='receive_only',alternative='receive_paged',role='paging_increment',primary=False),
        dict(reference='copy_legacy',alternative='receive_paged',role='joint',primary=True)])
    rows=[]
    for seed in (1,2):
        for ep in report.ENDPOINTS:
            for tier in report.TIERS:
                for kind in ('all',)+report.KINDS:
                    for arm in policies:
                        cost={'copy_legacy':7500.,'receive_only':7200.,'receive_paged':7000. if seed==1 else 7600.}[arm]
                        missing=seed==2 and arm=='receive_paged' and kind=='revoke'
                        rows.append(dict(seed=seed,endpoint=ep,tier=tier,kind=kind,arm=arm,
                            h8_mean_ms=None if missing else cost,timely=1,observed=2,
                            planned=9 if kind=='all' else 3,completed=not missing,
                            prefix_audit_passed=True,execution_error=None))
    pairs=report.policy_contrasts(plan,rows)
    assert len(pairs)==3*2*2*3*4 and sum(r['primary_comparison'] for r in pairs)==2*2*3*4
    assert {r['contrast_role'] for r in pairs}=={'receive_increment','paging_increment','joint'}
    assert {r['kind'] for r in pairs}=={'all','register','rotate','revoke'}
    for r in pairs:
        if r['alternative_policy']=='receive_only':assert r['restricted_cost_reduction_ms']==300 and r['complete_pair']
        elif r['seed']==1:assert r['restricted_cost_reduction_ms']==(500 if r['reference_policy']=='copy_legacy' else 200) and r['complete_pair']
        elif r['kind']=='revoke':assert r['restricted_cost_reduction_ms'] is None and not r['complete_pair']
        else:assert r['restricted_cost_reduction_ms']==(-100 if r['reference_policy']=='copy_legacy' else -400) and r['complete_pair']


def diagnostic(item):
    return dict(schema='stage6j/upstream-diagnostics/v1',collected_ms=1001.,node='local-0/v00',chain='local-0',
        mechanisms=item['mechanism_settings'],pipeline_settings=item['pipeline_settings'],native_settings=item['native_settings'],
        receipt_representation=dict(compact_generation=True,reference_schema='abobft-parent-receipt/v2',
            ledger_canonical_bytes=2000,compact_receipts=1,legacy_receipts=0,other_receipts=0,embedded_parent_certificate_bytes=0),
        atomic_import=dict(atomic_proof_import=item['atomic_settings']['atomic_proof_import'],counters={}),
        history_work=dict(settings=dict(item['history_settings']),receive_counters={},page_counters={},scope='unsigned postcutoff'),
        consensus=dict(active=True,pending=False,sequence=3,view=0),routing_counters={},
        pipeline=dict(creation_in_flight=False,class_cursor=2,fault_traceback_enabled=True))


def test_actual_pipeline_flags_preserve_unknown_snapshots_and_zero_counts(modules):
    report,runner=modules;item=runner.make_plan()['runs'][0];raw=diagnostic(item)
    case=dict(actual_stop_started_ms=1000.,drain_end_ms=999.,statuses={'local-0/v00':{'runtime':{'stage3_diagnostics':raw}}})
    rows=report.diagnostic_rows({},case,item);assert len(rows)==24
    assert rows[0]['recorded_pipeline_settings']==item['pipeline_settings'] and rows[0]['legacy_receipt_count']==0
    assert rows[0]['raw_pipeline_diagnostics']['fault_traceback_enabled'] is True
    assert rows[0]['recorded_history_work']['settings']==item['history_settings']
    assert all(r['recorded_history_work'] is None for r in rows[1:])
    assert all(r['recorded_pipeline_settings'] is None for r in rows[1:])


@pytest.mark.parametrize('mutation',['wrong_flag','integer_flag','wrong_restart','integer_bool_restart','wrong_atomic','integer_atomic','missing_atomic','wrong_history','integer_history','missing_history','missing_receive_counters','missing_page_counters','precutoff'])
def test_unassigned_pipeline_or_native_settings_cannot_be_reported_as_compliant(modules,mutation):
    report,runner=modules;item=runner.make_plan()['runs'][0];raw=diagnostic(item)
    raw['pipeline_settings']=dict(raw['pipeline_settings']);raw['native_settings']=dict(raw['native_settings'])
    if mutation=='wrong_flag':raw['pipeline_settings']['pipelined_exports']=not item['pipeline_settings']['pipelined_exports']
    elif mutation=='integer_flag':raw['pipeline_settings']['pipelined_exports']=int(item['pipeline_settings']['pipelined_exports'])
    elif mutation=='wrong_restart':raw['native_settings']['native_restart_limit']=2
    elif mutation=='integer_bool_restart':raw['native_settings']['native_restart_limit']=True
    elif mutation=='wrong_atomic':raw['atomic_import']['atomic_proof_import']=not item['atomic_settings']['atomic_proof_import']
    elif mutation=='integer_atomic':raw['atomic_import']['atomic_proof_import']=int(item['atomic_settings']['atomic_proof_import'])
    elif mutation=='missing_atomic':del raw['atomic_import']
    elif mutation=='wrong_history':raw['history_work']['settings']['scoped_receive']=not item['history_settings']['scoped_receive']
    elif mutation=='integer_history':raw['history_work']['settings']['scoped_receive']=int(item['history_settings']['scoped_receive'])
    elif mutation=='missing_history':del raw['history_work']
    elif mutation=='missing_receive_counters':del raw['history_work']['receive_counters']
    elif mutation=='missing_page_counters':del raw['history_work']['page_counters']
    else:raw['collected_ms']=999.
    case=dict(actual_stop_started_ms=1000.,drain_end_ms=999.,statuses={'local-0/v00':{'runtime':{'stage3_diagnostics':raw}}})
    with pytest.raises((AssertionError,KeyError)):report.diagnostic_rows({},case,item)


def test_archive_provenance_and_recovered_native_failure_remain_incomplete(tmp_path,modules,monkeypatch):
    report,runner=modules;monkeypatch.setenv('PYTHONFAULTHANDLER','1')
    from abobft.stage6j import observer
    plan=runner.make_plan();item=plan['runs'][0];root=tmp_path/'input';root.mkdir()
    name=f"{item['index']:02d}_{item['seed']}_{item['revision']}_{item['arm']}";closed=root/name
    ip=tmp_path/'item.json';ip.write_text(json.dumps(item))
    async def fixture(directory,actual,*,deployment_class):
        d=observer.diagnostic_deployment(deployment_class,actual)(directory,seed=actual['seed'],trace_id=actual['trace_id']);assert not d.processes
        for node,argv in d.commands.items():
            path=Path(directory)/node.replace('/','_')/'native_supervision.jsonl'
            path.parent.mkdir(parents=True,exist_ok=True)
            common=dict(schema='stage6h/native-supervision/v1',generation=0)
            exits=[dict(common,kind='child_start',faulthandler_enabled=True,argv_sha256=hashlib.sha256(json.dumps(argv+['--worker'],separators=(',',':')).encode()).hexdigest())]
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
    coverage=json.loads((tmp_path/'report/native_assignment_coverage.json').read_text());assert len(coverage)==216
    assert sum(r['complete_lifetime_coverage'] for r in coverage)==24
    assert sum(r['unexpected_native_exit_count'] or 0 for r in coverage)==1
    assert all(not r['complete_pair'] for r in json.loads((tmp_path/'report/policy_contrasts.json').read_text()))
    path=closed/'local-0.config.json';config=json.loads(path.read_text());config['stage6j']['paged_evidence']=not item['history_settings']['paged_evidence'];path.write_text(json.dumps(config))
    with pytest.raises(AssertionError,match='configuration changed'):report.report(root,tmp_path/'bad_config')


def test_supervisor_parent_cpu_keeps_unexecuted_nodes_unknown_and_zero_measured(modules):
    report,_=modules;plan=dict(runs=[dict(index=0,seed=1,arm='copy_legacy'),dict(index=1,seed=1,arm='receive_paged')])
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
