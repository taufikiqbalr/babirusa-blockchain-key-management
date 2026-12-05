"""Incomplete native lifetimes and all optimizer-independent outcomes stay visible."""
import importlib.util,json,hashlib
from pathlib import Path
import pytest


@pytest.fixture
def modules(monkeypatch):
    scripts=Path(__file__).resolve().parents[1]/'scripts';monkeypatch.syspath_prepend(str(scripts))
    result=[]
    for name in ('report_stage6k_service','run_stage6k_service'):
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
    pairs=json.loads((tmp_path/'output/policy_contrasts.json').read_text());assert len(pairs)==360
    batches=json.loads((tmp_path/'output/finalized_workflow_batches.json').read_text());assert len(batches)==36
    assert all(not r['certified_prefix_available'] and r['finalized_batch_positions'] is None and r['primitive_steps'] is None for r in batches)
    assert all(not r['complete_pair'] and r['restricted_cost_reduction_ms'] is None for r in pairs)
    assert not (tmp_path/'output/matched_scheduling_contrasts.json').exists()
    factorial=json.loads((tmp_path/'output/factorial_contrasts.json').read_text());assert len(factorial)==72
    assert all(not r['all_costs_identified'] and r['interaction_cost_reduction_ms'] is None for r in factorial)
    statuses=json.loads((tmp_path/'output/assignment_status.json').read_text());assert len(statuses)==12
    assert all(r['status']=='not executed' and r['unexpected_native_exit_count'] is None for r in statuses)
    diagnostics=json.loads((tmp_path/'output/postcutoff_diagnostics.json').read_text());assert len(diagnostics)==288
    assert all(not r['diagnostics_recorded'] and r['recorded_pipeline_settings'] is None for r in diagnostics)
    coverage=json.loads((tmp_path/'output/native_assignment_coverage.json').read_text());assert len(coverage)==288
    assert all(r['unexpected_native_exit_count'] is None and not r['complete_lifetime_coverage'] for r in coverage)
    assert 'Global revocations planned' in (tmp_path/'output/REPORT.md').read_text()
    assert 'Run completed:' in (tmp_path/'output/REPORT.md').read_text()
    assert 'All four arms pay the same instrumentation.' in (tmp_path/'output/REPORT.md').read_text()


def test_every_factor_stratum_and_interaction_keep_losses_unknown_lifecycles(modules):
    report,runner=modules
    policies=('workflow_legacy','batch_only','ancestry_only','workflow_combined')
    plan=dict(runs=[dict(seed=1),dict(seed=2)],policies={p:{} for p in policies},
        reference_policy='workflow_legacy',primary_alternative='workflow_combined',
        comparisons=[dict(r) for r in runner.COMPARISONS])
    rows=[]
    for seed in (1,2):
        for ep in report.ENDPOINTS:
            for tier in report.TIERS:
                for kind in ('all',)+report.KINDS:
                    for arm in policies:
                        cost={'workflow_legacy':7500.,'batch_only':7200.,'ancestry_only':7300.,'workflow_combined':6900. if seed==1 else 7600.}[arm]
                        missing=seed==2 and arm=='workflow_combined' and kind=='revoke'
                        rows.append(dict(seed=seed,endpoint=ep,tier=tier,kind=kind,arm=arm,
                            h8_mean_ms=None if missing else cost,timely=1,observed=2,
                            planned=9 if kind=='all' else 3,completed=not missing,
                            prefix_audit_passed=True,execution_error=None))
    pairs=report.policy_contrasts(plan,rows)
    assert len(pairs)==5*2*2*3*4 and sum(r['primary_comparison'] for r in pairs)==2*2*3*4
    assert {r['contrast_role'] for r in pairs}=={'batch_increment','ancestry_increment','batch_given_ancestry','ancestry_given_batch','joint'}
    expected={1:{'batch_increment':300.,'ancestry_increment':200.,'batch_given_ancestry':400.,'ancestry_given_batch':300.,'joint':600.},
              2:{'batch_increment':300.,'ancestry_increment':200.,'batch_given_ancestry':-300.,'ancestry_given_batch':-400.,'joint':-100.}}
    for r in pairs:
        if r['seed']==2 and r['kind']=='revoke' and r['alternative_policy']=='workflow_combined':
            assert r['restricted_cost_reduction_ms'] is None and not r['complete_pair']
        else:assert r['restricted_cost_reduction_ms']==expected[r['seed']][r['contrast_role']] and r['complete_pair']
    factorial=report.factorial_contrasts(plan,rows)
    assert len(factorial)==2*2*3*4
    for r in factorial:
        if r['seed']==2 and r['kind']=='revoke':assert r['interaction_cost_reduction_ms'] is None and not r['all_arms_audited']
        else:assert r['interaction_cost_reduction_ms']==(100. if r['seed']==1 else -600.) and r['all_arms_audited']


def diagnostic(item):
    return dict(schema='stage6k/upstream-diagnostics/v1',collected_ms=1001.,node='local-0/v00',chain='local-0',
        mechanisms=item['mechanism_settings'],pipeline_settings=item['pipeline_settings'],native_settings=item['native_settings'],
        receipt_representation=dict(compact_generation=True,reference_schema='abobft-parent-receipt/v2',
            ledger_canonical_bytes=2000,compact_receipts=1,legacy_receipts=0,other_receipts=0,embedded_parent_certificate_bytes=0),
        atomic_import=dict(atomic_proof_import=item['atomic_settings']['atomic_proof_import'],counters={}),
        history_work=dict(settings=dict(item['history_settings']),receive_counters={},page_counters={},scope='unsigned postcutoff'),
        workflow=dict(settings=dict(item['workflow_settings']),intent_counters={},ledger_batch_schema='abobft-ledger-batch/v1',scope='unsigned postcutoff'),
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
    assert rows[0]['recorded_workflow']['settings']==item['workflow_settings']
    assert all(r['recorded_workflow'] is None for r in rows[1:])
    assert all(r['recorded_pipeline_settings'] is None for r in rows[1:])


@pytest.mark.parametrize('mutation',['wrong_flag','integer_flag','wrong_restart','integer_bool_restart','wrong_atomic','integer_atomic','missing_atomic','wrong_history','integer_history','missing_history','missing_receive_counters','missing_page_counters','wrong_workflow','integer_workflow','bool_steps','wrong_steps','missing_workflow','missing_batch_schema','wrong_batch_schema','missing_intent_counters','precutoff'])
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
    elif mutation=='wrong_workflow':raw['workflow']['settings']['batch_intents']=not item['workflow_settings']['batch_intents']
    elif mutation=='integer_workflow':raw['workflow']['settings']['ancestry_first_debt']=int(item['workflow_settings']['ancestry_first_debt'])
    elif mutation=='bool_steps':raw['workflow']['settings']['batch_max_steps']=True
    elif mutation=='wrong_steps':raw['workflow']['settings']['batch_max_steps']=3
    elif mutation=='missing_workflow':del raw['workflow']
    elif mutation=='missing_batch_schema':del raw['workflow']['ledger_batch_schema']
    elif mutation=='wrong_batch_schema':raw['workflow']['ledger_batch_schema']='unsupported'
    elif mutation=='missing_intent_counters':del raw['workflow']['intent_counters']
    else:raw['collected_ms']=999.
    case=dict(actual_stop_started_ms=1000.,drain_end_ms=999.,statuses={'local-0/v00':{'runtime':{'stage3_diagnostics':raw}}})
    with pytest.raises((AssertionError,KeyError)):report.diagnostic_rows({},case,item)


def test_archive_provenance_and_recovered_native_failure_remain_incomplete(tmp_path,modules,monkeypatch):
    report,runner=modules;monkeypatch.setenv('PYTHONFAULTHANDLER','1')
    from abobft.stage6k import observer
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
    coverage=json.loads((tmp_path/'report/native_assignment_coverage.json').read_text());assert len(coverage)==288
    assert sum(r['complete_lifetime_coverage'] for r in coverage)==24
    assert sum(r['unexpected_native_exit_count'] or 0 for r in coverage)==1
    assert all(not r['complete_pair'] for r in json.loads((tmp_path/'report/policy_contrasts.json').read_text()))
    path=closed/'local-0.config.json';config=json.loads(path.read_text());config['stage6k']['batch_intents']=not item['workflow_settings']['batch_intents'];path.write_text(json.dumps(config))
    with pytest.raises(AssertionError,match='configuration changed'):report.report(root,tmp_path/'bad_config')


def test_supervisor_parent_cpu_keeps_unexecuted_nodes_unknown_and_zero_measured(modules):
    report,_=modules;plan=dict(runs=[dict(index=0,seed=1,arm='workflow_legacy'),dict(index=1,seed=1,arm='workflow_combined')])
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


def test_preserved_witness_in_ordinary_apply_is_not_a_second_finalized_batch(modules):
    report,runner=modules;item=runner.make_plan()['runs'][0]
    first=dict(schema='abobft-ledger-batch/v1',previous_state='a'*64,steps=[dict(kind='key_update'),dict(kind='queue_export')])
    second=dict(schema='abobft-ledger-batch/v1',previous_state='b'*64,steps=[dict(kind='parent_receipt'),dict(kind='accept_checkpoint'),dict(kind='queue_export')])
    orders=[]
    for sequence,witness in enumerate((None,first,first,second,second),1):
        state={} if witness is None else dict(batch_witness=witness)
        orders.append(dict(chain='regional-0',certificate=dict(body=dict(chain='regional-0',sequence=sequence,command=dict(type='APPLY',state=state)))))
    rows=report.derive_workflow_batches({},item,orders)
    regional=next(r for r in rows if r['chain']=='regional-0')
    assert regional['finalized_batch_positions']==2 and regional['batch_position_sequences']==[2,4]
    assert regional['primitive_steps']==5 and regional['carried_witness_apply_positions']==2
    assert regional['primitive_step_kinds']=={'key_update':1,'queue_export':2,'parent_receipt':1,'accept_checkpoint':1}
    assert regional['maximum_batch_steps']==3 and regional['assigned_generation_cap_respected']
    assert regional['witness_bytes_sum']==len(report._canonical(first))+len(report._canonical(second))
    unknown=report.derive_workflow_batches({},item,None)
    assert len(unknown)==3 and all(r['finalized_batch_positions'] is None for r in unknown)
    ordinary=report.derive_workflow_batches({},item,[])
    assert all(r['finalized_batch_positions']==0 and r['certified_prefix_available'] for r in ordinary)


def test_initial_witness_and_non_apply_control_do_not_inflate_batch_count(modules):
    report,runner=modules;item=runner.make_plan()['runs'][0]
    witness=dict(schema='abobft-ledger-batch/v1',previous_state='c'*64,steps=[dict(kind='key_update'),dict(kind='queue_export')])
    initials={chain:{} for chain in ('local-0','regional-0','global-0')};initials['local-0']['batch_witness']=witness
    orders=[dict(chain='local-0',certificate=dict(body=dict(chain='local-0',sequence=1,command=dict(type='PREPARE')))),
            dict(chain='local-0',certificate=dict(body=dict(chain='local-0',sequence=2,command=dict(type='APPLY',state={'batch_witness':witness}))))]
    row=report.derive_workflow_batches({},item,orders,initials)[0]
    assert row['finalized_batch_positions']==0 and row['total_apply_positions']==1
    assert row['carried_witness_apply_positions']==1 and row['witness_bytes_sum']==0


def diagnostic_fixture_plan(runner):
    plan=runner.make_plan()
    for item in plan['runs']:
        item['seed']+=500
    actual=next(r for r in plan['runs'] if r['seed']==2026132501 and r['arm']=='workflow_combined')
    name=lambda r:f"{r['index']:02d}_{r['seed']}_{r['revision']}_{r['arm']}"
    plan.update(diagnostic_fixture=True,comparative_campaign=False,
        all_comparative_estimates_withheld=True,
        explicitly_unrun_assignments=[name(r) for r in plan['runs'] if r is not actual])
    execution=dict(name=name(actual),completed=False,prefix_audit_passed=False,
        extraction_passed=False,case_sha256=None,error='functional fixture; no replacement')
    return plan,execution


def write_diagnostic_fixture(root,report,plan,execution):
    root.mkdir()
    (root/'plan.json').write_text(json.dumps(plan))
    (root/'receipt.json').write_text(json.dumps(dict(completed=False,
        diagnostic_fixture=True,comparative_campaign=False,source_dependencies_unchanged=True,
        optimizer_executed=False,plan_sha256=report.sha(root/'plan.json'),runs=[execution])))


def test_diagnostic_fixture_requires_explicit_mode_and_keeps_eleven_unrun(tmp_path,modules,monkeypatch):
    report,runner=modules;plan,execution=diagnostic_fixture_plan(runner)
    root=tmp_path/'input';write_diagnostic_fixture(root,report,plan,execution)
    with pytest.raises(AssertionError,match='explicit isolated mode'):
        report.report(root,tmp_path/'default')
    assert not (tmp_path/'default').exists()
    monkeypatch.setattr(report,'diagnostic_status_plot',lambda *args:None)
    monkeypatch.setattr(report,'plots',lambda *args:pytest.fail('comparative plotting in diagnostic mode'))
    output=tmp_path/'diagnostic';report.report(root,output,diagnostic_fixture=True)
    status=json.loads((output/'assignment_status.json').read_text())
    assert sum(r['executed'] for r in status)==1 and sum(r['status']=='not executed' for r in status)==11
    assert all(not r['completed'] for r in status)
    for filename in ('policy_contrasts','policy_aggregate','factorial_contrasts'):
        rows=json.loads((output/(filename+'.json')).read_text())
        assert rows and all(r['estimate_withheld'] for r in rows)
        assert all(v is None for r in rows for k,v in r.items() if k.endswith('_ms'))
    aggregate=json.loads((output/'policy_aggregate.json').read_text())
    assert all(r['observed'] is None and r['timely'] is None and r['dispatched'] is None for r in aggregate)
    batches=json.loads((output/'finalized_workflow_batches.json').read_text())
    assert len(batches)==36 and all(r['finalized_batch_positions'] is None for r in batches)
    text=(output/'REPORT.md').read_text()
    assert 'Development diagnostic fixture' in text and 'All policy, paired and factorial estimates are withheld' in text
    assert not (output/'global_h8_by_block.png').exists() and not (output/'timely_lifecycles.png').exists()
    receipt=json.loads((output/'receipt.json').read_text())
    assert receipt['diagnostic_fixture'] and receipt['all_comparative_estimates_withheld']


@pytest.mark.parametrize('mutation',['ordinary_campaign','two_executions','wrong_actual','wrong_unrun','comparative_enabled','unwithheld'])
def test_diagnostic_mode_rejects_campaign_or_ambiguous_assignments(tmp_path,modules,mutation):
    report,runner=modules;plan,execution=diagnostic_fixture_plan(runner)
    if mutation=='ordinary_campaign':plan=runner.make_plan()
    elif mutation=='wrong_actual':execution['name']='00_2026132502_revised_workflow_combined'
    elif mutation=='wrong_unrun':plan['explicitly_unrun_assignments']=plan['explicitly_unrun_assignments'][:-1]
    elif mutation=='comparative_enabled':plan['comparative_campaign']=True
    elif mutation=='unwithheld':plan['all_comparative_estimates_withheld']=False
    root=tmp_path/'input';write_diagnostic_fixture(root,report,plan,execution)
    if mutation=='two_executions':
        path=root/'receipt.json';receipt=json.loads(path.read_text());receipt['runs'].append(dict(execution));path.write_text(json.dumps(receipt))
    with pytest.raises(AssertionError):report.report(root,tmp_path/'output',diagnostic_fixture=True)
    assert not (tmp_path/'output').exists()


def test_diagnostic_withholding_removes_known_values_without_mutating_inputs(modules):
    report,_=modules
    pair=dict(reference_h8_mean_ms=7000.,alternative_h8_mean_ms=6000.,restricted_cost_reduction_ms=1000.,
        reference_timely=1,alternative_timely=2,reference_observed=2,alternative_observed=3,
        observed_count_change=1,timely_count_change=1,complete_pair=True)
    aggregate=dict(arm='workflow_combined',endpoint='x',tier='global',kind='all',blocks=3,planned=27,
        completed_arms=1,dispatched=9,timely=2,observed=3,h8_mean_ms=6000.)
    factorial=dict(seed=1,interaction_cost_reduction_ms=100.,all_costs_identified=True,all_arms_audited=True)
    pairs,aggregates,factors=report.withhold_comparative_estimates([pair],[aggregate],[factorial])
    assert pair['restricted_cost_reduction_ms']==1000. and aggregate['observed']==3 and factorial['all_arms_audited']
    assert pairs[0]['restricted_cost_reduction_ms'] is None and not pairs[0]['complete_pair']
    assert aggregates[0]['observed'] is None and aggregates[0]['planned']==27
    assert factors[0]['interaction_cost_reduction_ms'] is None and not factors[0]['all_arms_audited']
