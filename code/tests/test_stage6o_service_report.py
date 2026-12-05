"""Incomplete native lifetimes and all optimizer-independent outcomes stay visible."""
import importlib.util,json,hashlib
from pathlib import Path
import pytest


@pytest.fixture
def modules(monkeypatch):
    scripts=Path(__file__).resolve().parents[1]/'scripts';monkeypatch.syspath_prepend(str(scripts))
    result=[]
    for name in ('report_stage6o_service','run_stage6o_service'):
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
    assert len(rows)==6*2*3*4
    assert all(r['h8_mean_ms'] is None and r['unidentified_cost']==r['planned'] for r in rows)
    assert all(not r['executed'] for r in rows)
    pairs=json.loads((tmp_path/'output/policy_contrasts.json').read_text());assert len(pairs)==72
    batches=json.loads((tmp_path/'output/finalized_workflow_batches.json').read_text());assert len(batches)==18
    assert all(not r['certified_prefix_available'] and r['finalized_batch_positions'] is None and r['primitive_steps'] is None for r in batches)
    assert all(not r['complete_pair'] and r['restricted_cost_reduction_ms'] is None for r in pairs)
    assert not (tmp_path/'output/matched_scheduling_contrasts.json').exists()
    assert not (tmp_path/'output/factorial_contrasts.json').exists()
    statuses=json.loads((tmp_path/'output/assignment_status.json').read_text());assert len(statuses)==6
    assert all(r['status']=='not executed' and r['unexpected_native_exit_count'] is None for r in statuses)
    diagnostics=json.loads((tmp_path/'output/postcutoff_diagnostics.json').read_text());assert len(diagnostics)==144
    assert all(not r['diagnostics_recorded'] and r['recorded_pipeline_settings'] is None for r in diagnostics)
    coverage=json.loads((tmp_path/'output/native_assignment_coverage.json').read_text());assert len(coverage)==144
    assert all(r['unexpected_native_exit_count'] is None and not r['complete_lifetime_coverage'] for r in coverage)
    audits=json.loads((tmp_path/'output/phase_vote_audits.json').read_text());assert len(audits)==6
    assert all(not r['prefix_audit_available'] and r['phase_mode_pins_verified'] is None
        and r['independently_checked_digest_commit_proofs'] is None for r in audits)
    assert 'Global revocations planned' in (tmp_path/'output/REPORT.md').read_text()
    assert 'Run completed:' in (tmp_path/'output/REPORT.md').read_text()
    assert 'both arms pay the same instrumentation.' in (tmp_path/'output/REPORT.md').read_text()


@pytest.mark.parametrize('mutation',['wrong_proof','integer_proof','wrong_request','integer_request','wrong_vote','integer_vote','wrong_workflow','integer_workflow','wrong_seed','wrong_observer'])
def test_report_rejects_misassigned_design_before_writing_output(tmp_path,modules,mutation):
    report,runner=modules;plan=runner.make_plan();item=plan['runs'][0]
    if mutation=='wrong_proof':item['proof_settings']['receipt_suffix']=not item['proof_settings']['receipt_suffix']
    elif mutation=='integer_proof':item['proof_settings']['receipt_suffix']=int(item['proof_settings']['receipt_suffix'])
    elif mutation=='wrong_request':item['request_settings']['request_suffix']=not item['request_settings']['request_suffix']
    elif mutation=='integer_request':item['request_settings']['request_suffix']=int(item['request_settings']['request_suffix'])
    elif mutation=='wrong_vote':item['vote_settings']['digest_votes']=not item['vote_settings']['digest_votes']
    elif mutation=='integer_vote':item['vote_settings']['digest_votes']=int(item['vote_settings']['digest_votes'])
    elif mutation=='wrong_workflow':item['workflow_settings']['batch_intents']=True
    elif mutation=='integer_workflow':item['workflow_settings']['ancestry_first_debt']=0
    elif mutation=='wrong_seed':item['seed']=2026134001
    else:plan['observer_revision']='stage6k/v1_existing_final_status_workflow_diagnostics'
    root=tmp_path/'input';root.mkdir();(root/'plan.json').write_text(json.dumps(plan))
    (root/'receipt.json').write_text(json.dumps(dict(completed=False,source_dependencies_unchanged=True,
        optimizer_executed=False,plan_sha256=report.sha(root/'plan.json'),runs=[])))
    with pytest.raises(AssertionError):report.report(root,tmp_path/'output')
    assert not (tmp_path/'output').exists()


def test_digest_contrast_retains_adverse_and_unknown_results(modules):
    report,runner=modules
    plan=dict(runs=[dict(seed=1),dict(seed=2)],policies=runner.POLICIES,
        reference_policy='full_value_votes',primary_alternative='digest_votes',
        comparisons=[dict(r) for r in runner.COMPARISONS])
    rows=[]
    for seed in (1,2):
        for ep in report.ENDPOINTS:
            for tier in report.TIERS:
                for kind in ('all',)+report.KINDS:
                    for arm in runner.POLICIES:
                        missing=seed==2 and arm=='digest_votes' and kind=='revoke'
                        cost=7000. if arm=='full_value_votes' else 6800. if seed==1 else 7200.
                        rows.append(dict(seed=seed,endpoint=ep,tier=tier,kind=kind,arm=arm,
                            h8_mean_ms=None if missing else cost,timely=1,observed=2,
                            planned=9 if kind=='all' else 3,completed=not missing,
                            prefix_audit_passed=True,execution_error=None))
    pairs=report.policy_contrasts(plan,rows)
    assert len(pairs)==2*2*3*4 and all(r['primary_comparison'] and r['contrast_role']=='digest_votes' for r in pairs)
    for row in pairs:
        if row['seed']==2 and row['kind']=='revoke':
            assert row['restricted_cost_reduction_ms'] is None and not row['complete_pair']
        else:assert row['restricted_cost_reduction_ms']==(200. if row['seed']==1 else -200.) and row['complete_pair']


def diagnostic(item):
    return dict(schema='stage6o/upstream-diagnostics/v1',collected_ms=1001.,node='local-0/v00',chain='local-0',
        mechanisms=item['mechanism_settings'],pipeline_settings=item['pipeline_settings'],native_settings=item['native_settings'],
        receipt_representation=dict(compact_generation=True,reference_schema='abobft-parent-receipt/v2',
            ledger_canonical_bytes=2000,compact_receipts=1,legacy_receipts=0,other_receipts=0,embedded_parent_certificate_bytes=0),
        atomic_import=dict(atomic_proof_import=item['atomic_settings']['atomic_proof_import'],counters={}),
        history_work=dict(settings=dict(item['history_settings']),receive_counters={},page_counters={},scope='unsigned postcutoff'),
        workflow=dict(settings=dict(item['workflow_settings']),intent_counters={},ledger_batch_schema='abobft-ledger-batch/v1',scope='unsigned postcutoff'),
        proof_suffix=dict(settings=dict(item['proof_settings']),counters={'receipt_suffix_calls':0},scope='unsigned postcutoff'),
        request_proof=dict(settings=dict(item['request_settings']),counters={'request_suffix_calls':0},scope='unsigned postcutoff'),
        digest_voting=dict(settings=dict(item['vote_settings']),wire_schema=('abobft-digest-phase/v1' if item['vote_settings']['digest_votes'] else 'abobft-full-phase/v1'),journal_identity_pinned=True,counters={'sent_prepare':0},scope='unsigned postcutoff'),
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
    assert rows[0]['recorded_proof_suffix']['settings']==item['proof_settings']
    assert rows[0]['recorded_proof_suffix']['counters']['receipt_suffix_calls']==0
    assert all(r['recorded_proof_suffix'] is None for r in rows[1:])
    assert rows[0]['recorded_request_proof']['settings']==item['request_settings']
    assert rows[0]['recorded_request_proof']['counters']['request_suffix_calls']==0
    assert all(r['recorded_request_proof'] is None for r in rows[1:])
    assert rows[0]['recorded_digest_voting']['settings']==item['vote_settings']
    assert rows[0]['recorded_digest_voting']['counters']['sent_prepare']==0
    assert all(r['recorded_digest_voting'] is None for r in rows[1:])
    assert all(r['recorded_pipeline_settings'] is None for r in rows[1:])


@pytest.mark.parametrize('mutation',['wrong_flag','integer_flag','wrong_restart','integer_bool_restart','wrong_atomic','integer_atomic','missing_atomic','wrong_history','integer_history','missing_history','missing_receive_counters','missing_page_counters','wrong_workflow','integer_workflow','bool_steps','wrong_steps','missing_workflow','missing_batch_schema','wrong_batch_schema','missing_intent_counters','wrong_proof','integer_proof','missing_proof','missing_proof_counters','missing_proof_scope','wrong_request','integer_request','missing_request','missing_request_counters','missing_request_scope','wrong_vote','integer_vote','wrong_wire_schema','false_pin','integer_pin','missing_voting','missing_vote_counters','precutoff'])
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
    elif mutation=='wrong_proof':raw['proof_suffix']['settings']['receipt_suffix']=not item['proof_settings']['receipt_suffix']
    elif mutation=='integer_proof':raw['proof_suffix']['settings']['receipt_suffix']=int(item['proof_settings']['receipt_suffix'])
    elif mutation=='missing_proof':del raw['proof_suffix']
    elif mutation=='missing_proof_counters':del raw['proof_suffix']['counters']
    elif mutation=='missing_proof_scope':del raw['proof_suffix']['scope']
    elif mutation=='wrong_request':raw['request_proof']['settings']['request_suffix']=not item['request_settings']['request_suffix']
    elif mutation=='integer_request':raw['request_proof']['settings']['request_suffix']=int(item['request_settings']['request_suffix'])
    elif mutation=='missing_request':del raw['request_proof']
    elif mutation=='missing_request_counters':del raw['request_proof']['counters']
    elif mutation=='missing_request_scope':del raw['request_proof']['scope']
    elif mutation=='wrong_vote':raw['digest_voting']['settings']['digest_votes']=not item['vote_settings']['digest_votes']
    elif mutation=='integer_vote':raw['digest_voting']['settings']['digest_votes']=int(item['vote_settings']['digest_votes'])
    elif mutation=='wrong_wire_schema':raw['digest_voting']['wire_schema']='abobft-digest-phase/v1' if not item['vote_settings']['digest_votes'] else 'abobft-full-phase/v1'
    elif mutation=='false_pin':raw['digest_voting']['journal_identity_pinned']=False
    elif mutation=='integer_pin':raw['digest_voting']['journal_identity_pinned']=1
    elif mutation=='missing_voting':del raw['digest_voting']
    elif mutation=='missing_vote_counters':del raw['digest_voting']['counters']
    else:raw['collected_ms']=999.
    case=dict(actual_stop_started_ms=1000.,drain_end_ms=999.,statuses={'local-0/v00':{'runtime':{'stage3_diagnostics':raw}}})
    with pytest.raises((AssertionError,KeyError)):report.diagnostic_rows({},case,item)


def test_archive_provenance_and_recovered_native_failure_remain_incomplete(tmp_path,modules,monkeypatch):
    report,runner=modules;monkeypatch.setenv('PYTHONFAULTHANDLER','1')
    from abobft.stage6o import observer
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
    coverage=json.loads((tmp_path/'report/native_assignment_coverage.json').read_text());assert len(coverage)==144
    assert sum(r['complete_lifetime_coverage'] for r in coverage)==24
    assert sum(r['unexpected_native_exit_count'] or 0 for r in coverage)==1
    assert all(not r['complete_pair'] for r in json.loads((tmp_path/'report/policy_contrasts.json').read_text()))
    path=closed/'local-0.config.json';config=json.loads(path.read_text());config['stage6o']['digest_votes']=not item['vote_settings']['digest_votes'];path.write_text(json.dumps(config))
    with pytest.raises(AssertionError,match='configuration changed'):report.report(root,tmp_path/'bad_config')


def test_supervisor_parent_cpu_keeps_unexecuted_nodes_unknown_and_zero_measured(modules):
    report,_=modules;plan=dict(runs=[dict(index=0,seed=1,arm='full_value_votes'),dict(index=1,seed=1,arm='digest_votes')])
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


@pytest.mark.parametrize('enabled',[False,True])
def test_independent_phase_audit_preserves_actual_mode_and_zero_proofs(modules,enabled):
    report,runner=modules;item=next(r for r in runner.make_plan()['runs'] if r['vote_settings']['digest_votes'] is enabled)
    schema='abobft-digest-phase/v1' if enabled else 'abobft-full-phase/v1'
    audit=dict(completed=True,original_journals_unchanged=True,
        phase_vote_audit_schema='stage6o/phase-vote-prefix-audit/v1',assigned_digest_votes=enabled,
        phase_vote_schema=schema,phase_mode_pins_verified=24,
        phase_mode_pins_by_node={f'{c}/v{n:02d}':schema for c in ('local-0','regional-0','global-0') for n in range(8)},
        independently_checked_digest_commit_proofs=3 if enabled else 0,
        independently_checked_full_value_commit_proofs=0 if enabled else 3,
        independently_checked_commit_proofs=3)
    row=report.phase_vote_audit_row({},item,audit)
    assert row['prefix_audit_available'] and row['phase_mode_pins_verified']==24
    assert row['independently_checked_digest_commit_proofs']==(3 if enabled else 0)
    for key in ('independently_checked_digest_commit_proofs','independently_checked_full_value_commit_proofs','independently_checked_commit_proofs'):
        audit[key]=0
    assert report.phase_vote_audit_row({},item,audit)['independently_checked_digest_commit_proofs']==0


@pytest.mark.parametrize('mutation',['wrong_mode','integer_mode','wrong_schema','bad_pin','missing_pin','integer_pins','integer_count','negative_count','other_mode_count','wrong_total','unverified_originals'])
def test_independent_phase_audit_rejects_unbound_or_wrong_mode_evidence(modules,mutation):
    report,runner=modules;item=next(r for r in runner.make_plan()['runs'] if r['vote_settings']['digest_votes'])
    schema='abobft-digest-phase/v1'
    audit=dict(completed=True,original_journals_unchanged=True,
        phase_vote_audit_schema='stage6o/phase-vote-prefix-audit/v1',assigned_digest_votes=True,
        phase_vote_schema=schema,phase_mode_pins_verified=24,
        phase_mode_pins_by_node={f'{c}/v{n:02d}':schema for c in ('local-0','regional-0','global-0') for n in range(8)},
        independently_checked_digest_commit_proofs=3,independently_checked_full_value_commit_proofs=0,
        independently_checked_commit_proofs=3)
    if mutation=='wrong_mode':audit['assigned_digest_votes']=False
    elif mutation=='integer_mode':audit['assigned_digest_votes']=1
    elif mutation=='wrong_schema':audit['phase_vote_schema']='abobft-full-phase/v1'
    elif mutation=='bad_pin':audit['phase_mode_pins_by_node']['regional-0/v00']='abobft-full-phase/v1'
    elif mutation=='missing_pin':del audit['phase_mode_pins_by_node']['global-0/v07']
    elif mutation=='integer_pins':audit['phase_mode_pins_verified']=True
    elif mutation=='integer_count':audit['independently_checked_digest_commit_proofs']=True
    elif mutation=='negative_count':audit['independently_checked_digest_commit_proofs']=-3
    elif mutation=='other_mode_count':audit['independently_checked_full_value_commit_proofs']=1;audit['independently_checked_commit_proofs']=4
    elif mutation=='wrong_total':audit['independently_checked_commit_proofs']=4
    else:audit['original_journals_unchanged']=False
    with pytest.raises(AssertionError):report.phase_vote_audit_row({},item,audit)

