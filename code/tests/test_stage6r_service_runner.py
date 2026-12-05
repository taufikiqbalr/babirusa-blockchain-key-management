"""Common runtime, fair frozen assignments and native failures retained as failures."""
import importlib.util,json,random,hashlib
from pathlib import Path
from types import SimpleNamespace
import pytest


@pytest.fixture
def wrapper(monkeypatch):
    path=Path(__file__).resolve().parents[1]/'scripts/run_stage6r_service.py'
    monkeypatch.syspath_prepend(str(path.parent));monkeypatch.setenv('PYTHONFAULTHANDLER','1')
    spec=importlib.util.spec_from_file_location('stage6r_runner_contract',path)
    module=importlib.util.module_from_spec(spec);spec.loader.exec_module(module);return module


def log_events(native=False):
    base=dict(schema='stage6h/native-supervision/v1',wall_ms=1000.,supervisor_pid=10,generation=0)
    result=[dict(base,kind='child_start',child_pid=11,faulthandler_enabled=True)]
    result.append(dict(base,kind='child_exit',child_pid=11,returncode=-11 if native else 0,
        native_exit=native,native_signal=11 if native else None,unexpected_native_exit=native,
        intentional_stop_requested=not native,expected_shutdown=not native,forced_kill=False))
    if native:
        result.extend([dict(base,kind='restart_scheduled',native_signal=11),
            dict(base,kind='child_start',generation=1,child_pid=12,faulthandler_enabled=True),
            dict(base,kind='child_exit',generation=1,child_pid=12,returncode=0,native_exit=False,
                native_signal=None,unexpected_native_exit=False,intentional_stop_requested=True,
                expected_shutdown=True,forced_kill=False)])
    result.append(dict(base,kind='supervisor_exit',returncode=0))
    return result


def write_log(directory,node,native=False,argv_hash=None):
    p=directory/node.replace('/','_')/'native_supervision.jsonl';p.parent.mkdir(parents=True,exist_ok=True)
    events=log_events(native)
    for e in events:
        if e['kind']=='child_start':e['argv_sha256']=argv_hash
    p.write_text(''.join(json.dumps(e)+'\n' for e in events))
    for event in events:
        if event['kind']=='child_start':write_context_fixture(directory,node,event)
    return p


def write_context_fixture(directory,node,event):
    pid=event['child_pid'];ticks=pid+100
    raw=dict(schema='stage6r/native-context/v1',node_id=node,pid=pid,ppid=event['supervisor_pid'],
        process_start_ticks=ticks,collected_wall_ms=0.,faulthandler_enabled=True,process_maps='synthetic map',
        versions=dict(python='synthetic',sqlite_runtime='synthetic',stdlib_ssl='stdlib synthetic',
            cryptography='synthetic',cryptography_backend_ssl='separate crypto synthetic'),
        native_files={key:dict(recorded=True,path='/synthetic/'+key,bytes=0,sha256='a'*64)
            for key in ('python_executable','sqlite_extension','stdlib_ssl_extension','cryptography_extension')},
        scope='synthetic context contract test, no real worker or native library measurement')
    path=Path(directory)/node.replace('/','_')/f'native_context_{pid}_{ticks}.json'
    path.write_text(json.dumps(raw));return path


def test_three_fresh_blocks_have_identical_work_and_common_containment(wrapper):
    plan=wrapper.make_plan();assert plan==wrapper.make_plan()
    assert plan['reference_policy']=='general_batch' and plan['primary_alternative']=='both_gates'
    assert plan['run_count']==len(plan['runs'])==18 and not plan['optimizer_executed']
    assert plan['same_runtime_for_all_arms']
    assert plan['comparisons']==[dict(r) for r in wrapper.COMPARISONS]
    assert json.loads(json.dumps(plan))==plan
    assert {(r['reference'],r['alternative']) for r in plan['comparisons']}=={('general_batch','export_gate'),('general_batch','receipt_gate'),('general_batch','both_gates'),('export_gate','both_gates'),('receipt_gate','both_gates'),('general_batch','pipeline'),('pipeline','pipeline_receipt'),('both_gates','pipeline_receipt')}
    assert sum(r['primary'] for r in plan['comparisons'])==1
    for seed in (2026140001,2026140002,2026140003):
        block=[r for r in plan['runs'] if r['seed']==seed];order=list(wrapper.POLICIES)
        random.Random(seed+601).shuffle(order);assert [r['arm'] for r in block]==order
        for r in block:
            assert r['committee_action']=='retain' and r['compact_receipts'] is True
            assert r['mechanism_settings']==dict(arm_idle_pending_timeout=True,active_voting_only=False)
            assert r['pipeline_settings']==wrapper.POLICIES[r['arm']]['pipeline_settings']
            assert r['atomic_settings']==wrapper.COMMON_ATOMIC
            assert r['history_settings']==wrapper.COMMON_HISTORY
            assert r['workflow_settings']==wrapper.COMMON_WORKFLOW
            assert r['proof_settings']==wrapper.COMMON_PROOF
            assert r['request_settings']==wrapper.COMMON_REQUEST
            assert r['vote_settings']==wrapper.COMMON_VOTE
            assert r['frontier_settings']==wrapper.COMMON_FRONTIER
            assert r['q_settings']==wrapper.COMMON_Q and all(type(v) is bool for v in r['q_settings'].values())
            assert type(r['vote_settings']['digest_votes']) is bool
            assert type(r['request_settings']['request_suffix']) is bool
            assert type(r['proof_settings']['receipt_suffix']) is bool
            assert type(r['workflow_settings']['batch_max_steps']) is int and r['workflow_settings']['batch_max_steps']==4
            assert all(type(v) is bool for v in r['history_settings'].values())
            assert type(r['atomic_settings']['atomic_proof_import']) is bool
            assert all(type(v) is bool for v in r['pipeline_settings'].values())
            assert r['native_settings']==dict(native_restart_limit=1)
            assert r['relay_settings']==wrapper.RELAY_SETTINGS
            assert r['offered_window_ms']+r['drain_ms']==25000 and r['deadline_ms']==8000
            assert len(r['issues'])==12 and sum(x['cohort']=='postdecision' for x in r['issues'])==9
            assert all(x['offset_ms']+8000<=25000 for x in r['issues'])
    source=plan['source_manifests']
    for n in ('pilot_v2.py','telemetry_v2.py','finality_v2.py'):
        k='src/abobft/stage6/'+n;assert source['baseline'][k]==source['revised'][k]


def test_configuration_injection_is_exact_and_preserves_unrelated_fields(tmp_path,wrapper):
    item=wrapper.make_plan()['runs'][0];chains=('local-0','regional-0','global-0')
    for c in chains:(tmp_path/(c+'.config.json')).write_text(json.dumps(dict(stage3={'untouched':12},registry={'kept':True})))
    receipts=wrapper.apply_policy_configs(SimpleNamespace(chains=chains,directory=tmp_path),item)
    for c,r in zip(chains,receipts):
        p=tmp_path/(c+'.config.json');a=json.loads(p.read_text())
        assert a['stage3']['untouched']==12 and a['registry']=={'kept':True}
        assert a['stage6f']==wrapper.COMMON_MECHANISMS and a['stage6g']=={'compact_receipts':True}
        assert a['stage6h']==dict(**item['pipeline_settings'],native_restart_limit=1)
        assert a['stage6i']==item['atomic_settings']
        assert a['stage6j']==item['history_settings'] and r['stage6j_settings']==a['stage6j']
        assert a['stage6k']==item['workflow_settings'] and r['stage6k_settings']==a['stage6k']
        assert a['stage6l']==item['proof_settings'] and r['stage6l_settings']==a['stage6l']
        assert a['stage6m']==item['request_settings'] and r['stage6m_settings']==a['stage6m']
        assert a['stage6o']==item['vote_settings'] and r['stage6o_settings']==a['stage6o']
        assert a['stage6p']==item['frontier_settings'] and r['stage6p_settings']==a['stage6p']
        assert a['stage6q']==item['q_settings'] and r['stage6q_settings']==a['stage6q']
        assert a['stage6r']==dict(**item['relay_gate_settings'],**item['native_context_settings']) and r['stage6r_settings']==a['stage6r']
        assert r['sha256']==wrapper.common.file_hash(p) and r['stage6h_settings']==a['stage6h'] and r['stage6i_settings']==a['stage6i']


@pytest.mark.parametrize('mutation',['unknown_policy','false_idle','active_routing','int_pipeline','wrong_pipeline',
    'wrong_atomic','int_atomic','wrong_history','int_history','missing_history','extra_history','wrong_workflow','integer_workflow','bool_steps','wrong_steps','extra_workflow','wrong_proof','integer_proof','missing_proof','extra_proof','wrong_request','integer_request','missing_request','extra_request','wrong_vote','integer_vote','missing_vote','extra_vote','wrong_frontier','integer_frontier','missing_frontier','extra_frontier','wrong_q','integer_q','missing_q','extra_q','false_compact','int_compact','two_restarts','bool_restarts','wrong_relay','wrong_arm','switch'])
def test_invalid_policy_never_writes_a_config(tmp_path,wrapper,mutation):
    item=next(r for r in wrapper.make_plan()['runs'] if r['arm']=='general_batch')
    p=tmp_path/'local-0.config.json';original='{"untouched":true}\n';p.write_text(original)
    if mutation=='unknown_policy':item['service_policy']='missing'
    elif mutation=='false_idle':item['mechanism_settings']['arm_idle_pending_timeout']=False
    elif mutation=='active_routing':item['mechanism_settings']['active_voting_only']=True
    elif mutation=='int_pipeline':item['pipeline_settings']['pipelined_exports']=0
    elif mutation=='wrong_pipeline':item['pipeline_settings']['pipeline_scheduler']=False
    elif mutation=='wrong_atomic':item['atomic_settings']['atomic_proof_import']=True
    elif mutation=='int_atomic':item['atomic_settings']['atomic_proof_import']=0
    elif mutation=='wrong_history':item['history_settings']['paged_evidence']=True
    elif mutation=='int_history':item['history_settings']['scoped_receive']=0
    elif mutation=='missing_history':del item['history_settings']['scoped_receive']
    elif mutation=='extra_history':item['history_settings']['extra']=False
    elif mutation=='wrong_workflow':item['workflow_settings']['batch_intents']=False
    elif mutation=='integer_workflow':item['workflow_settings']['ancestry_first_debt']=0
    elif mutation=='bool_steps':item['workflow_settings']['batch_max_steps']=True
    elif mutation=='wrong_steps':item['workflow_settings']['batch_max_steps']=3
    elif mutation=='extra_workflow':item['workflow_settings']['extra']=False
    elif mutation=='wrong_proof':item['proof_settings']['receipt_suffix']=False
    elif mutation=='integer_proof':item['proof_settings']['receipt_suffix']=0
    elif mutation=='missing_proof':del item['proof_settings']
    elif mutation=='extra_proof':item['proof_settings']['extra']=False
    elif mutation=='wrong_request':item['request_settings']['request_suffix']=False
    elif mutation=='integer_request':item['request_settings']['request_suffix']=0
    elif mutation=='missing_request':del item['request_settings']
    elif mutation=='extra_request':item['request_settings']['extra']=False
    elif mutation=='wrong_vote':item['vote_settings']['digest_votes']=False
    elif mutation=='integer_vote':item['vote_settings']['digest_votes']=0
    elif mutation=='missing_vote':del item['vote_settings']
    elif mutation=='extra_vote':item['vote_settings']['extra']=False
    elif mutation=='wrong_frontier':item['frontier_settings']['receipt_frontier_ladder']=True
    elif mutation=='integer_frontier':item['frontier_settings']['receipt_frontier_ladder']=0
    elif mutation=='missing_frontier':del item['frontier_settings']
    elif mutation=='extra_frontier':item['frontier_settings']['extra']=False
    elif mutation=='wrong_q':item['q_settings']['anchor_trial_guard']=True
    elif mutation=='integer_q':item['q_settings']['admin_batch']=0
    elif mutation=='missing_q':del item['q_settings']
    elif mutation=='extra_q':item['q_settings']['extra']=False
    elif mutation=='false_compact':item['compact_receipts']=False
    elif mutation=='int_compact':item['compact_receipts']=1
    elif mutation=='two_restarts':item['native_settings']['native_restart_limit']=2
    elif mutation=='bool_restarts':item['native_settings']['native_restart_limit']=True
    elif mutation=='wrong_relay':item['relay_settings']['relay_initial_full_proof']=True
    elif mutation=='wrong_arm':item['arm']='combined'
    else:item['committee_action']='switch'
    with pytest.raises(ValueError):wrapper.apply_policy_configs(SimpleNamespace(chains=('local-0',),directory=tmp_path),item)
    assert p.read_text()==original


def test_worker_command_binds_fault_tracing_and_single_thread_execution(tmp_path,wrapper):
    command,env=wrapper.worker_command(tmp_path,tmp_path/'item.json',tmp_path/'active')
    assert '--worker' in command and env['PYTHONFAULTHANDLER']=='1'
    assert env['OPENBLAS_NUM_THREADS']==env['OMP_NUM_THREADS']==env['PYTHONDONTWRITEBYTECODE']=='1'
    assert env['PYTHONPATH']==str(tmp_path/'src')


@pytest.mark.parametrize('policy',['general_batch','export_gate','receipt_gate','both_gates','pipeline','pipeline_receipt'])
def test_actual_worker_builds_all_commands_without_starting_any_process(tmp_path,wrapper,monkeypatch,policy):
    from abobft.stage6r import observer
    item=next(r for r in wrapper.make_plan()['runs'] if r['arm']==policy);ip=tmp_path/'item.json';ip.write_text(json.dumps(item));active=tmp_path/'active'
    async def fixture(directory,actual,*,deployment_class):
        d=observer.diagnostic_deployment(deployment_class,actual)(directory,seed=actual['seed'],trace_id=actual['trace_id'])
        assert not d.processes
        for node,argv in d.commands.items():write_log(Path(directory),node,argv_hash=hashlib.sha256(json.dumps(argv+['--worker'],separators=(',',':')).encode()).hexdigest())
        return dict(completed=True,all_processes_stopped=True,runtime_errors=[],metrics=None)
    monkeypatch.setattr(observer,'run_diagnostic_case',fixture);wrapper.worker(wrapper.common.ROOT,ip,active)
    r=json.loads((active/'worker_receipt.json').read_text())
    assert r['completed'] and r['native_exit_audit']['comparison_acceptable']
    assert r['native_exit_audit']['recorded_journals']==24 and len(r['node_commands'])==24
    assert r['fault_handler_environment']=='1' and r['pipeline_settings']==item['pipeline_settings']
    assert r['atomic_settings']==item['atomic_settings'] and r['history_settings']==item['history_settings'] and r['workflow_settings']==item['workflow_settings'] and r['proof_settings']==item['proof_settings'] and r['request_settings']==item['request_settings'] and r['vote_settings']==item['vote_settings'] and r['frontier_settings']==item['frontier_settings'] and r['q_settings']==item['q_settings']
    assert all(c[1:3]==['-m','abobft.stage6r.node'] for c in r['node_commands'].values())
    assert (active/'pilot_case_before_native_audit.json').exists()


def test_recovered_native_exit_still_fails_case_and_preserves_original_pilot(tmp_path,wrapper):
    write_log(tmp_path,'regional-0/v00',native=True)
    audit=wrapper.audit_native_exits(tmp_path,['regional-0/v00'])
    assert audit['complete'] and not audit['comparison_acceptable'] and audit['unexpected_native_exit_count']==1
    assert audit['journals'][0]['events'][-1]['returncode']==0
    original=dict(completed=True,metrics={'observed':3},runtime_errors=[],all_processes_stopped=True)
    (tmp_path/'case.json').write_text(json.dumps(original))
    case,preserved=wrapper.classify_native_case(tmp_path,original,audit)
    assert not case['completed'] and case['metrics'] is None
    assert case['runtime_errors'][0]['type']=='UnexpectedNativeWorkerExit'
    assert json.loads((tmp_path/'pilot_case_before_native_audit.json').read_text())==original
    assert original['completed'] and not original['runtime_errors']
    assert preserved['sha256']==wrapper.common.file_hash(tmp_path/'pilot_case_before_native_audit.json')


@pytest.mark.parametrize('damage',['missing','malformed_json','missing_exit','no_fault_tracing'])
def test_unknown_native_lifetimes_fail_closed_without_claiming_zero_exits(tmp_path,wrapper,damage):
    if damage!='missing':
        p=write_log(tmp_path,'local-0/v00')
        if damage=='malformed_json':p.write_text('{bad}\n')
        elif damage=='missing_exit':p.write_text(json.dumps(log_events()[0])+'\n')
        else:
            rows=log_events();rows[0]['faulthandler_enabled']=False;p.write_text(''.join(json.dumps(r)+'\n' for r in rows))
    audit=wrapper.audit_native_exits(tmp_path,['local-0/v00'])
    assert not audit['complete'] and not audit['comparison_acceptable'] and audit['errors']
    assert audit['recorded_journals']==0


def test_native_generation_command_hash_binds_the_exact_stage6r_worker_module(tmp_path,wrapper):
    node='local-0/v00'
    argv=['python','-m','abobft.stage6r.node','--config','config.json','--node-id',node,'--private-key','key.hex','--db','replica.sqlite']
    expected=hashlib.sha256(json.dumps(argv+['--worker'],separators=(',',':')).encode()).hexdigest()
    path=write_log(tmp_path,node,argv_hash=expected)
    audit=wrapper.audit_native_exits(tmp_path,{node:argv})
    assert audit['comparison_acceptable'] and audit['journals'][0]['expected_child_argv_sha256']==expected
    events=[json.loads(s) for s in path.read_text().splitlines()]
    events[0]['argv_sha256']=hashlib.sha256(json.dumps([*argv[:2],'abobft.stage6j.node',*argv[3:],'--worker'],separators=(',',':')).encode()).hexdigest()
    path.write_text(''.join(json.dumps(e)+'\n' for e in events))
    bad=wrapper.audit_native_exits(tmp_path,{node:argv})
    assert not bad['complete'] and not bad['comparison_acceptable']
    assert 'command differs' in bad['errors'][0]['error']


def test_execute_uses_mode_aware_auditor_and_restores_common_dependencies(tmp_path,wrapper,monkeypatch):
    import sys,types
    original_worker=wrapper.common.run_worker
    old_audit=object();new_audit=object();archive=object();extract=object();transition=object();resources=object()
    original_dependencies=lambda:(archive,old_audit,extract,transition,resources)
    monkeypatch.setattr(wrapper.common,'execution_dependencies',original_dependencies)
    module=types.ModuleType('abobft.stage6o.audit');module.audit_prefix=new_audit
    monkeypatch.setitem(sys.modules,'abobft.stage6o.audit',module)
    def execute(args,plan):
        assert wrapper.common.execution_dependencies()==(archive,new_audit,extract,transition,resources)
        assert wrapper.common.run_worker is wrapper.run_worker
        raise RuntimeError('synthetic parent interruption')
    monkeypatch.setattr(wrapper.common,'execute',execute)
    with pytest.raises(RuntimeError,match='synthetic parent interruption'):
        wrapper.execute(SimpleNamespace(output=tmp_path),{})
    assert wrapper.common.run_worker is original_worker
    assert wrapper.common.execution_dependencies is original_dependencies


def test_generic_batch_foundation_and_historical_pipeline_bundle_are_predeclared(wrapper):
    plan=wrapper.make_plan()
    assert plan['strong_control_predeclared'] and plan['phase']=='6r'
    assert len(plan['comparisons'])==8 and sum(r['primary'] for r in plan['comparisons'])==1
    assert 'not an ungated control' in plan['strong_control_reason']
    for row in plan['runs']:
        assert row['frontier_settings']=={'receipt_frontier_ladder':False}
        assert row['relay_settings']['relay_receipt_proof_on_demand'] is True
        assert row['workflow_settings']['batch_intents'] is True
        assert row['q_settings']==dict(anchor_trial_guard=False,admin_batch=False)
        assert row['native_context_settings']=={'native_context':True}
        assert row['relay_gate_settings']==wrapper.POLICIES[row['arm']]['relay_gate_settings']
        assert row['pipeline_settings']['pipelined_exports'] is (row['arm'] in ('pipeline','pipeline_receipt'))
        assert row['pipeline_settings']['pipeline_scheduler'] is True


@pytest.mark.parametrize('damage',['wrong_gate','integer_gate','missing_gate','extra_gate',
    'disabled_context','integer_context','missing_context','extra_context','wrong_pipeline_bundle'])
def test_new_r_assignment_mismatch_never_mutates_configuration(tmp_path,wrapper,damage):
    item=next(r for r in wrapper.make_plan()['runs'] if r['arm']=='general_batch')
    if damage=='wrong_gate':item['relay_gate_settings']['queued_export_gate']=True
    elif damage=='integer_gate':item['relay_gate_settings']['queued_receipt_gate']=0
    elif damage=='missing_gate':del item['relay_gate_settings']
    elif damage=='extra_gate':item['relay_gate_settings']['undeclared']=False
    elif damage=='disabled_context':item['native_context_settings']['native_context']=False
    elif damage=='integer_context':item['native_context_settings']['native_context']=1
    elif damage=='missing_context':del item['native_context_settings']
    elif damage=='extra_context':item['native_context_settings']['undeclared']=True
    else:item['pipeline_settings']['pipelined_exports']=True
    p=tmp_path/'local-0.config.json';p.write_text('{"untouched":true}\n')
    with pytest.raises(ValueError):wrapper.apply_policy_configs(SimpleNamespace(chains=['local-0'],directory=tmp_path),item)
    assert p.read_text()=='{"untouched":true}\n'


def test_context_audit_retains_both_native_failed_and_restarted_generations(tmp_path,wrapper):
    write_log(tmp_path,'regional-0/v00',native=True)
    native=wrapper.audit_native_exits(tmp_path,['regional-0/v00'])
    context=wrapper.audit_native_contexts(tmp_path,native,{})
    assert context['complete'] and context['recorded_generations']==2
    assert [(r['generation'],r['pid'],r['process_start_ticks']) for r in context['generations']]==[(0,11,111),(1,12,112)]
    assert native['unexpected_native_exit_count']==1 and not native['comparison_acceptable']
    assert context['generations'][0]['context_summary']['versions']['stdlib_ssl'] != context['generations'][0]['context_summary']['versions']['cryptography_backend_ssl']
    assert 'not independently recorded in the parent journal' in context['scope']
    assert all('process_maps' not in r['context_summary'] for r in context['generations'])


@pytest.mark.parametrize('damage',['missing','malformed','wrong_node','wrong_pid','wrong_ppid','bool_ticks',
    'wrong_filename','missing_native_file','unrecorded_native_file','bad_fingerprint_sha','negative_file_bytes',
    'missing_backend_ssl','no_faulthandler','duplicate_pid_files','symlink_file','snapshot_false','snapshot_hash','snapshot_traversal'])
def test_required_context_unknown_or_tampered_capture_is_not_native_success(tmp_path,wrapper,damage):
    node='local-0/v00';write_log(tmp_path,node);native=wrapper.audit_native_exits(tmp_path,[node])
    path=tmp_path/'local-0_v00/native_context_11_111.json';raw=json.loads(path.read_text());case={}
    if damage=='missing':path.unlink()
    elif damage=='malformed':path.write_text('{bad}')
    elif damage=='wrong_node':raw['node_id']='regional-0/v00'
    elif damage=='wrong_pid':raw['pid']=12
    elif damage=='wrong_ppid':raw['ppid']=1234
    elif damage=='bool_ticks':raw['process_start_ticks']=True
    elif damage=='wrong_filename':path.rename(path.with_name('native_context_11_222.json'))
    elif damage=='missing_native_file':del raw['native_files']['sqlite_extension']
    elif damage=='unrecorded_native_file':raw['native_files']['cryptography_extension']['recorded']=False
    elif damage=='bad_fingerprint_sha':raw['native_files']['python_executable']['sha256']='not a sha'
    elif damage=='negative_file_bytes':raw['native_files']['stdlib_ssl_extension']['bytes']=-1
    elif damage=='missing_backend_ssl':del raw['versions']['cryptography_backend_ssl']
    elif damage=='no_faulthandler':raw['faulthandler_enabled']=False
    elif damage=='duplicate_pid_files':path.with_name('native_context_11_222.json').write_text(path.read_text())
    elif damage=='symlink_file':
        other=tmp_path/'owned_context_copy.json';other.write_text(path.read_text());path.unlink();path.symlink_to(other)
    else:
        snapshot=dict(enabled=True,recorded=True,path=path.name,sha256=wrapper.common.file_hash(path))
        if damage=='snapshot_false':snapshot.update(recorded=False,path=None,sha256=None)
        elif damage=='snapshot_hash':snapshot['sha256']='b'*64
        else:snapshot['path']='../'+path.name
        case={'statuses':{node:{'runtime':{'stage3_diagnostics':{'native_context':snapshot}}}}}
    if damage in {'wrong_node','wrong_pid','wrong_ppid','bool_ticks','missing_native_file','unrecorded_native_file','bad_fingerprint_sha','negative_file_bytes','missing_backend_ssl','no_faulthandler'}:
        path.write_text(json.dumps(raw))
    context=wrapper.audit_native_contexts(tmp_path,native,case)
    assert not context['complete'] and context['errors']
    assert native['comparison_acceptable'] and native['unexpected_native_exit_count']==0
    if not damage.startswith('snapshot'):assert context['generations'][0]['recorded'] is False


def test_missing_context_retains_clean_pilot_separately_and_fails_comparative_case(tmp_path,wrapper):
    write_log(tmp_path,'local-0/v00');(tmp_path/'local-0_v00/native_context_11_111.json').unlink()
    native=wrapper.audit_native_exits(tmp_path,['local-0/v00'])
    original=dict(completed=True,metrics={'observed':12},runtime_errors=[],all_processes_stopped=True)
    context=wrapper.audit_native_contexts(tmp_path,native,original)
    result,preserved=wrapper.classify_context_case(tmp_path,original,context)
    assert not result['completed'] and result['metrics'] is None
    assert result['runtime_errors'][0]['type']=='NativeContextCoverageUnavailable'
    assert original['completed'] and original['metrics']=={'observed':12}
    assert json.loads((tmp_path/'case_before_context_audit.json').read_text())==original
    assert preserved['sha256']==wrapper.common.file_hash(tmp_path/'case_before_context_audit.json')
    assert native['unexpected_native_exit_count']==0


def test_context_start_ticks_are_file_consistency_not_parent_event_time(tmp_path,wrapper):
    write_log(tmp_path,'local-0/v00');native=wrapper.audit_native_exits(tmp_path,['local-0/v00'])
    # Synthetic capture wall0 intentionally predates parent child_start wall1000.
    context=wrapper.audit_native_contexts(tmp_path,native,{})
    assert context['complete'] and context['generations'][0]['recorded']
