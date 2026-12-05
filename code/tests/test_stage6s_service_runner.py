"""S assignment/provenance contracts with one real plan scan; every other test uses a small template."""
from copy import deepcopy
import hashlib
import importlib
import json
from pathlib import Path
import random
from types import SimpleNamespace
import pytest
from test_stage6r_service_runner import write_log

_PATTERN=json.loads(Path('/mnt/hdd/taufik_abobft_stage6r_20261031/service_plan_002.json').read_text())['runs'][0]

def install_small_template(monkeypatch,runner):
    pattern=deepcopy(_PATTERN);pattern.update(scenario='matched_progress',revision='revised')
    monkeypatch.setattr(runner.common,'make_plan',lambda *args:dict(runs=[deepcopy(pattern)],source_manifests=dict(baseline={},revised={}),baseline_source_root='/synthetic-baseline'))

@pytest.fixture
def runner(monkeypatch):
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[1]/'scripts'))
    monkeypatch.setenv('PYTHONFAULTHANDLER','1')
    r=importlib.import_module('run_stage6s_service');install_small_template(monkeypatch,r);return r

def test_one_actual_plan_preserves_original_scientific_workload(monkeypatch):
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[1]/'scripts'))
    r=importlib.import_module('run_stage6s_service');plan=r.make_plan()
    assert len(plan['runs'])==9 and len(plan['source_manifests']['baseline'])==374
    for item in plan['runs']:
        for key in ('issues','deadline_ms','offered_window_ms','drain_ms','observation_period_ms','final_status_timeout_seconds'):
            assert item[key]==_PATTERN[key]
    assert plan['baseline_source_root']==str(r.BASELINE.resolve())

def test_fresh_blocks_seeded_order_and_only_declared_settings_vary(runner):
    plan=runner.make_plan();assert len(plan['runs'])==9 and plan['reference_policy']=='legacy_active' and plan['primary_alternative']=='digest_active'
    assert [r['primary'] for r in plan['comparisons']]==[True,False,False]
    assert plan==runner.make_plan() and plan['optimizer_executed'] is False
    for seed in (2026141001,2026141002,2026141003):
        expected=list(runner.POLICIES);random.Random(seed+601).shuffle(expected)
        rows=[r for r in plan['runs'] if r['seed']==seed];assert [r['arm'] for r in rows]==expected
        assert len({json.dumps(r['issues'],sort_keys=True) for r in rows})==1
        for item in rows:
            assert item['mechanism_settings']==runner.POLICIES[item['arm']]['mechanism_settings']
            assert item['routing_settings']==runner.POLICIES[item['arm']]['routing_settings']
            assert item['relay_gate_settings']==dict(queued_export_gate=False,queued_receipt_gate=False)
            assert item['pipeline_settings']==dict(pipelined_exports=False,pipeline_scheduler=True)
            assert item['workflow_settings']==dict(batch_intents=True,ancestry_first_debt=False,batch_max_steps=4)

@pytest.mark.parametrize('arm',['general_batch','legacy_active','digest_active'])
def test_config_flags_written_exactly_before_start(tmp_path,runner,arm):
    item=next(r for r in runner.make_plan()['runs'] if r['arm']==arm)
    for chain in ('local-0','regional-0','global-0'):(tmp_path/(chain+'.config.json')).write_text('{}')
    receipts=runner.apply_policy_configs(SimpleNamespace(chains=('local-0','regional-0','global-0'),directory=tmp_path),item)
    for receipt in receipts:
        config=json.loads(Path(receipt['path']).read_text())
        assert config['stage6f']==item['mechanism_settings'] and config['stage6s']==receipt['stage6s_settings']==item['routing_settings']
        assert config['stage6r']==dict(queued_export_gate=False,queued_receipt_gate=False,native_context=True)

@pytest.mark.parametrize('damage',['wrong_route','integer_route','extra_route','missing_route','wrong_active','integer_active','false_idle','pipeline','Rgate','Qguard','batchoff','tworestarts','integer_restart','voteoff','switch','wrong_arm'])
def test_misassigned_settings_never_modify_config(tmp_path,runner,damage):
    item=next(r for r in runner.make_plan()['runs'] if r['arm']=='digest_active');path=tmp_path/'local-0.config.json';path.write_text('{"untouched":true}')
    if damage=='wrong_route':item['routing_settings']['digest_phase_routing']=False
    elif damage=='integer_route':item['routing_settings']['digest_phase_routing']=1
    elif damage=='extra_route':item['routing_settings']['extra']=True
    elif damage=='missing_route':item.pop('routing_settings')
    elif damage=='wrong_active':item['mechanism_settings']['active_voting_only']=False
    elif damage=='integer_active':item['mechanism_settings']['active_voting_only']=1
    elif damage=='false_idle':item['mechanism_settings']['arm_idle_pending_timeout']=False
    elif damage=='pipeline':item['pipeline_settings']['pipelined_exports']=True
    elif damage=='Rgate':item['relay_gate_settings']['queued_receipt_gate']=True
    elif damage=='Qguard':item['q_settings']['anchor_trial_guard']=True
    elif damage=='batchoff':item['workflow_settings']['batch_intents']=False
    elif damage=='tworestarts':item['native_settings']['native_restart_limit']=2
    elif damage=='integer_restart':item['native_settings']['native_restart_limit']=True
    elif damage=='voteoff':item['vote_settings']['digest_votes']=False
    elif damage=='switch':item['committee_action']='replace'
    else:item['arm']='legacy_active'
    with pytest.raises(ValueError):runner.apply_policy_configs(SimpleNamespace(chains=('local-0',),directory=tmp_path),item)
    assert path.read_text()=='{"untouched":true}'

@pytest.mark.parametrize('arm',['general_batch','legacy_active','digest_active'])
def test_actual_deployment_commands_bind_S_and_common_native_auditor_without_processes(tmp_path,runner,monkeypatch,arm):
    from abobft.stage6s import observer
    item=next(r for r in runner.make_plan()['runs'] if r['arm']==arm)
    item['runtime_id']=runner.common.runtime_identity(runner.common.ROOT)
    ip=tmp_path/'item.json';ip.write_text(json.dumps(item));active=tmp_path/'active'
    async def fixture(directory,actual,*,deployment_class):
        deployment=observer.diagnostic_deployment(deployment_class,actual)(directory,seed=actual['seed'],trace_id=actual['trace_id'])
        assert not deployment.processes
        for node,argv in deployment.commands.items():write_log(Path(directory),node,argv_hash=hashlib.sha256(json.dumps(argv+['--worker'],separators=(',',':')).encode()).hexdigest())
        return dict(completed=True,all_processes_stopped=True,runtime_errors=[],metrics=None)
    monkeypatch.setattr(observer,'run_diagnostic_case',fixture);runner.worker(runner.common.ROOT,ip,active)
    receipt=json.loads((active/'worker_receipt.json').read_text())
    assert receipt['routing_settings']==item['routing_settings'] and receipt['mechanism_settings']==item['mechanism_settings']
    assert receipt['native_exit_audit']['comparison_acceptable'] and receipt['native_context_audit']['complete']
    assert len(receipt['node_commands'])==24 and all(argv[1:3]==['-m','abobft.stage6s.node'] for argv in receipt['node_commands'].values())
    assert (active/'pilot_case_before_native_audit.json').exists()

def test_native_helpers_are_unmodified_composition_and_recovered_fault_is_failure(tmp_path,runner):
    import run_stage6r_service as old
    assert runner.audit_native_exits is old.audit_native_exits and runner.audit_native_contexts is old.audit_native_contexts
    write_log(tmp_path,'regional-0/v00',native=True)
    audit=runner.audit_native_exits(tmp_path,['regional-0/v00']);assert audit['complete'] and not audit['comparison_acceptable']
    original=dict(completed=True,metrics={'observed':1},runtime_errors=[],all_processes_stopped=True)
    (tmp_path/'case.json').write_text(json.dumps(original));case,_=runner.classify_native_case(tmp_path,original,audit)
    assert not case['completed'] and case['metrics'] is None and (tmp_path/'pilot_case_before_native_audit.json').exists()

def test_worker_environment_and_hook_restoration_on_failure(tmp_path,runner,monkeypatch):
    command,env=runner.worker_command(tmp_path,tmp_path/'item',tmp_path/'active')
    assert '--worker' in command and all(env[k]=='1' for k in ('PYTHONFAULTHANDLER','OPENBLAS_NUM_THREADS','OMP_NUM_THREADS','PYTHONDONTWRITEBYTECODE'))
    prior=runner.common.execution_dependencies;worker=runner.common.run_worker
    def fail(*args):raise RuntimeError('fixture execution interruption')
    monkeypatch.setattr(runner.common,'execute',fail)
    with pytest.raises(RuntimeError):runner.execute(SimpleNamespace(output=tmp_path/'never'),runner.make_plan())
    assert runner.common.execution_dependencies is prior and runner.common.run_worker is worker
