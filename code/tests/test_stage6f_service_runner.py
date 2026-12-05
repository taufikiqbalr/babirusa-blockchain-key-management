"""Equal-runtime policy assignments and observer-preserving config injection."""
import importlib.util
import json
from pathlib import Path
import random
from types import SimpleNamespace

import pytest


@pytest.fixture
def wrapper(monkeypatch):
    path = Path(__file__).resolve().parents[1] / 'scripts/run_stage6f_service.py'
    monkeypatch.syspath_prepend(str(path.parent))
    spec = importlib.util.spec_from_file_location('stage6f_policy_runner_contract', path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_three_fresh_blocks_keep_same_source_workload_and_deadline_across_four_policies(wrapper):
    plan = wrapper.make_plan()
    template = wrapper.common.make_plan(wrapper.BASELINE, wrapper.common.ROOT)
    original = next(r for r in template['runs'] if r['scenario'] == 'matched_progress' and r['revision'] == 'revised')
    assert plan == wrapper.make_plan()
    assert plan['run_count'] == len(plan['runs']) == 12 and plan['matched_blocks'] == 3
    assert plan['reference_policy'] == 'legacy_schedule' and plan['primary_alternative'] == 'combined'
    assert plan['same_runtime_for_all_arms'] and not plan['optimizer_executed']
    assert [r['index'] for r in plan['runs']] == list(range(12))
    ids = set()
    for seed in (2026127001, 2026127002, 2026127003):
        block = [r for r in plan['runs'] if r['seed'] == seed]
        order = list(wrapper.POLICIES)
        random.Random(seed + 601).shuffle(order)
        assert [r['arm'] for r in block] == order
        assert len({r['runtime_id'] for r in block}) == 1
        for row in block:
            assert row['revision'] == 'revised' and row['committee_action'] == 'retain'
            assert row['mechanism_settings'] == wrapper.POLICIES[row['arm']]
            assert all(type(v) is bool for v in row['mechanism_settings'].values())
            assert row['service_policy'] == row['arm']
            assert row['relay_settings'] == wrapper.RELAY_SETTINGS
            assert row['observer_revision'] == wrapper.OBSERVER
            for key in ('issues', 'snapshot_offset_ms', 'decision_offset_ms', 'offered_window_ms', 'drain_ms',
                        'deadline_ms', 'old_delay_seconds', 'candidate_delay_seconds', 'other_tiers_delay_seconds',
                        'final_status_timeout_seconds', 'shutdown_grace_seconds'):
                assert row[key] == original[key]
            assert row['offered_window_ms'] + row['drain_ms'] == 25000 and row['deadline_ms'] == 8000
            assert sum(i['cohort'] == 'postdecision' for i in row['issues']) == 9
            assert len(row['issues']) == 12
            assert all(i['offset_ms'] + row['deadline_ms'] <= 25000 for i in row['issues'])
            assert row['trace_id'] not in ids
            ids.add(row['trace_id'])


def test_source_closure_binds_wrapper_tests_and_byte_identical_observers(wrapper):
    plan = wrapper.make_plan()
    source = plan['source_manifests']['revised']
    for name in ('scripts/run_stage6f_service.py', 'tests/test_stage6f_service_runner.py'):
        assert source[name] == wrapper.common.file_hash(wrapper.common.ROOT / name)
    for name in ('pilot_v2.py', 'telemetry_v2.py', 'finality_v2.py'):
        key = 'src/abobft/stage6/' + name
        assert source[key] == plan['source_manifests']['baseline'][key]


def test_assigned_policy_writes_mechanisms_and_common_relay_defaults_in_chain_configs(tmp_path, wrapper):
    chains = ('local-0', 'regional-0', 'global-0')
    for chain in chains:
        (tmp_path / (chain + '.config.json')).write_text(json.dumps(dict(chain=chain,
            stage3=dict(intent_key_batch_max_operations=32, relay_retry_max_seconds=2.0),
            stage5c=dict(compact_runtime=True), registry={'kept': 'unchanged'})))
    untouched = tmp_path / 'public.config.json'
    untouched.write_text('{"public": true}\n')
    deployment = SimpleNamespace(chains=chains, directory=tmp_path)
    item = dict(service_policy='idle_arm', mechanism_settings=wrapper.POLICIES['idle_arm'], relay_settings=wrapper.RELAY_SETTINGS,
                committee_action='retain', arm='idle_arm')
    receipts = wrapper.apply_policy_configs(deployment, item)
    assert len(receipts) == 3 and untouched.read_text() == '{"public": true}\n'
    for chain, receipt in zip(chains, receipts):
        path = tmp_path / (chain + '.config.json')
        actual = json.loads(path.read_text())
        assert actual == dict(chain=chain, stage3=dict(intent_key_batch_max_operations=32,
            relay_retry_max_seconds=2.0, relay_proof_on_demand=True, relay_initial_full_proof=False,
            relay_receipt_proof_on_demand=False),
            stage5c=dict(compact_runtime=True), registry={'kept': 'unchanged'},
            stage6f=dict(arm_idle_pending_timeout=True, active_voting_only=False))
        assert receipt['sha256'] == wrapper.common.file_hash(path)
        assert receipt['stage3_settings'] == actual['stage3']
        assert receipt['stage6f_settings'] == actual['stage6f']


@pytest.mark.parametrize('mutation', ['unknown_policy', 'wrong_setting', 'integer_bool', 'switch',
                                    'wrong_arm', 'wrong_relay', 'integer_relay'])
def test_mismatched_or_non_boolean_injection_rejected_before_any_config_write(tmp_path, wrapper, mutation):
    path = tmp_path / 'local-0.config.json'
    original = '{"stage3": {"untouched": true}}\n'
    path.write_text(original)
    item = dict(service_policy='legacy_schedule', mechanism_settings=dict(wrapper.POLICIES['legacy_schedule']), relay_settings=dict(wrapper.RELAY_SETTINGS),
                committee_action='retain', arm='legacy_schedule')
    if mutation == 'unknown_policy':
        item['service_policy'] = 'undeclared'
    elif mutation == 'wrong_setting':
        item['mechanism_settings']['arm_idle_pending_timeout'] = True
    elif mutation == 'integer_bool':
        item['mechanism_settings']['active_voting_only'] = 0
    elif mutation == 'switch':
        item['committee_action'] = 'switch'
    elif mutation == 'wrong_relay':
        item['relay_settings']['relay_receipt_proof_on_demand'] = True
    elif mutation == 'integer_relay':
        item['relay_settings']['relay_initial_full_proof'] = 0
    else:
        item['arm'] = 'active_fanout'
    with pytest.raises(ValueError):
        wrapper.apply_policy_configs(SimpleNamespace(chains=('local-0',), directory=tmp_path), item)
    assert path.read_text() == original


def test_worker_selects_exact_frozen_source_and_serial_thread_environment(tmp_path, wrapper):
    source, item, active = (tmp_path / x for x in ('source', 'item.json', 'active'))
    command, env = wrapper.worker_command(source, item, active)
    assert command[-6:] == ['--source-root', str(source), '--item', str(item), '--active', str(active)]
    assert env['PYTHONPATH'] == str(source / 'src')
    assert env['PYTHONDONTWRITEBYTECODE'] == env['OPENBLAS_NUM_THREADS'] == env['OMP_NUM_THREADS'] == '1'


@pytest.mark.parametrize('policy', ['legacy_schedule', 'idle_arm', 'active_fanout', 'combined'])
def test_real_worker_binds_configs_observer_and_all_node_commands_before_any_process_start(
        tmp_path, wrapper, monkeypatch, policy):
    from abobft.stage6f import observer
    plan = wrapper.make_plan()
    item = next(row for row in plan['runs'] if row['arm'] == policy)
    path = tmp_path / 'item.json'
    path.write_text(json.dumps(item))
    active = tmp_path / 'active'
    calls = []

    async def stopped_fixture(directory, actual_item, *, deployment_class):
        assert actual_item == item
        cls = observer.diagnostic_deployment(deployment_class, actual_item)
        deployment = cls(directory, seed=item['seed'], trace_id=item['trace_id'])
        assert not deployment.processes
        calls.append(deployment)
        return {'all_processes_stopped': True, 'completed': True}

    monkeypatch.setattr(observer, 'run_diagnostic_case', stopped_fixture)
    wrapper.worker(wrapper.common.ROOT, path, active)
    assert len(calls) == 1
    receipt = json.loads((active / 'worker_receipt.json').read_text())
    assert receipt['service_policy'] == policy and not receipt['optimizer_executed']
    assert receipt['observer_revision'] == wrapper.OBSERVER
    assert receipt['runtime_id'] == item['runtime_id']
    assert receipt['mechanism_settings'] == wrapper.POLICIES[policy]
    assert len(receipt['node_commands']) == 24
    assert all(argv[1:3] == ['-m', 'abobft.stage6f.node'] for argv in receipt['node_commands'].values())
    assert not calls[0].processes
    for config in receipt['deployment_configs']:
        actual = json.loads(Path(config['path']).read_text())
        assert actual['stage6f'] == wrapper.POLICIES[policy]
        assert all(actual['stage3'][k] == value for k, value in wrapper.RELAY_SETTINGS.items())
        assert config['sha256'] == wrapper.common.file_hash(config['path'])
