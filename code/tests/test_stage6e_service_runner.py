"""Equal-runtime policy assignments and observer-preserving config injection."""
import importlib.util
import json
from pathlib import Path
import random
from types import SimpleNamespace

import pytest


@pytest.fixture
def wrapper(monkeypatch):
    path = Path(__file__).resolve().parents[1] / 'scripts/run_stage6e_service.py'
    monkeypatch.syspath_prepend(str(path.parent))
    spec = importlib.util.spec_from_file_location('stage6e_policy_runner_contract', path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_three_fresh_blocks_keep_same_source_workload_and_deadline_across_four_policies(wrapper):
    plan = wrapper.make_plan()
    template = wrapper.common.make_plan(wrapper.BASELINE, wrapper.common.ROOT)
    original = next(r for r in template['runs'] if r['scenario'] == 'matched_progress' and r['revision'] == 'revised')
    assert plan == wrapper.make_plan()
    assert plan['run_count'] == len(plan['runs']) == 12 and plan['matched_blocks'] == 3
    assert plan['reference_policy'] == 'empty_first'
    assert plan['same_runtime_for_all_arms'] and not plan['optimizer_executed']
    assert [r['index'] for r in plan['runs']] == list(range(12))
    ids = set()
    for seed in (2026126001, 2026126002, 2026126003):
        block = [r for r in plan['runs'] if r['seed'] == seed]
        order = list(wrapper.POLICIES)
        random.Random(seed + 601).shuffle(order)
        assert [r['arm'] for r in block] == order
        assert len({r['runtime_id'] for r in block}) == 1
        for row in block:
            assert row['revision'] == 'revised' and row['committee_action'] == 'retain'
            assert row['relay_settings'] == wrapper.POLICIES[row['arm']]
            assert row['relay_policy'] == row['arm']
            for key in ('issues', 'snapshot_offset_ms', 'decision_offset_ms', 'offered_window_ms', 'drain_ms',
                        'deadline_ms', 'old_delay_seconds', 'candidate_delay_seconds', 'other_tiers_delay_seconds',
                        'observer_revision', 'final_status_timeout_seconds', 'shutdown_grace_seconds'):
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
    for name in ('scripts/run_stage6e_service.py', 'tests/test_stage6e_service_runner.py'):
        assert source[name] == wrapper.common.file_hash(wrapper.common.ROOT / name)
    for name in ('pilot_v2.py', 'telemetry_v2.py', 'finality_v2.py'):
        key = 'src/abobft/stage6/' + name
        assert source[key] == plan['source_manifests']['baseline'][key]


def test_assigned_policy_changes_only_three_explicit_settings_in_chain_configs(tmp_path, wrapper):
    chains = ('local-0', 'regional-0', 'global-0')
    for chain in chains:
        (tmp_path / (chain + '.config.json')).write_text(json.dumps(dict(chain=chain,
            stage3=dict(intent_key_batch_max_operations=32, relay_retry_max_seconds=2.0),
            stage5c=dict(compact_runtime=True), registry={'kept': 'unchanged'})))
    untouched = tmp_path / 'public.config.json'
    untouched.write_text('{"public": true}\n')
    deployment = SimpleNamespace(chains=chains, directory=tmp_path)
    item = dict(relay_policy='coldaware_first_full', relay_settings=wrapper.POLICIES['coldaware_first_full'],
                committee_action='retain', arm='coldaware_first_full')
    receipts = wrapper.apply_policy_configs(deployment, item)
    assert len(receipts) == 3 and untouched.read_text() == '{"public": true}\n'
    for chain, receipt in zip(chains, receipts):
        path = tmp_path / (chain + '.config.json')
        actual = json.loads(path.read_text())
        assert actual == dict(chain=chain, stage3=dict(intent_key_batch_max_operations=32,
            relay_retry_max_seconds=2.0, relay_proof_on_demand=True, relay_initial_full_proof=True,
            relay_receipt_proof_on_demand=False),
            stage5c=dict(compact_runtime=True), registry={'kept': 'unchanged'})
        assert receipt['sha256'] == wrapper.common.file_hash(path)
        assert receipt['stage3_settings'] == actual['stage3']


@pytest.mark.parametrize('mutation', ['unknown_policy', 'wrong_setting', 'integer_bool', 'switch', 'wrong_arm'])
def test_mismatched_or_non_boolean_injection_rejected_before_any_config_write(tmp_path, wrapper, mutation):
    path = tmp_path / 'local-0.config.json'
    original = '{"stage3": {"untouched": true}}\n'
    path.write_text(original)
    item = dict(relay_policy='empty_first', relay_settings=dict(wrapper.POLICIES['empty_first']),
                committee_action='retain', arm='empty_first')
    if mutation == 'unknown_policy':
        item['relay_policy'] = 'undeclared'
    elif mutation == 'wrong_setting':
        item['relay_settings']['relay_initial_full_proof'] = True
    elif mutation == 'integer_bool':
        item['relay_settings']['relay_proof_on_demand'] = 1
    elif mutation == 'switch':
        item['committee_action'] = 'switch'
    else:
        item['arm'] = 'full_all'
    with pytest.raises(ValueError):
        wrapper.apply_policy_configs(SimpleNamespace(chains=('local-0',), directory=tmp_path), item)
    assert path.read_text() == original


def test_worker_selects_exact_frozen_source_and_serial_thread_environment(tmp_path, wrapper):
    source, item, active = (tmp_path / x for x in ('source', 'item.json', 'active'))
    command, env = wrapper.worker_command(source, item, active)
    assert command[-6:] == ['--source-root', str(source), '--item', str(item), '--active', str(active)]
    assert env['PYTHONPATH'] == str(source / 'src')
    assert env['PYTHONDONTWRITEBYTECODE'] == env['OPENBLAS_NUM_THREADS'] == env['OMP_NUM_THREADS'] == '1'
