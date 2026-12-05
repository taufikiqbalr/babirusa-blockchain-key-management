#!/usr/bin/env python3
"""Matched digest-phase routing comparison on the unchanged general-batching runtime."""
from __future__ import annotations

import argparse
import asyncio
from hashlib import sha256
from copy import deepcopy
import json
import os
from pathlib import Path
import random
import subprocess
import sys

import run_stage6c_progress as common
from run_stage6r_service import (audit_native_exits,classify_native_case,audit_native_contexts,classify_context_case)

BASE = Path('/mnt/hdd/taufik_abobft_stage6s_20261031')
BASELINE = Path('/mnt/hdd/taufik_abobft_stage6r_20261031/final_001/source')
OBSERVER = 'stage6s/v1_existing_final_status_digest_routing_diagnostics'
NODE_MODULE = 'abobft.stage6s.node'
RELAY_SETTINGS = dict(relay_proof_on_demand=True, relay_initial_full_proof=False,
                      relay_receipt_proof_on_demand=True)
COMMON_MECHANISMS = dict(arm_idle_pending_timeout=True, active_voting_only=False)
NATIVE_SETTINGS = dict(native_restart_limit=1)
COMMON_PIPELINE = dict(pipelined_exports=False, pipeline_scheduler=True)
COMMON_ATOMIC = dict(atomic_proof_import=False)
COMMON_HISTORY = dict(scoped_receive=False, paged_evidence=False)
COMMON_WORKFLOW = dict(batch_intents=True, ancestry_first_debt=False, batch_max_steps=4)
COMMON_PROOF = dict(receipt_suffix=True)
COMMON_REQUEST = dict(request_suffix=True)
COMMON_VOTE = dict(digest_votes=True)
COMMON_FRONTIER = dict(receipt_frontier_ladder=False)
COMMON_Q = dict(anchor_trial_guard=False, admin_batch=False)
COMMON_NATIVE_CONTEXT = dict(native_context=True)
COMMON_RELAY_GATES = dict(queued_export_gate=False, queued_receipt_gate=False)
POLICIES = {
    'general_batch': dict(mechanism_settings=dict(COMMON_MECHANISMS),routing_settings=dict(digest_phase_routing=False)),
    'legacy_active': dict(mechanism_settings=dict(COMMON_MECHANISMS,active_voting_only=True),routing_settings=dict(digest_phase_routing=False)),
    'digest_active': dict(mechanism_settings=dict(COMMON_MECHANISMS,active_voting_only=True),routing_settings=dict(digest_phase_routing=True)),
}
COMPARISONS = (
    dict(reference='legacy_active',alternative='digest_active',role='digest_compatibility',primary=True),
    dict(reference='general_batch',alternative='digest_active',role='digest_vs_general',primary=False),
    dict(reference='general_batch',alternative='legacy_active',role='legacy_vs_general',primary=False),
)



def make_plan(baseline=BASELINE, revised=common.ROOT):
    template=common.make_plan(baseline,revised)
    pattern=next(row for row in template['runs'] if row['scenario']=='matched_progress' and row['revision']=='revised')
    runs=[]
    for seed in (2026141001,2026141002,2026141003):
        arms=list(POLICIES);random.Random(seed+601).shuffle(arms)
        for policy in arms:
            item=deepcopy(pattern);pair=f'stage6s-upstream-{seed}'
            item.update(index=len(runs),seed=seed,scenario='upstream_policy',revision='revised',pair_id=pair,
                trace_id=f'{pair}-{policy}',arm=policy,case='stage6s_upstream_policy',service_policy=policy,
                mechanism_settings=dict(POLICIES[policy]['mechanism_settings']),routing_settings=dict(POLICIES[policy]['routing_settings']),
                compact_receipts=True,pipeline_settings=dict(COMMON_PIPELINE),native_settings=dict(NATIVE_SETTINGS),
                atomic_settings=dict(COMMON_ATOMIC),history_settings=dict(COMMON_HISTORY),workflow_settings=dict(COMMON_WORKFLOW),
                proof_settings=dict(COMMON_PROOF),request_settings=dict(COMMON_REQUEST),vote_settings=dict(COMMON_VOTE),
                frontier_settings=dict(COMMON_FRONTIER),q_settings=dict(COMMON_Q),relay_gate_settings=dict(COMMON_RELAY_GATES),
                native_context_settings=dict(COMMON_NATIVE_CONTEXT),relay_settings=dict(RELAY_SETTINGS),committee_action='retain',observer_revision=OBSERVER)
            runs.append(item)
    template.update(schema='stage6s/digest-routing-plan/v1',phase='6s',runs=runs,run_count=9,matched_pairs=0,matched_blocks=3,
        policies=deepcopy(POLICIES),comparisons=[dict(row) for row in COMPARISONS],reference_policy='legacy_active',primary_alternative='digest_active',
        same_runtime_for_all_arms=True,optimizer_executed=False,observer_revision=OBSERVER,
        worker_environment=dict(PYTHONFAULTHANDLER='1',OPENBLAS_NUM_THREADS='1',OMP_NUM_THREADS='1',PYTHONDONTWRITEBYTECODE='1'),
        native_fault_policy=dict(any_native_signal_exit_fails_comparison=True,native_restart_limit=1,recovered_case_is_not_successful=True,lost_native_worker_cpu_is_unknown=True),
        purpose='Fresh digest PREPARE/COMMIT routing compatibility comparison with legacy active routing and general K batching controls',
        baseline_description='Frozen final R374-file code plus documentation retained as provenance; every arm uses one common revised S source',
        primary='digest_active versus legacy_active: global revocation observed/timely and global H8 across all nine primary originals, at both endpoints',
        secondary='digest_active versus general_batch and legacy_active versus general_batch; every tier/lifecycle/block/resource/adverse outcome',
        treatment='Only active_voting_only and strict digest_phase_routing vary; digest voting, general K batching cap4, R gatesFalse, H serial/fair, all proof/receipt/native-context settings remain common.',
        observer='Unchanged Stage6b v3 pilot/timing/finality extractor; S wrapper adds diagnostics only to existing postcutoff status requests',
        stop_rule='Stop after the first technical failure, missing required native-context coverage or any unexpected native exit even after recovery; retain all nine assignments without replacement or changed deadlines',
        strong_control_predeclared=True,strong_control_reason='Legacy active routing isolates digest-schema compatibility; general batching retains the inexpensive ungated reference. All three contrasts are predeclared.',
        limitations=['Three synthetic shared-host paired blocks are engineering evidence, not significance or deployment capacity.',
            'No optimizer, key cache, verification-result cache, peer-prefix cache, fitness memoization, MARL or committee replacement.',
            'Routing omits eligible own transient output to inactive observers only; all ORDER_CERT paths, signature/quorum/application/epoch/ancestry/source-export/receipt barriers remain unchanged.',
            'Reduced observer transient traffic can remove commit-assistance opportunities; record any adverse finality or service result.',
            'Unsigned omitted-envelope counters measure scheduling before wire, not delivered traffic, finality or saved CPU.',
            'Retain both endpoints, all original/late/censored/missing outcomes, all three contrasts and earlier R negatives.',
            'Reaped-child lifetime CPU, recorded child intervals and supervisor parent CPU remain separate and must not be added.',
            'Native context and bounded restart do not identify or prevent the original spontaneous native fault.'])
    return template


def apply_policy_configs(deployment, item):
    policy, settings = item['service_policy'], item['mechanism_settings']
    if (policy not in POLICIES or settings != POLICIES[policy]['mechanism_settings']
            or any(type(v) is not bool for v in settings.values())
            or item.get('pipeline_settings') != COMMON_PIPELINE
            or item.get('atomic_settings') != COMMON_ATOMIC
            or item.get('history_settings') != COMMON_HISTORY
            or item.get('workflow_settings') != COMMON_WORKFLOW
            or item.get('proof_settings') != COMMON_PROOF
            or item.get('request_settings') != COMMON_REQUEST
            or item.get('vote_settings') != COMMON_VOTE
            or item.get('frontier_settings') != COMMON_FRONTIER
            or item.get('q_settings') != COMMON_Q
            or item.get('relay_gate_settings') != COMMON_RELAY_GATES
            or item.get('routing_settings') != POLICIES[policy]['routing_settings']
            or any(type(v) is not bool for v in item.get('routing_settings',{}).values())
            or item.get('native_context_settings') != COMMON_NATIVE_CONTEXT
            or any(type(v) is not bool for v in item.get('relay_gate_settings', {}).values())
            or any(type(v) is not bool for v in item.get('native_context_settings', {}).values())
            or any(type(v) is not bool for v in item.get('q_settings', {}).values())
            or any(type(v) is not bool for v in item.get('frontier_settings', {}).values())
            or any(type(v) is not bool for v in item.get('vote_settings', {}).values())
            or any(type(v) is not bool for v in item.get('request_settings', {}).values())
            or any(type(v) is not bool for v in item.get('proof_settings', {}).values())
            or any(type(item.get('workflow_settings', {}).get(key)) is not bool for key in ('batch_intents','ancestry_first_debt'))
            or type(item.get('workflow_settings', {}).get('batch_max_steps')) is not int
            or any(type(v) is not bool for v in item.get('history_settings', {}).values())
            or any(type(v) is not bool for v in item.get('atomic_settings', {}).values())
            or any(type(v) is not bool for v in item.get('pipeline_settings', {}).values())
            or item.get('compact_receipts') is not True
            or item.get('native_settings') != NATIVE_SETTINGS
            or type(item.get('native_settings', {}).get('native_restart_limit')) is not int
            or item.get('relay_settings') != RELAY_SETTINGS
            or any(type(v) is not bool for v in item.get('relay_settings', {}).values())):
        raise ValueError('service policy differs from its declared strict settings')
    if item.get('committee_action') != 'retain' or item.get('arm') != policy:
        raise ValueError('policy experiment requires the declared retained-committee arm')
    receipts = []
    for chain in deployment.chains:
        path = deployment.directory / (chain + '.config.json')
        config = json.loads(path.read_text())
        config.setdefault('stage3', {}).update(item['relay_settings'])
        config['stage6f'] = dict(settings)
        config['stage6g'] = dict(compact_receipts=True)
        config['stage6h'] = dict(**item['pipeline_settings'], **item['native_settings'])
        config['stage6i'] = dict(item['atomic_settings'])
        config['stage6j'] = dict(item['history_settings'])
        config['stage6k'] = dict(item['workflow_settings'])
        config['stage6l'] = dict(item['proof_settings'])
        config['stage6m'] = dict(item['request_settings'])
        config['stage6o'] = dict(item['vote_settings'])
        config['stage6p'] = dict(item['frontier_settings'])
        config['stage6q'] = dict(item['q_settings'])
        config['stage6r'] = dict(**item['relay_gate_settings'],**item['native_context_settings'])
        config['stage6s'] = dict(item['routing_settings'])
        path.write_text(json.dumps(config, indent=2) + '\n')
        receipts.append(dict(chain=chain, path=str(path), sha256=common.file_hash(path),
            stage3_settings=dict(config['stage3']), stage6f_settings=dict(config['stage6f']),
            stage6g_settings=dict(config['stage6g']), stage6h_settings=dict(config['stage6h']),
            stage6i_settings=dict(config['stage6i']), stage6j_settings=dict(config['stage6j']),
            stage6k_settings=dict(config['stage6k']), stage6l_settings=dict(config['stage6l']), stage6m_settings=dict(config['stage6m']),stage6o_settings=dict(config['stage6o']),stage6p_settings=dict(config['stage6p']),stage6q_settings=dict(config['stage6q']),stage6r_settings=dict(config['stage6r']),stage6s_settings=dict(config['stage6s'])))
    return receipts


def worker_command(source, item_path, active):
    command = [sys.executable, str(Path(__file__).resolve()), '--worker', '--source-root', str(source),
               '--item', str(item_path), '--active', str(active)]
    env = dict(os.environ, PYTHONPATH=str(Path(source) / 'src'), PYTHONDONTWRITEBYTECODE='1',
               OPENBLAS_NUM_THREADS='1', OMP_NUM_THREADS='1', PYTHONFAULTHANDLER='1')
    return command, env


def run_worker(source, item_path, active, log_prefix):
    command, env = worker_command(source, item_path, active)
    common.write_json(Path(str(log_prefix) + '.command.json'), dict(command=command, cwd=str(source),
        environment={k: env[k] for k in ('PYTHONPATH', 'PYTHONDONTWRITEBYTECODE', 'OPENBLAS_NUM_THREADS', 'OMP_NUM_THREADS', 'PYTHONFAULTHANDLER')}))
    with Path(str(log_prefix) + '.stdout.log').open('xb') as out, Path(str(log_prefix) + '.stderr.log').open('xb') as err:
        return subprocess.run(command, cwd=source, env=env, stdout=out, stderr=err, check=False).returncode










def worker(source, item_path, active):
    source = Path(source).resolve()
    if os.environ.get('PYTHONFAULTHANDLER') != '1':
        raise RuntimeError('all comparative workers require PYTHONFAULTHANDLER=1')
    sys.path.insert(0, str(source / 'src'))
    import abobft
    from abobft.stage6.calibration_service import runtime_identity
    from abobft.stage6.pilot_v2 import CalibrationDeployment
    from abobft.stage6s import observer
    item = json.loads(Path(item_path).read_text())
    module = Path(abobft.__file__).resolve()
    if (not module.is_relative_to(source / 'src') or item['runtime_id'] != runtime_identity()
            or observer.OBSERVER_REVISION != OBSERVER or observer.NODE_MODULE != NODE_MODULE):
        raise RuntimeError('isolated worker source or observer identity mismatch')
    if item['revision'] != 'revised' or item['scenario'] != 'upstream_policy':
        raise RuntimeError('unexpected source or scenario in the common-runtime experiment')
    settings_receipts, deployments = [], []

    class PolicyDeployment(CalibrationDeployment):
        def __init__(self, directory, *, seed, trace_id):
            super().__init__(directory, seed=seed, trace_id=trace_id)
            settings_receipts.extend(apply_policy_configs(self, item))
            deployments.append(self)

    case = asyncio.run(observer.run_diagnostic_case(active, item, deployment_class=PolicyDeployment))
    if len(deployments) != 1:
        raise RuntimeError('expected exactly one isolated deployment')
    commands = {node: list(argv) for node, argv in sorted(deployments[0].commands.items())}
    if len(commands) != 24 or any(argv[2] != NODE_MODULE for argv in commands.values()):
        raise RuntimeError('replica command provenance differs from the declared Stage6s node')
    native = audit_native_exits(active, commands)
    case, original_pilot = classify_native_case(active, case, native)
    context=audit_native_contexts(active,native,case)
    case,pre_context=classify_context_case(active,case,context)
    common.write_json(Path(active) / 'worker_receipt.json', dict(source_root=str(source),
        module_file=str(module), runtime_id=runtime_identity(), all_processes_stopped=case['all_processes_stopped'],
        completed=case['completed'], python=sys.version, executable=sys.executable,
        case_runner_module=observer.run_diagnostic_case.__module__, observer_revision=OBSERVER,
        observer_sha256=common.file_hash(observer.__file__), node_module=NODE_MODULE,
        node_module_sha256=common.file_hash(source / 'src/abobft/stage6s/node.py'), node_commands=commands,
        service_policy=item['service_policy'], mechanism_settings=item['mechanism_settings'],
        relay_settings=item['relay_settings'], compact_receipts=True, pipeline_settings=item['pipeline_settings'],
        atomic_settings=item['atomic_settings'], history_settings=item['history_settings'], workflow_settings=item['workflow_settings'], proof_settings=item['proof_settings'], request_settings=item['request_settings'],vote_settings=item['vote_settings'],frontier_settings=item['frontier_settings'],q_settings=item['q_settings'],relay_gate_settings=item['relay_gate_settings'],native_context_settings=item['native_context_settings'],routing_settings=item['routing_settings'],
        native_settings=item['native_settings'], deployment_configs=settings_receipts,
        digest_voting_diagnostics={node:case.get('statuses',{}).get(node,{}).get('runtime',{}).get('stage3_diagnostics',{}).get('digest_voting') for node in commands},
        native_exit_audit=native, native_context_audit=context, pre_context_case=pre_context,
        original_pilot_case=original_pilot, fault_handler_environment=os.environ.get('PYTHONFAULTHANDLER'),
        committee_action='retain', optimizer_executed=False,
        deployment_injection='worker-local subclass writes explicit flags before startup; versioned observer chooses one common node'))


def execute(args, plan):
    previous = common.run_worker
    previous_dependencies = common.execution_dependencies
    def dependencies():
        archive, _legacy_audit, extract, transition_audit, resources = previous_dependencies()
        from abobft.stage6o.audit import audit_prefix
        return archive, audit_prefix, extract, transition_audit, resources
    try:
        common.run_worker = run_worker
        common.execution_dependencies = dependencies
        return common.execute(args, plan)
    finally:
        common.run_worker = previous
        common.execution_dependencies = previous_dependencies
        path = args.output / 'receipt.json'
        if path.is_file():
            receipt = json.loads(path.read_text())
            preserved = args.output / 'common_loop_receipt.json'
            if preserved.exists():
                raise RuntimeError('refuse to overwrite an earlier wrapper receipt')
            path.rename(preserved)
            receipt.update(schema='stage6s/digest-routing-receipt/v1',
                common_loop_receipt_sha256=common.file_hash(preserved), same_runtime_for_all_arms=True,
                optimizer_executed=False, primary_reference='legacy_active',primary_alternative='digest_active',
                scope='Matched digest routing compatibility comparison; all losses/native faults/missing coverage retained; no optimizer superiority claim')
            common.write_json(path, receipt)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--plan-only', type=Path)
    parser.add_argument('--load-plan', type=Path)
    parser.add_argument('--output', type=Path)
    parser.add_argument('--active', type=Path, default=common.ROOT / 'results/stage6s_service_active_001')
    parser.add_argument('--worker', action='store_true')
    parser.add_argument('--source-root', type=Path)
    parser.add_argument('--item', type=Path)
    args = parser.parse_args()
    if args.worker:
        if args.source_root is None or args.item is None:
            parser.error('worker needs source and item')
        worker(args.source_root, args.item, args.active)
        return
    expected = make_plan()
    if args.plan_only:
        with args.plan_only.open('xb') as stream:
            stream.write(common.encoded(expected) + b'\n')
        return
    if args.load_plan is None or args.output is None:
        parser.error('plan-only or load-plan/output required')
    plan = json.loads(args.load_plan.read_text())
    if plan != expected:
        raise SystemExit('frozen source/workload plan differs')
    execute(args, plan)


if __name__ == '__main__':
    main()
