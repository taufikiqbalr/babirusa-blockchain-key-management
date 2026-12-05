#!/usr/bin/env python3
"""Frozen validation-guard and administrative-batch comparison on one common runtime."""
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

BASE = Path('/mnt/hdd/taufik_abobft_stage6q_20261031')
BASELINE = BASE / 'baseline_001/source'
OBSERVER = 'stage6q/v1_existing_final_status_validation_batch_diagnostics'
NODE_MODULE = 'abobft.stage6q.node'
RELAY_SETTINGS = dict(relay_proof_on_demand=True, relay_initial_full_proof=False,
                      relay_receipt_proof_on_demand=True)
COMMON_MECHANISMS = dict(arm_idle_pending_timeout=True, active_voting_only=False)
NATIVE_SETTINGS = dict(native_restart_limit=1)
COMMON_PIPELINE = dict(pipelined_exports=False, pipeline_scheduler=True)
COMMON_ATOMIC = dict(atomic_proof_import=False)
COMMON_HISTORY = dict(scoped_receive=False, paged_evidence=False)
COMMON_WORKFLOW = dict(batch_intents=False, ancestry_first_debt=False, batch_max_steps=4)
COMMON_PROOF = dict(receipt_suffix=True)
COMMON_REQUEST = dict(request_suffix=True)
COMMON_VOTE = dict(digest_votes=True)
COMMON_FRONTIER = dict(receipt_frontier_ladder=False)
POLICIES = {
    'baseline': dict(q_settings=dict(anchor_trial_guard=False,admin_batch=False),workflow_settings=dict(COMMON_WORKFLOW)),
    'validation_guard': dict(q_settings=dict(anchor_trial_guard=True,admin_batch=False),workflow_settings=dict(COMMON_WORKFLOW)),
    'general_batch': dict(q_settings=dict(anchor_trial_guard=False,admin_batch=False),workflow_settings=dict(COMMON_WORKFLOW,batch_intents=True)),
    'admin_batch': dict(q_settings=dict(anchor_trial_guard=False,admin_batch=True),workflow_settings=dict(COMMON_WORKFLOW)),
    'combined': dict(q_settings=dict(anchor_trial_guard=True,admin_batch=True),workflow_settings=dict(COMMON_WORKFLOW)),
}
COMPARISONS = (
    dict(reference='baseline',alternative='validation_guard',role='guard',primary=False),
    dict(reference='baseline',alternative='general_batch',role='general_batch',primary=False),
    dict(reference='baseline',alternative='admin_batch',role='admin_batch',primary=False),
    dict(reference='baseline',alternative='combined',role='combined',primary=True),
    dict(reference='general_batch',alternative='admin_batch',role='admin_vs_general',primary=False),
    dict(reference='general_batch',alternative='combined',role='combined_vs_general',primary=False),
    dict(reference='admin_batch',alternative='combined',role='guard_given_admin',primary=False),
    dict(reference='validation_guard',alternative='combined',role='admin_given_guard',primary=False),
)



def make_plan(baseline=BASELINE, revised=common.ROOT):
    template = common.make_plan(baseline, revised)
    pattern = next(row for row in template['runs'] if row['scenario'] == 'matched_progress'
                   and row['revision'] == 'revised')
    runs = []
    for seed in (2026139001, 2026139002, 2026139003):
        arms = list(POLICIES)
        random.Random(seed + 601).shuffle(arms)
        for policy in arms:
            item = deepcopy(pattern)
            pair = f'stage6q-upstream-{seed}'
            item.update(index=len(runs), seed=seed, scenario='upstream_policy', revision='revised',
                pair_id=pair, trace_id=f'{pair}-{policy}', arm=policy, case='stage6q_upstream_policy',
                service_policy=policy, mechanism_settings=dict(COMMON_MECHANISMS), compact_receipts=True,
                pipeline_settings=dict(COMMON_PIPELINE), native_settings=dict(NATIVE_SETTINGS),
                atomic_settings=dict(COMMON_ATOMIC), history_settings=dict(COMMON_HISTORY),
                workflow_settings=dict(POLICIES[policy]['workflow_settings']), proof_settings=dict(COMMON_PROOF),request_settings=dict(COMMON_REQUEST),vote_settings=dict(COMMON_VOTE),frontier_settings=dict(COMMON_FRONTIER),q_settings=dict(POLICIES[policy]['q_settings']),
                relay_settings=dict(RELAY_SETTINGS), committee_action='retain', observer_revision=OBSERVER)
            runs.append(item)
    template.update(schema='stage6q/validation-batch-plan/v1', phase='6q',
        runs=runs, run_count=len(runs), matched_pairs=0, matched_blocks=3,
        policies=deepcopy(POLICIES), comparisons=[dict(row) for row in COMPARISONS],
        reference_policy='baseline',primary_alternative='combined',
        same_runtime_for_all_arms=True, optimizer_executed=False, observer_revision=OBSERVER,
        worker_environment=dict(PYTHONFAULTHANDLER='1', OPENBLAS_NUM_THREADS='1', OMP_NUM_THREADS='1', PYTHONDONTWRITEBYTECODE='1'),
        native_fault_policy=dict(any_native_signal_exit_fails_comparison=True, native_restart_limit=1,
            recovered_case_is_not_successful=True, lost_native_worker_cpu_is_unknown=True),
        purpose='Validation trial guard and administrative batching versus retained baseline and generic K batching; five policies in three fresh blocks',
        baseline_description='Frozen final Stage6p348-file code closure retained as provenance only; every live arm uses one revised source',
        primary='combined versus baseline: global revocation observed/timely delivery and all-nine-original global H8 at both endpoints',
        secondary='all eight predeclared contrasts including admin/combined versus general K batching and both conditional component contrasts; all tiers/lifecycles, blocks, resources, adverse results and missing costs',
        treatment='Only strict Q anchor_trial_guard/admin_batch and generic K batch_intents vary by declared policy. All arms share P prefix_skip: ladderFalse,receipt_skipTrue,O digestTrue,L/MTrue,HfairTrue,pipelinedFalse,JhistoryFalse,atomicFalse,KancestryFalse/cap4. Existing authority and source-receipt barriers remain unchanged; same reaped-child measurements for all arms.',
        observer='Unchanged Stage6b v3 pilot, timing telemetry and finality extractor; versioned wrapper extends only existing postcutoff final-status requests',
        stop_rule='Stop after first technical failure including unexpected native exit even if recovered; keep all fifteen assignments without replacement or deadline extension',
        strong_control_predeclared=True,
        strong_control_reason='General K batching is predeclared before any Q outcome as the inexpensive generic alternative to targeted administrative batching; no performance outcome is used to choose or remove arms.',
        limitations=['three synthetic shared-host paired blocks are engineering evidence, not deployment capacity or optimizer superiority',
            'no key caching, verification-result cache, peer-prefix cache, fitness memoization, MARL or committee replacement',
            'consensus voting mode is durably pinned; signatures and exact proposal/value context remain verified',
            'request prefix metadata is untrusted guidance only; all returned new ORDERs undergo fresh ordinary verification',
            'signature verification, quorum thresholds, certified epoch transitions, ancestry and exact source receipt barriers unchanged',
            'inherited suffix selection changes transport without new checkpoint authority; the Q guard retains ordinary validation and every K-schema batch requires authenticated witness replay',
            'common native restart containment does not identify or fix unexplained SIGSEGV; any native failure stops comparison',
            'recorded child intervals remain separate from additive per-generation reaped-child CPU; unavailable cumulative samples remain unknown',
            'all originals, late events, censoring, missing diagnostics and unsuccessful arms retained',
            'all previous failed and successful outcomes remain preserved; fresh Q assignments are not replacements',
            'all arms share a verified-evidence future-view timer correction; no signature or existing view verifier weakened',
            'postcutoff unsigned diagnostics cannot establish within-window finality, causal CPU attribution or timing gain from size reduction'])
    return template


def apply_policy_configs(deployment, item):
    policy, settings = item['service_policy'], item['mechanism_settings']
    if (policy not in POLICIES or settings != COMMON_MECHANISMS
            or any(type(v) is not bool for v in settings.values())
            or item.get('pipeline_settings') != COMMON_PIPELINE
            or item.get('atomic_settings') != COMMON_ATOMIC
            or item.get('history_settings') != COMMON_HISTORY
            or item.get('workflow_settings') != POLICIES[policy]['workflow_settings']
            or item.get('proof_settings') != COMMON_PROOF
            or item.get('request_settings') != COMMON_REQUEST
            or item.get('vote_settings') != COMMON_VOTE
            or item.get('frontier_settings') != COMMON_FRONTIER
            or item.get('q_settings') != POLICIES[policy]['q_settings']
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
        path.write_text(json.dumps(config, indent=2) + '\n')
        receipts.append(dict(chain=chain, path=str(path), sha256=common.file_hash(path),
            stage3_settings=dict(config['stage3']), stage6f_settings=dict(config['stage6f']),
            stage6g_settings=dict(config['stage6g']), stage6h_settings=dict(config['stage6h']),
            stage6i_settings=dict(config['stage6i']), stage6j_settings=dict(config['stage6j']),
            stage6k_settings=dict(config['stage6k']), stage6l_settings=dict(config['stage6l']), stage6m_settings=dict(config['stage6m']),stage6o_settings=dict(config['stage6o']),stage6p_settings=dict(config['stage6p']),stage6q_settings=dict(config['stage6q'])))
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


def audit_native_exits(directory, nodes):
    """Read every closed supervisor journal; a recovered native fault still fails."""
    records, errors, unexpected = [], [], []
    for node in sorted(nodes):
        path = Path(directory) / node.replace('/', '_') / 'native_supervision.jsonl'
        expected = None if not isinstance(nodes, dict) else sha256(json.dumps(list(nodes[node])+['--worker'], separators=(',', ':')).encode()).hexdigest()
        row = dict(node=node, path=str(path), expected_child_argv_sha256=expected, recorded=False, sha256=None,
                   event_count=None, child_starts=None, child_exits=None, events=None)
        try:
            if path.stat().st_size > 1024 * 1024:
                raise ValueError('native supervision journal exceeds declared bounded size')
            raw = path.read_text()
            row['sha256'] = common.file_hash(path)
            events = [json.loads(line) for line in raw.splitlines() if line]
            row.update(events=events, event_count=len(events))
            if not events:
                raise ValueError('empty native supervision journal')
            for event in events:
                if event.get('schema') != 'stage6h/native-supervision/v1':
                    raise ValueError('unknown native supervision event schema')
                if event.get('kind') == 'child_exit':
                    if (type(event.get('returncode')) is not int
                            or type(event.get('unexpected_native_exit')) is not bool
                            or type(event.get('native_exit')) is not bool
                            or (event.get('native_signal') is not None
                                and type(event['native_signal']) is not int)):
                        raise ValueError('malformed native child exit')
                    if event['unexpected_native_exit'] or event['native_signal'] is not None or event['native_exit']:
                        unexpected.append(dict(node=node, **event))
            if expected is not None and any(e['kind'] == 'child_start' and e.get('argv_sha256') != expected for e in events):
                raise ValueError('native child command differs from the declared source/module/arguments')
            starts = sum(e['kind'] == 'child_start' for e in events)
            exits = sum(e['kind'] == 'child_exit' for e in events)
            if starts == 0 or starts != exits or events[-1]['kind'] != 'supervisor_exit':
                raise ValueError('native supervision does not cover every closed child generation')
            if any(e['kind'] == 'child_start' and e.get('faulthandler_enabled') is not True for e in events):
                raise ValueError('native worker fault tracing was not enabled')
            row.update(recorded=True, sha256=common.file_hash(path), event_count=len(events),
                       child_starts=starts, child_exits=exits, events=events)
        except (OSError, ValueError, KeyError, TypeError) as exc:
            errors.append(dict(node=node, error=str(exc)))
        records.append(row)
    return dict(schema='stage6q/native-exit-audit/v1', planned_nodes=len(nodes),
        recorded_journals=sum(r['recorded'] for r in records), journals=records,
        complete=not errors, errors=errors, unexpected_native_exit_count=len(unexpected),
        unexpected_native_exits=unexpected, native_failure_retained=bool(unexpected),
        comparison_acceptable=not errors and not unexpected,
        lifetime_cpu_coverage_after_native_exit='unknown' if unexpected else 'recorded child intervals only; initialization/final tails excluded',
        scope='passive post-shutdown process audit; a restart does not erase an unexpected native fault')


def classify_native_case(directory, case, audit):
    """Preserve the unchanged pilot outcome before adding strict research classification."""
    directory = Path(directory)
    original = directory / 'case.json'
    before = directory / 'pilot_case_before_native_audit.json'
    if before.exists():
        raise RuntimeError('refuse to overwrite original pilot outcome')
    if original.exists():
        if json.loads(original.read_text()) != case:
            raise RuntimeError('pilot file differs from its returned outcome')
        original.rename(before)
    else:
        common.write_json(before, case)
    case = deepcopy(case)
    case['native_exit_audit'] = audit
    if not audit['comparison_acceptable']:
        case['completed'] = False
        case['metrics'] = None
        case.setdefault('runtime_errors', []).extend(
            dict(type='UnexpectedNativeWorkerExit', node=e['node'], returncode=e['returncode'],
                 native_signal=e['native_signal'], error='native failure retained despite any later restart')
            for e in audit['unexpected_native_exits'])
        if not audit['complete']:
            case.setdefault('runtime_errors', []).append(dict(type='NativeSupervisionCoverageUnavailable',
                error='not all planned worker lifetimes have complete supervision journals'))
    common.write_json(original, case)
    return case, dict(path=str(before), sha256=common.file_hash(before))


def worker(source, item_path, active):
    source = Path(source).resolve()
    if os.environ.get('PYTHONFAULTHANDLER') != '1':
        raise RuntimeError('all comparative workers require PYTHONFAULTHANDLER=1')
    sys.path.insert(0, str(source / 'src'))
    import abobft
    from abobft.stage6.calibration_service import runtime_identity
    from abobft.stage6.pilot_v2 import CalibrationDeployment
    from abobft.stage6q import observer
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
        raise RuntimeError('replica command provenance differs from the declared Stage6q node')
    native = audit_native_exits(active, commands)
    case, original_pilot = classify_native_case(active, case, native)
    common.write_json(Path(active) / 'worker_receipt.json', dict(source_root=str(source),
        module_file=str(module), runtime_id=runtime_identity(), all_processes_stopped=case['all_processes_stopped'],
        completed=case['completed'], python=sys.version, executable=sys.executable,
        case_runner_module=observer.run_diagnostic_case.__module__, observer_revision=OBSERVER,
        observer_sha256=common.file_hash(observer.__file__), node_module=NODE_MODULE,
        node_module_sha256=common.file_hash(source / 'src/abobft/stage6q/node.py'), node_commands=commands,
        service_policy=item['service_policy'], mechanism_settings=item['mechanism_settings'],
        relay_settings=item['relay_settings'], compact_receipts=True, pipeline_settings=item['pipeline_settings'],
        atomic_settings=item['atomic_settings'], history_settings=item['history_settings'], workflow_settings=item['workflow_settings'], proof_settings=item['proof_settings'], request_settings=item['request_settings'],vote_settings=item['vote_settings'],frontier_settings=item['frontier_settings'],q_settings=item['q_settings'],
        native_settings=item['native_settings'], deployment_configs=settings_receipts,
        digest_voting_diagnostics={node:case.get('statuses',{}).get(node,{}).get('runtime',{}).get('stage3_diagnostics',{}).get('digest_voting') for node in commands},
        native_exit_audit=native, original_pilot_case=original_pilot, fault_handler_environment=os.environ.get('PYTHONFAULTHANDLER'),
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
            receipt.update(schema='stage6q/validation-batch-receipt/v1',
                common_loop_receipt_sha256=common.file_hash(preserved), same_runtime_for_all_arms=True,
                optimizer_executed=False, primary_reference='baseline',primary_alternative='combined',
                scope='validation guard and administrative/generic batching comparison; native exits remain failures; no optimizer superiority claim')
            common.write_json(path, receipt)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--plan-only', type=Path)
    parser.add_argument('--load-plan', type=Path)
    parser.add_argument('--output', type=Path)
    parser.add_argument('--active', type=Path, default=common.ROOT / 'results/stage6q_service_active_001')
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
