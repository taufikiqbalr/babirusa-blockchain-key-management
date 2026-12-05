#!/usr/bin/env python3
"""Frozen full-value/digest vote comparison on one common bidirectional-proof runtime."""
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

BASE = Path('/mnt/hdd/taufik_abobft_stage6o_20261031')
BASELINE = BASE / 'baseline_001/source'
OBSERVER = 'stage6o/v1_existing_final_status_digest_vote_diagnostics'
NODE_MODULE = 'abobft.stage6o.node'
RELAY_SETTINGS = dict(relay_proof_on_demand=True, relay_initial_full_proof=False,
                      relay_receipt_proof_on_demand=False)
COMMON_MECHANISMS = dict(arm_idle_pending_timeout=True, active_voting_only=False)
NATIVE_SETTINGS = dict(native_restart_limit=1)
COMMON_PIPELINE = dict(pipelined_exports=False, pipeline_scheduler=True)
COMMON_ATOMIC = dict(atomic_proof_import=False)
COMMON_HISTORY = dict(scoped_receive=False, paged_evidence=False)
COMMON_WORKFLOW = dict(batch_intents=False, ancestry_first_debt=False, batch_max_steps=4)
COMMON_PROOF = dict(receipt_suffix=True)
COMMON_REQUEST = dict(request_suffix=True)
POLICIES = {
    'full_value_votes': dict(digest_votes=False),
    'digest_votes': dict(digest_votes=True),
}
COMPARISONS = (
    dict(reference='full_value_votes',alternative='digest_votes',role='digest_votes',primary=True),
)


def make_plan(baseline=BASELINE, revised=common.ROOT):
    template = common.make_plan(baseline, revised)
    pattern = next(row for row in template['runs'] if row['scenario'] == 'matched_progress'
                   and row['revision'] == 'revised')
    runs = []
    for seed in (2026137001, 2026137002, 2026137003):
        arms = list(POLICIES)
        random.Random(seed + 601).shuffle(arms)
        for policy in arms:
            item = deepcopy(pattern)
            pair = f'stage6o-upstream-{seed}'
            item.update(index=len(runs), seed=seed, scenario='upstream_policy', revision='revised',
                pair_id=pair, trace_id=f'{pair}-{policy}', arm=policy, case='stage6o_upstream_policy',
                service_policy=policy, mechanism_settings=dict(COMMON_MECHANISMS), compact_receipts=True,
                pipeline_settings=dict(COMMON_PIPELINE), native_settings=dict(NATIVE_SETTINGS),
                atomic_settings=dict(COMMON_ATOMIC), history_settings=dict(COMMON_HISTORY),
                workflow_settings=dict(COMMON_WORKFLOW), proof_settings=dict(COMMON_PROOF),request_settings=dict(COMMON_REQUEST),vote_settings=dict(POLICIES[policy]),
                relay_settings=dict(RELAY_SETTINGS), committee_action='retain', observer_revision=OBSERVER)
            runs.append(item)
    template.update(schema='stage6o/digest-vote-plan/v1', phase='6o',
        runs=runs, run_count=len(runs), matched_pairs=3, matched_blocks=3,
        policies=deepcopy(POLICIES), comparisons=[dict(row) for row in COMPARISONS],
        reference_policy='full_value_votes',primary_alternative='digest_votes',
        same_runtime_for_all_arms=True, optimizer_executed=False, observer_revision=OBSERVER,
        worker_environment=dict(PYTHONFAULTHANDLER='1', OPENBLAS_NUM_THREADS='1', OMP_NUM_THREADS='1', PYTHONDONTWRITEBYTECODE='1'),
        native_fault_policy=dict(any_native_signal_exit_fails_comparison=True, native_restart_limit=1,
            recovered_case_is_not_successful=True, lost_native_worker_cpu_is_unknown=True),
        purpose='Full-value versus digest voting on one common evidence-floor and bidirectional-proof runtime; three fresh paired blocks',
        baseline_description='Frozen final Stage6n321-file source closure retained as provenance only; every live arm uses one revised source',
        primary='digest_votes versus full_value_votes: global revocation observed/timely delivery and all-nine-original global H8 at both endpoints',
        secondary='all tiers/lifecycles, blocks, resources, signed batch controls, adverse results and missing costs',
        treatment='Only strict stage6o.digest_votes varies; L receipt suffix and M request suffix are commonTrueTrue, with common N verified-evidence view floor. Common K workflow flagsFalseFalse/max4, J historyFalseFalse, atomicFalse, fair scheduling, serial relay creation, compact receipts, fresh idle timer and one-restart containment',
        observer='Unchanged Stage6b v3 pilot, timing telemetry and finality extractor; versioned wrapper extends only existing postcutoff final-status requests',
        stop_rule='Stop after first technical failure, including any unexpected native signal exit even if restarted; preserve all six assignments without replacement or extended deadlines',
        limitations=['three synthetic shared-host paired blocks are engineering evidence, not deployment capacity or optimizer superiority',
            'no key caching, verification-result cache, peer-prefix cache, fitness memoization, MARL or committee replacement',
            'consensus voting mode is durably pinned; signatures and exact proposal/value context remain verified',
            'request prefix metadata is untrusted guidance only; all returned new ORDERs undergo fresh ordinary verification',
            'signature verification, quorum thresholds, certified epoch transitions, ancestry and exact source receipt barriers unchanged',
            'proof selection changes transport only; no new checkpoint authority or batch-validity shortcut',
            'common native restart containment does not identify or fix unexplained SIGSEGV; any native failure stops comparison',
            'lifetime process CPU coverage is unknown after native exit; reported child intervals remain separate',
            'all originals, late events, censoring, missing diagnostics and unsuccessful arms retained',
            'interrupted Stage6m seven-clean/one-protocol-failure/one-unrun campaign remains preserved; fresh O assignments are not replacements',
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
            or item.get('workflow_settings') != COMMON_WORKFLOW
            or item.get('proof_settings') != COMMON_PROOF
            or item.get('request_settings') != COMMON_REQUEST
            or item.get('vote_settings') != POLICIES[policy]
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
        config.setdefault('stage3', {}).update(RELAY_SETTINGS)
        config['stage6f'] = dict(settings)
        config['stage6g'] = dict(compact_receipts=True)
        config['stage6h'] = dict(**item['pipeline_settings'], **item['native_settings'])
        config['stage6i'] = dict(item['atomic_settings'])
        config['stage6j'] = dict(item['history_settings'])
        config['stage6k'] = dict(item['workflow_settings'])
        config['stage6l'] = dict(item['proof_settings'])
        config['stage6m'] = dict(item['request_settings'])
        config['stage6o'] = dict(item['vote_settings'])
        path.write_text(json.dumps(config, indent=2) + '\n')
        receipts.append(dict(chain=chain, path=str(path), sha256=common.file_hash(path),
            stage3_settings=dict(config['stage3']), stage6f_settings=dict(config['stage6f']),
            stage6g_settings=dict(config['stage6g']), stage6h_settings=dict(config['stage6h']),
            stage6i_settings=dict(config['stage6i']), stage6j_settings=dict(config['stage6j']),
            stage6k_settings=dict(config['stage6k']), stage6l_settings=dict(config['stage6l']), stage6m_settings=dict(config['stage6m']),stage6o_settings=dict(config['stage6o'])))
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
    return dict(schema='stage6o/native-exit-audit/v1', planned_nodes=len(nodes),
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
    from abobft.stage6o import observer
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
        raise RuntimeError('replica command provenance differs from the declared Stage6o node')
    native = audit_native_exits(active, commands)
    case, original_pilot = classify_native_case(active, case, native)
    common.write_json(Path(active) / 'worker_receipt.json', dict(source_root=str(source),
        module_file=str(module), runtime_id=runtime_identity(), all_processes_stopped=case['all_processes_stopped'],
        completed=case['completed'], python=sys.version, executable=sys.executable,
        case_runner_module=observer.run_diagnostic_case.__module__, observer_revision=OBSERVER,
        observer_sha256=common.file_hash(observer.__file__), node_module=NODE_MODULE,
        node_module_sha256=common.file_hash(source / 'src/abobft/stage6o/node.py'), node_commands=commands,
        service_policy=item['service_policy'], mechanism_settings=item['mechanism_settings'],
        relay_settings=item['relay_settings'], compact_receipts=True, pipeline_settings=item['pipeline_settings'],
        atomic_settings=item['atomic_settings'], history_settings=item['history_settings'], workflow_settings=item['workflow_settings'], proof_settings=item['proof_settings'], request_settings=item['request_settings'],vote_settings=item['vote_settings'],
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
            receipt.update(schema='stage6o/digest-vote-receipt/v1',
                common_loop_receipt_sha256=common.file_hash(preserved), same_runtime_for_all_arms=True,
                optimizer_executed=False, primary_reference='full_value_votes',primary_alternative='digest_votes',
                scope='full-value/digest consensus vote comparison; native exits remain failures; no optimizer superiority claim')
            common.write_json(path, receipt)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--plan-only', type=Path)
    parser.add_argument('--load-plan', type=Path)
    parser.add_argument('--output', type=Path)
    parser.add_argument('--active', type=Path, default=common.ROOT / 'results/stage6o_service_active_001')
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
