#!/usr/bin/env python3
"""Compare four declared relay policies on exactly the same signed runtime."""
from __future__ import annotations

import argparse
import asyncio
from copy import deepcopy
import json
import os
from pathlib import Path
import random
import subprocess
import sys

import run_stage6c_progress as common

BASE = Path('/mnt/hdd/taufik_abobft_stage6e_20261030')
BASELINE = BASE / 'baseline_001/source'
POLICIES = {
    'full_all': {'relay_proof_on_demand': False, 'relay_initial_full_proof': False, 'relay_receipt_proof_on_demand': False},
    'empty_first': {'relay_proof_on_demand': True, 'relay_initial_full_proof': False, 'relay_receipt_proof_on_demand': False},
    'coldaware_first_full': {'relay_proof_on_demand': True, 'relay_initial_full_proof': True, 'relay_receipt_proof_on_demand': False},
    'duplex_empty_first': {'relay_proof_on_demand': True, 'relay_initial_full_proof': False, 'relay_receipt_proof_on_demand': True},
}


def make_plan(baseline=BASELINE, revised=common.ROOT):
    template = common.make_plan(baseline, revised)
    pattern = next(row for row in template['runs'] if row['scenario'] == 'matched_progress'
                   and row['revision'] == 'revised')
    runs = []
    for seed in (2026126001, 2026126002, 2026126003):
        arms = list(POLICIES)
        random.Random(seed + 601).shuffle(arms)
        for policy in arms:
            item = deepcopy(pattern)
            pair = f'stage6e-relay-{seed}'
            item.update(index=len(runs), seed=seed, scenario='relay_policy', revision='revised',
                pair_id=pair, trace_id=f'{pair}-{policy}', arm=policy, case='stage6e_relay_policy',
                relay_policy=policy, relay_settings=dict(POLICIES[policy]), committee_action='retain')
            runs.append(item)
    template.update(schema='stage6e/same-runtime-relay-policy-plan/v1', phase='6e',
        runs=runs, run_count=len(runs), matched_pairs=0, matched_blocks=3,
        policies=deepcopy(POLICIES), reference_policy='empty_first', same_runtime_for_all_arms=True, optimizer_executed=False,
        purpose='Four policy arms on the same runtime in each of three fresh synthetic blocks; no selector invocation',
        baseline_description='Frozen final Stage6d code retained as a provenance reference; not executed as a separate arm',
        primary='all nine postdecision originals per policy arm; same H8 deadline and25s observation cutoff',
        treatment='Explicit stage3 relay policy settings are written before replicas start; all three tiers use the same assigned policy',
        observer='Byte-identical Stage6b v3 pilot, telemetry and finality extractor; worker-local deployment setting injection only',
        stop_rule='Stop after first technical failure; preserve all twelve assignments without replacement or extended deadlines',
        limitations=['three synthetic shared-host blocks are engineering evidence, not capacity or optimizer superiority',
            'no caching mechanism, MARL, new quorum rule, altered signature checks or committee replacement',
            'all original offers, failures, censoring and unavailable outcomes retained',
            'the historical baseline source is preserved but every experimental arm uses the identical revised source',
            'no quiet or burst arms are pooled into the three-block policy comparison'])
    return template


def apply_policy_configs(deployment, item):
    policy = item['relay_policy']
    settings = item['relay_settings']
    if policy not in POLICIES or settings != POLICIES[policy] or any(type(v) is not bool for v in settings.values()):
        raise ValueError('relay policy differs from the declared strict-boolean configuration')
    if item.get('committee_action') != 'retain' or item.get('arm') != policy:
        raise ValueError('policy experiment requires the declared retained-committee arm')
    receipts = []
    for chain in deployment.chains:
        path = deployment.directory / (chain + '.config.json')
        config = json.loads(path.read_text())
        config.setdefault('stage3', {}).update(settings)
        path.write_text(json.dumps(config, indent=2) + '\n')
        receipts.append(dict(chain=chain, path=str(path), sha256=common.file_hash(path),
            stage3_settings=dict(config['stage3'])))
    return receipts


def worker_command(source, item_path, active):
    command = [sys.executable, str(Path(__file__).resolve()), '--worker', '--source-root', str(source),
               '--item', str(item_path), '--active', str(active)]
    env = dict(os.environ, PYTHONPATH=str(Path(source) / 'src'), PYTHONDONTWRITEBYTECODE='1',
               OPENBLAS_NUM_THREADS='1', OMP_NUM_THREADS='1')
    return command, env


def run_worker(source, item_path, active, log_prefix):
    command, env = worker_command(source, item_path, active)
    common.write_json(Path(str(log_prefix) + '.command.json'), dict(command=command, cwd=str(source),
        environment={k: env[k] for k in ('PYTHONPATH', 'PYTHONDONTWRITEBYTECODE', 'OPENBLAS_NUM_THREADS', 'OMP_NUM_THREADS')}))
    with Path(str(log_prefix) + '.stdout.log').open('xb') as out, Path(str(log_prefix) + '.stderr.log').open('xb') as err:
        return subprocess.run(command, cwd=source, env=env, stdout=out, stderr=err, check=False).returncode


def worker(source, item_path, active):
    source = Path(source).resolve()
    sys.path.insert(0, str(source / 'src'))
    import abobft
    from abobft.stage6.calibration_service import runtime_identity
    import abobft.stage6.pilot_v2 as pilot
    item = json.loads(Path(item_path).read_text())
    module = Path(abobft.__file__).resolve()
    if not module.is_relative_to(source / 'src') or item['runtime_id'] != runtime_identity():
        raise RuntimeError('isolated worker source identity mismatch')
    if item['revision'] != 'revised' or item['scenario'] != 'relay_policy':
        raise RuntimeError('unexpected source or scenario in a same-runtime relay experiment')
    settings_receipts = []
    original = pilot.CalibrationDeployment

    class PolicyDeployment(original):
        def __init__(self, directory, *, seed, trace_id):
            super().__init__(directory, seed=seed, trace_id=trace_id)
            settings_receipts.extend(apply_policy_configs(self, item))

    pilot.CalibrationDeployment = PolicyDeployment
    try:
        case = asyncio.run(pilot.run_pilot_case(active, item))
    finally:
        pilot.CalibrationDeployment = original
    common.write_json(Path(active) / 'worker_receipt.json', dict(source_root=str(source),
        module_file=str(module), runtime_id=runtime_identity(), all_processes_stopped=case['all_processes_stopped'],
        completed=case['completed'], python=sys.version, executable=sys.executable,
        case_runner_module=pilot.run_pilot_case.__module__, relay_policy=item['relay_policy'],
        relay_settings=item['relay_settings'], deployment_configs=settings_receipts,
        committee_action='retain', optimizer_executed=False,
        deployment_injection='worker-local subclass; assigned stage3 settings before replica startup'))


def execute(args, plan):
    previous = common.run_worker
    try:
        common.run_worker = run_worker
        return common.execute(args, plan)
    finally:
        common.run_worker = previous
        path = args.output / 'receipt.json'
        if path.is_file():
            receipt = json.loads(path.read_text())
            preserved = args.output / 'common_loop_receipt.json'
            if preserved.exists():
                raise RuntimeError('refuse to overwrite an earlier wrapper receipt')
            path.rename(preserved)
            receipt.update(schema='stage6e/same-runtime-relay-policy-receipt/v1',
                common_loop_receipt_sha256=common.file_hash(preserved), same_runtime_for_all_arms=True,
                optimizer_executed=False, scope='Explicit common-runtime relay policy comparison; no optimizer superiority claim')
            common.write_json(path, receipt)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--plan-only', type=Path)
    parser.add_argument('--load-plan', type=Path)
    parser.add_argument('--output', type=Path)
    parser.add_argument('--active', type=Path, default=common.ROOT / 'results/stage6e_service_active_001')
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
