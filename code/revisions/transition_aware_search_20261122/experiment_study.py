"""Prospective paired hierarchical-service evaluation of transition-aware search.

Development and validation use disjoint cases. Validation preparation requires an
explicit revision freeze after development. Methods share the controller,
forecast, physical service, initial architecture, public telemetry and futures.
Native measurements are sequential; saved-clock audits run only after timing.
"""
from copy import deepcopy
from pathlib import Path
import argparse
import fcntl
import hashlib
import importlib.metadata
import itertools
import json
import os
import platform
import random
import sys
import time
import traceback

from abobft.stage6ad import architecture
from controller_study import read, save, sha, requests
import stress_scenarios
import observed_service
from bulk_study import verify_complete_replay

HERE = Path(__file__).resolve().parent
PRIOR = HERE.parent / 'bulk_handover_preparation_20261114/development001'
WORKLOADS = ('ordinary', 'boundary_burst')
ALLOWANCES = {
    'evaluation': dict(budget=256, cpu_limit_ms=None),
    'processor_time': dict(budget=1000000, cpu_limit_ms=80.),
}
ARMS = {
    'babirusa': dict(method='babirusa', variant='transition'),
    'greedy': dict(method='greedy', variant='transition'),
    'matched_local': dict(method='matched_local', variant='transition'),
    'ga': dict(method='ga', variant='transition'),
    'pso': dict(method='pso', variant='transition'),
    'gwo': dict(method='gwo', variant='transition'),
    'babirusa_steady': dict(method='babirusa', variant='steady'),
    'babirusa_no_donation': dict(method='babirusa_no_donation', variant='transition'),
}
STAGE_SEEDS = {'development': 2026800100, 'validation': 2026810100}
INVOCATIONS = 4


def controller_module():
    import transition_controller
    if Path(transition_controller.__file__).resolve() != HERE / 'transition_controller.py':
        raise RuntimeError('Unexpected transition controller import')
    return transition_controller


def design(stage, replications, allowance_names=('evaluation', 'processor_time')):
    if stage not in STAGE_SEEDS or type(replications) is not int or replications < 1:
        raise ValueError('Declared stage and positive complete-stratum replications required')
    if not allowance_names or len(set(allowance_names)) != len(allowance_names) or set(allowance_names) - set(ALLOWANCES):
        raise ValueError('Unique known stopping conditions required')
    seed_start = STAGE_SEEDS[stage]
    rng = random.Random(seed_start - 1)
    blocks, runs = [], []
    for replicate, duration, sites, profile in itertools.product(range(replications),
            (12000., 48000.), (8, 16), ('balanced', 'hotspot', 'mobile')):
        index = len(blocks)
        blocks.append(dict(index=index, replicate=replicate, seed=seed_start + index,
            profile=profile, site_count=sites, duration_ms=duration))
    block_order = list(range(len(blocks)))
    rng.shuffle(block_order)
    for index in block_order:
        conditions = list(itertools.product(ARMS, WORKLOADS, allowance_names))
        rng.shuffle(conditions)
        for arm, workload, allowance in conditions:
            runs.append(dict(index=len(runs), block=index, arm=arm, **ARMS[arm],
                workload=workload, allowance=allowance, **ALLOWANCES[allowance],
                seed=seed_start + 100000 + INVOCATIONS * index))
    return blocks, runs


def _seeds(value):
    found = set()
    if isinstance(value, dict):
        for key, item in value.items():
            if type(item) is int and (key == 'seed' or key.endswith('_seed')):
                found.add(item)
            elif key.endswith('_seeds') and isinstance(item, list):
                found.update(item for item in item if type(item) is int)
            if isinstance(item, (dict, list)):
                found.update(_seeds(item))
    elif isinstance(value, list):
        for item in value:
            found.update(_seeds(item))
    return found


def audit_seeds(stage, blocks, runs, extra_plans=()):
    """Include recursively bound old declarations and actual public/future seeds."""
    pending = {PRIOR / 'plan.json', *map(Path, extra_plans)}
    seen, bindings = set(), {}
    while pending:
        path = min(pending).resolve()
        pending.remove(next(item for item in pending if item.resolve() == path))
        if str(path) in bindings:
            continue
        old = read(path)
        bindings[str(path)] = sha(path)
        seen.update(_seeds(old))
        pending.update(Path(source) for source in old.get('sources', {})
                       if Path(source).name == 'plan.json' and str(Path(source).resolve()) not in bindings)
        for assignment in old.get('runs', []):
            base = assignment.get('seed')
            if type(base) is int:
                for invocation in range(INVOCATIONS):
                    seen.update((base + invocation, base * 10 + invocation))
        for block in old.get('blocks', []):
            for kind in ('public', 'future'):
                source = block.get(kind + '_path')
                if source is None:
                    continue
                source = str(Path(source).resolve())
                expected = block[kind + '_sha256']
                if sha(source) != expected:
                    raise RuntimeError('Changed previous seed input: ' + source)
                bindings[source] = expected
                seen.update(_seeds(read(source)))
    public = {row['seed'] for row in blocks}
    future = {seed + stress_scenarios.FUTURE_SEED_OFFSET for seed in public}
    optimizer = {row['seed'] + invocation for row in runs for invocation in range(INVOCATIONS)}
    order = STAGE_SEEDS[stage] - 1
    proposed = public | future | optimizer | {order}
    if len(optimizer) != len(blocks) * INVOCATIONS or len(proposed) != len(public) + len(future) + len(optimizer) + 1:
        raise RuntimeError('New seed namespaces overlap')
    if proposed & seen:
        raise RuntimeError('Previously declared seed reused: ' + str(sorted(proposed & seen)))
    return dict(valid=True, prior_seed_count=len(seen), prior_bindings=bindings,
        public_seeds=sorted(public), future_seeds=sorted(future),
        optimizer_invocation_seeds=sorted(optimizer), order_seed=order, collisions=[])


def source_bindings():
    """Hash loaded scientific modules and explicitly freeze the local revision."""
    controller_module()
    roots = ('/home/taufik/abobft_hierarchical/', '/home/taufik/li_babirusa_bft/',
             '/mnt/hdd/taufik_abobft_')
    paths = {Path(value.__file__).resolve() for value in tuple(sys.modules.values())
        if getattr(value, '__file__', None) and str(Path(value.__file__).resolve()).startswith(roots)
        and Path(value.__file__).suffix == '.py'}
    paths.update(HERE.glob('*.py'))
    paths.update((HERE / 'tests').glob('*.py'))
    paths.update(path for path in (HERE / 'run.sh', HERE / 'EXPERIMENT_PLAN.md') if path.exists())
    return {str(path): sha(path) for path in sorted(paths)}


def environment():
    cpu = Path('/proc/cpuinfo').read_text()
    model = next((line.split(':', 1)[1].strip() for line in cpu.splitlines() if line.startswith('model name')), None)
    return dict(python=sys.version, executable=sys.executable, platform=platform.platform(),
        cpu_model=model, logical_cpu_count=os.cpu_count(),
        cpu_affinity=sorted(os.sched_getaffinity(0)),
        package_versions={name: importlib.metadata.version(name) for name in ('numpy', 'scipy', 'matplotlib')},
        thread_environment={key: os.environ.get(key) for key in ('OMP_NUM_THREADS', 'OPENBLAS_NUM_THREADS', 'MKL_NUM_THREADS')},
        clock_info={name: vars(time.get_clock_info(name)) for name in ('perf_counter', 'process_time')},
        shared_host=True, service_model='synthetic discrete-event hierarchical BFT service')


def guard(plan):
    for source, expected in plan['sources'].items():
        if sha(source) != expected:
            raise RuntimeError('Frozen source changed: ' + source)
    for block in plan['blocks']:
        for kind in ('public', 'future'):
            if sha(block[kind + '_path']) != block[kind + '_sha256']:
                raise RuntimeError('Frozen input changed')
    return dict(valid=True, sources=len(plan['sources']), blocks=len(plan['blocks']))


def verify_plan(output):
    output = Path(output).resolve()
    plan = read(output / 'plan.json')
    if sha(output / 'plan.json') != read(output / 'freeze.json')['plan_sha256']:
        raise RuntimeError('Frozen experiment plan changed')
    guard(plan)
    return plan


def freeze_revision(development, target):
    development, target = Path(development).resolve(), Path(target).resolve()
    plan = verify_plan(development)
    terminal, audit = read(development / 'terminal.json'), read(development / 'audit.json')
    if plan['stage'] != 'development' or not terminal['scientific_complete'] or not audit['valid']:
        raise RuntimeError('A complete audited development experiment is required')
    save(target, dict(schema='transition-aware-search/revision-freeze/v1', time_ns=time.time_ns(),
        sources=source_bindings(), development_path=str(development),
        development_evidence={name: sha(development / name) for name in ('plan.json', 'terminal.json', 'audit.json')},
        statement='One algorithm and shared controller frozen before validation cases are generated; no validation-guided tuning.'))


def prepare(output, stage, replications, allowance_names, revision_freeze=None):
    output = Path(output).resolve()
    controller = controller_module()
    sources = source_bindings()
    extra = []
    revision = None
    if stage == 'validation':
        if revision_freeze is None:
            raise RuntimeError('Validation requires an explicit post-development revision freeze')
        revision = read(revision_freeze)
        for source, expected in revision['sources'].items():
            if sha(source) != expected:
                raise RuntimeError('Revision changed after development freeze: ' + source)
        extra.append(Path(revision['development_path']) / 'plan.json')
        sources[str(Path(revision_freeze).resolve())] = sha(revision_freeze)
    blocks, runs = design(stage, replications, allowance_names)
    disjoint = audit_seeds(stage, blocks, runs, extra)
    # Configuration calls also validate every declared baseline/stopping regime.
    configs = {str(row['index']): controller.configuration(row['method'], variant=row['variant'],
        budget=row['budget'], cpu_limit_ms=row['cpu_limit_ms'], seed=row['seed']) for row in runs}
    output.mkdir(parents=True, exist_ok=False)
    for block in blocks:
        base, cases, futures, epochs = stress_scenarios.make_inputs(block['seed'], block['profile'],
            block['site_count'], block['duration_ms'])
        for kind, value in (('public', dict(base=base, cases=cases, epochs=epochs)), ('future', futures)):
            target = output / kind / f"{block['index']:03d}.json.gz"
            save(target, value)
            block[kind + '_path'] = str(target)
            block[kind + '_sha256'] = sha(target)
    plan = dict(schema='transition-aware-search/hierarchical-service-study/v1', stage=stage,
        created_ns=time.time_ns(), declared_before_outcomes=True, blocks=blocks, runs=runs,
        sources=sources, configurations=configs, seed_audit=disjoint, environment=environment(),
        revision_freeze=revision, arms=ARMS, allowances={name: ALLOWANCES[name] for name in allowance_names},
        primary_endpoint='Mean global key-record latency capped at 8000 ms; every original, including missing outcomes, is included.',
        estimand='Average ordinary and boundary-burst episodes within each independent case; equally weight cases within each stopping condition.',
        primary_comparisons='Babirusa transition objective versus greedy, matched local and steady-objective Babirusa, separately by stopping condition; Holm correction across the six validation comparisons.',
        secondary_comparisons='Babirusa transition objective versus GA, PSO, GWO and Babirusa without donation, separately by stopping condition; a separate Holm family across the eight validation comparisons.',
        practical_effect='Mean capped global latency reduction at least max(5 percent of comparator mean, 25 ms); descriptive magnitude threshold, separate from statistical significance.',
        statistical_method='Two-sided paired sign-flip test of mean case differences, 99999 Monte Carlo draws; Holm correction. Paired-case percentile bootstrap 95% intervals, 20000 draws; unadjusted intervals labelled as such.',
        analysis_seed=STAGE_SEEDS[stage] + 500000,
        secondary_endpoints=['Local/regional latency capped at 8000 ms', 'Global revocation latency capped at 8000 ms',
            'Global completion and timely fractions', 'Elapsed and CPU selection time', 'Actual drain and handover time',
            'Installed architecture changes', 'Objective evaluations', 'Global completion rate per simulated second'],
        sample_size_rationale='Balanced coverage of duration, site count and spatial/load profile; no power or universal superiority claim.',
        timing='Serial callbacks on one numerical thread, no concurrent benchmarking; process_time is CPU, perf_counter is elapsed time. Full elapsed selection, actual drain and handover are charged by the service harness.',
        stopping='Fixed candidate-evaluation allowance or soft CPU-time limit, not a hard wall-clock deadline. CPU arm safety ceiling is one million calls and is reported if reached.',
        stop_rule='Retain the first technical failure and all completed outcomes; do not replace cases, reroll seeds or silently rerun timing.',
        scope='Level 2 architecture search only; BFT quorum, message and commit rules are unchanged.')
    guard(plan)
    save(output / 'plan.json', plan)
    save(output / 'freeze.json', dict(plan_sha256=sha(output / 'plan.json'), time_ns=time.time_ns()))
    print(json.dumps(dict(prepared=True, stage=stage, blocks=len(blocks), episodes=len(runs))), flush=True)


def run(output):
    output = Path(output).resolve()
    if any((output / name).exists() for name in ('started.json', 'terminal.json', 'progress.jsonl', 'runs')):
        raise RuntimeError('Preserve existing native results; campaign already started')
    if any(os.environ.get(key) != '1' for key in ('OMP_NUM_THREADS', 'OPENBLAS_NUM_THREADS', 'MKL_NUM_THREADS')):
        raise RuntimeError('Use run.sh with one numerical thread')
    lock = open('/tmp/abobft_native_timing.lock', 'a')
    fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    plan = verify_plan(output)
    controller = controller_module()
    save(output / 'started.json', dict(time_ns=time.time_ns(), environment=environment(),
        plan_sha256=sha(output / 'plan.json')))
    statuses, failure = [], False
    for assignment in plan['runs']:
        status = dict(assignment=assignment, status='unrun_unknown', path=None, sha256=None, error=None)
        callbacks = []
        if not failure:
            try:
                block = plan['blocks'][assignment['block']]
                public, future = read(block['public_path']), read(block['future_path'])[assignment['workload']]
                initial = architecture.decode(public['base'], architecture.initial_vector(public['base']))
                callback = controller.make_controller(assignment['method'], variant=assignment['variant'],
                    budget=assignment['budget'], cpu_limit_ms=assignment['cpu_limit_ms'], seed=assignment['seed'])
                def recorded(case, installed, observation):
                    value = callback(case, installed, observation)
                    callbacks.append(value)
                    return value
                outcome = observed_service.replay_online(public['base'], initial, future,
                    requests(public, future['offered_ms']), recorded)
                target = output / 'runs' / f"{assignment['index']:05d}.json.gz"
                save(target, dict(assignment=assignment, outcome=outcome))
                status.update(status='completed', path=str(target), sha256=sha(target))
            except Exception as exc:
                failure = True
                target = output / 'runs' / f"{assignment['index']:05d}_partial.json.gz"
                save(target, dict(assignment=assignment, completed_callbacks=callbacks, traceback=traceback.format_exc()))
                status.update(status='technical_failed', path=str(target), sha256=sha(target),
                    error=dict(type=type(exc).__name__, message=str(exc)))
        statuses.append(status)
        with (output / 'progress.jsonl').open('a') as stream:
            stream.write(json.dumps(dict(index=assignment['index'], status=status['status'], error=status['error'])) + '\n')
        if assignment['index'] % 14 == 0 or status['error']:
            print(json.dumps(dict(index=assignment['index'], total=len(plan['runs']), status=status['status'], error=status['error'])), flush=True)
    save(output / 'terminal.json', dict(time_ns=time.time_ns(), all_native_calls_stopped=True,
        scientific_complete=not failure, completed=sum(row['status'] == 'completed' for row in statuses),
        unknown=sum(row['status'] != 'completed' for row in statuses), runs=statuses, source_guard=guard(plan)))
    fcntl.flock(lock, fcntl.LOCK_UN)
    lock.close()
    if failure:
        raise RuntimeError('First technical failure preserved; later runs remain unknown')


def audit_episode(raw, public, future):
    assignment, outcome = raw['assignment'], raw['outcome']
    controller = controller_module()
    expected = controller.configuration(assignment['method'], variant=assignment['variant'],
        budget=assignment['budget'], cpu_limit_ms=assignment['cpu_limit_ms'], seed=assignment['seed'])
    expected_requests = requests(public, future['offered_ms'])
    entries = []
    for serial, journal in enumerate(outcome['controller_decisions']):
        native = journal['result']['native_audit']
        if native['configuration'] != expected or native['invocation_index'] != serial:
            raise RuntimeError('Configuration or invocation changed')
        available = [row for row in expected_requests if row['requested_ms'] <= journal['started_ms']]
        if not available or journal['public_case'] != available[-1]['public_case']:
            raise RuntimeError('Future public telemetry reached the controller')
        entries.append(controller.audit_decision(journal['public_case'], journal['installed_plan'],
            journal['observation'], journal['result']))
    journals = iter(outcome['controller_decisions'])
    clocks = iter(tick for journal in outcome['controller_decisions']
                  for tick in ((0., 0.), (journal['wall_ms'], journal['cpu_ms'])))
    def saved_choice(case, installed, observation):
        journal = next(journals)
        if (case, installed, observation) != (journal['public_case'], journal['installed_plan'], journal['observation']):
            raise RuntimeError('Saved causal continuation changed')
        return deepcopy(journal['result'])
    initial = architecture.decode(public['base'], architecture.initial_vector(public['base']))
    repeated = observed_service.replay_online(public['base'], initial, future, expected_requests,
        saved_choice, clock=lambda: next(clocks))
    if next(journals, None) is not None or next(clocks, None) is not None:
        raise RuntimeError('Saved replay omitted a callback or clock')
    verify_complete_replay(outcome, repeated)
    return dict(index=assignment['index'], valid=all(row['valid'] for row in entries),
        decisions=entries, exact_saved_clock_service_replay=True)


def audit(output):
    output = Path(output).resolve()
    if (output / 'audit.json').exists():
        raise RuntimeError('Preserve original audit')
    plan, terminal = verify_plan(output), read(output / 'terminal.json')
    if not terminal['all_native_calls_stopped']:
        raise RuntimeError('Audit must not overlap native timing')
    rows = []
    for expected, item in zip(plan['runs'], terminal['runs'], strict=True):
        if item['assignment'] != expected:
            raise RuntimeError('Assignment changed')
        if item['status'] != 'completed':
            continue
        if sha(item['path']) != item['sha256']:
            raise RuntimeError('Saved outcome changed')
        raw = read(item['path'])
        if raw['assignment'] != expected:
            raise RuntimeError('Raw assignment changed')
        block = plan['blocks'][expected['block']]
        rows.append(audit_episode(raw, read(block['public_path']), read(block['future_path'])[expected['workload']]))
        if expected['index'] % 28 == 0:
            print(json.dumps(dict(audit_index=expected['index'], valid=rows[-1]['valid'])), flush=True)
    receipt = dict(valid=terminal['scientific_complete'] and len(rows) == len(plan['runs']) and all(row['valid'] for row in rows),
        episodes=len(rows), decisions=sum(len(row['decisions']) for row in rows), runs=rows, source_guard=guard(plan))
    save(output / 'audit.json', receipt)
    if not receipt['valid']:
        raise RuntimeError('Incomplete or invalid audit')


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('action', choices=('prepare', 'run', 'audit', 'freeze_revision'))
    parser.add_argument('--output', required=True)
    parser.add_argument('--stage', choices=tuple(STAGE_SEEDS), default='development')
    parser.add_argument('--replications', type=int, default=1)
    parser.add_argument('--allowances', nargs='+', choices=tuple(ALLOWANCES), default=list(ALLOWANCES))
    parser.add_argument('--revision-freeze')
    parser.add_argument('--development')
    args = parser.parse_args()
    if args.action == 'prepare':
        prepare(args.output, args.stage, args.replications, args.allowances, args.revision_freeze)
    elif args.action == 'freeze_revision':
        freeze_revision(args.development, args.output)
    else:
        globals()[args.action](args.output)
