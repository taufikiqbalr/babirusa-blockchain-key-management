"""Prospective load-response study over the frozen Level 2 service/controller.

Only workload intensity and experiment orchestration are added. Scientific
optimizer, controller, handover, quorum and service sources are unchanged.
"""
from collections import Counter
from concurrent.futures import ProcessPoolExecutor
from copy import deepcopy
from pathlib import Path
import argparse
import fcntl
import itertools
import json
import math
import multiprocessing
import os
import random
import sys
import time
import traceback

from abobft.stage6ad import architecture, simulation
from abobft.common import digest
from controller_study import read, save, sha, requests
from bulk_study import verify_complete_replay
import experiment_study as frozen
import refined_controller
import public_scenarios
import stress_scenarios
import observed_service

HERE = Path(__file__).resolve().parent
PREVIOUS = HERE.parent / 'transition_aware_search_20261122/validation001'
SITES = (8, 16)
LOADS = (.5, 1., 1.5, 2., 3.)
PROFILES = ('balanced', 'hotspot', 'mobile')
REPLICATIONS = 2
DURATION_MS = 48000.
INVOCATIONS = 4
SEED_START = 2031010100
ORDER_SEED = SEED_START - 1
ANALYSIS_SEED = 2026829900
ARMS = {method: dict(method=method, variant='transition')
        for method in ('babirusa', 'greedy', 'matched_local', 'ga', 'pso', 'gwo')}
ARMS['static_initial'] = dict(method='static_initial', variant='static')


def controller_module():
    expected = HERE.parent / 'transition_aware_search_20261122/refinement/refined_controller.py'
    if Path(refined_controller.__file__).resolve() != expected:
        raise RuntimeError('Unexpected validated refined controller path')
    return refined_controller


# Match validation001's explicit refined-controller dispatch. The original
# runner remains byte-identical; its auditing helper reads this same hook.
frozen.controller_module = controller_module


def design():
    blocks, runs = [], []
    for sites, load, profile, replicate in itertools.product(SITES, LOADS, PROFILES, range(REPLICATIONS)):
        index = len(blocks)
        blocks.append(dict(index=index, seed=SEED_START + index, site_count=sites,
            load_multiplier=load, profile=profile, replicate=replicate, duration_ms=DURATION_MS))
    rng = random.Random(ORDER_SEED)
    order = list(range(len(blocks)))
    rng.shuffle(order)
    for index in order:
        methods = list(ARMS)
        rng.shuffle(methods)
        for arm in methods:
            static = arm == 'static_initial'
            runs.append(dict(index=len(runs), block=index, arm=arm, **ARMS[arm],
                workload='ordinary', allowance='none' if static else 'processor_time',
                budget=0 if static else 1000000, cpu_limit_ms=None if static else 80.,
                seed=SEED_START + 100000 + INVOCATIONS * index))
    return blocks, runs


def make_inputs(seed, profile, site_count, load_multiplier, duration_ms=DURATION_MS):
    """Scale every announced source rate before generating actual arrivals.

    The source is the unchanged complete-lifecycle sampler, not a stretched
    clock or an outcome-based workload filter. Full original records are saved.
    """
    if type(load_multiplier) not in (int, float) or not math.isfinite(load_multiplier) or load_multiplier <= 0:
        raise ValueError('Positive finite load multiplier required')
    if duration_ms != DURATION_MS:
        raise ValueError('This study declares a 48-second offered interval')
    base, cases = public_scenarios.public_cases(seed, profile, site_count)
    epochs = tuple(duration_ms * index / INVOCATIONS for index in range(INVOCATIONS))
    for case in [base, *cases]:
        for site in case['sites']:
            site['rate_per_s'] *= float(load_multiplier)
        architecture._case_check(case)
    for index, case in enumerate(cases):
        case['announced_request_ms'] = epochs[index]
    trace = stress_scenarios.duration_trace(base, cases,
        seed + stress_scenarios.FUTURE_SEED_OFFSET, duration_ms)
    simulation.validate_trace(base, trace)
    return dict(base=base, cases=cases, epochs=epochs), {'ordinary': trace}


def seed_audit(blocks, runs):
    pending = {PREVIOUS / 'plan.json'}
    seen, bindings = set(), {}
    while pending:
        path = min(pending).resolve()
        pending.remove(next(item for item in pending if item.resolve() == path))
        if str(path) in bindings:
            continue
        previous = read(path)
        bindings[str(path)] = sha(path)
        seen.update(frozen._seeds(previous))
        pending.update(Path(source) for source in previous.get('sources', {})
            if Path(source).name == 'plan.json' and str(Path(source).resolve()) not in bindings)
        revision = previous.get('revision_freeze')
        if revision and revision.get('development_path'):
            pending.add(Path(revision['development_path']) / 'plan.json')
        for assignment in previous.get('runs', []):
            base = assignment.get('seed')
            if type(base) is int:
                for invocation in range(INVOCATIONS):
                    seen.update((base + invocation, base * 10 + invocation))
        for block in previous.get('blocks', []):
            for kind in ('public', 'future'):
                source = block.get(kind + '_path')
                if source is None:
                    continue
                source = str(Path(source).resolve())
                expected = block[kind + '_sha256']
                if sha(source) != expected:
                    raise RuntimeError('Changed previous seed input: ' + source)
                bindings[source] = expected
                seen.update(frozen._seeds(read(source)))
    public = {row['seed'] for row in blocks}
    future = {seed + stress_scenarios.FUTURE_SEED_OFFSET for seed in public}
    optimizer = {row['seed'] + invocation for row in runs for invocation in range(INVOCATIONS)}
    proposed = public | future | optimizer | {ORDER_SEED, ANALYSIS_SEED}
    if len(optimizer) != len(blocks) * INVOCATIONS or len(proposed) != len(public) + len(future) + len(optimizer) + 2:
        raise RuntimeError('New seed namespaces overlap')
    if proposed & seen:
        raise RuntimeError('Previously declared seed reused: ' + str(sorted(proposed & seen)))
    return dict(valid=True, prior_seed_count=len(seen), prior_bindings=bindings,
        public_seeds=sorted(public), future_seeds=sorted(future),
        optimizer_invocation_seeds=sorted(optimizer), order_seed=ORDER_SEED,
        analysis_seed=ANALYSIS_SEED, collisions=[])


def source_bindings():
    previous = frozen.verify_plan(PREVIOUS)
    sources = dict(previous['sources'])
    # Import/record every scientific dependency of the frozen controller.
    sources.update(frozen.source_bindings())
    for path in sorted(HERE.glob('*.py')) + sorted((HERE / 'tests').glob('*.py')) + sorted((HERE / 'analysis').glob('*.py')):
        sources[str(path)] = sha(path)
    for name in ('run.sh', 'EXPERIMENT_PLAN.md'):
        sources[str(HERE / name)] = sha(HERE / name)
    sources[str(PREVIOUS / 'plan.json')] = sha(PREVIOUS / 'plan.json')
    return sources


def verify_plan(output):
    return frozen.verify_plan(output)


def input_summary(public, future):
    trace = future['ordinary']
    rows = trace['records']
    return dict(offered_records=len(rows), owners=len({row['owner_id'] for row in rows}),
        lifecycle_counts=dict(Counter(row['kind'] for row in rows)),
        offered_ms=trace['offered_ms'], cutoff_ms=trace['cutoff_ms'], horizon_ms=trace['horizon_ms'],
        realized_rate_per_s=len(rows) / (trace['offered_ms'] / 1000.),
        nominal_rate_per_s=sum(site['rate_per_s'] for site in public['base']['sites']),
        four_public_epoch_rates_per_s=[sum(site['rate_per_s'] for site in case['sites']) for case in public['cases']])


def prepare(output):
    output = Path(output).resolve()
    if output.exists():
        raise RuntimeError('Preserve previous experiment directory')
    blocks, runs = design()
    disjoint = seed_audit(blocks, runs)
    sources = source_bindings()
    controller = frozen.controller_module()
    configurations = {str(row['index']): (None if row['arm'] == 'static_initial' else
        controller.configuration(row['method'], variant=row['variant'], budget=row['budget'],
            cpu_limit_ms=row['cpu_limit_ms'], seed=row['seed'])) for row in runs}
    output.mkdir(parents=True, exist_ok=False)
    summaries = []
    for block in blocks:
        public, future = make_inputs(block['seed'], block['profile'], block['site_count'],
            block['load_multiplier'], block['duration_ms'])
        for kind, value in (('public', public), ('future', future)):
            path = output / kind / f"{block['index']:03d}.json.gz"
            save(path, value)
            block[kind + '_path'] = str(path)
            block[kind + '_sha256'] = sha(path)
        summaries.append(dict(block=block['index'], **input_summary(public, future)))
    plan = dict(schema='journal-chart-extension/load-response-study/v1', stage='exploratory_load_response',
        created_ns=time.time_ns(), declared_before_outcomes=True, blocks=blocks, runs=runs,
        sources=sources, configurations=configurations, seed_audit=disjoint,
        environment=frozen.environment(), arms=ARMS, analysis_seed=ANALYSIS_SEED,
        primary_endpoint='Mean all-original global latency capped at 8000 ms; missing outcomes contribute 8000 ms.',
        primary_comparisons='Babirusa versus greedy, matched local search, GA, PSO, GWO and static initial architecture; six two-sided paired sign-flip tests across all 60 independent cases, one Holm family.',
        estimand='Equal weight per independent case, with two replications in each site-count, load-multiplier and public-profile stratum; all seven arms share the exact public inputs and frozen future of each case.',
        statistical_method='99999 paired sign-flip draws and Holm correction across six contrasts. Primary unadjusted 95% intervals use stratified mean standard errors and Welch-Satterthwaite degrees of freedom; 20000 paired stratified percentile bootstrap draws are retained as sensitivity intervals. Per-load means and intervals are descriptive; no per-cell significance search.',
        statistical_assumptions='Paired sign flips require independent case differences and sign-exchangeability under the null, for example symmetry. Stratified t intervals are approximate, with two replications per fixed stratum; percentile-bootstrap sensitivity intervals can underestimate variance at that replication count.',
        sample_size_rationale='Exploratory load-response coverage: six independent cases per site-count/load cell, balanced over three public profiles. Not a prospective power claim or general network-size scaling proof.',
        secondary_endpoints=['All-original capped global p95 latency', 'All-original local/regional capped mean latency',
            'All-original global revocation capped mean and p95 latency', 'Global completion and timely fractions',
            'Global finalizations during the offered 48-second window divided by 48 seconds',
            'Global finalizations through the 58-second cutoff divided by 58 seconds (separate follow-up rate)',
            'Offered records per second', 'Issue-cohort delay and completion in fixed two-second bins',
            'Measured CPU/elapsed selection cost, actual drain, modeled charged handover',
            'Completed architecture changes, unfinished transitions, selected shard/region/committee sizes'],
        timing='Serial randomized native runs, one numerical thread. Entire measured callback elapsed time is charged to ingress; actual drain and modeled handover are charged by unchanged service replay. Process CPU and elapsed wall are recorded separately.',
        static_control='Same decoded initial architecture and frozen future; no controller requests, no selection or reconfiguration cost. Static case is not described as an optimization-budget-matched method.',
        stopping='Four announced requests at 0,12,24,36 seconds; same soft 80-ms controller CPU limit for six adaptive methods, with one-million-call safety ceiling. All original records offered within 48 seconds; completion followed to 58 seconds.',
        stop_rule='Retain first technical failure, all prior outcomes and later unknown assignments; no seed replacement, optimizer retuning or timing reruns based on results.',
        scope='Level 2 optimization only. Frozen family operators, objective, controller, quorum/message/commit rules, simulator and valid architecture cardinalities are unchanged. Synthetic normal-path/availability model, not a deployed Byzantine network.',
        input_summaries=summaries)
    frozen.guard(plan)
    save(output / 'plan.json', plan)
    save(output / 'freeze.json', dict(plan_sha256=sha(output / 'plan.json'), time_ns=time.time_ns()))
    print(json.dumps(dict(prepared=True, blocks=len(blocks), episodes=len(runs),
        min_records=min(row['offered_records'] for row in summaries),
        max_records=max(row['offered_records'] for row in summaries))), flush=True)


def _no_callback(*args):
    raise RuntimeError('Static control must not invoke a selector')


def execute_episode(assignment, public, future, completed_callbacks=None):
    initial = architecture.decode(public['base'], architecture.initial_vector(public['base']))
    callbacks = [] if completed_callbacks is None else completed_callbacks
    if assignment['arm'] == 'static_initial':
        callback, scheduled = _no_callback, []
    else:
        callback = frozen.controller_module().make_controller(assignment['method'], variant=assignment['variant'],
            budget=assignment['budget'], cpu_limit_ms=assignment['cpu_limit_ms'], seed=assignment['seed'])
        scheduled = requests(public, future['offered_ms'])
    def recorded(case, installed, observation):
        value = callback(case, installed, observation)
        callbacks.append(value)
        return value
    start_wall, start_cpu = time.perf_counter(), time.process_time()
    outcome = observed_service.replay_online(public['base'], initial, future, scheduled, recorded)
    runtime = dict(service_wall_ms=1000 * (time.perf_counter() - start_wall),
        service_cpu_ms=1000 * (time.process_time() - start_cpu))
    return dict(assignment=assignment, outcome=outcome, runtime=runtime)


def run(output):
    output = Path(output).resolve()
    if any((output / name).exists() for name in ('started.json', 'terminal.json', 'progress.jsonl', 'runs')):
        raise RuntimeError('Preserve existing native results; campaign already started')
    if any(os.environ.get(key) != '1' for key in ('OMP_NUM_THREADS', 'OPENBLAS_NUM_THREADS', 'MKL_NUM_THREADS')):
        raise RuntimeError('Use run.sh with one numerical thread')
    lock = open('/tmp/abobft_native_timing.lock', 'a')
    fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    plan = verify_plan(output)
    save(output / 'started.json', dict(time_ns=time.time_ns(), environment=frozen.environment(),
        plan_sha256=sha(output / 'plan.json')))
    statuses, failure = [], False
    for assignment in plan['runs']:
        status = dict(assignment=assignment, status='unrun_unknown', path=None, sha256=None, error=None)
        completed_callbacks = []
        if not failure:
            try:
                block = plan['blocks'][assignment['block']]
                public = read(block['public_path'])
                future = read(block['future_path'])[assignment['workload']]
                raw = execute_episode(assignment, public, future, completed_callbacks)
                path = output / 'runs' / f"{assignment['index']:05d}.json.gz"
                save(path, raw)
                status.update(status='completed', path=str(path), sha256=sha(path), runtime=raw['runtime'])
            except Exception as exc:
                failure = True
                path = output / 'runs' / f"{assignment['index']:05d}_partial.json.gz"
                save(path, dict(assignment=assignment, completed_callbacks=completed_callbacks,
                    traceback=traceback.format_exc()))
                status.update(status='technical_failed', path=str(path), sha256=sha(path),
                    error=dict(type=type(exc).__name__, message=str(exc)))
        statuses.append(status)
        with (output / 'progress.jsonl').open('a') as stream:
            stream.write(json.dumps(dict(index=assignment['index'], status=status['status'], error=status['error'])) + '\n')
        if assignment['index'] % 14 == 0 or status['error']:
            print(json.dumps(dict(index=assignment['index'], total=len(plan['runs']), status=status['status'],
                error=status['error'], runtime=status.get('runtime'))), flush=True)
    save(output / 'terminal.json', dict(time_ns=time.time_ns(), all_native_calls_stopped=True,
        scientific_complete=not failure, completed=sum(row['status'] == 'completed' for row in statuses),
        unknown=sum(row['status'] != 'completed' for row in statuses), runs=statuses, source_guard=frozen.guard(plan)))
    fcntl.flock(lock, fcntl.LOCK_UN)
    lock.close()
    if failure:
        raise RuntimeError('First technical failure preserved; later runs remain unknown')


def audit_episode(raw, public, future):
    if raw['assignment']['arm'] != 'static_initial':
        return frozen.audit_episode(raw, public, future)
    outcome = raw['outcome']
    if outcome['controller_decisions'] or outcome['transition_episodes']:
        raise RuntimeError('Static control contains adaptation')
    initial = architecture.decode(public['base'], architecture.initial_vector(public['base']))
    repeated = observed_service.replay_online(public['base'], initial, future, [], _no_callback,
        clock=lambda: (_ for _ in ()).throw(RuntimeError('Unexpected static clock invocation')))
    verify_complete_replay(outcome, repeated)
    if outcome['final_plan'] != initial:
        raise RuntimeError('Static initial plan changed')
    return dict(index=raw['assignment']['index'], valid=True, decisions=[],
        exact_saved_clock_service_replay=True, static_initial_architecture=True)


def _audit_worker(payload):
    expected, item, block = payload
    if item['assignment'] != expected or item['status'] != 'completed':
        raise RuntimeError('Incomplete or changed assignment')
    if sha(item['path']) != item['sha256']:
        raise RuntimeError('Saved outcome changed')
    raw = read(item['path'])
    if raw['assignment'] != expected:
        raise RuntimeError('Raw assignment changed')
    return audit_episode(raw, read(block['public_path']), read(block['future_path'])[expected['workload']])


def audit(output, workers=4):
    output = Path(output).resolve()
    if (output / 'audit.json').exists():
        raise RuntimeError('Preserve original audit')
    plan, terminal = verify_plan(output), read(output / 'terminal.json')
    if not terminal['all_native_calls_stopped']:
        raise RuntimeError('Audit must not overlap native timing')
    if type(workers) is not int or workers < 1:
        raise ValueError('Positive number of isolated audit processes required')
    payloads = []
    for expected, item in zip(plan['runs'], terminal['runs'], strict=True):
        if item['assignment'] != expected:
            raise RuntimeError('Assignment changed')
        if item['status'] == 'completed':
            payloads.append((expected, item, plan['blocks'][expected['block']]))
    rows = []
    with ProcessPoolExecutor(max_workers=workers, mp_context=multiprocessing.get_context('fork')) as executor:
        for row in executor.map(_audit_worker, payloads, chunksize=1):
            rows.append(row)
            if row['index'] % 28 == 0:
                print(json.dumps(dict(audit_index=row['index'], valid=row['valid'], workers=workers)), flush=True)
    receipt = dict(valid=terminal['scientific_complete'] and len(rows) == len(plan['runs']) and all(row['valid'] for row in rows),
        episodes=len(rows), decisions=sum(len(row['decisions']) for row in rows), runs=rows, source_guard=frozen.guard(plan),
        execution=dict(workers=workers, isolated_processes=True, native_timing_complete_before_start=True))
    save(output / 'audit.json', receipt)
    if not receipt['valid']:
        raise RuntimeError('Incomplete or invalid audit')


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('action', choices=('prepare', 'run', 'audit'))
    parser.add_argument('--output', required=True)
    parser.add_argument('--workers', type=int, default=4, help='Isolated processes for post-timing audit only')
    args = parser.parse_args()
    if args.action == 'audit':
        audit(args.output, args.workers)
    else:
        globals()[args.action](args.output)
