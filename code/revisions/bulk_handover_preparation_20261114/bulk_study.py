"""Frozen development comparison of exact bulk transition preparation.

Preparation and all tests precede native timing. Native callbacks run serially.
Audits run only after terminal.json establishes that native timing has stopped.
"""
from copy import deepcopy
from pathlib import Path
import argparse
import itertools
import json
import os
import random
import time
import traceback

from abobft.stage6ad import architecture
import stress_scenarios
from controller_study import FAMILY_HASHES, read, save, sha, requests
import bulk_dispatch

HERE = Path(__file__).resolve().parent
PREVIOUS = HERE.parent / 'paid_architecture_arbitration_20261114'
FAMILY = HERE.parent / 'architecture_neighborhood_20261114'
SEED_START = 2026570001
ORDER_SEED = 2026570000
METHODS = ('babirusa', 'greedy', 'matched_local')
WORKLOADS = ('ordinary', 'boundary_burst')
ARMS = bulk_dispatch.ARMS
OPTIMIZER_SEED_START = SEED_START + 200000
INVOCATIONS_PER_BLOCK = 4
NATIVE_CLOCK = 'native-perf_counter-and-process_time'
REPLAY_CLOCK = 'deterministic-test-fixture'
CLOCK_PATHS = ('deployment.callback_clock', 'controller_decisions[*].callback_clock')


def design():
    """All blocks/order are declared without observing objective or service results."""
    blocks, runs = [], []
    rng = random.Random(ORDER_SEED)
    for duration, sites, profile in itertools.product((12000., 48000.), (8, 16),
                                                      ('balanced', 'hotspot', 'mobile')):
        index = len(blocks)
        seed = SEED_START + index
        blocks.append(dict(index=index, seed=seed, profile=profile, site_count=sites,
                           duration_ms=duration))
        conditions = list(itertools.product(METHODS, ARMS, WORKLOADS))
        rng.shuffle(conditions)
        for method, variant, workload in conditions:
            runs.append(dict(index=len(runs), block=index, seed=OPTIMIZER_SEED_START + INVOCATIONS_PER_BLOCK * index,
                             method=method, variant=variant, **ARMS[variant],
                             workload=workload, budget=256, cpu_limit_ms=80.))
    return blocks, runs


def _seeds(value):
    found = set()
    if isinstance(value, dict):
        for key, item in value.items():
            if type(item) is int and (key == 'seed' or key.endswith('_seed')):
                found.add(item)
            elif key.endswith('_seeds') and isinstance(item, list):
                found.update(seed for seed in item if type(seed) is int)
                found.update(_seeds(item))
            elif isinstance(item, (dict, list)):
                found.update(_seeds(item))
    elif isinstance(value, list):
        for item in value:
            found.update(_seeds(item))
    return found


def seed_audit(previous, blocks, runs):
    """Check all inherited declared, input-master and optimizer-invocation seeds.

    Old sequential campaigns used base*10+epoch; online controllers use
    base+invocation. Both recognized forms are included conservatively for each
    historical assignment. Internal RNG splits are governed by their frozen
    master seed; this registry does not claim every derived RNG state is unique.
    """
    pending = {PREVIOUS / 'development001/plan.json'}
    pending.update(Path(path) for path in previous['sources'] if Path(path).name == 'plan.json')
    declarations, inputs, seen = {}, {}, set()
    while pending:
        path = min(pending); pending.remove(path)
        if str(path) in declarations:
            continue
        historical = read(path)
        declarations[str(path)] = sha(path)
        seen.update(_seeds(historical))
        pending.update(Path(source) for source in historical.get('sources', {})
            if Path(source).name == 'plan.json' and source not in declarations)
        for assignment in historical.get('runs', []):
            base = assignment.get('seed')
            if type(base) is int:
                for invocation in range(INVOCATIONS_PER_BLOCK):
                    seen.update((base + invocation, base * 10 + invocation))
        for block in historical.get('blocks', []):
            for kind in ('public', 'future'):
                source = block.get(kind + '_path')
                if source is None:
                    continue
                wanted = block[kind + '_sha256']
                if source in inputs:
                    if inputs[source] != wanted:
                        raise RuntimeError('Inconsistent prior seed-input binding: ' + source)
                    continue
                if sha(source) != wanted:
                    raise RuntimeError('Changed prior seed input: ' + source)
                inputs[source] = wanted
                seen.update(_seeds(read(source)))
    public = {block['seed'] for block in blocks}
    future = {seed + stress_scenarios.FUTURE_SEED_OFFSET for seed in public}
    optimizer_bases = {run['seed'] for run in runs}
    optimizer = {seed + invocation for seed in optimizer_bases for invocation in range(INVOCATIONS_PER_BLOCK)}
    proposed = public | future | optimizer | {ORDER_SEED}
    if len(optimizer) != len(blocks) * INVOCATIONS_PER_BLOCK:
        raise RuntimeError('Optimizer invocation seeds overlap between public cases')
    if len(proposed) != len(public) + len(future) + len(optimizer) + 1:
        raise RuntimeError('New public/future/optimizer/order seed namespaces overlap')
    collision = sorted(proposed & seen)
    if collision:
        raise RuntimeError('Previously declared public/future/optimizer seed reused: ' + str(collision))
    return dict(valid=True, prior_declarations=declarations, prior_input_sha256=inputs,
        prior_seed_count=len(seen), public_seeds=sorted(public), future_seeds=sorted(future),
        optimizer_bases=sorted(optimizer_bases), optimizer_invocation_seeds=sorted(optimizer),
        invocation_offsets=list(range(INVOCATIONS_PER_BLOCK)), order_seed=ORDER_SEED, collisions=[],
        scope='All recursively inherited plan declarations and actual frozen public/future master seeds; '
              'both prior base+invocation and base*10+epoch conventions checked conservatively.')


def source_paths():
    return sorted(set(HERE.glob('*.py')) | set((HERE / 'tests').rglob('*.py')) |
                  set((HERE / 'analysis').rglob('*.py')) |
                  {HERE / 'run.sh', HERE / 'RESEARCH_PLAN.md', HERE / 'REVIEW_CRITERIA.md'} |
                  ({HERE / 'analysis/archive_equivalence001.json'}
                   if (HERE / 'analysis/archive_equivalence001.json').exists() else set()) |
                  {path for path in (HERE / 'INDEPENDENT_REVIEW.md', HERE / 'INDEPENDENT_REVIEW_RECEIPT.json')
                   if path.exists()} |
                  ({HERE / 'BULK_PREPARATION.md'} if (HERE / 'BULK_PREPARATION.md').exists() else set()))


def verify_archive_equivalence():
    """No fresh campaign may start from incomplete or stale mathematical parity."""
    path = HERE / 'analysis/archive_equivalence001.json'
    receipt = read(path)
    if (receipt.get('schema') != 'bulk-handover/archive-exact-equivalence/v1' or
            receipt.get('valid') is not True or receipt.get('episodes') != 288 or
            receipt.get('callbacks') != 1152 or receipt.get('compared_option_sets') != 2304):
        raise RuntimeError('Complete archived equivalence required before preparation')
    for field in ('exact_full_transition_ledgers_and_digests', 'exact_saved_clock_gates',
                  'objective_and_optimizer_sentinels'):
        if receipt.get(field) is not True:
            raise RuntimeError('Missing archived equivalence assertion: ' + field)
    if receipt.get('native_timing_run') is not False or receipt.get('service_counterfactual_run') is not False:
        raise RuntimeError('Archived equivalence must not rerun native service or optimizers')
    archive = PREVIOUS / 'development001'
    if Path(receipt['archive']).resolve() != archive.resolve():
        raise RuntimeError('Unexpected archived equivalence campaign')
    for field, filename in (('archive_plan_sha256', 'plan.json'),
                            ('archive_terminal_sha256', 'terminal.json'),
                            ('archive_audit_sha256', 'audit.json')):
        if receipt[field] != sha(archive / filename):
            raise RuntimeError('Changed archived equivalence campaign: ' + filename)
    required = {HERE / 'analysis/archive_equivalence.py', HERE / 'tests/test_archive_equivalence.py',
                HERE / 'batch_handover.py', HERE / 'bulk_forecast.py'}
    if set(receipt.get('source_sha256', {})) != {str(path) for path in required}:
        raise RuntimeError('Incomplete archived equivalence source bindings')
    for source, wanted in receipt['source_sha256'].items():
        if sha(source) != wanted:
            raise RuntimeError('Changed archived equivalence source: ' + source)
    return dict(path=str(path), sha256=sha(path), valid=True,
                episodes=288, callbacks=1152, compared_option_sets=2304)


def guard(plan):
    for path, wanted in plan['sources'].items():
        if sha(path) != wanted:
            raise RuntimeError('Changed bound source: ' + path)
    for name, wanted in FAMILY_HASHES.items():
        if sha(FAMILY / name) != wanted:
            raise RuntimeError('Frozen family operator changed: ' + name)
    for block in plan['blocks']:
        for kind in ('public', 'future'):
            if sha(block[kind + '_path']) != block[kind + '_sha256']:
                raise RuntimeError('Changed frozen input')
    for variant, wanted in plan['forecast_bindings'].items():
        if bulk_dispatch.receipt(variant) != wanted:
            raise RuntimeError('Changed exact forecast binding: ' + variant)
    return dict(valid=True, sources=len(plan['sources']), family_operators_byte_identical=True,
                explicit_variant_bindings=True, same_enriched_harness_for_every_arm=True)


def verify_plan(output):
    output = Path(output)
    plan = read(output / 'plan.json')
    if sha(output / 'plan.json') != read(output / 'freeze.json')['plan_sha256']:
        raise RuntimeError('Frozen experiment plan changed')
    guard(plan)
    return plan


def prepare(output):
    output = Path(output).resolve()
    # Fail before creating inputs if preflight does not cover the exact code.
    preflight = read(HERE / 'preflight.json')
    if not preflight['passed']:
        raise RuntimeError('Preflight must pass first')
    equivalence = verify_archive_equivalence()
    import architecture_study as frozen_study
    previous = frozen_study.verify_plan(PREVIOUS / 'development001')
    prior_terminal, prior_audit = (read(PREVIOUS / 'development001' / name)
                                   for name in ('terminal.json', 'audit.json'))
    if not (prior_terminal['scientific_complete'] and prior_terminal['all_native_calls_stopped']
            and prior_terminal['unknown'] == 0 and prior_audit['valid']):
        raise RuntimeError('Prior G experiment must be complete and audited')
    sources = dict(previous['sources'])
    # G's audit repaired a provenance-label assertion outside its original source
    # freeze. Bind the reviewed bridge and its evidence explicitly in this study.
    for source, wanted in prior_audit.get('posthoc_code_sha256', {}).items():
        if sha(source) != wanted:
            raise RuntimeError('Changed prior audit bridge source: ' + source)
        sources[source] = wanted
    for field in ('audit_attempt001', 'first_episode_diagnosis'):
        receipt = prior_audit.get(field)
        if receipt is None or sha(receipt['path']) != receipt['sha256']:
            raise RuntimeError('Missing or changed prior audit bridge evidence: ' + field)
        sources[receipt['path']] = receipt['sha256']
    for path in source_paths():
        if preflight['source_sha256'].get(str(path)) != sha(path):
            raise RuntimeError('Implementation/test changed since preflight: ' + str(path))
        sources[str(path)] = sha(path)
    sources[str(HERE / 'preflight.json')] = sha(HERE / 'preflight.json')
    for name in ('plan.json', 'freeze.json', 'terminal.json', 'audit.json'):
        path = PREVIOUS / 'development001' / name
        sources[str(path)] = sha(path)
    blocks, runs = design()
    disjoint = seed_audit(previous, blocks, runs)
    sources.update(disjoint['prior_declarations'])
    sources.update(disjoint['prior_input_sha256'])
    bindings = {variant: bulk_dispatch.receipt(variant) for variant in ARMS}
    output.mkdir(parents=True, exist_ok=False)
    for block in blocks:
        base, cases, futures, epochs = stress_scenarios.make_inputs(
            block['seed'], block['profile'], block['site_count'], block['duration_ms'])
        public = output / 'public' / f"{block['index']:02d}.json.gz"
        future = output / 'future' / f"{block['index']:02d}.json.gz"
        save(public, dict(base=base, cases=cases, epochs=epochs))
        save(future, futures)
        block.update(public_path=str(public), public_sha256=sha(public),
                     future_path=str(future), future_sha256=sha(future))
    plan = dict(schema='bulk-handover-preparation/development-study/v1', created_ns=time.time_ns(),
        declared_before_outcomes=True, stage='development', sources=sources, blocks=blocks,
        runs=runs, preflight=preflight, seed_audit=disjoint, forecast_bindings=bindings,
        archive_equivalence=equivalence,
        primary_endpoint='All-original global_H8_ms; missing or late outcomes capped at 8000 ms',
        secondary_endpoints=['All-revocation global_H8_ms', 'global timely fraction at 8000 ms',
                            'selection wall and CPU ms', 'actual drain ms', 'actual handover ms',
                            'paid calls and optimizer invocations', 'mode and acceptance provenance'],
        estimand='Mean ordinary/boundary_burst within block, then mean of 12 equally weighted blocks',
        paired_comparisons='Each selector: bulk minus original; all three selector pairs within each arm; '
                           'report all directions and all 12 paired case differences',
        mechanism_endpoints=['Pilot and final transition-preparation wall/CPU time',
            'Full callback wall/CPU time', 'Paid unique architectures and engine invocations',
            'Accepted pilot/engine provenance and installation domain'],
        development_service_target='At least 1% lower all-original global H8 versus the same-selector original G best-pilot controller; '
            'no lower completion/timely fraction or more than 1% higher revocation H8. Report all common-selector '
            'comparisons regardless of outcome; descriptive, not confirmation.',
        engineering_target='At least 20% lower mean pilot-plus-final transition-preparation CPU per episode '
            'versus the same-selector original arm; compare all selectors and native outcomes regardless of direction.',
        inference='Descriptive development only; 12 independent blocks, dependent workload pairs; '
                  'no significance, confirmatory superiority, tuning or promotion claim',
        source_scope='Level 2 common exact bulk transition preparation; G arbitration/search policy, frozen family operators, '
                     'paid objective, F release forecast mathematics, protocol primitive and physical service semantics unchanged',
        cpu_scope='Identical B256 and pilot/search soft CPU80; full selection and gate wall plus '
                  'actual drain/handover charged by the shared enriched event harness',
        timing_scope='Sequential native callbacks, one numerical thread, shared host; '
                     'no concurrent tests, audits, analyses or plots',
        stop_rule='First technical failure preserved, remaining assignments unknown; '
                  'no seed reroll, replacement, continuation or extension after outcome inspection')
    guard(plan)
    save(output / 'plan.json', plan)
    save(output / 'freeze.json', dict(plan_sha256=sha(output / 'plan.json'), time_ns=time.time_ns()))
    print(json.dumps(dict(prepared=True, blocks=len(blocks), episodes=len(runs),
                          plan_sha256=sha(output / 'plan.json'))), flush=True)


def run(output):
    replay_online = bulk_dispatch.harness().replay_online
    output = Path(output)
    if any((output / name).exists() for name in ('started.json', 'progress.jsonl', 'terminal.json', 'runs')):
        raise RuntimeError('Native output already started or contains run artifacts; no reruns or overwrites')
    if any(os.environ.get(name) != '1' for name in ('OMP_NUM_THREADS', 'OPENBLAS_NUM_THREADS', 'MKL_NUM_THREADS')):
        raise RuntimeError('Native runs require one numerical thread through run.sh')
    plan = verify_plan(output)
    save(output / 'started.json', dict(time_ns=time.time_ns(), plan_sha256=sha(output / 'plan.json')))
    statuses, failed = [], False
    for assignment in plan['runs']:
        status = dict(assignment=assignment, status='unrun_unknown', path=None, sha256=None, error=None)
        callbacks = []
        if not failed:
            try:
                block = plan['blocks'][assignment['block']]
                public = read(block['public_path'])
                future = read(block['future_path'])[assignment['workload']]
                initial = architecture.decode(public['base'], architecture.initial_vector(public['base']))
                with bulk_dispatch.context(assignment['variant']) as dispatched:
                    binding = dispatched['receipt']
                    controller = dispatched['controller'].make_controller(assignment['method'], assignment['forecast'], assignment['policy'],
                        budget=assignment['budget'], cpu_limit_ms=assignment['cpu_limit_ms'], seed=assignment['seed'])
                    def recorded(case, installed, observation):
                        result = controller(case, installed, observation)
                        callbacks.append(result)
                        return result
                    outcome = replay_online(public['base'], initial, future,
                        requests(public, future['offered_ms']), recorded)
                path = output / 'runs' / f"{assignment['index']:03d}.json.gz"
                save(path, dict(assignment=assignment, forecast_binding=binding, outcome=outcome))
                status.update(status='completed', path=str(path), sha256=sha(path))
            except Exception as exc:
                failed = True
                path = output / 'runs' / f"{assignment['index']:03d}_partial.json.gz"
                save(path, dict(assignment=assignment, completed_callbacks=callbacks,
                                traceback=traceback.format_exc()))
                status.update(status='technical_failed', path=str(path), sha256=sha(path),
                              error=dict(type=type(exc).__name__, message=str(exc)))
        statuses.append(status)
        with (output / 'progress.jsonl').open('a') as stream:
            stream.write(json.dumps(dict(index=assignment['index'], status=status['status'], error=status['error'])) + '\n')
        if assignment['index'] % 6 == 0 or status['error']:
            print(json.dumps(dict(index=assignment['index'], status=status['status'], error=status['error'])), flush=True)
    save(output / 'terminal.json', dict(all_native_calls_stopped=True, scientific_complete=not failed,
        completed=sum(s['status'] == 'completed' for s in statuses),
        unknown=sum(s['status'] != 'completed' for s in statuses), runs=statuses,
        source_guard=guard(plan), time_ns=time.time_ns()))
    if failed:
        raise RuntimeError('Native failure retained; later assignments unknown')


def verify_complete_replay(saved, repeated):
    """Require the entire outcome to match except two declared clock labels.

    Label values are verified before normalization in a detached copy. No
    arbitrary metadata, timing, journal, physical result or extra key is omitted.
    """
    if (saved.get('deployment', {}).get('callback_clock') != NATIVE_CLOCK or
            repeated.get('deployment', {}).get('callback_clock') != REPLAY_CLOCK):
        raise RuntimeError('Unexpected deployment clock provenance')
    left, right = saved.get('controller_decisions'), repeated.get('controller_decisions')
    if not isinstance(left, list) or not isinstance(right, list) or len(left) != len(right):
        raise RuntimeError('Saved service replay changed controller journal count')
    normalized = deepcopy(repeated)
    normalized['deployment']['callback_clock'] = NATIVE_CLOCK
    for original, journal in zip(left, normalized['controller_decisions']):
        if original.get('callback_clock') != NATIVE_CLOCK or journal.get('callback_clock') != REPLAY_CLOCK:
            raise RuntimeError('Unexpected controller clock provenance')
        journal['callback_clock'] = NATIVE_CLOCK
    if normalized != saved:
        changed = sorted(key for key in set(saved) | set(normalized) if saved.get(key) != normalized.get(key))
        raise RuntimeError('Saved service replay changed complete outcome fields: ' + ', '.join(changed))


def audit_episode(raw, public, future, *, paid_auditor=None, replay=None):
    """Recompute all paid diagnostics and event paths with the original binding/clocks."""
    if replay is None:
        replay = bulk_dispatch.harness().replay_online
    assignment, outcome = raw['assignment'], raw['outcome']
    if (assignment.get('variant') not in ARMS or
            {key: assignment.get(key) for key in ('forecast', 'policy')} != ARMS[assignment['variant']]):
        raise RuntimeError('Raw assignment does not match declared controller arm')
    with bulk_dispatch.context(assignment['variant']) as dispatched:
        binding = dispatched['receipt']
        if paid_auditor is None:
            paid_auditor = dispatched['controller'].audit_decision
        if raw['forecast_binding'] != binding:
            raise RuntimeError('Raw outcome forecast binding changed')
        expected_configuration = dispatched['controller'].configuration(
            assignment['method'], assignment['forecast'], assignment['policy'],
            budget=assignment['budget'], cpu_limit_ms=assignment['cpu_limit_ms'], seed=assignment['seed'])
        expected_requests = requests(public, future['offered_ms'])
        for serial, journal in enumerate(outcome['controller_decisions']):
            native = journal['result']['native_audit']
            if native['configuration'] != expected_configuration or native['invocation_index'] != serial:
                raise RuntimeError('Saved callback configuration/invocation differs from frozen assignment')
            if serial >= len(expected_requests):
                raise RuntimeError('Unexpected additional controller invocation')
            expected_request = expected_requests[serial]
            if (journal['epoch'], journal['requested_ms'], journal['next_boundary_ms']) != (
                    expected_request['epoch'], expected_request['requested_ms'], expected_request['next_boundary_ms']):
                raise RuntimeError('Saved callback request differs from frozen public epoch')
            available = [row for row in expected_requests if row['requested_ms'] <= journal['started_ms']]
            if not available or journal['public_case'] != available[-1]['public_case']:
                raise RuntimeError('Saved callback uses an unannounced public case')
        entries = [paid_auditor(j['public_case'], j['installed_plan'], j['observation'], j['result'])
                   for j in outcome['controller_decisions']]
        journals = iter(outcome['controller_decisions'])
        clocks = iter(tick for j in outcome['controller_decisions']
                      for tick in ((0., 0.), (j['wall_ms'], j['cpu_ms'])))
        def saved_choice(case, installed, observation):
            journal = next(journals)
            if (case, installed, observation) != (journal['public_case'], journal['installed_plan'], journal['observation']):
                raise RuntimeError('Saved causal continuation changed')
            return deepcopy(journal['result'])
        initial = architecture.decode(public['base'], architecture.initial_vector(public['base']))
        repeated = replay(public['base'], initial, future, requests(public, future['offered_ms']),
                          saved_choice, clock=lambda: next(clocks))
        if next(journals, None) is not None or next(clocks, None) is not None:
            raise RuntimeError('Saved replay omitted a callback or clock sample')
        verify_complete_replay(outcome, repeated)
    return dict(index=assignment['index'], variant=assignment['variant'], forecast_binding=binding,
                decisions=entries, valid=all(entry['valid'] for entry in entries),
                exact_saved_clock_service_replay=True, all_other_outcome_fields_exact=True,
                clock_provenance_normalization=dict(paths=list(CLOCK_PATHS),
                    saved_value=NATIVE_CLOCK, replay_value=REPLAY_CLOCK, declared_before_outcomes=True))


def audit(output):
    output = Path(output)
    if (output / 'audit.json').exists():
        raise RuntimeError('Audit output already exists; preserve the original receipt')
    plan = verify_plan(output)
    terminal = read(output / 'terminal.json')
    if not terminal['all_native_calls_stopped']:
        raise RuntimeError('Native timing must finish first')
    if len(terminal['runs']) != len(plan['runs']):
        raise RuntimeError('Terminal assignment count changed')
    audits = []
    for index, item in enumerate(terminal['runs']):
        if item['assignment'] != plan['runs'][index]:
            raise RuntimeError('Terminal assignment changed')
        if item['status'] != 'completed':
            continue
        if sha(item['path']) != item['sha256']:
            raise RuntimeError('Raw outcome changed')
        raw = read(item['path'])
        if raw['assignment'] != item['assignment']:
            raise RuntimeError('Raw assignment changed')
        block = plan['blocks'][item['assignment']['block']]
        public = read(block['public_path'])
        future = read(block['future_path'])[item['assignment']['workload']]
        audits.append(audit_episode(raw, public, future))
        if item['assignment']['index'] % 24 == 0:
            print(json.dumps(dict(audit_index=item['assignment']['index'], valid=audits[-1]['valid'])), flush=True)
    receipt = dict(valid=terminal['scientific_complete'] and len(audits) == len(plan['runs'])
                   and all(entry['valid'] for entry in audits),
                   episodes=len(audits), decisions=sum(len(a['decisions']) for a in audits),
                   runs=audits, source_guard=guard(plan), time_ns=time.time_ns())
    save(output / 'audit.json', receipt)
    if not receipt['valid']:
        raise RuntimeError('Audit not complete')


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('action', choices=('prepare', 'run', 'audit'))
    parser.add_argument('--output', required=True)
    args = parser.parse_args()
    globals()[args.action](args.output)
