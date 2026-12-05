"""Prospectively fixed sequential cooperation, diagnostic development and fresh validation."""
from concurrent.futures import ProcessPoolExecutor
from copy import deepcopy
import argparse
import fcntl
import itertools
import json
import multiprocessing
import os
from pathlib import Path
import random
import time
import traceback

from abobft.common import digest
from abobft.stage6ad import architecture, model
from abobft.stage6ak import adapter, service_model
import bulk_forecast as forecast
import engine_adapter
import extended_workload
import experiment_study as prior
import observed_service
import refined_objective as objective
import service_extension as service
import service_report
import snapshot_benchmark as snapshot
import stress_scenarios

HERE = Path(__file__).resolve().parent
REVISION = HERE.parent
ROOT = REVISION.parents[1]
STAGE_SEEDS = {'development': 2211010100, 'validation': 2231010100, 'stress': 2251010100}
SMOKE_SEEDS = dict(public_seed=2210910100, snapshot_seed=2210910200, service_seed=2210910300,long_public_seed=2210910400,long_service_seed=2210910500)
DEVELOPMENT_EVIDENCE = ('plan.json','terminal.json','audit.json','metrics.csv','metrics_receipt.json')
ALLOWANCES = {'evaluation': dict(budget=256, cpu_limit_ms=None),
              'processor_time': dict(budget=1000000, cpu_limit_ms=80.)}
read, save, sha, require = snapshot.read, snapshot.save, snapshot.sha, snapshot.require
prior.controller_module = lambda: engine_adapter.controller
snapshot.controller = engine_adapter.controller


def verify_selection_campaign(row, development, frozen_evidence=None):
    """Bind a decision to this exact campaign, not another intact experiment."""
    development = Path(development).resolve()
    require(row.get('schema')=='coherent-cooperation/development-selection/v1' and
            row.get('stage')=='development', 'Unknown development selection')
    current = {name:sha(development/name) for name in DEVELOPMENT_EVIDENCE}
    for name, expected in current.items():
        path = str((development/name).resolve())
        require(row['evidence'].get(path)==expected,
                'Selection is not associated with requested development evidence: '+path)
    if frozen_evidence is not None:
        require(frozen_evidence==current, 'Frozen development evidence is incomplete or changed')
    for path, expected in row['evidence'].items():
        require(Path(path).resolve().is_relative_to(development),
                'Selection evidence lies outside requested development campaign: '+path)
        require(sha(path)==expected, 'Selection evidence changed: '+path)
    plan, terminal, audit, metrics = (read(development/name) for name in
        ('plan.json','terminal.json','audit.json','metrics_receipt.json'))
    require(plan['stage']=='development' and terminal['scientific_complete'] and audit['valid'] and metrics['valid'],
            'Complete audited development metrics required')
    require(audit['plan_sha256']==current['plan.json'] and audit['terminal_sha256']==current['terminal.json'] and
            metrics['sha256']==current['metrics.csv'] and metrics['audit_sha256']==current['audit.json'],
            'Development audit and metrics receipts do not match requested campaign')
    return current


def stage_methods(stage, selection=None, revision=None):
    if stage == 'development':
        require(selection is None and revision is None, 'Development has no selection input')
        return ('coherent_stable','coherent_simultaneous','coherent_sequential',
                'coherent_local_control','matched_local'), None
    require(stage in ('validation','stress') and selection is not None and revision is not None,
            'Validation requires audited development and fixed-source receipt')
    row = read(selection)
    require(row['schema']=='coherent-cooperation/development-selection/v1' and row['stage']=='development',
            'Unknown progression record')
    chosen = row['selected_method']
    require(chosen == 'coherent_sequential' and row['prospectively_fixed_candidate'],
            'Validation candidate was declared before development outcomes')
    require(revision['selection_sha256']==sha(selection), 'Frozen progression mismatch')
    require(revision['selection_path']==str(Path(selection).resolve()), 'Frozen progression path mismatch')
    verify_selection_campaign(row, revision['development_path'], revision['development_evidence'])
    methods=(chosen,'coherent_stable','matched_local','greedy','ga','pso','gwo','coherent_local_control') if stage=='validation' else (chosen,'coherent_stable','matched_local')
    return methods, dict(path=str(Path(selection).resolve()), sha256=sha(selection), record=row)


def analysis_plan(stage, methods):
    comparisons=[]
    focal='coherent_sequential'
    if stage=='validation':
        for comparator in methods[1:]:
            attribution=comparator=='coherent_local_control'
            comparisons.append(dict(task='service', allowance='processor_time', comparator=comparator,
                metric='global_mean_ms', higher_is_better=False,
                family='attribution_service' if attribution else
                    'primary_service' if comparator in ('coherent_stable','matched_local') else 'secondary_service'))
            for allowance in ALLOWANCES:
                comparisons.append(dict(task='snapshot', allowance=allowance, comparator=comparator,
                    metric='within_budget_reduction_pct', higher_is_better=True,
                    family='attribution_search' if attribution else 'secondary_search'))
    if stage=='stress':
        comparisons=[dict(task='service',allowance='processor_time',comparator=m,metric='global_mean_ms',higher_is_better=False,family='descriptive_stress') for m in methods if m!=focal]
    return dict(focal_method=focal, comparisons=comparisons, alpha=.05, permutation_draws=99999,
        confirmatory=stage=='validation', selection_rule=None,
        external_selection_rule='Sequential coherent cooperation was fixed before development; development never chooses or tunes the validation candidate.',
        correction='Holm: primary_service2, secondary_service4, secondary_search12, attribution_service1, attribution_search2.',
        correction_scope='Family-wise control within each declared family, not jointly across all families',
        sign_flip_assumption='Independent case-level paired differences with sign symmetry or method-label exchangeability under the null; pairing alone is insufficient',
        development_descriptive=stage!='validation', unit='independent generated case; paired methods',
        practical_effects=dict(global_latency_relative_reduction_pct=1.,search_improvement_pp=.5),
        method_labels={'coherent_stable':'Previous Babirusa','coherent_simultaneous':'Simultaneous coherent cooperation',
            'coherent_sequential':'Sequential coherent cooperation','coherent_local_control':'Sequential local continuation',
            'matched_local':'Matched local search','greedy':'Greedy','ga':'GA','pso':'PSO','gwo':'GWO'},
        uncertainty='Case-paired stratified t intervals are pointwise; bounded sample, not powered to guarantee detection of a 1% service effect.')


def design(stage, methods):
    require(stage in STAGE_SEEDS, 'Unknown study stage')
    seed = STAGE_SEEDS[stage]
    blocks = []
    loads = (4.,) if stage=='stress' else (1.,2.)
    for sites, profile, load, replicate in itertools.product(
            (8,16),('balanced','hotspot','mobile'),loads,range(4 if stage=='validation' else 2)):
        index=len(blocks)
        blocks.append(dict(index=index,seed=seed+index,site_count=sites,profile=profile,
            load_multiplier=load,replicate=replicate,duration_ms=120000. if stage=='stress' else 48000.))
    rng=random.Random(seed-1)
    order=list(range(len(blocks)));rng.shuffle(order)
    runs=[]
    for index in order:
        settings=[('service','processor_time')] if stage=='stress' else [
            ('snapshot','evaluation'),('snapshot','processor_time'),('service','processor_time')]
        jobs=[(task,method,allowance) for method in methods for task,allowance in settings]
        rng.shuffle(jobs)
        for task,method,allowance in jobs:
            runs.append(dict(index=len(runs),block=index,case=index,task=task,method=method,arm=method,
                variant='transition',workload='ordinary',allowance=allowance,**ALLOWANCES[allowance],
                seed=seed+(100000 if task=='service' else 200000)+4*index))
    return blocks,runs


def seed_audit(blocks, runs, stage, development=None):
    """Audit all declared nearby campaigns and recursively bound old inputs."""
    pending = set()
    for directory in (ROOT/'revisions/transition_aware_search_20261122',
                      ROOT/'revisions/journal_chart_extension_20261122', ROOT/'revisions/nature_actions_20261124', ROOT/'revisions/family_cooperation_20261124', ROOT/'revisions/family_relinking_20261124', REVISION):
        pending.update(path for path in directory.rglob('plan.json')
            if not any(part.startswith('reproduction') for part in path.parts))
    if development:
        pending.add(Path(development)/'plan.json')
    smoke = REVISION/'review'/'smoke_receipt.json'
    require(smoke.exists() and read(smoke)['valid'], 'Successful dedicated scientific smoke required')
    pending.add(smoke)
    seen, bindings = set(), {}
    while pending:
        path = pending.pop().resolve()
        if str(path) in bindings or not path.exists():
            continue
        old = read(path)
        bindings[str(path)] = sha(path)
        seen.update(prior._seeds(old))
        seen.update(value for value in old.get('seed_audit',{}).get('proposed',[]) if type(value) is int)
        for run in old.get('runs', []):
            if type(run.get('seed')) is int:
                for invocation in range(4):
                    seen.update((run['seed']+invocation, run['seed']*10+invocation))
        for block in old.get('blocks', []):
            for kind in ('public', 'future'):
                source = block.get(kind+'_path')
                if source:
                    require(sha(source) == block[kind+'_sha256'], 'Changed previous input')
                    bindings[str(Path(source).resolve())] = sha(source)
                    seen.update(prior._seeds(read(source)))
        pending.update(Path(p) for p in old.get('sources', {}) if Path(p).name == 'plan.json')
        freeze = old.get('revision_freeze') or {}
        if freeze.get('development_path'):
            pending.add(Path(freeze['development_path'])/'plan.json')
    public = {block['seed'] for block in blocks}
    future = {seed+stress_scenarios.FUTURE_SEED_OFFSET for seed in public}
    services = {run['seed']+i for run in runs if run['task']=='service' for i in range(4)}
    searches = {run['seed'] for run in runs if run['task']=='snapshot'}
    auxiliary = {STAGE_SEEDS[stage]-1, STAGE_SEEDS[stage]+950000}
    proposed = public|future|services|searches|auxiliary
    require(len(proposed) == len(public)+len(future)+len(services)+len(searches)+2,
            'New study seed namespaces overlap')
    require(not proposed&seen, 'Previously declared seeds reused: '+str(sorted(proposed&seen)))
    return dict(valid=True, proposed=sorted(proposed), previous_seed_count=len(seen),
                prior_bindings=bindings, collisions=[])


def make_fixture(public, future):
    """Use the public initial state of exactly this service case; future is detached."""
    start_cpu, start_wall = time.process_time(), time.perf_counter()
    initial = architecture.decode(public['base'], architecture.initial_vector(public['base']))
    captured = {}
    def capture(case, installed, observation):
        captured.update(case=case, installed=installed, observation=observation)
        raise snapshot._Captured()
    try:
        observed_service.replay_online(public['base'], initial, future,
            prior.requests(public, 48000.), capture)
    except snapshot._Captured:
        pass
    require(captured and captured['observation']['now_ms']==0, 'Missing initial observation')
    case, installed, obs = (captured[key] for key in ('case', 'installed', 'observation'))
    require(obs['horizon_ms']==12000. and obs['observed_ingress']['total']==0,
            'Invalid initial public horizon/ingress')
    require(not obs['network_inflight_packets'] and not obs['buffered_originals'], 'Initial pending service')
    with adapter.context(service_model.configuration()):
        evaluation = model.evaluate(case, installed)
    require(evaluation['feasible'], 'Infeasible initial reference')
    prepared = forecast.prepare(case, dict(plan=deepcopy(installed), feasible=True,
        error=None, evaluation_result=evaluation), obs, kind='causal')
    context = objective.prepare(case, prepared, 0.)
    require(context['remaining_drain_ms']==context['retain_pause_ms']==context['switch_base_pause_ms']==0.,
            'Initial context is not empty')
    fixture = dict(schema='coherent-cooperation/fixed-snapshot-input/v1', case=case, installed=installed,
        initial_vector=architecture.encode(case, installed), observation=obs, prepared_forecast=prepared,
        snapshot=context, setup_reference_evaluations=1, forecast_reference_score_not_supplied_to_search=True,
        setup_cpu_ms=1000*(time.process_time()-start_cpu), setup_wall_ms=1000*(time.perf_counter()-start_wall),
        detached_future_passed_to_engine=False, service_outcomes=None)
    fixture['objective_context_digest'] = digest(dict(case=case, installed=installed,
                                                     prepared=prepared, snapshot=context))
    return fixture


def sources():
    result = prior.source_bindings()
    for directory in (REVISION, HERE, REVISION/'engine', REVISION/'tests', REVISION/'analysis'):
        for pattern in ('*.py', '*.md', '*.sh'):
            for path in directory.glob(pattern):
                result[str(path.resolve())] = sha(path)
    return result


def guard(output):
    output = Path(output).resolve()
    plan = prior.verify_plan(output)
    for block in plan['blocks']:
        if 'snapshot_path' in block:
            require(sha(block['snapshot_path'])==block['snapshot_sha256'], 'Snapshot fixture changed')
    for path, expected in plan['seed_audit']['prior_bindings'].items():
        require(sha(path)==expected, 'Previous seed evidence changed: '+path)
    selection=plan.get('selection_record')
    if selection:
        require(sha(selection['path'])==selection['sha256'],'Development selection changed')
        for path,expected in selection['record']['evidence'].items():
            require(sha(path)==expected,'Development selection evidence changed')
    return plan


def prepare(output, stage, revision_freeze=None, selection=None):
    output = Path(output).resolve()
    require(not output.exists(), 'Preserve every prior campaign')
    revision = None
    if stage in ('validation','stress'):
        require(revision_freeze is not None, 'Validation requires completed development and revision freeze')
        revision = read(revision_freeze)
        require(revision['schema']=='coherent-cooperation/revision-freeze/v1', 'Unknown revision freeze')
        for path, expected in revision['sources'].items():
            require(sha(path)==expected, 'Frozen post-development source changed: '+path)
        for name, expected in revision['development_evidence'].items():
            require(sha(Path(revision['development_path'])/name)==expected, 'Development evidence changed')
    methods, selection_record = stage_methods(stage, selection, revision)
    blocks, runs = design(stage, methods)
    disjoint = seed_audit(blocks, runs, stage, revision['development_path'] if revision else None)
    output.mkdir(parents=True)
    for block in blocks:
        make_inputs=extended_workload.make_inputs if stage=='stress' else service.make_inputs
        public,futures=make_inputs(block['seed'],block['profile'],block['site_count'],
                                  block['load_multiplier'],block['duration_ms'])
        values=[('public',public),('future',futures)]
        if stage!='stress':
            fixture=make_fixture(public,futures['ordinary'])
            values.append(('snapshot',fixture))
            block['objective_context_digest']=fixture['objective_context_digest']
        for kind,value in values:
            path=output/kind/f"{block['index']:03d}.json.gz"
            save(path,value)
            block[kind+'_path'],block[kind+'_sha256']=str(path),sha(path)
        block['input_summary']=service.input_summary(public,futures)
    plan = dict(schema='coherent-cooperation/paired-study/v1', stage=stage, created_ns=time.time_ns(),
        declared_before_outcomes=True, blocks=blocks, cases=deepcopy(blocks), runs=runs,
        methods=methods, arms={method:dict(method=method,variant='transition') for method in methods},
        selection_record=selection_record, analysis_plan=analysis_plan(stage, methods),
        sources=sources(), seed_audit=disjoint, environment=prior.environment(),
        analysis_seed=STAGE_SEEDS[stage]+950000, revision_freeze=revision,
        primary_endpoint='All-original global latency capped at 8000ms; missing completions count as 8000ms.',
        primary_tests=['Sequential coherent versus previous Babirusa service global latency under 80ms controller CPU',
            'Sequential coherent versus matched-local service global latency under 80ms controller CPU'],
        primary_correction='One Holm family of two two-sided paired case tests; validation only.',
        secondary_tests='Search-quality versus six comparators by two stopping conditions: Holm12. Service versus greedy/GA/PSO/GWO: Holm4. Sequential-local continuation attribution: separate service1/search2 Holm families. Other endpoints descriptive.',
        practical_effect_targets=dict(service_global_reduction_pct=1.,
                                      search_improvement_difference_percentage_points=.5),
        timing='Serial randomized jobs, one numerical thread; soft limits between complete calls. Service charges full callback elapsed time, actual drain and modeled handover. Snapshot preparation is excluded from engine CPU and recorded separately.',
        snapshot='Same case-specific initial installed plan, public observation, empty queues, full search domain, 12s horizon and zero selection-time offset; each engine freshly pays incumbent.',
        stopping=('Stress: 120s offers plus 10s followup, four decisions at 0/30/60/90s, 80ms common controller CPU.' if stage=='stress' else 'Snapshot256 evaluations or80ms optimizerCPU; service4 epochs at0/12/24/36s,48s offers plus10s followup and80ms common controllerCPU.'),
        scope='One isolated engine revision. Objective/controller/repair/service/quorum rules unchanged; synthetic Level2 architecture optimization. Snapshot improvement is not service improvement.',
        uncertainty='24 diagnostic development, 48 fresh validation regardless of development effect direction, and 12 descriptive long-duration/high-load cases. Bounded samples, no prospective power guarantee; preserve mixed results.',
        resume='Completed immutable per-job journals may be resumed; attempted incomplete or failed native jobs are never rerun or replaced.')
    save(output/'plan.json', plan)
    save(output/'freeze.json', dict(plan_sha256=sha(output/'plan.json'), time_ns=time.time_ns()))
    guard(output)
    print(json.dumps(dict(prepared=True, stage=stage, cases=len(blocks), jobs=len(runs))), flush=True)


def freeze_revision(development, target, selection):
    development = Path(development).resolve()
    plan = guard(development)
    terminal, audit = read(development/'terminal.json'), read(development/'audit.json')
    require(plan['stage']=='development' and terminal['scientific_complete'] and audit['valid'],
            'Complete audited development required before validation')
    require(selection is not None,'Audited development selection required')
    row=read(selection)
    require(row['selected_method']=='coherent_sequential' and row['prospectively_fixed_candidate'],'Unexpected prospectively fixed candidate')
    evidence=verify_selection_campaign(row,development)
    frozen=sources()
    for path in (REVISION/'analysis').glob('*.py'):
        frozen[str(path.resolve())]=sha(path)
    save(target, dict(schema='coherent-cooperation/revision-freeze/v1', time_ns=time.time_ns(),
        sources=frozen, development_path=str(development),selection_sha256=sha(selection),
        selection_path=str(Path(selection).resolve()),
        development_evidence=evidence,
        statement='Candidate fixed before development; same engine and analysis re-bound to audited development before fresh validation generation. No outcome-directed tuning or candidate selection.'))


def statuses(output, plan):
    rows = []
    for assignment in plan['runs']:
        path = output/'status'/f"{assignment['index']:05d}.json"
        if path.exists():
            row = read(path)
            require(row['assignment']==assignment and sha(row['path'])==row['sha256'], 'Changed completed job')
        else:
            row = dict(assignment=assignment, status='unrun_unknown', path=None, sha256=None)
        rows.append(row)
    return rows


def run(output, max_runs=None):
    output = Path(output).resolve()
    require(all(os.environ.get(key)=='1' for key in ('OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS')),
            'Use run.sh with one numerical thread')
    with open('/tmp/abobft_native_timing.lock','a') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX|fcntl.LOCK_NB)
        plan = guard(output)
        require(not (output/'terminal.json').exists(), 'Preserve terminal campaign; no timing reruns')
        if not (output/'started.json').exists():
            save(output/'started.json', dict(time_ns=time.time_ns(), plan_sha256=sha(output/'plan.json'),
                                           environment=prior.environment()))
        completed_now = 0
        for status in statuses(output, plan):
            assignment = status['assignment']
            if status['status']=='completed':
                continue
            attempt = output/'attempts'/f"{assignment['index']:05d}.json"
            require(not attempt.exists(), 'Interrupted native attempt cannot be rerun; preserve unknown outcome')
            if max_runs is not None and completed_now >= max_runs:
                break
            save(attempt, dict(assignment=assignment, time_ns=time.time_ns()))
            callbacks = []
            try:
                block = plan['blocks'][assignment['block']]
                if assignment['task']=='snapshot':
                    raw = snapshot.invoke(read(block['snapshot_path']), assignment)
                else:
                    raw = service.execute_episode(assignment, read(block['public_path']),
                        read(block['future_path'])['ordinary'], callbacks)
                path = output/'runs'/f"{assignment['index']:05d}.json.gz"
                save(path, raw)
                status.update(status='completed', path=str(path), sha256=sha(path))
            except BaseException:
                path = output/'runs'/f"{assignment['index']:05d}_partial.json.gz"
                save(path, dict(assignment=assignment, completed_callbacks=callbacks, traceback=traceback.format_exc()))
                status.update(status='technical_failed', path=str(path), sha256=sha(path))
                save(output/'status'/f"{assignment['index']:05d}.json", status)
                save(output/'terminal.json', dict(scientific_complete=False, all_native_calls_stopped=True,
                    time_ns=time.time_ns(), runs=statuses(output, plan), source_guard=prior.guard(plan)))
                raise
            save(output/'status'/f"{assignment['index']:05d}.json", status)
            completed_now += 1
            print(json.dumps(dict(index=assignment['index'], task=assignment['task'], method=assignment['method'],
                status=status['status'], path=status['path'], sha256=status['sha256'])), flush=True)
        guard(output)
        all_status = statuses(output, plan)
        complete = all(row['status']=='completed' for row in all_status)
        receipt = dict(time_ns=time.time_ns(), scientific_complete=complete, all_native_calls_stopped=True,
            completed=sum(row['status']=='completed' for row in all_status), runs=all_status,
            source_guard=prior.guard(plan))
        target = output/'terminal.json' if complete else output/'checkpoints'/f"{time.time_ns()}.json"
        save(target, receipt)
        print(json.dumps(dict(stopped=True, complete=complete, completed=receipt['completed'], total=len(all_status))),flush=True)


def _audit_worker(payload):
    assignment, status, block = payload
    require(assignment==status['assignment'] and status['status']=='completed', 'Incomplete assignment')
    require(sha(status['path'])==status['sha256'], 'Changed native result')
    raw = read(status['path'])
    require(raw['assignment']==assignment, 'Native assignment changed')
    if assignment['task']=='snapshot':
        receipt = snapshot.audit_one(raw, read(block['snapshot_path']))
    else:
        receipt = prior.audit_episode(raw, read(block['public_path']), read(block['future_path'])['ordinary'])
    return dict(receipt, task=assignment['task'], block=assignment['block'], method=assignment['method'])


def audit(output, workers=4):
    output = Path(output).resolve()
    require(not (output/'audit.json').exists(), 'Preserve previous audit')
    with open('/tmp/abobft_native_timing.lock','a') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX|fcntl.LOCK_NB)
        plan, terminal = guard(output), read(output/'terminal.json')
        require(terminal['scientific_complete'] and terminal['all_native_calls_stopped'], 'Incomplete native campaign')
        payloads = [(a,s,plan['blocks'][a['block']]) for a,s in zip(plan['runs'],terminal['runs'],strict=True)]
        rows = []
        with ProcessPoolExecutor(max_workers=workers,mp_context=multiprocessing.get_context('fork')) as pool:
            for row in pool.map(_audit_worker,payloads,chunksize=1):
                rows.append(row)
                if len(rows)%21==0:
                    print(json.dumps(dict(audited=len(rows), total=len(payloads))),flush=True)
        for block in plan['blocks']:
            subset = [r for r in rows if r['task']=='snapshot' and r['block']==block['index']]
            if plan['stage']!='stress':
                require(len(subset)==2*len(plan['methods']) and len({r['incumbent_score'] for r in subset})==1,
                        'Missing searches or unequal common-snapshot incumbent')
            else:
                require(not subset,'Stress study unexpectedly contains snapshots')
        receipt = dict(valid=len(rows)==len(plan['runs']) and all(r['valid'] for r in rows),
            cases=len(plan['blocks']), jobs=len(rows), runs=rows, exact_cross_method_incumbent_equality=True,
            source_guard=prior.guard(plan), plan_sha256=sha(output/'plan.json'),terminal_sha256=sha(output/'terminal.json'))
        guard(output)
        save(output/'audit.json', receipt)
        require(receipt['valid'], 'Incomplete audit')


def metrics(output):
    """Export raw-case metrics using the existing audited service definitions."""
    output = Path(output).resolve()
    plan, terminal, receipt = guard(output), read(output/'terminal.json'), read(output/'audit.json')
    require(receipt['valid'] and receipt['plan_sha256']==sha(output/'plan.json') and
            receipt['terminal_sha256']==sha(output/'terminal.json'), 'Changed or incomplete audited campaign')
    rows = []
    for assignment,status in zip(plan['runs'],terminal['runs'],strict=True):
        require(assignment==status['assignment'] and sha(status['path'])==status['sha256'], 'Changed result')
        raw = read(status['path'])
        block = plan['blocks'][assignment['block']]
        common = dict(index=assignment['index'], task=assignment['task'], block=block['index'], case=block['index'],
            method=assignment['method'], allowance=assignment['allowance'], criterion=assignment['allowance'], site_count=block['site_count'],
            profile=block['profile'],load_multiplier=block['load_multiplier'],replicate=block['replicate'])
        if assignment['task']=='service':
            values = service_report.episode_metrics(raw['outcome'], block)
        else:
            result = raw['result']; log = result['evaluation_log']; baseline = log[0]['score']
            eligible = [r for r in log if r['feasible']]
            within = [r for r in eligible if assignment['cpu_limit_ms'] is None or
                      r['call_start_cpu_ms']+r['objective_cpu_ms']<=assignment['cpu_limit_ms']]
            returned = min(r['score'] for r in eligible)
            score = min([baseline]+[r['score'] for r in within])
            values = dict(incumbent_score=baseline,returned_score=returned,within_budget_score=score,
                returned_reduction_pct=100*(baseline-returned)/baseline,
                within_budget_reduction_pct=100*(baseline-score)/baseline,paid_evaluations=len(log),
                optimizer_cpu_ms=result['cpu_ms'],optimizer_wall_ms=result['wall_ms'],
                context_preparation_cpu_ms=raw['context_preparation_cpu_ms'],
                total_wrapper_cpu_ms=raw['total_wrapper_cpu_ms'],cpu_overshoot_ms=result['cpu_overshoot_ms'],
                infeasible_evaluations=sum(not r['feasible'] for r in log),
                repeated_architectures=sum(r.get('same_plan_first_call_id') is not None for r in log))
        rows.append(dict(common,**values))
    import csv
    fields = list(dict.fromkeys(key for row in rows for key in row))
    with (output/'metrics.csv').open('x',newline='') as stream:
        writer=csv.DictWriter(stream,fieldnames=fields);writer.writeheader();writer.writerows(rows)
    save(output/'metrics_receipt.json',dict(valid=True,rows=len(rows),sha256=sha(output/'metrics.csv'),
        audit_sha256=sha(output/'audit.json'),service_definition_source=str(Path(service_report.__file__).resolve())))


def main():
    parser=argparse.ArgumentParser()
    parser.add_argument('action',choices=('prepare','run','audit','metrics','freeze_revision'))
    parser.add_argument('--output',required=True,type=Path)
    parser.add_argument('--stage',choices=tuple(STAGE_SEEDS),default='development')
    parser.add_argument('--revision-freeze',type=Path)
    parser.add_argument('--development',type=Path)
    parser.add_argument('--selection',type=Path)
    parser.add_argument('--max-runs',type=int)
    parser.add_argument('--workers',type=int,default=4)
    args=parser.parse_args()
    if args.action=='prepare':prepare(args.output,args.stage,args.revision_freeze,args.selection)
    elif args.action=='freeze_revision':freeze_revision(args.development,args.output,args.selection)
    elif args.action=='run':run(args.output,args.max_runs)
    elif args.action=='audit':audit(args.output,args.workers)
    else:metrics(args.output)


if __name__=='__main__':main()
