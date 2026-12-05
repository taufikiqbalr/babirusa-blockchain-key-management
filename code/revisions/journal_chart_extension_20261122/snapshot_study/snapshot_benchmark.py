"""Fresh common-snapshot architecture-search benchmark; no service claims.

The objective snapshot is identical across algorithms and stopping conditions.
Actual measured search time never changes that snapshot.  Engines, objective,
representation and feasibility are imported unchanged from the validated code.
"""
from __future__ import annotations
import argparse
from contextlib import ExitStack
from copy import deepcopy
import fcntl
import gzip
import hashlib
import itertools
import json
import math
from pathlib import Path
import random
import sys
import time
import traceback

from abobft.common import digest
from abobft.stage6ad import architecture, model
from abobft.stage6ak import adapter, service_model
import refined_controller as controller
import refined_objective as objective
import controller_modes as modes
import warm_start
import bulk_forecast as forecast
import experiment_study as prior
import observed_service
import stress_scenarios

HERE=Path(__file__).resolve().parent
METHODS=('babirusa','greedy','matched_local','ga','pso','gwo')
ALLOWANCES={'evaluation':dict(budget=256,cpu_limit_ms=None),
    'processor_time':dict(budget=1000000,cpu_limit_ms=80.)}
PUBLIC_SEED=2041010100
OPTIMIZER_SEED=2041110100
ORDER_SEED=2041010099
ANALYSIS_SEED=2041190100
FIXED_SELECTION_MS=0.
HORIZON_MS=12000.

def require(value,message):
    if not value:raise ValueError(message)

def sha(path):return hashlib.sha256(Path(path).read_bytes()).hexdigest()

def save(path,value):
    path=Path(path);path.parent.mkdir(parents=True,exist_ok=True)
    content=json.dumps(value,sort_keys=True,separators=(',',':'),allow_nan=False).encode()
    if path.suffix=='.gz':content=gzip.compress(content,mtime=0)
    with path.open('xb') as stream:stream.write(content)

def read(path):
    data=Path(path).read_bytes()
    return json.loads(gzip.decompress(data) if Path(path).suffix=='.gz' else data)

def design():
    cases=[]
    for replicate,sites,profile in itertools.product(range(4),(8,16),('balanced','hotspot','mobile')):
        index=len(cases)
        cases.append(dict(index=index,replicate=replicate,site_count=sites,profile=profile,seed=PUBLIC_SEED+index))
    rng=random.Random(ORDER_SEED);order=list(range(len(cases)));rng.shuffle(order);runs=[]
    for case_id in order:
        conditions=list(itertools.product(METHODS,ALLOWANCES));rng.shuffle(conditions)
        for method,allowance in conditions:
            runs.append(dict(index=len(runs),case=case_id,method=method,allowance=allowance,
                seed=OPTIMIZER_SEED+case_id,**ALLOWANCES[allowance]))
    return cases,runs

class _Captured(Exception):pass

def make_fixture(seed,profile,sites):
    """Capture the unchanged observer before any transaction is admitted.

    Detached futures are used only to initialize the existing harness and are
    discarded on its first callback. No future or service outcome enters the
    fixture or optimizer. The one common installed-plan service evaluation
    constructs the problem's public forecast and is never handed to an engine
    as a free paid score; every engine freshly reevaluates its own incumbent.
    """
    start_cpu,start_wall=time.process_time(),time.perf_counter()
    base,cases,futures,epochs=stress_scenarios.make_inputs(seed,profile,sites,48000.)
    public=dict(base=base,cases=cases,epochs=epochs)
    initial=architecture.decode(base,architecture.initial_vector(base));captured={}
    def capture(case,installed,observation):
        captured.update(case=case,installed=installed,observation=observation)
        raise _Captured()
    try:
        observed_service.replay_online(base,initial,futures['ordinary'],prior.requests(public,48000.),capture)
    except _Captured:pass
    require(captured and captured['observation']['now_ms']==0,'Missing initial public observation')
    case,installed,obs=(captured[k] for k in ('case','installed','observation'))
    require(obs['horizon_ms']==HORIZON_MS and obs['observed_ingress']['total']==0,'Initial horizon or ingress differs')
    require(not obs['network_inflight_packets'] and not obs['buffered_originals'],'Initial pending service exists')
    with adapter.context(service_model.configuration()):
        evaluation=model.evaluate(case,installed)
    incumbent=dict(plan=deepcopy(installed),feasible=evaluation['feasible'],error=None,evaluation_result=evaluation)
    require(evaluation['feasible'],'Initial reference architecture infeasible')
    prepared=forecast.prepare(case,incumbent,obs,kind='causal')
    snapshot=objective.prepare(case,prepared,FIXED_SELECTION_MS)
    require(snapshot['remaining_drain_ms']==snapshot['retain_pause_ms']==snapshot['switch_base_pause_ms']==0.,'Initial context is not empty')
    fixture=dict(schema='fixed-snapshot/architecture-search-input/v1',case=case,installed=installed,
        initial_vector=architecture.encode(case,installed),observation=obs,prepared_forecast=prepared,snapshot=snapshot,
        setup_reference_evaluations=1,forecast_reference_score_not_supplied_to_search=True,
        setup_cpu_ms=1000*(time.process_time()-start_cpu),setup_wall_ms=1000*(time.perf_counter()-start_wall),
        detached_future_passed_to_engine=False,service_outcomes=None)
    fixture['objective_context_digest']=digest(dict(case=case,installed=installed,prepared=prepared,snapshot=snapshot))
    return fixture

def sources():
    roots=('/home/taufik/abobft_hierarchical/','/home/taufik/li_babirusa_bft/','/mnt/hdd/taufik_abobft_')
    paths={Path(m.__file__).resolve() for m in tuple(sys.modules.values()) if getattr(m,'__file__',None)
        and str(Path(m.__file__).resolve()).startswith(roots) and Path(m.__file__).suffix=='.py'}
    paths.update(HERE.glob('*.py'));paths.update(HERE.glob('*.md'))
    return {str(p):sha(p) for p in sorted(paths)}

def seed_audit(cases,runs):
    candidates={c['seed'] for c in cases}|{c['seed']+stress_scenarios.FUTURE_SEED_OFFSET for c in cases}|{r['seed'] for r in runs}|{ORDER_SEED,ANALYSIS_SEED}
    expected=24+24+24+2
    require(len(candidates)==expected,'Proposed seed namespaces overlap')
    pending={HERE.parent/'load_validation001/plan.json',HERE.parent.parent/'transition_aware_search_20261122/validation001/plan.json'}
    # Locate the active service campaign by its exact declared design rather
    # than assuming the output-directory name used by the parent coordinator.
    pending.update(p for p in HERE.parent.glob('*/plan.json') if p.parent!=HERE)
    seen=set();bindings={}
    while pending:
        path=pending.pop().resolve()
        if str(path) in bindings or not path.exists():continue
        old=read(path);bindings[str(path)]=sha(path);seen.update(prior._seeds(old))
        for r in old.get('runs',[]):
            if type(r.get('seed')) is int:
                for i in range(4):seen.update((r['seed']+i,r['seed']*10+i))
        pending.update(Path(p) for p in old.get('sources',{}) if Path(p).name=='plan.json')
    require(not candidates&seen,'Previously declared seed reused')
    return dict(valid=True,proposed=sorted(candidates),previous_count=len(seen),prior_bindings=bindings,collisions=[])

def prepare(output):
    require(not output.exists(),'Preserve prior snapshot campaign')
    cases,runs=design();seed_receipt=seed_audit(cases,runs)
    output.mkdir(parents=True)
    for case in cases:
        fixture=make_fixture(case['seed'],case['profile'],case['site_count'])
        target=output/'inputs'/f"{case['index']:03d}.json.gz";save(target,fixture)
        case.update(path=str(target),sha256=sha(target),objective_context_digest=fixture['objective_context_digest'])
    plan=dict(schema='fixed-snapshot/architecture-search-plan/v1',created_ns=time.time_ns(),declared_before_outcomes=True,
        cases=cases,runs=runs,sources=sources(),seed_audit=seed_receipt,environment=prior.environment(),
        fixed_selection_offset_ms=FIXED_SELECTION_MS,horizon_ms=HORIZON_MS,search_domain='full',
        objective='unchanged refined recovery-aware architecture objective with one identical stationary snapshot per case',
        primary_interpretation='Search quality only; no delivered-service or consensus-protocol superiority claim',
        setup='Common fixture construction is measured once per case outside optimizer timing; its installed-plan score is not supplied as an engine evaluation.',
        accounting='Every engine freshly pays its installed incumbent; all completed attempted candidates including repeats and infeasible choices count. No public pilot selector or installation gate is used.',
        clock='CPU ceiling measured inside unchanged optimizer; unlike service experiments this excludes controller/fixture setup. Soft between full calls; any overshoot is retained and disclosed.',
        uncertainty='Descriptive case means and pointwise 95% bootstrap intervals; four cases within each of six profile/site strata; no additional superiority tests.',
        analysis_seed=ANALYSIS_SEED,bootstrap_draws=5000)
    save(output/'plan.json',plan);print(json.dumps(dict(prepared=True,cases=len(cases),runs=len(runs))),flush=True)

def guard(output):
    plan=read(output/'plan.json')
    for path,expected in plan['sources'].items():require(sha(path)==expected,'Frozen source changed: '+path)
    for row in plan['cases']:require(sha(row['path'])==row['sha256'],'Frozen fixture changed')
    return plan

def contexts(fixture,*,audit_full=False):
    case,installed=fixture['case'],fixture['installed'];stack=ExitStack()
    stack.enter_context(modes.context(case,installed,'full'))
    stack.enter_context(warm_start.context(case,fixture['initial_vector']))
    stack.enter_context(adapter.context(service_model.configuration()))
    stack.enter_context(objective.context(case,fixture['prepared_forecast'],fixture['snapshot'],'transition',audit_full=audit_full))
    return stack

def invoke(fixture,assignment):
    setup_cpu,setup_wall=time.process_time(),time.perf_counter()
    module,kwargs=controller._engine_definition(assignment['method'])
    kwargs.update(budget=assignment['budget'],cpu_limit_ms=assignment['cpu_limit_ms'],seed=assignment['seed'])
    if assignment['method'] in controller.FAMILY_METHODS:kwargs['initial_vector']=fixture['initial_vector']
    with contexts(fixture):
        preparation_cpu=1000*(time.process_time()-setup_cpu);preparation_wall=1000*(time.perf_counter()-setup_wall)
        result=module.optimize(fixture['case'],**kwargs)
    require(result['evaluation_log'][0]['plan']==fixture['installed'],'Unpaid or changed incumbent')
    return dict(assignment=assignment,objective_context_digest=fixture['objective_context_digest'],result=result,
        context_preparation_cpu_ms=preparation_cpu,context_preparation_wall_ms=preparation_wall,
        total_wrapper_cpu_ms=1000*(time.process_time()-setup_cpu),total_wrapper_wall_ms=1000*(time.perf_counter()-setup_wall))

def run(output):
    plan=guard(output)
    require(not (output/'started.json').exists(),'Never rerun a started native campaign')
    statuses=[];error=None
    with open('/tmp/abobft_native_timing.lock','a') as lock:
        fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        save(output/'started.json',dict(time_ns=time.time_ns(),plan_sha256=sha(output/'plan.json'),serial_native=True))
        try:
            for assignment in plan['runs']:
                fixture=read(plan['cases'][assignment['case']]['path'])
                raw=invoke(fixture,assignment);target=output/'runs'/f"{assignment['index']:04d}.json.gz"
                save(target,raw);statuses.append(dict(assignment=assignment,status='completed',path=str(target),sha256=sha(target)))
                if assignment['index']%12==0:print(json.dumps(dict(completed=len(statuses),planned=len(plan['runs']))),flush=True)
        except BaseException:
            error=traceback.format_exc();raise
        finally:
            save(output/'terminal.json',dict(time_ns=time.time_ns(),all_native_calls_stopped=True,
                scientific_complete=len(statuses)==len(plan['runs']) and error is None,runs=statuses,error=error))
        guard(output)

def audit_one(raw,fixture):
    require(raw['objective_context_digest']==fixture['objective_context_digest'],'Different fixed objective')
    a=raw['assignment'];result=raw['result'];module,_=controller._engine_definition(a['method'])
    with contexts(fixture,audit_full=True):
        receipt=module.audit_result(result,fixture['case'])
    rows=result['evaluation_log'];require(rows[0]['plan']==fixture['installed'] and rows[0]['feasible'],'Invalid initial incumbent')
    require(len(rows)==result['objective_calls'] and len(rows)<=a['budget'],'Paid budget mismatch')
    require(a['cpu_limit_ms'] is not None or len(rows)==a['budget'],'Incomplete fixed-evaluation search')
    starts=[r['call_start_cpu_ms'] for r in rows];ends=[r['call_start_cpu_ms']+r['objective_cpu_ms'] for r in rows]
    require(all(0<=s<=e<=result['cpu_ms']+1e-6 for s,e in zip(starts,ends)),'Invalid completed-call CPU')
    require(all(e<=s+1e-6 for e,s in zip(ends[:-1],starts[1:])),'Objective intervals overlap')
    if a['cpu_limit_ms'] is not None:require(all(s<a['cpu_limit_ms'] for s in starts[1:]),'New call after CPU ceiling')
    expected_snapshot=digest(fixture['snapshot'])
    for row in rows:
        if row['model_called'] and row['evaluation_result']:
            require(row['evaluation_result']['transition_search']['snapshot_digest']==expected_snapshot,'Candidate objective snapshot changed')
    return dict(valid=True,index=a['index'],case=a['case'],method=a['method'],allowance=a['allowance'],
        engine_audit=receipt,evaluations=len(rows),incumbent_score=rows[0]['score'],
        objective_context_digest=raw['objective_context_digest'],cpu_ms=result['cpu_ms'],
        completed_after_cpu_limit=sum(e>a['cpu_limit_ms'] for e in ends) if a['cpu_limit_ms'] is not None else 0,
        infeasible=sum(not r['feasible'] for r in rows),repeated_architectures=sum(r.get('same_plan_first_call_id') is not None for r in rows))

def audit(output):
    plan=guard(output);terminal=read(output/'terminal.json')
    require(terminal['all_native_calls_stopped'] and terminal['scientific_complete'],'Native timing incomplete')
    rows=[];baselines={}
    for expected,status in zip(plan['runs'],terminal['runs'],strict=True):
        require(expected==status['assignment'] and sha(status['path'])==status['sha256'],'Changed or incomplete native output')
        raw=read(status['path']);require(raw['assignment']==expected,'Raw assignment changed')
        row=audit_one(raw,read(plan['cases'][expected['case']]['path']));rows.append(row)
        previous=baselines.setdefault(expected['case'],row['incumbent_score'])
        require(previous==row['incumbent_score'],'Algorithms did not share exactly the same initial objective value')
        if len(rows)%24==0:print(json.dumps(dict(audited=len(rows),planned=len(plan['runs']))),flush=True)
    require(len(rows)==288 and len(baselines)==24,'Incomplete common-snapshot design')
    save(output/'audit.json',dict(valid=True,cases=24,runs=len(rows),rows=rows,
        exact_cross_method_incumbent_equality=True,source_guard='passed',plan_sha256=sha(output/'plan.json'),terminal_sha256=sha(output/'terminal.json')))
    guard(output)

def main():
    parser=argparse.ArgumentParser();parser.add_argument('action',choices=('prepare','run','audit'));parser.add_argument('--output',type=Path,required=True)
    args=parser.parse_args();globals()[args.action](args.output.resolve())

if __name__=='__main__':main()
