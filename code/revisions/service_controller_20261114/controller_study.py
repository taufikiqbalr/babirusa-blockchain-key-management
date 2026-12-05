"""Frozen-input descriptive factorial study of the shared Level 2 controller."""
from pathlib import Path
from copy import deepcopy
import argparse
import gzip
import hashlib
import json
import random
import time
import traceback

from abobft.common import digest
from abobft.stage6ad import architecture
import stress_scenarios

HERE = Path(__file__).resolve().parent
OLD = HERE.parent / 'architecture_neighborhood_20261114'
FAMILY_HASHES = {'babirusa_search.py':'4405f201ed78a34eb7da5e7996fe6843c766d3b48101f4c5defdeb4a4db46be0',
    'architecture_moves.py':'eeb46b16c1a3c27b41ccfd09439234c6a68506bd2b3da1c21d71df5225175b09'}


def sha(path): return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def read(path):
    path=Path(path)
    with (gzip.open if path.suffix=='.gz' else open)(path,'rt') as stream:
        return json.load(stream)


def save(path, obj):
    path=Path(path);path.parent.mkdir(parents=True,exist_ok=True)
    data=(json.dumps(obj,sort_keys=True,separators=(',',':'),allow_nan=False)+'\n').encode()
    with path.open('xb') as stream:
        stream.write(gzip.compress(data,mtime=0) if path.suffix=='.gz' else data)


def guard(plan):
    for path,wanted in plan['sources'].items():
        if sha(path)!=wanted: raise RuntimeError('Changed bound source: '+path)
    for name,wanted in FAMILY_HASHES.items():
        if sha(OLD/name)!=wanted: raise RuntimeError('Frozen family operator changed: '+name)
    for block in plan['blocks']:
        for kind in ('public','future'):
            if sha(block[kind+'_path'])!=block[kind+'_sha256']: raise RuntimeError('Changed frozen input')
    return dict(valid=True,sources=len(plan['sources']),family_operators_byte_identical=True)


def prepare(output):
    output=Path(output);output.mkdir(parents=True,exist_ok=False)
    preflight=read(HERE/'preflight.json')
    if not preflight['passed']: raise RuntimeError('Preflight must pass first')
    previous=read(OLD/'validation001/plan.json')
    sources=dict(previous['sources'])
    sources.update({str(OLD/name):wanted for name,wanted in previous['implementation'].items()})
    sources[str(HERE/'preflight.json')]=sha(HERE/'preflight.json')
    for path in sorted(HERE.glob('*.py')):
        if path.name == 'controller_report.py': continue
        if preflight['source_sha256'].get(str(path)) != sha(path):
            raise RuntimeError('Implementation/test changed since preflight: '+str(path))
        sources[str(path)]=sha(path)
    for name in ('run.sh','RESEARCH_PLAN.md'):
        sources[str(HERE/name)]=sha(HERE/name)
    blocks,runs=[],[]
    rng=random.Random(2026540000)
    for duration in (12000.,48000.):
        for sites in (8,16):
            for profile in ('balanced','hotspot','mobile'):
                index=len(blocks);seed=2026540001+index
                base,cases,futures,epochs=stress_scenarios.make_inputs(seed,profile,sites,duration)
                public=output/'public'/f'{index:02d}.json.gz';future=output/'future'/f'{index:02d}.json.gz'
                save(public,dict(base=base,cases=cases,epochs=epochs));save(future,futures)
                blocks.append(dict(index=index,seed=seed,profile=profile,site_count=sites,duration_ms=duration,
                    public_path=str(public),public_sha256=sha(public),future_path=str(future),future_sha256=sha(future)))
                conditions=[(m,f,p,w) for m in ('babirusa','greedy','matched_local')
                    for f in ('static','causal') for p in ('always_full','conditional')
                    for w in ('ordinary','boundary_burst')]
                rng.shuffle(conditions)
                for method,forecast,policy,workload in conditions:
                    runs.append(dict(index=len(runs),block=index,seed=seed+200000,method=method,
                        forecast=forecast,policy=policy,workload=workload,budget=256,cpu_limit_ms=80.))
    plan=dict(schema='service-controller/development-study/v1',created_ns=time.time_ns(),
        declared_before_outcomes=True,stage='development',sources=sources,blocks=blocks,runs=runs,
        preflight=preflight,primary_endpoint='All-original global_H8_ms, missing outcomes capped at8000ms',
        inference='Descriptive only;12independentblocks;two dependentworkloads;no significance/promotionclaim',
        source_scope='Level2controller;family/paidobjective/BFTprimitiveunchanged',
        cpu_scope='Pilot/search soft80ms;allcontroller/gate/callbackwallcharged toservice',
        timing_scope='Sequential native callbacks,one numericalthread,sharedhost',
        stop_rule='First technical failure saved;remainingassignmentsunknown;no reroll/replacement')
    guard(plan);save(output/'plan.json',plan)
    save(output/'freeze.json',dict(plan_sha256=sha(output/'plan.json'),time_ns=time.time_ns()))
    print(json.dumps(dict(prepared=True,blocks=len(blocks),episodes=len(runs),plan_sha256=sha(output/'plan.json'))),flush=True)


def requests(public,offered):
    epochs=public['epochs']
    return [dict(epoch=i,requested_ms=t,public_case=deepcopy(public['cases'][i]),
        next_boundary_ms=epochs[i+1] if i+1<len(epochs) else offered) for i,t in enumerate(epochs)]


def run(output):
    from conditional_controller import make_controller
    from online_epoch_service import replay_online
    output=Path(output);plan=read(output/'plan.json');guard(plan)
    save(output/'started.json',dict(time_ns=time.time_ns(),plan_sha256=sha(output/'plan.json')))
    statuses=[];failed=False
    for assignment in plan['runs']:
        status=dict(assignment=assignment,status='unrun_unknown',path=None,sha256=None,error=None)
        callbacks=[]
        if not failed:
            try:
                block=plan['blocks'][assignment['block']]
                public=read(block['public_path']);future=read(block['future_path'])[assignment['workload']]
                initial=architecture.decode(public['base'],architecture.initial_vector(public['base']))
                controller=make_controller(assignment['method'],assignment['forecast'],assignment['policy'],
                    budget=assignment['budget'],cpu_limit_ms=assignment['cpu_limit_ms'],seed=assignment['seed'])
                def recorded(case,installed,observation):
                    result=controller(case,installed,observation)
                    callbacks.append(result)
                    return result
                outcome=replay_online(public['base'],initial,future,requests(public,future['offered_ms']),recorded)
                path=output/'runs'/f"{assignment['index']:03d}.json.gz"
                save(path,dict(assignment=assignment,outcome=outcome))
                status.update(status='completed',path=str(path),sha256=sha(path))
            except Exception as exc:
                failed=True
                path=output/'runs'/f"{assignment['index']:03d}_partial.json.gz"
                save(path,dict(assignment=assignment,completed_callbacks=callbacks,traceback=traceback.format_exc()))
                status.update(status='technical_failed',path=str(path),sha256=sha(path),error=dict(type=type(exc).__name__,message=str(exc)))
        statuses.append(status)
        with (output/'progress.jsonl').open('a') as stream:
            stream.write(json.dumps(dict(index=assignment['index'],status=status['status'],error=status['error']))+'\n')
        if assignment['index']%6==0 or status['error']:
            print(json.dumps(dict(index=assignment['index'],status=status['status'],error=status['error'])),flush=True)
    save(output/'terminal.json',dict(all_native_calls_stopped=True,scientific_complete=not failed,
        completed=sum(s['status']=='completed' for s in statuses),unknown=sum(s['status']!='completed' for s in statuses),
        runs=statuses,source_guard=guard(plan),time_ns=time.time_ns()))
    if failed: raise RuntimeError('Native failure retained;laterassignmentsunknown')


def audit(output):
    from conditional_controller import audit_decision
    from online_epoch_service import replay_online
    output=Path(output);plan=read(output/'plan.json');terminal=read(output/'terminal.json');guard(plan)
    if not terminal['all_native_calls_stopped']: raise RuntimeError('Native timing mustfinishfirst')
    audits=[]
    for item in terminal['runs']:
        if item['status']!='completed': continue
        if sha(item['path'])!=item['sha256']: raise RuntimeError('Rawoutcomechanged')
        raw=read(item['path']);outcome=raw['outcome'];entries=[]
        for journal in outcome['controller_decisions']:
            entries.append(audit_decision(journal['public_case'],journal['installed_plan'],journal['observation'],journal['result']))
        # Restore saved measured durations, not newly timed optimizer decisions.
        # This checks the whole causal event path and every original outcome.
        journals=iter(outcome['controller_decisions']);ticks=[]
        for journal in outcome['controller_decisions']:
            ticks.extend(((0.,0.),(journal['wall_ms'],journal['cpu_ms'])))
        clocks=iter(ticks)
        def saved_choice(case,installed,observation):
            journal=next(journals)
            if (case,installed,observation)!=(journal['public_case'],journal['installed_plan'],journal['observation']):
                raise RuntimeError('Saved causal continuation changed')
            return deepcopy(journal['result'])
        block=plan['blocks'][item['assignment']['block']];public=read(block['public_path'])
        future=read(block['future_path'])[item['assignment']['workload']]
        initial=architecture.decode(public['base'],architecture.initial_vector(public['base']))
        repeated=replay_online(public['base'],initial,future,requests(public,future['offered_ms']),saved_choice,clock=lambda:next(clocks))
        for key in ('records','metrics','transition_episodes','prediction_cohorts','final_plan'):
            if repeated[key]!=outcome[key]: raise RuntimeError('Saved service replay changed '+key)
        audits.append(dict(index=item['assignment']['index'],decisions=entries,
            valid=all(e['valid'] for e in entries),exact_saved_clock_service_replay=True))
        if item['assignment']['index']%24==0:
            print(json.dumps(dict(audit_index=item['assignment']['index'],valid=audits[-1]['valid'])),flush=True)
    receipt=dict(valid=terminal['scientific_complete'] and all(a['valid'] for a in audits),
        episodes=len(audits),decisions=sum(len(a['decisions']) for a in audits),runs=audits,
        source_guard=guard(plan),time_ns=time.time_ns())
    save(output/'audit.json',receipt)
    if not receipt['valid']: raise RuntimeError('Auditnotcomplete')


if __name__=='__main__':
    parser=argparse.ArgumentParser();parser.add_argument('action',choices=('prepare','run','audit'))
    parser.add_argument('--output',required=True);args=parser.parse_args()
    globals()[args.action](args.output)
