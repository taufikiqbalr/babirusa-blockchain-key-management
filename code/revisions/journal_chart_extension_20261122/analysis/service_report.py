"""Case-weighted load-response analysis; no timing or optimizer retuning."""
from pathlib import Path
import argparse
import csv
import gzip
import hashlib
import json

import numpy as np
from scipy.stats import t as student_t

ARMS = ('babirusa', 'greedy', 'matched_local', 'ga', 'pso', 'gwo', 'static_initial')
LABELS = dict(babirusa='Babirusa', greedy='Greedy', matched_local='Matched local search',
    ga='GA', pso='PSO', gwo='GWO', static_initial='Fixed architecture')
HORIZON = 8000.
BOOTSTRAPS = 20000
SIGN_FLIPS = 99999
SEED = 2026829900
METRICS = ('global_mean_ms', 'global_p95_capped_ms', 'revocation_mean_ms', 'revocation_p95_capped_ms',
    'local_mean_ms', 'regional_mean_ms', 'global_completion_fraction',
    'global_timely_fraction', 'revocation_timely_fraction', 'offered_rate_per_s',
    'global_finalizations_during_arrivals_per_s', 'global_within_1000ms_fraction',
    'global_finalizations_with_followup_per_s', 'selection_wall_ms', 'selection_cpu_ms',
    'drain_ms', 'charged_handover_ms', 'changed_installs', 'paid_calls',
    'final_local_shards', 'final_regional_chains', 'final_global_validators')


def read(path):
    path=Path(path); data=path.read_bytes()
    return json.loads(gzip.decompress(data) if path.suffix=='.gz' else data)


def sha(path): return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def write_csv(path, rows):
    if not rows: raise ValueError('Empty evidence table')
    with Path(path).open('x', newline='') as stream:
        writer=csv.DictWriter(stream,fieldnames=list(rows[0]));writer.writeheader();writer.writerows(rows)


def capped(record, tier='global'):
    time=record[tier+'_ms']
    if time is None: return HORIZON
    if time < record['issued_ms']-1e-7: raise ValueError('Completion precedes issue')
    return min(HORIZON,max(0.,time-record['issued_ms']))


def timely(record, limit=HORIZON):
    return record['global_ms'] is not None and record['global_ms']-record['issued_ms']<=limit


def episode_metrics(outcome, block):
    records=outcome['records']; revocations=[r for r in records if r['kind']=='revoke']
    if not records or not revocations: raise ValueError('Empty original-record cohort')
    if len({r['operation_id'] for r in records})!=len(records): raise ValueError('Repeated original record')
    metrics=outcome['metrics']; duration=block['duration_ms']
    global_values=np.asarray([capped(r) for r in records])
    values=dict(global_mean_ms=float(global_values.mean()),
        global_p95_capped_ms=float(np.quantile(global_values,.95)),
        revocation_mean_ms=float(np.mean([capped(r) for r in revocations])),
        revocation_p95_capped_ms=float(np.quantile([capped(r) for r in revocations],.95)),
        local_mean_ms=float(np.mean([capped(r,'local') for r in records])),
        regional_mean_ms=float(np.mean([capped(r,'regional') for r in records])),
        global_completion_fraction=sum(r['global_ms'] is not None for r in records)/len(records),
        global_timely_fraction=sum(timely(r) for r in records)/len(records),
        revocation_timely_fraction=sum(timely(r) for r in revocations)/len(revocations),
        offered_rate_per_s=len(records)/(duration/1000.),
        global_finalizations_during_arrivals_per_s=sum(r['global_ms'] is not None and
            r['global_ms']<=duration for r in records)/(duration/1000.),
        global_within_1000ms_fraction=sum(timely(r,1000.) for r in records)/len(records),
        global_finalizations_with_followup_per_s=sum(r['global_ms'] is not None for r in records)/(outcome['cutoff_ms']/1000.),
        selection_wall_ms=float(metrics['measured_selection_wall_ms']),
        selection_cpu_ms=float(metrics['measured_selection_cpu_ms']),
        drain_ms=float(metrics['drain_ms']),charged_handover_ms=float(metrics['charged_handover_ms']),
        changed_installs=float(metrics['changed_installs']),offered=len(records),
        final_local_shards=outcome['final_plan']['S'],final_regional_chains=outcome['final_plan']['R'],
        final_global_validators=outcome['final_plan']['global_chain']['n'],
        revocations_offered=len(revocations),unfinished=sum(r['global_ms'] is None for r in records),
        late=sum(r['global_ms'] is not None and not timely(r) for r in records),
        decisions=len(outcome['controller_decisions']),
        paid_calls=sum(j['result']['native_audit']['total_paid_calls'] for j in outcome['controller_decisions']),
        safety_ceiling_decisions=sum(j['result']['native_audit']['total_paid_calls']>=1000000
            for j in outcome['controller_decisions']),
        incomplete_transitions=sum(not t['installed'] for t in outcome['transition_episodes']))
    for ours,theirs in [('global_mean_ms','global_H8_ms'),('local_mean_ms','local_H8_ms'),
            ('regional_mean_ms','regional_H8_ms'),('global_completion_fraction','global_completion_fraction')]:
        if not np.isclose(values[ours],metrics[theirs],rtol=0,atol=1e-6):
            raise ValueError('Record-derived endpoint mismatch: '+ours)
    if values['offered']!=metrics['offered']: raise ValueError('Missing original records')
    return values


def bootstrap_indices(rows, seed):
    """Resample independent cases within fixed scenario strata."""
    keys=[(r['site_count'],r['load_multiplier'],r['profile']) for r in rows]
    rng=np.random.default_rng(seed)
    groups=[[i for i,key in enumerate(keys) if key==target] for target in sorted(set(keys))]
    return np.concatenate([rng.choice(group,(BOOTSTRAPS,len(group)),replace=True) for group in groups],axis=1)


def interval(values, indexes):
    samples=np.asarray(values,dtype=float)[indexes].mean(axis=1)
    return list(map(float,np.quantile(samples,[.025,.975])))


def stratified_t_interval(values, rows):
    """Unbiased stratum variance estimates with approximate small-sample df."""
    values=np.asarray(values,dtype=float)
    keys=[(r['site_count'],r['load_multiplier'],r['profile']) for r in rows]
    components=[]; sizes=[]
    for target in sorted(set(keys)):
        subset=values[[i for i,key in enumerate(keys) if key==target]]
        n=len(subset)
        if n<2: raise ValueError('At least two independent cases per stratum required')
        weight=n/len(values)
        components.append(weight**2*float(np.var(subset,ddof=1))/n);sizes.append(n)
    variance=sum(components); mean=float(values.mean())
    if variance==0: return mean,mean,None,True
    df=variance**2/sum(v*v/(n-1) for v,n in zip(components,sizes))
    margin=float(student_t.ppf(.975,df)*np.sqrt(variance))
    return mean-margin,mean+margin,float(df),False


def sign_flip(differences, seed):
    rng=np.random.default_rng(seed); differences=np.asarray(differences)
    observed=abs(float(differences.mean())); extreme=0
    for start in range(0,SIGN_FLIPS,10000):
        count=min(10000,SIGN_FLIPS-start)
        signs=rng.integers(0,2,(count,len(differences)))*2-1
        extreme+=int(np.count_nonzero(abs((signs*differences).mean(axis=1))>=observed-1e-12))
    return (extreme+1)/(SIGN_FLIPS+1)


def holm(values):
    order=np.argsort(values); corrected=np.empty(len(values)); running=0.
    for position,index in enumerate(order):
        running=max(running,min(1.,(len(values)-position)*values[index]));corrected[index]=running
    return corrected.tolist()


def analyze(output, name='report001'):
    output=Path(output).resolve(); target=output/name
    if target.exists(): raise RuntimeError('Preserve the existing analysis')
    plan=read(output/'plan.json'); terminal=read(output/'terminal.json'); audit=read(output/'audit.json')
    if not (terminal['scientific_complete'] and terminal['all_native_calls_stopped'] and audit['valid']):
        raise RuntimeError('Complete native runs and replay audit are required')
    if sha(output/'plan.json')!=read(output/'freeze.json')['plan_sha256']: raise RuntimeError('Changed plan')
    for source,expected in plan['sources'].items():
        if sha(source)!=expected: raise RuntimeError('Changed frozen source: '+source)
    if len(plan['blocks'])!=60 or len(plan['runs'])!=420: raise RuntimeError('Incomplete declared design')
    if terminal['completed']!=420 or audit['episodes']!=420: raise RuntimeError('Incomplete outcomes')
    by_block={b['index']:b for b in plan['blocks']}; audited={r['index']:r for r in audit['runs']}
    rows=[]; timeline=[]; cohort=[]; configurations=[]; source_hashes={}
    for assignment,status in zip(plan['runs'],terminal['runs'],strict=True):
        if assignment!=status['assignment'] or status['status']!='completed': raise RuntimeError('Assignment changed')
        if not audited[assignment['index']]['valid']: raise RuntimeError('Invalid replay')
        if sha(status['path'])!=status['sha256']: raise RuntimeError('Changed native journal')
        raw=read(status['path']);outcome=raw['outcome'];block=by_block[assignment['block']]
        if raw['assignment']!=assignment: raise RuntimeError('Native assignment mismatch')
        fields=dict(block=block['index'],arm=assignment['arm'],site_count=block['site_count'],
            load_multiplier=block['load_multiplier'],profile=block['profile'],replicate=block['replicate'])
        row=dict(**fields,**episode_metrics(outcome,block));rows.append(row)
        journals=outcome['controller_decisions']
        initial=journals[0]['installed_plan'] if journals else outcome['final_plan']
        configurations.append(dict(**fields,epoch=-1,decision='initial',installed=True,time_ms=0.,
            local_shards=initial['S'],regional_chains=initial['R'],global_validators=initial['global_chain']['n']))
        for journal in journals:
            transition=next(t for t in outcome['transition_episodes'] if t['epoch']==journal['epoch'])
            chosen=journal['result']['native_audit']['final_gate']['chosen_plan']
            configurations.append(dict(**fields,epoch=journal['epoch'],decision=journal['result']['action'],
                installed=transition['installed'],time_ms=transition.get('installed_ms'),
                local_shards=chosen['S'],regional_chains=chosen['R'],global_validators=chosen['global_chain']['n']))
        source_hashes[status['path']]=status['sha256']
        records=outcome['records']; issued=np.sort([r['issued_ms'] for r in records])
        done=np.sort([r['global_ms'] for r in records if r['global_ms'] is not None])
        for right in np.arange(2000.,outcome['cutoff_ms']+1.,2000.):
            left=right-2000.
            new=int(np.searchsorted(issued,right,side='right')-np.searchsorted(issued,left,side='right'))
            finalized=int(np.searchsorted(done,right,side='right')-np.searchsorted(done,left,side='right'))
            outstanding=int(np.searchsorted(issued,right,side='right')-np.searchsorted(done,right,side='right'))
            timeline.append(dict(**fields,right_s=right/1000.,offered_per_s=new/2.,
                finalized_per_s=finalized/2.,outstanding_records=outstanding))
        for left in np.arange(0.,block['duration_ms'],2000.):
            subset=[r for r in records if left<=r['issued_ms']<left+2000.]
            cohort.append(dict(**fields,issue_bin_start_s=left/1000.,records=len(subset),
                global_mean_ms=float(np.mean([capped(r) for r in subset])) if subset else None,
                global_within_1000ms_fraction=sum(timely(r,1000.) for r in subset)/len(subset) if subset else None))
    rows.sort(key=lambda r:(r['block'],ARMS.index(r['arm'])))
    for block in by_block:
        selected=[r for r in rows if r['block']==block]
        if {r['arm'] for r in selected}!=set(ARMS) or len(selected)!=7: raise RuntimeError('Missing comparator')
        if len({r['offered'] for r in selected})!=1: raise RuntimeError('Methods received unequal offered counts')
    aggregate=[]
    for sites in (8,16):
        for load in (.5,1.,1.5,2.,3.):
            for arm in ARMS:
                selected=[r for r in rows if (r['site_count'],r['load_multiplier'],r['arm'])==(sites,load,arm)]
                if len(selected)!=6: raise RuntimeError('Missing independent cell cases')
                indexes=bootstrap_indices(selected,SEED+sites+int(load*100))
                for metric in METRICS:
                    values=[r[metric] for r in selected]
                    bootlow,boothigh=interval(values,indexes)
                    low,high,df,degenerate=stratified_t_interval(values,selected)
                    aggregate.append(dict(site_count=sites,load_multiplier=load,arm=arm,metric=metric,
                        cases=6,mean=float(np.mean(values)),ci_low=low,ci_high=high,
                        t_degrees_of_freedom=df,degenerate_interval=degenerate,
                        bootstrap_ci_low=bootlow,bootstrap_ci_high=boothigh))
    comparisons=[]; proposed=sorted([r for r in rows if r['arm']=='babirusa'],key=lambda r:r['block'])
    indexes=bootstrap_indices(proposed,SEED+50)
    for index,arm in enumerate(ARMS[1:]):
        control=sorted([r for r in rows if r['arm']==arm],key=lambda r:r['block'])
        if [r['block'] for r in control]!=[r['block'] for r in proposed]: raise RuntimeError('Unpaired comparison')
        a=np.asarray([r['global_mean_ms'] for r in proposed]);b=np.asarray([r['global_mean_ms'] for r in control])
        diff=b-a;bootlow,boothigh=interval(diff,indexes)
        low,high,df,degenerate=stratified_t_interval(diff,proposed)
        comparisons.append(dict(comparator=arm,cases=60,proposed_mean_ms=float(a.mean()),
            comparator_mean_ms=float(b.mean()),reduction_ms=float(diff.mean()),
            reduction_pct=float(100*diff.mean()/b.mean()),ci_low_ms=low,ci_high_ms=high,
            t_degrees_of_freedom=df,degenerate_interval=degenerate,
            bootstrap_ci_low_ms=bootlow,bootstrap_ci_high_ms=boothigh,
            raw_pvalue=sign_flip(diff,SEED+100+index)))
    for row,pvalue in zip(comparisons,holm([r['raw_pvalue'] for r in comparisons])):
        row['holm_pvalue']=pvalue;row['significant']=pvalue<.05
    target.mkdir()
    for filename,data in [('case_metrics.csv',rows),('aggregate.csv',aggregate),('comparisons.csv',comparisons),
            ('timeline.csv',timeline),('issue_cohorts.csv',cohort),('selected_architectures.csv',configurations)]: write_csv(target/filename,data)
    receipt=dict(status='passed',scope='Exploratory load-response extension; frozen optimizer, no outcome-guided tuning',
        independent_cases=60,runs=420,cases_per_load_and_size=6,bootstrap_resamples=BOOTSTRAPS,
        sign_flip_draws=SIGN_FLIPS,corrected_comparisons=6,
        comparison_family='Babirusa versus six comparators on overall case-weighted capped mean global latency',
        interval_scope='Unadjusted approximate 95% stratified-mean t intervals with Welch–Satterthwaite degrees of freedom; paired differences for contrasts',
        uncertainty_limitation='Only two independent replicates per fixed site/load/profile stratum; intervals are approximate, descriptive and not a power guarantee. Zero estimated variance is explicitly flagged, not evidence of zero population variability.',
        bootstrap_sensitivity='Unadjusted percentile intervals also retained; two-replicate strata can underestimate bootstrap uncertainty',
        p95_definition='NumPy linear-interpolation 95th percentile of all original-record capped delays within each run, then average across cases',
        throughput_definition='Global finalizations during the 48-second arrival window divided by 48 seconds; finite-workload rate, not steady-state capacity',
        timeline_definition='Outstanding records are issued records without global completion by the bin endpoint; not an individual-chain queue length',
        table_sha256={p.name:sha(p) for p in target.glob('*.csv')},
        source_sha256=sha(__file__),input_sha256={str(output/n):sha(output/n) for n in ('plan.json','freeze.json','terminal.json','audit.json')},
        raw_sha256=source_hashes,unfinished_records=sum(r['unfinished'] for r in rows),
        late_records=sum(r['late'] for r in rows),incomplete_transitions=sum(r['incomplete_transitions'] for r in rows),
        safety_ceiling_decisions=sum(r['safety_ceiling_decisions'] for r in rows),
        comparisons=comparisons)
    (target/'analysis_receipt.json').write_text(json.dumps(receipt,indent=2)+'\n')
    print(json.dumps({k:receipt[k] for k in ('status','independent_cases','runs','unfinished_records','late_records','incomplete_transitions')},indent=2))


if __name__=='__main__':
    parser=argparse.ArgumentParser();parser.add_argument('--output',required=True);parser.add_argument('--report',default='report001')
    args=parser.parse_args();analyze(args.output,args.report)
