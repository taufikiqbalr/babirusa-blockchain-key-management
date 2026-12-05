#!/usr/bin/env python3
"""Read-only complete-matrix analysis, keeping every offered original and seed."""
from __future__ import annotations
import argparse
from collections import Counter,defaultdict
from contextlib import contextmanager
import csv
from hashlib import sha256
import json
from pathlib import Path
import shutil
import sqlite3
from statistics import fmean
import tempfile

from abobft.common import canonical,digest
from abobft.stage5.metrics import evaluate_run
from abobft.stage5b.adaptive_service import adaptive_service_plan

METHODS=('retain','greedy','local','babirusa')
MODELS=('legacy','measured')


def read_json(path):return json.loads(path.read_text())
def file_hash(path):return sha256(path.read_bytes()).hexdigest()


@contextmanager
def copied_sqlite(path):
    # A read-only WAL connection may still touch existing shared-memory marks.
    # Read only temporary copies so reporting cannot alter retained evidence.
    with tempfile.TemporaryDirectory(prefix='stage5b-report-db-') as temporary:
        target=Path(temporary)/path.name
        for suffix in ('','-wal','-shm'):
            source=Path(str(path)+suffix)
            if source.exists():shutil.copyfile(source,Path(str(target)+suffix))
        with sqlite3.connect(target.resolve().as_uri()+'?mode=ro',uri=True) as db:
            yield db


def read_controller(directory):
    path=directory/'controller/calibrated-controller.sqlite'
    with copied_sqlite(path) as db:
        db.execute('BEGIN')
        decisions=[]
        for chain,search,acceptance,status in db.execute('SELECT chain,search,acceptance,status FROM stage4_decisions ORDER BY id'):
            search,acceptance=map(json.loads,(search,acceptance))
            decisions.append(dict(chain=chain,status=status,accepted=bool(acceptance.get('accept')),
                reason=acceptance.get('reason',''),paid_evaluations=search['evaluations'],
                invocation_cpu_ms=search.get('invocation_cpu_ms',search['cpu_ms']),
                operators=search.get('operator_counts',{}),
                measured_search_calls=search.get('measured_forecast_accounting',{}).get('total_predict_calls',0),
                measured_gate_calls=acceptance.get('forecast_evaluations',0) if search.get('model')=='measured_complete_path' else 0,
                measured_supported=search.get('forecast',{}).get('supported')))
        cycles=db.execute('SELECT cpu_ms,wall_ms FROM stage4_cycles ORDER BY id').fetchall()
    return dict(decisions=len(decisions),accepted=sum(r['accepted'] for r in decisions),
        activated=sum(r['status']=='activated' for r in decisions),
        paid_evaluations=sum(r['paid_evaluations'] for r in decisions),
        invocation_cpu_ms=sum(r['invocation_cpu_ms'] for r in decisions),
        inclusive_controller_cpu_ms=sum(r[0] for r in cycles),
        inclusive_controller_wall_ms=sum(r[1] for r in cycles),
        statuses=dict(Counter(r['status'] for r in decisions)),
        acceptance_reasons=dict(Counter(r['reason'] for r in decisions)),
        selected_forecast_supported=dict(Counter(str(r['measured_supported']) for r in decisions)),
        measured_search_calls=sum(r['measured_search_calls'] for r in decisions),
        measured_gate_calls=sum(r['measured_gate_calls'] for r in decisions),
        measured_model_calls=sum(r['measured_search_calls']+r['measured_gate_calls'] for r in decisions),
        detail=decisions,db_sha256=file_hash(path))


def load(study):
    plan,receipt=map(read_json,(study/'plan.json',study/'receipt.json'))
    if plan!=adaptive_service_plan(plan['profile_id']):raise ValueError('unexpected or incomplete declared design')
    if not all(receipt.get(key) is True for key in ('completed_declared_matrix','all_runs_valid','source_dependencies_unchanged')):
        raise ValueError('matrix lacks complete successful source-stable execution')
    if len(receipt['runs'])!=len(plan['runs']):raise ValueError('receipt omitted assigned runs')
    if receipt['profile_id']!=plan['profile_id']:raise ValueError('receipt profile identity differs')
    rows=[]
    for item,saved in zip(plan['runs'],receipt['runs']):
        if item['index']!=saved['index']:raise ValueError('run assignment order differs')
        directory=study/saved['name'];case=read_json(directory/'case.json')
        inventory=read_json(directory/'archive_manifest.json')
        if digest(inventory)!=saved['archive']['sha256']:raise ValueError('archive inventory digest differs')
        evidence_names={'case.json','controller/calibrated-controller.sqlite','controller/public.config.json'}
        evidence_names.update(name for name in inventory if name.startswith('controller/calibrated-controller.sqlite-'))
        for name in evidence_names:
            if inventory.get(name)!=file_hash(directory/name):raise ValueError('archived evidence bytes differ: '+name)
        if case['prespecified_item']!=item:raise ValueError('executed workload differs from its assignment')
        if case['profile_id']!=plan['profile_id']:raise ValueError('case profile identity differs')
        if saved['case_sha256']!=file_hash(directory/'case.json'):raise ValueError('case digest differs')
        if not all(case[key] for key in ('completed','all_processes_stopped','controller_alive_before_shutdown')):
            raise ValueError('failed or incomplete process window')
        if not saved['prefix_audit_passed'] or not saved['controller_audit_passed']:raise ValueError('public evidence audit absent')
        prefix,controller_audit=map(read_json,(directory/'prefix_audit.json',directory/'controller_audit.json'))
        if not prefix.get('completed') or not controller_audit.get('completed'):raise ValueError('audit not complete')
        if controller_audit['profile_id']!=plan['profile_id']:raise ValueError('controller audit profile differs')
        metrics=evaluate_run(case['cohort'],case['service_observations'],**{k:case[k] for k in
            ('offered_start_ms','observation_end_ms','drain_end_ms','deadline_ms')})
        if metrics!=case['metrics'] or metrics!=prefix['metrics']:raise ValueError('complete-cohort metrics mismatch')
        global_=metrics['tiers']['global'];control=read_controller(directory)
        rows.append(dict(index=item['index'],seed=item['seed'],policy_model=item['policy_model'],method=item['method'],
            offered=metrics['offered_count'],timely=global_['observed_timely'],observed=global_['observed'],
            timely_fraction=global_['observed_timely_fraction_all_offered'],
            observed_fraction=global_['observed']/metrics['offered_count'],
            capped_global_ms=global_['mean_capped_follow_up_ms_all_offered'],
            rotate_exposure_ms=metrics['key_change_exposure']['rotate']['mean_capped_exposure_ms_all_offered'],
            revoke_exposure_ms=metrics['key_change_exposure']['revoke']['mean_capped_exposure_ms_all_offered'],
            tiers=metrics['tiers'],controller=control,directory=str(directory),
            input_hashes={name:file_hash(directory/name) for name in
                ('archive_manifest.json','prefix_audit.json','controller_audit.json','controller/public.config.json')},
            **{k:control[k] for k in ('paid_evaluations','invocation_cpu_ms','inclusive_controller_cpu_ms','activated')}))
    return plan,receipt,rows


def analyze(plan,receipt,rows):
    groups=defaultdict(list)
    for row in rows:groups[(row['policy_model'],row['method'])].append(row)
    metrics=('timely_fraction','observed_fraction','capped_global_ms','inclusive_controller_cpu_ms',
        'invocation_cpu_ms','paid_evaluations','activated','rotate_exposure_ms','revoke_exposure_ms')
    aggregate=[dict(policy_model=model,method=method,seed_count=len(groups[(model,method)]),
        **{k:fmean(r[k] for r in groups[(model,method)]) for k in metrics})
        for model in MODELS for method in METHODS]
    lookup={(r['seed'],r['policy_model'],r['method']):r for r in rows}
    seeds=sorted({r['seed'] for r in rows});contrasts=[]
    for comparator in ('greedy','local'):
        pairs=[]
        for seed in seeds:
            bab,base=lookup[(seed,'measured','babirusa')],lookup[(seed,'measured',comparator)]
            pairs.append(dict(seed=seed,timely_fraction_difference=bab['timely_fraction']-base['timely_fraction'],
                observed_fraction_difference=bab['observed_fraction']-base['observed_fraction'],
                capped_ms_difference=bab['capped_global_ms']-base['capped_global_ms']))
        contrasts.append(dict(comparator=comparator,pairs=pairs,
            mean_timely_fraction_difference=fmean(p['timely_fraction_difference'] for p in pairs),
            passes=all(p['timely_fraction_difference']>0 and p['observed_fraction_difference']>=0 for p in pairs)
                and fmean(p['timely_fraction_difference'] for p in pairs)>=.10))
    return dict(schema='stage5b/adaptive-service-analysis/v1',runs=len(rows),independent_seed_blocks=len(seeds),
        total_offered=sum(r['offered'] for r in rows),total_global_observed=sum(r['observed'] for r in rows),
        total_global_timely=sum(r['timely'] for r in rows),aggregate=aggregate,
        gate=dict(declared=plan['scientific_gate'],passed=all(c['passes'] for c in contrasts),contrasts=contrasts),
        interpretation='development; two fixed-scenario seed blocks; all-offered first-poll visibility; no confirmatory superiority',
        source_receipt_sha256=file_hash(Path(rows[0]['directory']).parent/'receipt.json'),
        rows=rows)


def plot(summary,output):
    import matplotlib
    matplotlib.use('Agg')
    import matplotlib.pyplot as plt
    import numpy as np
    plt.rcParams.update({'font.size':9,'pdf.fonttype':42,'ps.fonttype':42})
    fig,axes=plt.subplots(1,3,figsize=(13,4),layout='constrained')
    fields=('timely_fraction','capped_global_ms','inclusive_controller_cpu_ms')
    labels=('Global visibility within 8 s (%)','Capped global follow-up (s)','Inclusive controller CPU (s/run)')
    scales=(100,.001,.001);colors=('#386cb0','#ef8a23')
    for ax,field,label,scale in zip(axes,fields,labels,scales):
        for j,model in enumerate(MODELS):
            means=[next(r[field] for r in summary['aggregate'] if r['policy_model']==model and r['method']==m)*scale for m in METHODS]
            x=np.arange(4)+(j-.5)*.34
            ax.bar(x,means,width=.32,color=colors[j],alpha=.7,label=model.title())
            for i,method in enumerate(METHODS):
                vals=[r[field]*scale for r in summary['rows'] if r['policy_model']==model and r['method']==method]
                for k,value in enumerate(vals):
                    ax.scatter(x[i]+(k-.5)*.07,value,s=28,marker=('o','^')[k],color='black',zorder=3)
        ax.set_xticks(range(4),['Retain','Greedy','Local','Babirusa']);ax.set_ylabel(label)
        ax.set_ylim(bottom=0);ax.grid(axis='y',alpha=.2);ax.set_axisbelow(True)
        if field=='timely_fraction':ax.set_ylim(0,105)
    axes[0].legend(frameon=False)
    fig.suptitle('Shared switching policy and unchanged BFT engine; markers = two seed blocks\n'
        'Three offered originals/run; 24 s observation; development evidence')
    for suffix in ('png','pdf'):fig.savefig(output/f'adaptive_service_comparison.{suffix}',dpi=220)
    plt.close(fig)


def report(summary,output,study):
    lines=['# Measured complete-path policy: adaptive-service development 001','',
        f"All {summary['runs']} assigned runs completed and passed both public-prefix and controller audits. "
        f"The predeclared Babirusa expansion gate **{'passed' if summary['gate']['passed'] else 'did not pass'}**.",
        '', 'Two new seed blocks share the same three-original workload, 24 replica processes, physical fault schedule, '
        'public path observations and certified transition mechanism. The common inherited experiment configuration '
        'explicitly waives initial-genesis residence; newly activated epochs have a 10 s minimum residence. Only the advisory cost model and '
        'selector vary. Measured policies use the previously frozen completed-stage profile and its predeclared constant estimator. '
        'The shared model comparison and the incremental Babirusa comparison answer different questions.', '',
        '| Model | Selector | Timely global, 8 s | Observed by 24 s | Capped global follow-up (s) | Controller CPU (s/run) | Paid evaluations/run | Activated/run |',
        '| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |']
    for r in summary['aggregate']:
        lines.append(f"| {r['policy_model']} | {r['method']} | {100*r['timely_fraction']:.1f}% | {100*r['observed_fraction']:.1f}% | "
            f"{r['capped_global_ms']/1000:.3f} | {r['inclusive_controller_cpu_ms']/1000:.3f} | {r['paid_evaluations']:.1f} | {r['activated']:.1f} |")
    lines+=['','## Exact paired Babirusa gate','',
        'The gate requires a mean timely-fraction advantage of at least 0.10 against both measured greedy and measured local search, '
        'positive differences in every seed and no lower global observation fraction. No operation-level independence or significance claim is made.','']
    for c in summary['gate']['contrasts']:
        values=', '.join(f"{p['seed']}: {p['timely_fraction_difference']:+.3f}" for p in c['pairs'])
        lines.append(f"- Against {c['comparator']}: mean timely difference {c['mean_timely_fraction_difference']:+.3f}; "
            f"seed differences {values}; gate {'passes' if c['passes'] else 'fails'}.")
    lines+=['','## Interpretation and limits','',
        'All planned signed originals remain in denominators even if admission or global propagation fails. '
        'First polls are upper bounds on visibility. Capped follow-up includes unfinished originals and the administrative cutoff; '
        'it is not a completed-only latency estimate. Every deadline matures before cutoff. '
        'Inclusive controller CPU already contains monitoring, public-proof verification and search: invocation CPU must not be added again.', '',
        'The measured gate refuses unsupported complete-path forecasts and avoids inventing future workload. '
        'Completed-stage quantiles and their engineering margins are not confidence or worst-case delay bounds. '
        'A missing measured view-recovery component remains unsupported when a current quorum-consistent leader is unavailable. '
        'The exact rejection reasons, supported counts, paid calls and transition statuses are retained for every seed in `summary.json`.', '',
        'This is a short synthetic development screen with two independent seed blocks, not a confirmatory or sustained-load study. '
        'Temporal OS jitter remains. Both policy models use the PBFT-inspired engine; the separate static Basic HotStuff benchmark '
        'does not turn this into a comparison of two complete hierarchical key-management systems.', '',
        'The team serialized its live studies, but unrelated long-running computation was active on the shared host. '
        'No CPU pinning or exclusive-host allocation was used; timing differences remain subject to contention and OS jitter.', '',
        f'[Raw study]({study}) · [Frozen plan]({study}/plan.json) · [Execution receipt]({study}/receipt.json) · '
        '[Complete seed results](seed_results.csv) · [Machine-readable analysis](summary.json) · [Chart](adaptive_service_comparison.png)']
    (output/'REPORT.md').write_text('\n'.join(lines)+'\n')


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--study',type=Path,required=True)
    parser.add_argument('--output',type=Path,required=True)
    args=parser.parse_args();plan,receipt,rows=load(args.study)
    summary=analyze(plan,receipt,rows)
    args.output.mkdir(parents=True,exist_ok=False)
    (args.output/'summary.json').write_bytes(canonical(summary)+b'\n')
    fields=['index','seed','policy_model','method','offered','timely','observed','timely_fraction','observed_fraction',
        'capped_global_ms','rotate_exposure_ms','revoke_exposure_ms','inclusive_controller_cpu_ms',
        'invocation_cpu_ms','paid_evaluations','activated']
    with (args.output/'seed_results.csv').open('w',newline='') as stream:
        writer=csv.DictWriter(stream,fieldnames=fields);writer.writeheader()
        writer.writerows({k:r[k] for k in fields} for r in rows)
    plot(summary,args.output);report(summary,args.output,args.study.resolve())
    files={p.name:file_hash(p) for p in args.output.iterdir() if p.is_file()}
    (args.output/'report_manifest.json').write_bytes(canonical(dict(renderer_sha256=file_hash(Path(__file__)),files=files))+b'\n')
    print(json.dumps(dict(runs=summary['runs'],gate=summary['gate'],output=str(args.output))))


if __name__=='__main__':main()
