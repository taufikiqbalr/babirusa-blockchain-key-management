#!/usr/bin/env python3
"""Plot the frozen matched-parent operator study without rerunning optimization.

Every panel displays all twelve physical-seed means across six fixed profiles.
Win/tie/loss annotations retain all 72 paired cases. CPU-prefix differences
between intentionally identical controls are explicitly not algorithm novelty.
No operator/runtime source or raw experiment artifact is changed.
"""
from __future__ import annotations

import argparse
from collections import Counter,defaultdict
import csv
from hashlib import sha256
import json
import math
from pathlib import Path
import shutil
from statistics import fmean
import sys

CONTRASTS=(
    ('family','family_donation','ordinary_recombination','Donation vs ordinary recombination'),
    ('family','family_donation','recipient_only_neighbor','Donation vs recipient-only neighbor'),
    ('relocation','island_relocation','independent_scout','Island relocation vs independent scout'),
    ('refinement','tusk_refinement','uniform_feasible_neighbor','Tusk vs uniform neighbor: identical sampler'),
)
REGIMES=(('evaluations',40),('evaluations',120),('cpu',2.),('cpu',5.))


def canonical(value):
    return json.dumps(value,sort_keys=True,separators=(',',':'),allow_nan=False,ensure_ascii=True).encode()


def file_hash(path):
    result=sha256()
    with Path(path).open('rb') as stream:
        for chunk in iter(lambda:stream.read(1024*1024),b''):result.update(chunk)
    return result.hexdigest()


def read_json(path):return json.loads(Path(path).read_text())


def load(study):
    supplied=Path(study).resolve()
    run=supplied if (supplied/'receipt.json').is_file() else supplied/'run'
    receipt=read_json(run/'receipt.json')
    if receipt.get('objective_label')!='unchanged_stage4_forecast':
        raise ValueError('this renderer targets the frozen unchanged-forecast operator study')
    if receipt.get('completed') is not True or receipt.get('invocations')!=2016:
        raise ValueError('requires the complete frozen 2016-arm study; no selective cell rendering')
    inputs={str(run/'receipt.json'):file_hash(run/'receipt.json')}
    for name,expected in receipt['artifacts'].items():
        if Path(name).name!=name:raise ValueError('unexpected attribution artifact path')
        path=run/name;actual=file_hash(path)
        if actual!=expected:raise ValueError('frozen artifact digest changed: '+name)
        inputs[str(path)]=actual
    plan=read_json(run/'plan.json');endpoints=read_json(run/'endpoints.json');saved=read_json(run/'summary.json')
    if sha256(canonical(plan)).hexdigest()!=receipt['plan_hash']:
        raise ValueError('plan identity changed')
    if len(endpoints)!=2016 or len(plan['public_seeds'])!=12 or len(plan['profiles'])!=6:
        raise ValueError('requires all twelve seeds, six profiles and 2016 frozen arms')
    if [(r['kind'],r['value']) for r in plan['regimes']]!=list(REGIMES):
        raise ValueError('budget regimes differ from the complete frozen study')
    if saved['invocation_count']!=2016 or saved.get('invalid_operator_sample_arms')!=0:
        raise ValueError('invalid/zero-sample arms require an explicit missing-data plot instead of this complete plot')
    wrapper=run.parent
    contract=wrapper/'source_contract.json'
    if contract.is_file():
        inputs[str(contract)]=file_hash(contract)
        if (wrapper/'source_changed.json').exists():raise ValueError('executed study source changed')
        for name,expected in receipt.get('source_manifest',{}).items():
            path=wrapper/'source'/name
            if file_hash(path)!=expected:raise ValueError('preserved executed source differs: '+name)
            inputs[str(path)]=expected
    allowed={(case['case_id'],group,operator,kind,value)
        for case in plan['cases'] for group,operators in plan['groups'].items() for operator in operators
        for kind,value in REGIMES}
    actual_keys=[]
    for row in endpoints:
        key=(row['case_id'],row['group'],row['operator'],row['budget_kind'],row['budget_value'])
        if key not in allowed:raise ValueError('endpoint outside predeclared operator matrix')
        if row.get('operator_sample_valid') is not True:raise ValueError('invalid operator sample was retained; explicit missing-data rendering required')
        if row['budget_kind']=='evaluations' and row['evaluations']!=row['budget_value']:
            raise ValueError('fixed-count arm did not use its paid count')
        actual_keys.append(key)
    if len(set(actual_keys))!=len(actual_keys) or set(actual_keys)!=allowed:
        raise ValueError('missing or repeated attribution arm')
    return run,plan,receipt,endpoints,saved,inputs


def contrasts(plan,endpoints,saved):
    paired=[];seed_rows=[];summaries=[]
    indexed={(r['case_id'],r['group'],r['operator'],r['budget_kind'],r['budget_value']):r for r in endpoints}
    for group,proposed,baseline,label in CONTRASTS:
        for kind,value in REGIMES:
            block=[]
            for case in plan['cases']:
                left=indexed[(case['case_id'],group,proposed,kind,value)]
                right=indexed[(case['case_id'],group,baseline,kind,value)]
                if left['public_seed']!=right['public_seed'] or left['profile']!=right['profile']:
                    raise ValueError('unmatched parent case/profile/seed')
                a,b=left['selected_score_ms'],right['selected_score_ms']
                tie=math.isclose(a,b,rel_tol=1e-12,abs_tol=1e-9)
                row=dict(case_id=case['case_id'],seed=left['public_seed'],profile=left['profile'],
                    group=group,proposed=proposed,baseline=baseline,label=label,budget_kind=kind,budget_value=value,
                    proposed_score_ms=a,baseline_score_ms=b,relative_gain_percent=100*(b-a)/max(abs(b),1e-12),
                    outcome='tie' if tie else ('win' if a<b else 'loss'),
                    proposed_paid_calls=left['evaluations'],baseline_paid_calls=right['evaluations'],
                    proposed_cpu_ms=left['external_cpu_ms'],baseline_cpu_ms=right['external_cpu_ms'])
                block.append(row);paired.append(row)
            if len(block)!=72:raise ValueError('a plot contrast does not retain all 72 cases')
            counts=Counter(r['outcome'] for r in block)
            mean_by_seed=[]
            for seed in plan['public_seeds']:
                batch=[r for r in block if r['seed']==seed]
                if len(batch)!=6:raise ValueError('seed mean does not contain all six profiles')
                row=dict(seed=seed,group=group,proposed=proposed,baseline=baseline,label=label,
                    budget_kind=kind,budget_value=value,relative_gain_percent=fmean(r['relative_gain_percent'] for r in batch),
                    profiles=6,proposed_paid_calls=fmean(r['proposed_paid_calls'] for r in batch),
                    baseline_paid_calls=fmean(r['baseline_paid_calls'] for r in batch),
                    proposed_cpu_ms=fmean(r['proposed_cpu_ms'] for r in batch),baseline_cpu_ms=fmean(r['baseline_cpu_ms'] for r in batch))
                seed_rows.append(row);mean_by_seed.append(row['relative_gain_percent'])
            cached=next(r for r in saved['paired_contrasts'] if r['group']==group and r['baseline']==baseline
                and r['budget_kind']==kind and r['budget_value']==value)
            for outcome,key in (('win','paired_wins'),('tie','paired_ties'),('loss','paired_losses')):
                if counts[outcome]!=cached[key]:raise ValueError('cached paired-count summary differs from endpoints')
            if not math.isclose(fmean(mean_by_seed),100*cached['mean_relative_difference'],rel_tol=1e-10,abs_tol=1e-10):
                raise ValueError('cached seed-mean contrast differs from endpoints')
            if group=='refinement' and kind=='evaluations':
                checked=('selected_score_ms','initial_best_parent_score_ms','best_gain_over_initial_parents_ms',
                    'mean_signed_recipient_gain_ms','offspring_calls','duplicate_calls','evaluations')
                for case in plan['cases']:
                    a=indexed[(case['case_id'],group,proposed,kind,value)]
                    b=indexed[(case['case_id'],group,baseline,kind,value)]
                    if any(a[field]!=b[field] for field in checked):
                        raise ValueError('intentionally identical fixed-count controls differ in their paid outcomes')
                if counts['tie']!=72:raise ValueError('fixed-count null control is not exactly tied')
            summaries.append(dict(group=group,proposed=proposed,baseline=baseline,label=label,budget_kind=kind,budget_value=value,
                case_count=72,independent_seed_blocks=12,wins=counts['win'],ties=counts['tie'],losses=counts['loss'],
                mean_relative_gain_percent=fmean(mean_by_seed),seed_mean_relative_gain_percent=mean_by_seed,
                interpretation='positive favors first named operator; fixed parents; descriptive only',
                identical_operator_control=group=='refinement'))
    return paired,seed_rows,summaries


def regime_label(kind,value):
    return f'{int(value)} paid evaluations' if kind=='evaluations' else f'{value:g} ms CPU target'


def plot_contrasts(seed_rows,summaries,output):
    import matplotlib
    matplotlib.use('Agg')
    import matplotlib.pyplot as plt
    plt.rcParams.update({'font.size':9,'pdf.fonttype':42,'ps.fonttype':42})
    fig,axes=plt.subplots(4,4,figsize=(15,10),sharex=True,layout='constrained')
    for row_index,(group,proposed,baseline,label) in enumerate(CONTRASTS):
        all_values=[r['relative_gain_percent'] for r in seed_rows if r['proposed']==proposed and r['baseline']==baseline]
        lo=min(0.,min(all_values));hi=max(0.,max(all_values));margin=max(1.,.08*(hi-lo))
        for column,(kind,value) in enumerate(REGIMES):
            ax=axes[row_index,column]
            values=[r['relative_gain_percent'] for r in seed_rows if r['proposed']==proposed and r['baseline']==baseline
                and r['budget_kind']==kind and r['budget_value']==value]
            summary=next(r for r in summaries if r['proposed']==proposed and r['baseline']==baseline
                and r['budget_kind']==kind and r['budget_value']==value)
            if len(values)!=12:raise ValueError('plot would omit independent seed blocks')
            color='#777777' if group=='refinement' else '#315F85'
            ax.axhline(0,color='black',lw=.8)
            ax.vlines(range(1,13),0,values,color=color,alpha=.35,lw=1)
            ax.scatter(range(1,13),values,color=color,s=20,zorder=3)
            ax.axhline(summary['mean_relative_gain_percent'],color='#A84235',ls='--',lw=1)
            ax.set_ylim(lo-margin,hi+margin);ax.set_xlim(.3,12.7)
            ax.set_xticks((1,4,8,12));ax.grid(axis='y',alpha=.15)
            ax.set_title(f"{regime_label(kind,value)}\nmean {summary['mean_relative_gain_percent']:+.2f}%; W/T/L {summary['wins']}/{summary['ties']}/{summary['losses']}",fontsize=9)
            if column==0:ax.set_ylabel(label.replace(' vs ','\nvs ')+ '\nRelative score gain (%)')
            if row_index==3:
                ax.set_xlabel('Seed block (six-profile mean)')
                ax.set_facecolor('#F4F4F4')
            ax.spines[['top','right']].set_visible(False)
    fig.suptitle('Matched-parent operator attribution: all twelve seed means and all 72 paired-case outcomes\n'
        'Dashed line: seed mean; zero: tie. Positive favors first named operator. CPU null-control differences reflect unequal prefixes.',fontsize=12)
    for suffix in ('png','pdf'):fig.savefig(output/f'operator_paired_contrasts.{suffix}',dpi=220)
    plt.close(fig)


def plot_null_prefixes(seed_rows,output):
    import matplotlib
    matplotlib.use('Agg')
    import matplotlib.pyplot as plt
    fig,axes=plt.subplots(2,2,figsize=(11.8,6.9),sharex=True,layout='constrained')
    colors=('#315F85','#B16D38')
    for column,value in enumerate((2.,5.)):
        block=[r for r in seed_rows if r['group']=='refinement' and r['budget_kind']=='cpu' and r['budget_value']==value]
        for row_index,(field,label) in enumerate((('paid_calls','Actual paid calls'),('cpu_ms','Actual external CPU (ms)'))):
            ax=axes[row_index,column]
            for index,(prefix,name) in enumerate((('proposed','Tusk refinement'),('baseline','Uniform feasible neighbor'))):
                vals=[r[prefix+'_'+field] for r in block]
                ax.scatter([i+1+(index-.5)*.16 for i in range(12)],vals,color=colors[index],s=25,label=name)
            for i,row in enumerate(block):
                ax.plot((i+1-.08,i+1+.08),(row['proposed_'+field],row['baseline_'+field]),color='#BBBBBB',lw=.8,zorder=0)
            if row_index==1:ax.axhline(value,color='black',ls='--',lw=.9,label='Nominal CPU target')
            ax.set_ylabel(label);ax.set_title(f'{value:g} ms target: same sampler, observed prefixes')
            ax.set_xticks((1,4,8,12));ax.set_ylim(bottom=0);ax.grid(axis='y',alpha=.2)
            ax.spines[['top','right']].set_visible(False)
            if row_index==1:ax.set_xlabel('Seed block (mean over all six profiles)')
    axes[0,0].legend(frameon=False,fontsize=9)
    fig.suptitle('Identity control: fixed-count paths tie; CPU-limited paths can stop at different prefixes\n'
        'All twelve seed means shown. Actual CPU includes setup/report work and may exceed the cooperative target.',fontsize=12)
    for suffix in ('png','pdf'):fig.savefig(output/f'operator_identical_control_prefixes.{suffix}',dpi=220)
    plt.close(fig)


def save_csv(path,rows):
    with path.open('w',newline='') as stream:
        writer=csv.DictWriter(stream,fieldnames=list(rows[0]));writer.writeheader();writer.writerows(rows)


def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--study',required=True,type=Path)
    p.add_argument('--output',required=True,type=Path);p.add_argument('--validate-only',action='store_true');args=p.parse_args()
    renderer=Path(__file__).resolve();before=file_hash(renderer)
    run,plan,receipt,endpoints,saved,inputs=load(args.study)
    pairs,seeds,summaries=contrasts(plan,endpoints,saved)
    if args.validate_only:
        print(json.dumps(dict(invocations=len(endpoints),paired_cases=len(pairs),contrasts=len(summaries),
            fixed_count_identical_controls=True,source_sha256=before,raw_root=str(run))))
        return
    args.output.mkdir(parents=True,exist_ok=False)
    shutil.copyfile(renderer,args.output/renderer.name)
    provenance=dict(schema='stage5b/operator-attribution-plot-receipt/v1',raw_input_root=str(run),
        plot_source_sha256=before,input_sha256=inputs,plan_hash=receipt['plan_hash'],invocations=len(endpoints),
        complete_case_pairs=len(pairs),seeds_per_panel=12,profiles_per_seed=6,paired_cases_per_panel=72,
        immutable_raw_source=True,execution='read retained objective endpoints; no optimizer, fitness or BFT rerun',
        scope='conditional fixed-parent operators only; no end-to-end optimizer/service or novelty confirmation',
        host='shared host; no whole-host CPU isolation or CPU pinning claimed; measured CPU prefixes include jitter')
    (args.output/'input_and_plot_source_receipt.json').write_bytes(canonical(provenance)+b'\n')
    save_csv(args.output/'all_paired_cases.csv',pairs);save_csv(args.output/'all_seed_means.csv',seeds)
    (args.output/'summary.json').write_bytes(canonical(summaries)+b'\n')
    plot_contrasts(seeds,summaries,args.output);plot_null_prefixes(seeds,args.output)
    if file_hash(renderer)!=before:raise RuntimeError('plotting source changed during rendering; preserve results as failed')
    lines=['# Matched-parent operator attribution: complete frozen study','',
        'All 2016 retained arms are used. Each comparison contains 72 matched cases across six profiles and twelve public seeds. '
        'Each plotted dot is one seed mean across all six profiles; win/tie/loss annotations retain every paired case. '
        'The physical seed, not the 72 cases or individual paid candidates, is the replication unit.','',
        'Family donation has negative mean relative score gains against recipient-only neighbors at both fixed evaluation budgets. '
        'Tusk refinement and its uniform feasible-neighbor control are intentionally the same sampler and tie in all 144 fixed-count pairs. '
        'Differences under cooperative CPU limits reflect different observed prefixes and timing, not algorithmic novelty.','',
        '| Proposed operator | Comparator | Regime | Mean relative gain | Wins / ties / losses |',
        '| --- | --- | --- | ---: | ---: |']
    for row in summaries:
        lines.append(f"| {row['proposed']} | {row['baseline']} | {regime_label(row['budget_kind'],row['budget_value'])} | "
            f"{row['mean_relative_gain_percent']:+.2f}% | {row['wins']} / {row['ties']} / {row['losses']} |")
    lines+=['',
        'Relative gain is 100 × (baseline best paid score − proposed best paid score) / |baseline best paid score|; positive favors the first operator. '
        'The selected score includes the same three paid parent assessments and any declared paid setup calls. Parent centers stay fixed and offspring never become parents. '
        'Relocation and its scout control both pay four repeated setup assessments, so comparisons remain within each operator group.','',
        'These are conditional variation microtrials using the unchanged Stage 4 synthetic objective. They do not establish complete-optimizer superiority, '
        'a benefit from adaptive cooperation in a live BFT service, or a new consensus mechanism. CPU targets are cooperative, retain actual overshoot and permit '
        'different prefix lengths. The host was shared; there was no whole-host isolation or CPU pinning. All count-controlled losses, CPU outcomes and identity checks remain visible.','',
        '[Paired contrasts](operator_paired_contrasts.png) · [Identical-control prefixes](operator_identical_control_prefixes.png) · '
        '[All case pairs](all_paired_cases.csv) · [All seed means](all_seed_means.csv) · [Source/input digests](input_and_plot_source_receipt.json)']
    (args.output/'REPORT.md').write_text('\n'.join(lines)+'\n')
    outputs={str(path.relative_to(args.output)):file_hash(path) for path in args.output.iterdir() if path.is_file()}
    (args.output/'receipt.json').write_bytes(canonical(dict(completed=True,plot_source_unchanged=True,
        plot_source_sha256=before,outputs=outputs,input_receipt_sha256=file_hash(args.output/'input_and_plot_source_receipt.json')))+b'\n')
    print(json.dumps(dict(completed=True,invocations=len(endpoints),case_pairs=len(pairs),output=str(args.output))))


if __name__=='__main__':main()
