#!/usr/bin/env python3
"""Complete two-cohort T search comparison, paid family attribution and budget curves."""
from __future__ import annotations
import argparse
from collections import defaultdict
import csv
import json
import math
from pathlib import Path
import statistics

import run_stage6t_search as runner
import report_stage6d_search as old
from abobft.common import canonical
from abobft.stage5 import benchmarks

ROOT=runner.ROOT

def summarize(plan,rows):
    expected={(c['case_id'],m,b['kind'],b['value']) for c in plan['cases'] for m in plan['cohorts'][c['cohort']]['methods'] for b in plan['budgets']}
    keys=[(r['case_id'],r['method'],r['budget_kind'],r['budget_value']) for r in rows]
    if len(set(keys))!=len(keys) or set(keys)!=expected:raise ValueError('incomplete or duplicated cohort endpoint matrix')
    summaries,pairs=[],[]
    for cohort,spec in plan['cohorts'].items():
        cohort_cases=[c for c in plan['cases'] if c['cohort']==cohort]
        case_ids={c['case_id'] for c in cohort_cases}
        subset=[r for r in rows if r['cohort']==cohort]
        if any(r['case_id'] not in case_ids or r['method'] not in spec['methods'] for r in subset):raise ValueError('cohort endpoint mislabeled')
        adapted=dict(plan,cases=cohort_cases,methods=spec['methods'],primary_profiles=spec['primary_profiles'],supplemental_profiles=spec['supplemental_profiles'])
        result=old.summarize(adapted,subset)
        summaries.extend(dict(r,cohort=cohort) for r in result['summary'])
        for r in result['paired_comparisons']:
            primary=f'{cohort}:babirusa_vs_{r["baseline"]}' in plan['primary_contrasts']
            principal=f'{cohort}:babirusa_vs_{r["baseline"]}:{r["budget_kind"]}:{r["budget_value"]:g}'==plan.get('principal_contrast')
            pairs.append(dict(r,cohort=cohort,primary_comparison=primary,principal_comparison=principal,planned_family_size=22))
    # Correct together without ever pooling cohort effect values or profile means.
    for budget in plan['budgets']:
        group=[r for r in pairs if (r['budget_kind'],r['budget_value'])==(budget['kind'],budget['value'])]
        if len(group)!=22:raise ValueError('planned multiplicity slots changed')
        for row in group:row['holm_adjusted_p']=None
        running=0.
        for pos,row in enumerate(sorted((r for r in group if r['two_sided_signflip_p'] is not None),key=lambda r:r['two_sided_signflip_p'])):
            running=max(running,min(1.,(22-pos)*row['two_sided_signflip_p']));row['holm_adjusted_p']=running
    return dict(schema='stage6t/search-summary/v1',split=plan['split'],summary=summaries,paired_comparisons=pairs,cohorts=plan['cohorts'],planned_comparator_slots_per_budget=22,scope='separate legacy forecast and topology proxy cohorts; no delivered service or pooled objective inference',inference='profiles averaged only within their cohort and seed; exact two-sided seed sign-flip; joint22-slot Holm per budget, missing slots retained')

def write_csv(path,rows):
    with Path(path).open('x',newline='') as f:
        if rows:
            fields=list(dict.fromkeys(k for r in rows for k in r));w=csv.DictWriter(f,fieldnames=fields);w.writeheader();w.writerows(rows)

def family_summary(plan,rows,auditions):
    expected={(c['case_id'],m,b['kind'],b['value']) for c in plan['cases'] for m in plan['cohorts'][c['cohort']]['methods'] for b in plan['budgets']}
    actual=[(r['case_id'],r['method'],r['budget_kind'],r['budget_value']) for r in rows]
    if len(actual)!=len(set(actual)) or set(actual)!=expected:raise ValueError('family attribution matrix incomplete')
    groups=defaultdict(list);pair_groups=defaultdict(list)
    for row in rows:
        spec=plan['cohorts'][row['cohort']]
        if row['profile'] in spec['primary_profiles']:groups[(row['cohort'],row['budget_kind'],row['budget_value'],row['method'])].append(row)
    for pair in auditions:
        if pair['profile'] in plan['cohorts'][pair['cohort']]['primary_profiles']:pair_groups[(pair['cohort'],pair['budget_kind'],pair['budget_value'],pair['method'])].append(pair)
    summaries=[]
    for key,batch in sorted(groups.items()):
        pairs=pair_groups[key];complete=[p for p in pairs if p.get('complete') is True]
        credits=[p.get('incremental_credit') for p in complete if type(p.get('incremental_credit')) in (int,float)]
        advantages=[p['same_parent_signed_advantage_ms'] for p in complete if type(p.get('same_parent_signed_advantage_ms')) in (int,float) and math.isfinite(p['same_parent_signed_advantage_ms'])]
        summaries.append(dict(cohort=key[0],budget_kind=key[1],budget_value=key[2],method=key[3],planned_invocations=len(batch),invocations_with_donor_calls=sum(r['donor_calls']>0 for r in batch),donor_calls=sum(r['donor_calls'] for r in batch),donor_repeated_calls=sum(r['donor_repeated_calls'] for r in batch),donor_new_global_bests=sum(r['donor_new_global_bests'] for r in batch),duplicate_calls=sum(r['duplicate_calls'] for r in batch),paid_calls=sum(r['evaluations'] for r in batch),complete_paid_auditions=len(complete),incomplete_paid_auditions=len(pairs)-len(complete),recorded_incremental_credits=len(credits),positive_credits=sum(v>0 for v in credits),zero_credits=sum(v==0 for v in credits),negative_credits=sum(v<0 for v in credits),mean_incremental_credit=None if not credits else statistics.fmean(credits),comparable_same_parent_auditions=len(advantages),unidentified_same_parent_auditions=len(pairs)-len(advantages),second_better=sum(v>0 and not math.isclose(v,0.,abs_tol=1e-9) for v in advantages),second_tied=sum(math.isclose(v,0.,abs_tol=1e-9) for v in advantages),second_worse=sum(v<0 and not math.isclose(v,0.,abs_tol=1e-9) for v in advantages),mean_signed_same_parent_advantage_ms=None if not advantages else statistics.fmean(advantages),scope='descriptive actual paid auditions; signed advantages preserve losses; failed/incomplete unknown, not zero; clamped schedule credit is not signed quality gain or whole-search causal superiority'))
    return summaries

def convergence_rows(plan,curves,endpoints):
    lookup={(r['case_id'],r['method'],r['budget_kind'],r['budget_value']):r for r in endpoints};groups=defaultdict(list)
    curve_keys=[(r['case_id'],r['method'],r['budget_kind'],r['budget_value']) for r in curves]
    if len(curve_keys)!=len(set(curve_keys)) or set(curve_keys)!=set(lookup):raise ValueError('curve matrix incomplete or duplicated')
    best_final={}
    for row in endpoints:
        if row['assessed_endpoint']:
            key=row['case_id'],row['budget_kind'],row['budget_value']
            best_final[key]=min(best_final.get(key,math.inf),row['selected_score_ms'])
    for item in curves:
        key=(item['case_id'],item['method'],item['budget_kind'],item['budget_value']);endpoint=lookup[key]
        prefix=item['best_paid_prefix_scores_ms']
        if any(item[k]!=endpoint[k] for k in ('cohort','profile','public_seed')):raise ValueError('curve metadata differs from endpoint')
        if len(prefix)!=endpoint['evaluations']:raise ValueError('curve paid prefix differs from endpoint')
        known=[v for v in prefix if v is not None]
        if any(type(v) not in (int,float) or not math.isfinite(v) for v in known) or any(b>a+1e-8 for a,b in zip(known,known[1:])):raise ValueError('invalid best-paid convergence sequence')
        if endpoint['assessed_endpoint'] and (not known or not math.isclose(known[-1],endpoint['selected_score_ms'],rel_tol=1e-12,abs_tol=1e-8)):raise ValueError('curve endpoint differs from selected paid choice')
        if item['budget_kind']!='evaluations' or item['profile'] not in plan['cohorts'][item['cohort']]['primary_profiles']:continue
        benchmark=best_final.get((item['case_id'],item['budget_kind'],item['budget_value']))
        for fe in range(1,int(item['budget_value'])+1):
            # A natural early stop keeps its last paid endpoint; it never receives another objective result.
            value=None if not prefix else prefix[min(fe,len(prefix))-1]
            gap=None if value is None or benchmark is None else (value-benchmark)/max(abs(benchmark),1e-12)
            groups[(item['cohort'],item['budget_value'],item['method'],fe,item['public_seed'])].append(gap)
    output=[]
    for (cohort,budget,method,fe,seed),values in sorted(groups.items()):
        expected=len(plan['cohorts'][cohort]['primary_profiles']);known=[x for x in values if x is not None]
        output.append(dict(cohort=cohort,budget=budget,method=method,paid_call_ceiling=fe,public_seed=seed,planned_profiles=expected,assessed_profiles=len(known),mean_relative_gap=None if len(known)!=expected else statistics.fmean(known),scope='best paid prefix versus common best final observed endpoint at this FE budget; cheap natural stops plateau, not extra paid calls; not oracle gap'))
    return output

def charts(output,summary,plan,curves,family):
    import matplotlib
    matplotlib.use('Agg')
    import matplotlib.pyplot as plt
    import numpy as np
    plt.rcParams.update({'font.size':8})
    budgets=plan['budgets'];cohorts=list(plan['cohorts']);colors=plt.get_cmap('tab20')
    curve_groups=defaultdict(list)
    for row in curves:curve_groups[(row['cohort'],row['budget'],row['method'],row['paid_call_ceiling'])].append(row['mean_relative_gap'])
    fig,axes=plt.subplots(len(cohorts),len(budgets),figsize=(4.0*len(budgets),10),squeeze=False)
    for ci,cohort in enumerate(cohorts):
        for bi,budget in enumerate(budgets):
            ax=axes[ci,bi];batch=[r for r in summary['paired_comparisons'] if r['cohort']==cohort and (r['budget_kind'],r['budget_value'])==(budget['kind'],budget['value'])]
            for index,row in enumerate(batch):
                if row['mean_relative_improvement'] is None:ax.text(0,index,'unknown',color='gray',fontsize=6);continue
                interval=[100*v for v in row['bootstrap_95_interval']];ax.plot(interval,[index,index],color='orange' if row['representation_confounded'] else 'teal');ax.plot(100*row['mean_relative_improvement'],index,'o',color='teal',ms=3);ax.plot(100*row['mean_cpu_charged_relative_improvement'],index,'x',color='black',ms=3)
            ax.axvline(0,color='gray',lw=.7);ax.set_yticks(range(len(batch)),[r['baseline'] for r in batch]);ax.invert_yaxis();ax.grid(axis='x',alpha=.2);ax.set_title(f'{cohort}: {budget["kind"]} {budget["value"]:g}');ax.set_xlabel('T relative improvement (%)\npositive = lower model score')
    fig.suptitle('All planned contrasts: separate cohort seed means; joint22-slot Holm per budget')
    fig.text(.5,.015,'Lines: unadjusted95% seed bootstrap intervals; dots:model effects; black×:descriptive whole-CPU charge.\nOrange interval:nature representation/initialization differs. Unknown remains unknown. No service or new-consensus inference.',ha='center',fontsize=8)
    fig.tight_layout(rect=(0,.06,1,.95));savefig(output,fig,'paired_comparisons',plt)
    fig,axes=plt.subplots(len(cohorts),2,figsize=(15,10),squeeze=False)
    for ci,cohort in enumerate(cohorts):
        methods=plan['cohorts'][cohort]['methods']
        for bi,budget in enumerate((40,120)):
            ax=axes[ci,bi]
            for mi,method in enumerate(methods):
                points=[]
                for fe in range(1,budget+1):
                    values=curve_groups[(cohort,budget,method,fe)]
                    points.append(None if len(values)!=len(plan['public_seeds']) or any(v is None for v in values) else 100*statistics.fmean(values))
                ax.plot(range(1,budget+1),points,label=method,color=colors(mi),lw=1.2,ls='--' if mi>=10 else '-')
            ax.set_title(f'{cohort}: separate B{budget} trajectories');ax.set_xlabel('Paid objective-call ceiling (cheap stops plateau)');ax.set_ylabel('Gap to common best final observed score (%)');ax.grid(alpha=.2)
        axes[ci,1].legend(loc='upper left',bbox_to_anchor=(1.01,1),fontsize=6)
    fig.suptitle('Actual best paid FE prefixes; no fabricated geometric exploration or unpaid points');fig.tight_layout(rect=(0,.01,.87,.95));savefig(output,fig,'paid_FE_curves',plt)
    fig,axes=plt.subplots(len(cohorts),2,figsize=(13,10),squeeze=False)
    for ci,cohort in enumerate(cohorts):
        for mi,method in enumerate(plan['cohorts'][cohort]['methods']):
            batch=sorted([r for r in summary['summary'] if r['cohort']==cohort and r['method']==method and r['budget_kind']=='cpu'],key=lambda r:r['budget_value'])
            if batch:axes[ci,0].plot([r['median_cpu_ms'] for r in batch],[r['mean_best_observed_gap']*100 if r['mean_best_observed_gap'] is not None else np.nan for r in batch],marker='o',label=method,color=colors(mi),lw=1)
        ax=axes[ci,0];ax.set_title(f'{cohort}: independently executed CPU-target runs');ax.set_xlabel('Actual median whole-invocation CPU(ms), includes overruns');ax.set_ylabel('Mean gap to best observed endpoint(%)');ax.grid(alpha=.2)
        batch=[r for r in summary['summary'] if r['cohort']==cohort and r['budget_kind']=='evaluations' and r['budget_value']==120]
        ax=axes[ci,1];ax.barh(range(len(batch)),[r['median_cpu_ms'] for r in batch],color=[colors(plan['cohorts'][cohort]['methods'].index(r['method'])) for r in batch]);ax.set_yticks(range(len(batch)),[r['method'] for r in batch]);ax.invert_yaxis();ax.set_xlabel('Actual median whole-invocation CPU(ms)');ax.set_title(f'{cohort}: B120 computation cost, all controls')
    axes[0,0].legend(fontsize=5,ncol=2);fig.suptitle('Matched cooperative CPU targets are not identical consumedCPU; no throughput inference');fig.tight_layout(rect=(0,.01,1,.95));savefig(output,fig,'CPU_quality_cost',plt)
    fig,axes=plt.subplots(len(cohorts),3,figsize=(18,9),squeeze=False)
    for ci,cohort in enumerate(cohorts):
        batch=[r for r in family if r['cohort']==cohort and r['budget_kind']=='evaluations' and r['budget_value']==120]
        names=[r['method'] for r in batch]
        for j,(field,title) in enumerate((('donor_calls','Actual donor calls (repeats shaded)'),('complete_paid_auditions','Same-parent complete paid auditions'))):
            vals=[r[field] for r in batch];axes[ci,j].barh(range(len(batch)),vals,color='teal')
            if j==0:axes[ci,j].barh(range(len(batch)),[r['donor_repeated_calls'] for r in batch],color='orange',label='repeated paid donation geometry')
            axes[ci,j].set_yticks(range(len(batch)),names);axes[ci,j].invert_yaxis();axes[ci,j].set_title(f'{cohort}: {title}');axes[ci,j].set_xlabel('Count across all assigned primary profiles/seeds')
        ax=axes[ci,2];left=[0]*len(batch)
        for field,color in (('second_better','teal'),('second_tied','gray'),('second_worse','orange'),('unidentified_same_parent_auditions','lightgray')):
            values=[r[field] for r in batch];ax.barh(range(len(batch)),values,left=left,label=field,color=color);left=[a+b for a,b in zip(left,values)]
        ax.set_yticks(range(len(batch)),names);ax.invert_yaxis();ax.set_title(f'{cohort}: second vs min(parent,paid_solo)');ax.set_xlabel('Signed same-parent outcomes; unknown separate');ax.legend(fontsize=6)
    fig.suptitle('B120 paid-family engagement; counts are attribution observations, not superiority evidence');fig.tight_layout(rect=(0,.01,1,.95));savefig(output,fig,'family_attribution',plt)

def savefig(output,fig,name,plt):
    for suffix in ('png','pdf'):fig.savefig(output/f'{name}.{suffix}',dpi=180)
    plt.close(fig)

def report(input_dir,output):
    input_dir,output=Path(input_dir),Path(output);receipt=json.loads((input_dir/'receipt.json').read_text())
    if not receipt.get('completed'):raise ValueError('completed source-pinned study required')
    for name,wanted in receipt['artifacts'].items():
        if runner.sha(input_dir/name)!=wanted:raise ValueError('input artifact changed:'+name)
    manifest=json.loads((input_dir/'source_manifest.json').read_text())
    for name,wanted in manifest.items():
        if runner.sha(input_dir/'source'/name)!=wanted:raise ValueError('executed source changed:'+name)
    plan=json.loads((input_dir/'plan.json').read_text());runner.validate_plan(plan)
    rows=json.loads((input_dir/'endpoints.json').read_text());summary=summarize(plan,rows)
    attribution=json.loads((input_dir/'family_attribution.json').read_text());auditions=json.loads((input_dir/'paid_family_auditions.json').read_text());family=family_summary(plan,attribution,auditions)
    curves=convergence_rows(plan,[json.loads(x) for x in (input_dir/'convergence.jsonl').read_text().splitlines()],rows)
    output.mkdir(parents=True,exist_ok=False);runner.write_json(output/'summary.json',summary)
    for name,data in [('all_methods',summary['summary']),('all_paired_effects',summary['paired_comparisons']),('family_summary',family),('paid_family_auditions',auditions),('paid_FE_curves',curves)]:runner.write_json(output/(name+'.json'),data);write_csv(output/(name+'.csv'),data)
    charts(output,summary,plan,curves,family)
    lines=[f'# Stage6t {plan["split"]}: complete paid optimizer comparison','', '**Synthetic search objectives only: these are not measured finality/throughput, a validated service-cost model, or a new consensus proof.**','',f'All {receipt["invocations"]:,} planned invocations; {receipt["paid_calls"]:,} paid calls; {receipt["missing_paid_endpoints"]} unidentified paid endpoints. Legacy and topology profiles have separate seed means and tables. The latter are supplemental model evidence and never pooled into the former.','', 'Four development and sixteen validation blocks are disjoint. All64/1024-state legacy references and the four topology1024-state references are enumerated only after measured searches. All initialization, candidate generation, sorting, screening, paid auditions, repeats and whole-result costs are charged; no fitness memoization. Cheap controls stop naturally. CPU2/5ms are cooperative targets with actual overruns retained.','', 'T donor controls share their paid setup, while whole-search ablations later evolve different parents. random_cooperation means random-donor coupled cooperation, not ordinary GA recombination; paired_shake is the generic same-radius/screening/credit control. Frozen D/local/multistart/greedy/GA controls remain distinct compositions. PSO/GWO/HBA/SSA retain random-key representations/initialization and cannot isolate an operator. Same-parent paid audition credit is local descriptive attribution, not proof that the full method is superior.','']
    lines.extend([f'Principal predeclared contrast: `{plan.get("principal_contrast")}`. The other budgets, supporting contrasts and topology cohort remain fully reported; there is no post-outcome primary switch.',''])
    for cohort in plan['cohorts']:
        lines.extend([f'## {cohort} cohort',''])
        for budget in plan['budgets']:
            lines.extend([f'### {budget["kind"]} {budget["value"]:g}','','| Method | Assessed/planned | Median paid calls | WholeCPU(ms) | Overruns | Exacthits/assessed |','|---|---:|---:|---:|---:|---:|'])
            for r in summary['summary']:
                if (r['cohort'],r['budget_kind'],r['budget_value'])==(cohort,budget['kind'],budget['value']):lines.append(f'|{r["method"]}|{r["assessed_primary_rows"]}/{r["planned_primary_rows"]}|{r["median_evaluations"]:g}|{r["median_cpu_ms"]:.4f}|{r["cpu_overrun_rows"]}|{r["exact_hits"]}/{r["exact_assessed_rows"]}|')
            lines.extend(['','Positive effects favor T; all22 planned comparator slots jointly enter Holm within this budget. Bootstrap intervals are unadjusted seed-block intervals. CPU charge is a descriptive scalarization; topology adds measuredCPU, legacy retains its old deadline arithmetic.','','| Comparator | Effect(%) | 95%interval(%) | CPUcharged(%) | W/T/L;missing | Holm p |','|---|---:|---:|---:|---:|---:|'])
            for r in summary['paired_comparisons']:
                if (r['cohort'],r['budget_kind'],r['budget_value'])!=(cohort,budget['kind'],budget['value']):continue
                if r['mean_relative_improvement'] is None:effect=interval=charged=p='unknown'
                else:effect=f'{100*r["mean_relative_improvement"]:+.4f}';interval=str([round(100*x,4) for x in r['bootstrap_95_interval']]);charged=f'{100*r["mean_cpu_charged_relative_improvement"]:+.4f}';p=f'{r["holm_adjusted_p"]:.6f}'
                lines.append(f'|{r["baseline"]}|{effect}|{interval}|{charged}|{r["paired_case_wins"]}/{r["paired_case_ties"]}/{r["paired_case_losses"]};{r["missing_case_pairs"]}|{p}|')
            lines.append('')
    lines.extend(['All adverse/tied/missing effects remain. FE lines show actual paid prefixes and plateaus for natural early stops, not unique dots or invented3D search positions. The CPU-quality lines join separately executed target conditions at actual medianCPU; they are not a continuously observed CPU trajectory. Family engagement does not by itself establish value beyond local or multistart search.','', *[f'![{name}]({name}.png)\n' for name in ('paired_comparisons','paid_FE_curves','CPU_quality_cost','family_attribution')]])
    (output/'REPORT.md').write_text('\n'.join(lines))
    final=dict(schema='stage6t/search-report-receipt/v1',input_receipt=str((input_dir/'receipt.json').resolve()),input_receipt_sha256=runner.sha(input_dir/'receipt.json'),renderer_sha256=runner.sha(__file__),runner_sha256=runner.sha(ROOT/'scripts/run_stage6t_search.py'),cohort_endpoint_rows=dict(__import__('collections').Counter(r['cohort'] for r in rows)),paired_contrasts=len(summary['paired_comparisons']),artifacts={p.name:runner.sha(p) for p in output.iterdir() if p.is_file()})
    runner.write_json(output/'receipt.json',final);return final

def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--input',type=Path,required=True);p.add_argument('--output',type=Path,required=True);a=p.parse_args();print(json.dumps(report(a.input,a.output),sort_keys=True))
if __name__=='__main__':main()
