#!/usr/bin/env python3
"""Fresh paid optimizer study: frozen legacy forecast and separate topology proxy."""
from __future__ import annotations
import argparse
from collections import Counter
from copy import deepcopy
import csv
import itertools
import json
import math
from pathlib import Path
import platform
import random
import sys
import time

import run_stage6d_search as old
from abobft.common import Configuration, canonical, digest
from abobft.stage4 import selection
from abobft.stage5 import benchmarks, search as population

ROOT=old.ROOT
DEVELOPMENT_SEEDS=tuple(range(2026141951,2026141955))
VALIDATION_SEEDS=tuple(range(2026142101,2026142117))
PLAN_AMENDMENT=dict(
    schema='stage6t/fresh-confirmation-amendment/v1',
    reason='Prior validation completed11264 measured invocations but failed post-search trace audit: an unpaid CPU-boundary scout reset family credit without a paid row. Correct only that bookkeeping boundary; use fresh development and validation seeds.',
    prior_attempts_preserved=True,prior_validation_is_confirmation=False,
    outcome_unblinding='Root records that no performance outcomes were analyzed and no reports generated before this technical amendment; this is provenance, not independent authentication of human access.',
    prior_development_seeds=list(range(2026141901,2026141905)),
    prior_validation_seeds=list(range(2026142001,2026142017)),
    preserved_inputs={
        '/mnt/hdd/taufik_abobft_stage6t_20261031/plans_001/development.json':'14efca22ccd8ce54d818324303cde05424d8c76c918b21419c494f745fb31e64',
        '/mnt/hdd/taufik_abobft_stage6t_20261031/plans_001/validation.json':'b5e6b4dd49fe7e4acdb236104b0bdab7c1ea140ec539482517306c0ed9ecf25f',
        '/mnt/hdd/taufik_abobft_stage6t_20261031/validation_001/failure.json':'a499e5bcdd81eb3a2e720c088ac893b3852c91c5208d5a1c79b7db4be99d80d3',
        '/mnt/hdd/taufik_abobft_stage6t_20261031/study_failure_001.json':'31686e80c023a5204d812fc99a6761ea477b92ed0069b7285c624f22c92289bd'},
    unchanged='cohorts/profiles/objective coefficients/methods/budgets/22-slot Holm/principal contrast; no previous attempt deleted or relabeled successful')
METHODS=('babirusa','no_cooperation','random_cooperation','fixed_schedule','no_screening','paired_shake',
    'babirusa_d','local','multi_start_local','greedy','ga','retain','pso','gwo','hba','ssa')
TOPOLOGY_METHODS=('babirusa','no_cooperation','fixed_schedule','paired_shake','babirusa_d','local','multi_start_local','greedy')
NATURE=old.NATURE
NEW_METHODS=frozenset(METHODS[:6])
COUNT_BUDGETS=old.COUNT_BUDGETS
CPU_BUDGETS=old.CPU_BUDGETS
sha,write_json,source_manifest,copy_sources=old.sha,old.write_json,old.source_manifest,old.copy_sources

def topology_model():
    from abobft.stage6t import model
    return model

def make_case(cohort,profile,seed):
    if cohort=='legacy':case=old.make_case(profile,seed)
    elif cohort=='topology':case=topology_model().make_case(profile,seed)
    else:raise ValueError('unknown study cohort')
    case=deepcopy(case);case['cohort']=cohort
    case['case_id']=f'{cohort}:{profile}:{seed}'
    case['profile']=profile;case['public_seed']=seed
    return case

def study_plan(split):
    if split not in ('development','validation'):raise ValueError('unknown split')
    seeds=DEVELOPMENT_SEEDS if split=='development' else VALIDATION_SEEDS
    budgets=COUNT_BUDGETS if split=='development' else COUNT_BUDGETS+CPU_BUDGETS
    cohorts={
        'legacy':dict(profiles=list(old.PROFILES),primary_profiles=list(old.PROFILES[:-1]),supplemental_profiles=[old.PROFILES[-1]],methods=list(METHODS),objective='unchanged Stage4 PBFT-inspired engineering forecast'),
        'topology':dict(profiles=list(topology_model().PROFILES),primary_profiles=list(topology_model().PROFILES),supplemental_profiles=[],methods=list(TOPOLOGY_METHODS),objective='separate public directed-link topology timing/reliability proxy; never pooled with legacy'),
    }
    cases=[make_case(cohort,profile,seed) for seed in seeds for cohort,spec in cohorts.items() for profile in spec['profiles']]
    return dict(schema='stage6t/search-plan/v1',split=split,public_seeds=list(seeds),plan_amendment=deepcopy(PLAN_AMENDMENT),cohorts=cohorts,cases=cases,
        methods=list(METHODS),budgets=deepcopy(list(budgets)),cpu_candidate_ceiling=10000,
        invocation_count=sum(len(seeds)*len(c['profiles'])*len(c['methods'])*len(budgets) for c in cohorts.values()),
        planned_comparator_slots_per_budget=22,principal_contrast='legacy:babirusa_vs_multi_start_local:evaluations:120',primary_contrasts=['legacy:babirusa_vs_multi_start_local','legacy:babirusa_vs_local','legacy:babirusa_vs_babirusa_d'],
        family_attribution_contrasts=['no_cooperation','random_cooperation','fixed_schedule','no_screening','paired_shake'],
        method_labels=dict(random_cooperation='random-donor coupled cooperation; not ordinary genetic recombination',paired_shake='generic coupled-radius moves with the same screening and paid credit'),
        paid_accounting='all objective calls including setup/repeats/failures; one separate retention and at most one selected report assessment, all measured in whole invocation CPU',
        cpu_scope='matched cooperative2/5ms targets, not equal consumedCPU; candidate generation, sorting, screening, auditions, repair, result canonicalization and reporting included; overruns retained',
        objective_scope='legacy and topology means/seed statistics separate; topology score+wholeCPU descriptive, legacy deadline formula retained only for legacy',
        initialization='new six arms share paid setup and schedule controls; delegated D/local/greedy/GA unchanged; nature methods retain frozen random-key representation/initialization',
        inference='within-cohort primary profiles averaged per public seed; two-sided exact sign-flip; Holm all22 planned slots across both cohorts within each budget, unavailable slots retained',
        missing_endpoint='no unpaid retention substitute or zero-filled endpoint; any missing planned primary pair closes its inferential test',
        exact_reference='all legacy64/1024 references and all four topology1024 references enumerated after every measured invocation; never optimizer input',
        order='seed then cohort/profile/budget, seeded permutation of declared cohort methods',
        no_caching_or_MARL=True,no_score_memoization=True,input_design_before_development_outcomes=True,
        algorithm_source_frozen_before_validation=True,
        limitations=['Synthetic forecast/proxy search, not measured throughput, BFT safety or new consensus proof',
          'Topology cohort is a separately designed supplemental objective; no aggregate across objectives',
          'Old nature adaptations differ in latent representation and initialization; no operator-causal claim',
          'Within-run geometry screening retains no objective values for a new proposal; no cross-invocation state',
          'Whole-search ablations evolve different centres; same-parent paid auditions separately report their limited local comparison',
          'CPU targets are cooperative; all actualCPU/wall/overruns and natural cheap-control stopping retained',
          'Sixteen validation seed blocks are the inference units, not profiles or paid candidates',
          'Every adverse/tied/missing comparison remains; no promised winner or biological novelty inferred from a label'])

def validate_plan(plan):
    if canonical(plan)!=canonical(study_plan(plan.get('split'))):raise ValueError('loaded plan differs from predeclared T design')

def scalar(case,members,leader):
    if case['cohort']=='topology':return topology_model().score(case,members,leader)
    active=Configuration.from_dict(case['active'])
    return selection.forecast(case['snapshot'],active,members,leader,case['policy'],switching=(tuple(members),leader)!=(active.members,active.leader))['score_ms']

def assessment(case,active,members,leader):
    if case['cohort']=='topology':return {'score_ms':topology_model().score(case,members,leader)}
    return selection.forecast(case['snapshot'],active,members,leader,case['policy'],switching=(tuple(members),leader)!=(active.members,active.leader))

def run_method(case,method,budget):
    from abobft.stage6t import search
    start=time.process_time()
    if method not in (METHODS if case['cohort']=='legacy' else TOPOLOGY_METHODS):raise ValueError('method not assigned to cohort')
    ceiling=budget['value'] if budget['kind']=='evaluations' else 10000
    target=budget['value'] if budget['kind']=='cpu' else None
    if method in NATURE:
        legacy_case=deepcopy(case);legacy_case['policy']['budget']=ceiling
        remaining=None if target is None else max(1e-12,target-1000*(time.process_time()-start))
        result=population.run_search(legacy_case['snapshot'],Configuration.from_dict(case['active']),legacy_case['policy'],case['optimizer_seed'],method,budget_kind=budget['kind'],cpu_limit_ms=remaining)
        # The inherited adapter charges its own CPU; common reporting replaces it once with the external invocation CPU.
        population._charge_cpu(result['forecast'],case['snapshot'],case['policy'],0.0)
        result.setdefault('selected_call_id',None)
        result['representation']='random keys decoded to canonical set-and-leader'
    else:
        owned=deepcopy(case);active=Configuration.from_dict(owned['active'])
        if owned['cohort']=='legacy':rows,p=selection._inputs(owned['snapshot'],active,owned['policy'])
        else:rows,p={r['node']:r for r in owned['snapshot']['nodes']},dict(owned['policy'])
        retained=assessment(owned,active,active.members,active.leader);calls=0
        def objective(members,leader):
            nonlocal calls
            calls+=1
            return assessment(owned,active,members,leader)['score_ms']
        remaining=None if target is None else max(1e-12,target-1000*(time.process_time()-start))
        result=search.optimize(objective,rows,active,budget=ceiling,seed=owned['optimizer_seed'],method=method,domain_cap=p['domain_cap'],family_count=p['family_count'],cpu_limit_ms=remaining)
        if result['evaluations']!=calls:raise ValueError('paid objective accounting mismatch')
        selected=result.get('selected_call_id')
        reported=None if selected is None else assessment(owned,active,tuple(result['members']),result['leader'])
        result['retain_forecast']=retained;result['forecast']=reported
        result['native_forecast_accounting']=dict(paid_candidate_calls=calls,retention_assessments=1,report_assessments=int(selected is not None),total_calls=calls+1+int(selected is not None))
        result['representation']='direct canonical set-and-leader'
    result['cohort']=case['cohort'];canonical(result)
    return result

def audit_result(result,case,method,ceiling):
    from abobft.stage6t import search
    trace=result['evaluation_log'];rows={r['node']:r for r in case['snapshot']['nodes']};active=Configuration.from_dict(case['active']);seen=set()
    if len(trace)!=result['evaluations'] or len(trace)>ceiling:raise ValueError('paid ceiling mismatch')
    for index,row in enumerate(trace):
        choice=tuple(row['members']),row['leader']
        if row['call_id']!=index or not selection._feasible(*choice,rows,len(active.members),case['policy']['domain_cap']):raise ValueError('invalid paid proposal')
        if any(type(p) is not int or p<0 or p>=index for p in row.get('parent_call_ids',[])):raise ValueError('unpaid/future parent')
        expected=scalar(case,*choice)
        if row.get('objective_ok',True) is False or not math.isclose(row['score_ms'],expected,rel_tol=1e-12,abs_tol=1e-8):raise ValueError('paid scalar differs from cohort objective')
        seen.add(choice)
    selected=result.get('selected_call_id')
    if trace:
        best=min(range(len(trace)),key=lambda i:(trace[i]['score_ms'],i))
        if selected!=best or not math.isclose(result['selected_score'],trace[best]['score_ms'],rel_tol=1e-12,abs_tol=1e-8):raise ValueError('endpoint is not first best paid choice')
        if (tuple(result.get('members',trace[best]['members'])),result.get('leader',trace[best]['leader']))!=(tuple(trace[best]['members']),trace[best]['leader']):raise ValueError('endpoint geometry mismatch')
        if not math.isclose(result['forecast']['score_ms'],trace[best]['score_ms'],rel_tol=1e-12,abs_tol=1e-8):raise ValueError('selected report differs from paid scalar')
    elif selected is not None:raise ValueError('unpaid endpoint')
    if method not in NATURE:search.audit_trace(result,case['snapshot']['nodes'],active,domain_cap=case['policy']['domain_cap'])
    if result['native_forecast_accounting']!=dict(paid_candidate_calls=len(trace),retention_assessments=1,report_assessments=int(bool(trace)),total_calls=len(trace)+1+int(bool(trace))):raise ValueError('unpaid or missing assessment accounting')
    return len(seen)

def reference(case):
    if case['cohort']=='legacy':return old.reference(case)
    active=Configuration.from_dict(case['active']);rows={r['node']:r for r in case['snapshot']['nodes']};states=[]
    if len(rows)!=16 or len(active.members)!=4:raise ValueError('topology reference bounds changed')
    for members in itertools.combinations(sorted(rows),4):
        for leader in members:
            if selection._feasible(members,leader,rows,4,case['policy']['domain_cap']):states.append(dict(members=list(members),leader=leader,score_ms=scalar(case,members,leader)))
    if len(states)!=1024:raise ValueError('topology exact reference count changed')
    return dict(state_count=1024,optimum=min(states,key=lambda r:(r['score_ms'],r['members'],r['leader'])),states=states,access='postsearch only; not optimizer input')

def attribution(result,metadata):
    trace=result['evaluation_log'];pairs=[]
    def paid_score(call_id):
        if type(call_id) is not int or not 0<=call_id<len(trace):return None
        row=trace[call_id];value=row.get('score_ms')
        return value if row.get('objective_ok',True) and type(value) in (int,float) and math.isfinite(value) else None
    for pair in result.get('auditions',[]):
        parent,solo,second=(paid_score(pair.get(k)) for k in ('parent_call_id','solo_call_id','cooperative_call_id'))
        advantage=None if pair.get('complete') is not True or any(v is None for v in (parent,solo,second)) else min(parent,solo)-second
        pairs.append(dict(metadata,**pair,parent_paid_score_ms=parent,solo_paid_score_ms=solo,second_paid_score_ms=second,
            same_parent_signed_advantage_ms=advantage,signed_advantage_per_two_paid_calls=None if advantage is None else advantage/2,
            signed_comparison_scope='min(parent,paid_solo)-paid_second; positive favors second, negative retains loss; failed/incomplete unknown'))
    operators=Counter(r['operator'] for r in trace)
    donated=[r for r in trace if r.get('donor_family_id') is not None]
    best=math.inf;global_gains=0
    for row in trace:
        if row.get('objective_ok',True) and row['score_ms']<best:
            global_gains+=row.get('donor_family_id') is not None;best=row['score_ms']
    prefix_operators={'incumbent','feasible_repair','shared_greedy_setup','initial_honing','local_first_improvement'}
    prefix_calls=0
    for row in trace:
        if row['operator'] not in prefix_operators:break
        prefix_calls+=1
    summary=dict(metadata,evaluations=len(trace),operator_counts=dict(operators),auditions=len(pairs),complete_auditions=sum(p.get('complete') is True for p in pairs),incomplete_auditions=sum(p.get('complete') is not True for p in pairs),donor_calls=len(donated),donor_repeated_calls=sum(r.get('duplicate_of_call_id') is not None for r in donated),donor_new_global_bests=global_gains,duplicate_calls=sum(r.get('duplicate_of_call_id') is not None for r in trace),failed_objective_calls=sum(r.get('objective_ok',True) is False for r in trace),screening=result.get('screened_proposals'),initial_prefix_calls=prefix_calls,initial_prefix_budget_saturated=bool(trace) and prefix_calls==result.get('budget'),initial_prefix_cpu_expired=prefix_calls==len(trace) and result.get('cpu_boundary_stop') is True,recorded_objective_cpu_ms=sum(r.get('objective_cpu_ms',0.) for r in trace),scope='descriptive paid-trace attribution; whole-search ablations do not share later parents')
    return summary,pairs

def run_study(output,plan,*,development_receipt=None):
    validate_plan(plan)
    from abobft.stage6t import search
    if plan['split']=='validation':
        if development_receipt is None:raise ValueError('validation requires preserved completed development receipt')
        previous=json.loads(Path(development_receipt).read_text())
        if not previous.get('completed') or previous.get('split')!='development' or previous.get('plan_digest')!=digest(study_plan('development')):raise ValueError('development receipt differs from predeclared design')
        for name,wanted in previous['artifacts'].items():
            if sha(Path(development_receipt).parent/name)!=wanted:raise ValueError('development artifact changed')
    output=Path(output);output.mkdir(parents=True,exist_ok=False)
    manifest=source_manifest();copy_sources(output,manifest);write_json(output/'plan.json',plan);write_json(output/'source_manifest.json',manifest)
    endpoints=[];started=time.time()
    try:
        with (output/'traces.jsonl').open('x') as stream:
            for case in plan['cases']:
                for budget in plan['budgets']:
                    methods=list(plan['cohorts'][case['cohort']]['methods']);random.Random(benchmarks._derived_seed('stage6t_order',case['case_id'],budget)).shuffle(methods)
                    for method in methods:
                        cpu,wall=time.process_time(),time.perf_counter();result=run_method(case,method,budget)
                        cpu_ms,wall_ms=1000*(time.process_time()-cpu),1000*(time.perf_counter()-wall)
                        selected=result.get('selected_call_id');score=None if selected is None else result['evaluation_log'][selected]['score_ms']
                        charged=None
                        if selected is not None:
                            if case['cohort']=='legacy':
                                # Ordinary final-report components were already assessed during the invocation.
                                charged=deepcopy(result['forecast'])
                                population._charge_cpu(charged,case['snapshot'],case['policy'],cpu_ms)
                                charged=charged['score_ms']
                            else:charged=score+cpu_ms
                        row=dict(cohort=case['cohort'],case_id=case['case_id'],profile=case['profile'],public_seed=case['public_seed'],method=method,budget_kind=budget['kind'],budget_value=budget['value'],assessed_endpoint=selected is not None,selected_score_ms=score,charged_score_ms=charged,evaluations=result['evaluations'],external_cpu_ms=cpu_ms,external_wall_ms=wall_ms,cpu_overrun_ms=max(0.,cpu_ms-budget['value']) if budget['kind']=='cpu' else 0.,forecast_calls=result['native_forecast_accounting']['total_calls'],representation=result['representation'],unique_evaluations=None,exact_optimum_ms=None,exact_relative_gap=None)
                        stream.write(json.dumps(dict(endpoint=row,result=result),sort_keys=True,allow_nan=False)+'\n');stream.flush();endpoints.append(row)
                    print(json.dumps(dict(done=len(endpoints),total=plan['invocation_count'],case=case['case_id'],budget=budget)),flush=True)
        cases={c['case_id']:c for c in plan['cases']};summaries=[];pairs=[]
        with (output/'convergence.jsonl').open('x') as curves,(output/'traces.jsonl').open() as stream:
            for row,line in zip(endpoints,stream,strict=True):
                result=json.loads(line)['result'];ceiling=int(row['budget_value']) if row['budget_kind']=='evaluations' else plan['cpu_candidate_ceiling']
                row['unique_evaluations']=audit_result(result,cases[row['case_id']],row['method'],ceiling)
                meta={k:row[k] for k in ('cohort','case_id','profile','public_seed','method','budget_kind','budget_value')}
                best=None;prefix=[]
                for call in result['evaluation_log']:
                    if call.get('objective_ok',True) and (best is None or call['score_ms']<best):best=call['score_ms']
                    prefix.append(best)
                curves.write(json.dumps(dict(meta,best_paid_prefix_scores_ms=prefix),sort_keys=True,allow_nan=False)+'\n')
                a,p=attribution(result,meta);a.update(external_cpu_ms=row['external_cpu_ms'],external_wall_ms=row['external_wall_ms']);summaries.append(a);pairs.extend(p)
        refs={c['case_id']:r for c in plan['cases'] if (r:=reference(c)) is not None}
        for row in endpoints:
            if row['assessed_endpoint'] and row['case_id'] in refs:
                optimum=refs[row['case_id']]['optimum']['score_ms'];gap=(row['selected_score_ms']-optimum)/max(abs(optimum),1e-12)
                if gap < -1e-10:raise ValueError('paid endpoint beat exact oracle')
                row['exact_optimum_ms']=optimum;row['exact_relative_gap']=max(0.,gap)
        if len(endpoints)!=plan['invocation_count'] or source_manifest()!=manifest:raise ValueError('incomplete matrix or source changed')
        for name,data in [('endpoints',endpoints),('family_attribution',summaries),('paid_family_auditions',pairs)]:
            write_json(output/(name+'.json'),data)
            with (output/(name+'.csv')).open('x',newline='') as f:
                if data:
                    fields=list(dict.fromkeys(k for r in data for k in r));writer=csv.DictWriter(f,fieldnames=fields);writer.writeheader();writer.writerows(data)
        write_json(output/'offline_references.json',refs)
        receipt=dict(schema='stage6t/search-receipt/v1',completed=True,split=plan['split'],plan_sha256=sha(output/'plan.json'),plan_digest=digest(plan),invocations=len(endpoints),paid_calls=sum(r['evaluations'] for r in endpoints),missing_paid_endpoints=sum(not r['assessed_endpoint'] for r in endpoints),cohort_invocations=dict(Counter(r['cohort'] for r in endpoints)),exact_reference_blocks=len(refs),exact_reference_states=sum(r['state_count'] for r in refs.values()),source_unchanged=True,source_files=len(manifest),source_manifest_sha256=sha(output/'source_manifest.json'),development_receipt=None if development_receipt is None else dict(path=str(Path(development_receipt).resolve()),sha256=sha(development_receipt)),python=sys.version,platform=platform.platform(),elapsed_seconds=time.time()-started,artifacts={p.name:sha(p) for p in output.iterdir() if p.is_file()})
        write_json(output/'receipt.json',receipt);return receipt
    except BaseException as exc:
        write_json(output/'failure.json',dict(completed=False,completed_invocations=len(endpoints),error=type(exc).__name__,message=str(exc),elapsed_seconds=time.time()-started));raise

def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--split',choices=('development','validation'),default='development');p.add_argument('--plan-only',type=Path);p.add_argument('--load-plan',type=Path);p.add_argument('--output',type=Path);p.add_argument('--development-receipt',type=Path);a=p.parse_args()
    plan=json.loads(a.load_plan.read_text()) if a.load_plan else study_plan(a.split);validate_plan(plan)
    if a.plan_only:
        with a.plan_only.open('xb') as f:f.write(canonical(plan)+b'\n')
        return
    if a.output is None:p.error('--output required')
    print(json.dumps(run_study(a.output,plan,development_receipt=a.development_receipt),sort_keys=True))
if __name__=='__main__':main()
