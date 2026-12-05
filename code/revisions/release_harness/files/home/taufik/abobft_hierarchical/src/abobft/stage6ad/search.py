"""Paid joint deployment-plan search, independent of live BFT voting.

Every attempted objective pipeline, including repeated and infeasible choices,
uses a budget slot. Only pure proposal decoding may occur outside that pipeline
(to establish genuine donor-trait transfer); no score is obtained there. CPU
ceilings are soft between complete calls: every method pays the initial incumbent
and an in-flight call is never interrupted or truncated into a fake result.
"""
from __future__ import annotations

from collections import Counter
from copy import deepcopy
import hashlib
import json
import math
import random
from time import perf_counter, process_time

from abobft.common import ProtocolRejected
from . import architecture, model, operators

METHODS=('babirusa','no_cooperation','no_relocation','fixed_schedule','fixed_topology',
         'fixed_sizes','greedy','multistart_local','ga','pso','gwo','random','retain')
FAMILY_METHODS=METHODS[:6]
IMPLEMENTATION='stage6ad/paid-joint-plan-search/v1'


class _BudgetStop(Exception):
    pass


def _canonical(value):return json.dumps(value,sort_keys=True,separators=(',',':'),allow_nan=False).encode()
def _digest(value):return hashlib.sha256(_canonical(value)).hexdigest()
def _finite(x):return type(x) in (int,float) and math.isfinite(x)
def _rank(row):
    return (0 if row['feasible'] else 1,row['score'] if row['score'] is not None else math.inf,row['call_id'])
def _better(left,right):return _rank(left)[:2] < _rank(right)[:2]


def _constraints(case,method):
    groups=architecture.blocks(case)
    frozen=groups['topology'] if method=='fixed_topology' else groups['sizing'] if method=='fixed_sizes' else []
    return groups,list(frozen)


def _neighborhood(case,parent,rng):
    """Full discrete coordinate grids plus coherent extreme block proposals.

    Structural aliases/repeated choices are paid when proposed. This is a
    representation-matched greedy neighborhood, not the earlier five-call rank
    heuristic. Block moves supplement coordinate search for coupled topology.
    """
    cardinalities=architecture.gene_cardinalities(case)
    groups=architecture.blocks(case)
    fields=architecture.layout(case)
    priority=fields['shard_count']+fields['region_count']+groups['sizing']
    tail=[i for i in range(len(parent['vector'])) if i not in priority];rng.shuffle(tail)
    coordinates=priority+tail
    # Interleave coherent changes before a long coordinate sweep exhausts a low
    # budget. The proposal schedule is fixed before any new objective values.
    proposals=[]
    for block in ('topology','sizing'):
        for target in (.01,.5,.99):
            proposals.append(('structural',dict(indices=groups[block],target=target)))
    for i in coordinates:
        grid=[(j+.5)/cardinalities[i] for j in range(cardinalities[i])];rng.shuffle(grid)
        proposals.extend(('coordinate',dict(indices=[i],target=x)) for x in grid)
    return proposals


def optimize(case,*,method='babirusa',budget=120,seed=0,cpu_limit_ms=None):
    started,wall=process_time(),perf_counter()
    if method not in METHODS or type(seed) is not int or type(budget) is not int or not 1<=budget<=1000000:
        raise ProtocolRejected('declared method, integer seed and positive evaluation ceiling required')
    if cpu_limit_ms is not None and (not _finite(cpu_limit_ms) or cpu_limit_ms<=0):
        raise ProtocolRejected('positive finite process CPU limit required')
    dimension=architecture.dimensions(case);initial=operators.vector(architecture.initial_vector(case),dimension)
    groups,frozen=_constraints(case,method)
    if len(architecture.gene_cardinalities(case))!=dimension:
        raise ProtocolRejected('shared gene cardinalities differ')
    rng=random.Random(seed);trace=[];centres={};credits=Counter();attempts=Counter();first_vectors={};first_plans={}
    best=None;model_calls=0;proposal_decodes=0;stop_reason='evaluation_ceiling';stagnation=0

    def elapsed():return 1000*(process_time()-started)
    def remaining():
        nonlocal stop_reason
        if len(trace)>=budget:stop_reason='evaluation_ceiling';return False
        if cpu_limit_ms is not None and elapsed()>=cpu_limit_ms:stop_reason='cpu_ceiling_between_calls';return False
        return True

    def pay(values,operator,parents=(),family=None,proposal=None,donor_family=None,block=None):
        nonlocal best,model_calls,stagnation,stop_reason
        values=operators.restrict(values,initial,frozen)
        if trace and not remaining():raise _BudgetStop
        if any(type(i) is not int or not 0<=i<len(trace) for i in parents):
            raise ProtocolRejected('unpaid objective ancestry')
        call_id=len(trace);begin=process_time();begin_wall=perf_counter();start_cpu=1000*(begin-started)
        if trace and cpu_limit_ms is not None and start_cpu>=cpu_limit_ms:
            stop_reason='cpu_ceiling_between_calls';raise _BudgetStop
        plan=result=None;error=None;called=False
        try:
            plan=architecture.decode(case,values)
            called=True;model_calls+=1;result=model.evaluate(case,plan)
            if not isinstance(result,dict) or type(result.get('feasible')) is not bool or not _finite(result.get('score')):
                raise ValueError('shared evaluator must return boolean feasibility and finite score')
            _canonical(result);_canonical(plan)
        except Exception as exc:
            error=type(exc).__name__+': '+str(exc)[:256]
        objective_cpu=1000*(process_time()-begin);objective_wall=1000*(perf_counter()-begin_wall)
        feasible=error is None and result['feasible'];score=float(result['score']) if error is None else None
        old=centres.get(family) if family is not None else None
        key=tuple(values);plan_key=_digest(plan) if plan is not None else None
        row=dict(call_id=call_id,vector=values,operator=operator,parent_call_ids=list(parents),
            family_id=family,donor_family_id=donor_family,donated_block=block,
            proposal=deepcopy(proposal),frozen_gene_indices=frozen[:],feasible=bool(feasible),score=score,
            error=error,model_called=called,plan=deepcopy(plan),evaluation_result=deepcopy(result),
            same_vector_first_call_id=first_vectors.get(key),same_plan_first_call_id=first_plans.get(plan_key) if plan_key else None,
            objective_cpu_ms=objective_cpu,objective_wall_ms=objective_wall,call_start_cpu_ms=start_cpu,
            family_center_before_call_id=old,family_center_after_call_id=old,paid_improvement_credit=0.)
        if operator=='family_donation':
            recipient,donor=(trace[i] for i in parents)
            rt=architecture.block_traits(recipient['plan'],block);dt=architecture.block_traits(donor['plan'],block)
            child=architecture.block_traits(plan,block) if plan is not None else None
            row['donated_trait']=deepcopy(dt);row['recipient_trait']=deepcopy(rt);row['child_trait']=deepcopy(child)
            row['genuine_trait_transfer']=child==dt and child!=rt
        else:row['genuine_trait_transfer']=False
        row['structural_change']=None
        if plan is not None and parents and trace[parents[0]]['plan'] is not None:
            parent_plan=trace[parents[0]]['plan']
            row['structural_change']=dict(delta_shards=plan['S']-parent_plan['S'],delta_regions=plan['R']-parent_plan['R'])
        trace.append(row);first_vectors.setdefault(key,call_id)
        if plan_key:first_plans.setdefault(plan_key,call_id)
        attempts[operator]+=1
        improved=best is None and feasible or feasible and score < best['score']
        if improved:best=row;stagnation=0
        else:stagnation+=1
        reference=trace[old] if old is not None else trace[parents[0]] if parents else None
        if reference is not None and feasible and reference['feasible'] and score<reference['score']:
            row['paid_improvement_credit']=(reference['score']-score)/max(1.,abs(reference['score']))
        credits[operator]+=row['paid_improvement_credit']
        if family is not None and (old is None or _better(row,trace[old])):
            centres[family]=call_id;row['family_center_after_call_id']=call_id
        return row

    def propose(operator,parent_ids=(),family=None,donor_family=None,block=None,**parameters):
        proposal=dict(operator=operator,seed=rng.getrandbits(64),dimension=dimension,**deepcopy(parameters))
        values,state=operators.propose(operator,[trace[i]['vector'] for i in parent_ids],**{k:v for k,v in proposal.items() if k!='operator'})
        proposal['state']=state
        return pay(values,operator,parent_ids,family,proposal,donor_family,block)

    # Mandatory common paid incumbent, even if an exceptionally tiny CPU ceiling
    # expires during input validation. Its actual overshoot is reported honestly.
    incumbent=pay(initial,'incumbent',family=0)
    try:
        if method=='retain':stop_reason='retention_only'
        elif method=='random':
            while remaining():propose('random')
        elif method in ('greedy','multistart_local'):
            center=incumbent;neighborhood=_neighborhood(case,center,rng);position=0;sweep_best=center
            restart_calls=len(trace);restart_cpu=elapsed();slice_calls=max(24,min(96,budget//4))
            while remaining():
                restart_due=method=='multistart_local' and (len(trace)-restart_calls>=slice_calls or cpu_limit_ms is not None and elapsed()-restart_cpu>=cpu_limit_ms/4)
                if restart_due:
                    center=propose('multistart_restart');sweep_best=center;neighborhood=_neighborhood(case,center,rng);position=0
                    restart_calls=len(trace);restart_cpu=elapsed()
                    if not remaining():break
                if position>=len(neighborhood):
                    if _better(sweep_best,center):center=sweep_best
                    elif method=='multistart_local':center=propose('multistart_restart');sweep_best=center
                    else:stop_reason='greedy_neighborhood_stationary';break
                    neighborhood=_neighborhood(case,center,rng);position=0
                    if not remaining():break
                op,params=neighborhood[position];position+=1
                row=propose(op,[center['call_id']],**params)
                if _better(row,center):
                    center=row;sweep_best=row;neighborhood=_neighborhood(case,center,rng);position=0
        elif method in ('ga','pso','gwo'):
            population=[incumbent];population_size=12
            while len(population)<population_size and remaining():population.append(propose('population_seed'))
            personal=population[:];velocities=[[0.]*dimension for _ in population];cursor=0
            historical_leaders=sorted(population,key=_rank)[:3]
            while remaining():
                index=cursor%len(population);cursor+=1
                if method=='ga':
                    def tournament():return min(rng.choices(population,k=3),key=_rank)
                    left,right=tournament(),tournament();row=propose('ga_offspring',[left['call_id'],right['call_id']])
                    worst=max(range(len(population)),key=lambda j:_rank(population[j]))
                    if _better(row,population[worst]):population[worst]=row
                elif method=='pso':
                    leader=min(personal,key=_rank)
                    row=propose('pso_step',[population[index]['call_id'],personal[index]['call_id'],leader['call_id']],velocity=velocities[index])
                    velocities[index]=row['proposal']['state']['velocity_after'];population[index]=row
                    if _better(row,personal[index]):personal[index]=row
                else:
                    leaders=(historical_leaders+[historical_leaders[0]]*3)[:3]
                    progress=max(len(trace)/budget,elapsed()/cpu_limit_ms if cpu_limit_ms else 0.)
                    row=propose('gwo_step',[population[index]['call_id']]+[p['call_id'] for p in leaders],a=max(0.,2*(1-min(1.,progress))))
                    population[index]=row
                    historical_leaders=sorted(historical_leaders+[row],key=_rank)[:3]
        else:
            # Three family centres are paid. Seed variants keep one coherent block
            # from the incumbent, making transfer of real decoded traits testable.
            for family,block in ((1,'sizing'),(2,'topology')):
                if remaining():propose('independent_block_search',[incumbent['call_id']],family,indices=groups[block])
            schedule=('scout','honing','family_donation','topology_move')
            cycle=0
            while remaining():
                family=cycle%3;center=trace[centres.get(family,0)]
                if stagnation>=max(6,dimension//3) and cycle%4==3:
                    op='honing' if method=='no_relocation' else 'stagnation_relocation'
                elif cycle<8 or method=='fixed_schedule':op=schedule[cycle%len(schedule)]
                else:
                    weights=[.15+3*credits[k]/max(1,attempts[k])+math.sqrt(math.log(len(trace)+2)/(attempts[k]+1)) for k in schedule]
                    op=rng.choices(schedule,weights=weights,k=1)[0]
                cycle+=1
                if op=='family_donation':
                    transferred=False
                    for donor_family in sorted(centres):
                        if donor_family==family:continue
                        donor=trace[centres[donor_family]]
                        for block in ('topology','sizing'):
                            if set(groups[block]).issubset(frozen):continue
                            if method=='no_cooperation':break
                            values,_=operators.propose('family_donation',[center['vector'],donor['vector']],dimension=dimension,seed=0,indices=groups[block])
                            values=operators.restrict(values,initial,frozen)
                            proposal_decodes+=1
                            try:
                                candidate=architecture.decode(case,values)
                                rt=architecture.block_traits(center['plan'],block);dt=architecture.block_traits(donor['plan'],block)
                                genuine=rt!=dt and architecture.block_traits(candidate,block)==dt
                            except (ProtocolRejected,KeyError,TypeError,ValueError):genuine=False
                            if genuine:
                                propose('family_donation',[center['call_id'],donor['call_id']],family,donor_family,block,indices=groups[block]);transferred=True;break
                        if transferred:break
                    if not transferred:
                        block=rng.choice(('topology','sizing'))
                        propose('independent_block_search',[center['call_id']],family,indices=groups[block])
                elif op in ('stagnation_relocation','honing'):
                    indices=groups['topology'] if op=='stagnation_relocation' else rng.sample(range(dimension),min(dimension,max(1,dimension//8)))
                    propose(op,[center['call_id']],family,indices=indices,scale=.04)
                elif op=='topology_move':propose(op,[center['call_id']],family,indices=groups['topology'])
                else:propose('scout',family=family)
    except _BudgetStop:
        pass
    result=dict(schema=IMPLEMENTATION,method=method,budget=budget,seed=seed,cpu_limit_ms=cpu_limit_ms,
        case_digest=_digest(case),evaluations=len(trace),objective_calls=len(trace),actual_model_calls=model_calls,
        proposal_only_decodes=proposal_decodes,evaluation_log=trace,selected_call_id=None if best is None else best['call_id'],
        selected_vector=None if best is None else deepcopy(best['vector']),selected_plan=None if best is None else deepcopy(best['plan']),
        selected_score=None if best is None else best['score'],selected_evaluation=None if best is None else deepcopy(best['evaluation_result']),
        cpu_ms=0.,wall_ms=0.,objective_cpu_ms=sum(r['objective_cpu_ms'] for r in trace),
        objective_wall_ms=sum(r['objective_wall_ms'] for r in trace),cpu_overshoot_ms=0.,
        cpu_limit_scope='Soft between full calls, including search/decoding; common mandatory incumbent never skipped. No hard preemption.',
        stop_reason=stop_reason,operator_counts=dict(attempts),operator_improvement_credits=dict(credits),
        genuine_donation_calls=sum(r['genuine_trait_transfer'] for r in trace),
        decision_restriction='fixed structural topology genes; sizing and leaders free' if method=='fixed_topology' else 'fixed per-potential-chain size-template genes; activated chain count free' if method=='fixed_sizes' else None,
        algorithm_details=dict(population_size=12,ga='steady-state real-coded arithmetic crossover, tournament3, Gaussian mutation1/D, elitist worst replacement',pso='asynchronous personal/global best, inertia.729,c1=c2=1.49445, velocityclamp.25',gwo='historical paid alpha/beta/delta, a linearly decreases by evaluation/CPU fraction',greedy='first-improvement coordinate binmidpoints plus coherent topology/sizing extremes; counts/sizes first',multistart='bounded local slices24..96calls or quarterCPU ceiling, independent paid restarts',adaptive_schedule='weight=.15+3*mean paidrelative improvement+sqrt(log(paidcalls+2)/(operatorcalls+1))',fixed_schedule='prospective repeating scout/honing/donation/topology schedule; same stagnation trigger'),
        fitness_cache=False,scope='Analytical deployment-plan search only; no live committee resizing, BFT voting, signatures or future validation labels.')
    # Include selected-result copying and summary assembly in native CPU/wall.
    # Filesystem/JSON export and later audit/replay remain separately scoped.
    result['cpu_ms']=elapsed();result['wall_ms']=1000*(perf_counter()-wall)
    result['cpu_overshoot_ms']=0. if cpu_limit_ms is None else max(0.,result['cpu_ms']-cpu_limit_ms)
    return result


def audit_result(result,case):
    """Offline paid-trace/model replay; these calls are NOT search evaluations.

    Audit recomputes every paid choice (including repeats/infeasibility), verifies
    seeded proposals and current paid donor/recipient ancestry, and binds the
    selected endpoint to the earliest best feasible paid result. It cannot
    recreate elapsed CPU or prove a host scheduling guarantee.
    """
    def require(ok,message):
        if not ok:raise ProtocolRejected('Stage6AD search audit: '+message)
    require(isinstance(result,dict) and result.get('schema')==IMPLEMENTATION,'result schema')
    method=result.get('method');budget=result.get('budget');seed=result.get('seed')
    require(method in METHODS and type(budget) is int and budget>0 and type(seed) is int,'declared method/budget/seed')
    require(result.get('case_digest')==_digest(case),'exact public case')
    limit=result.get('cpu_limit_ms');require(limit is None or _finite(limit) and limit>0,'CPU ceiling')
    for key in ('cpu_ms','wall_ms','objective_cpu_ms','objective_wall_ms','cpu_overshoot_ms'):
        require(_finite(result.get(key)) and result[key]>=0,'nonnegative actual interval '+key)
    trace=result.get('evaluation_log');require(type(trace) is list and 1<=len(trace)<=budget,'all paid calls/ceiling')
    require(type(result.get('evaluations')) is int and type(result.get('objective_calls')) is int
        and result['evaluations']==result['objective_calls']==len(trace),'complete accounting')
    require(type(result.get('proposal_only_decodes')) is int and result['proposal_only_decodes']>=0,'proposal decode accounting')
    dimension=architecture.dimensions(case);initial=operators.vector(architecture.initial_vector(case),dimension)
    groups,frozen=_constraints(case,method);centres={};counts=Counter();credits=Counter();first_vectors={};first_plans={}
    best=None;model_calls=0;donations=0;last_start=-1.
    population=[];personal=[];velocities=[];population_cursor=0;control_center=0
    allowed={'incumbent'}
    if method in FAMILY_METHODS:allowed.update(('scout','honing','independent_block_search','topology_move','family_donation','stagnation_relocation'))
    elif method=='random':allowed.add('random')
    elif method in ('greedy','multistart_local'):allowed.update(('coordinate','structural','multistart_restart'))
    else:allowed.update(('population_seed',{'ga':'ga_offspring','pso':'pso_step','gwo':'gwo_step'}.get(method,'')))
    for call_id,row in enumerate(trace):
        require(type(row.get('call_id')) is int and row['call_id']==call_id,'consecutive paid call IDs')
        values=operators.vector(row.get('vector'),dimension);op=row.get('operator');require(op in allowed,'method operator')
        require(row.get('frozen_gene_indices')==frozen,'declared decision restriction')
        parents=row.get('parent_call_ids');require(type(parents) is list and all(type(i) is int and 0<=i<call_id for i in parents),'paid prior parents')
        if call_id==0:
            require(op=='incumbent' and values==initial and not parents and row.get('proposal') is None,'shared first paid incumbent')
        else:
            require(op!='incumbent','incumbent not silently reintroduced')
            proposal=deepcopy(row.get('proposal'));require(isinstance(proposal,dict) and proposal.pop('operator',None)==op,'recorded operator parameters')
            state=proposal.pop('state',None)
            try:expected,expected_state=operators.propose(op,[trace[i]['vector'] for i in parents],**proposal)
            except (ProtocolRejected,KeyError,TypeError,ValueError) as exc:raise ProtocolRejected('invalid replayable proposal') from exc
            require(values==operators.restrict(expected,initial,frozen) and state==expected_state,'seeded proposal/particle state replay')
        plan=evaluation=None;error=None;called=False
        try:
            plan=architecture.decode(case,values);called=True;model_calls+=1;evaluation=model.evaluate(case,plan)
            if not isinstance(evaluation,dict) or type(evaluation.get('feasible')) is not bool or not _finite(evaluation.get('score')):
                raise ValueError('shared evaluator must return boolean feasibility and finite score')
            _canonical(evaluation);_canonical(plan)
        except Exception as exc:error=type(exc).__name__+': '+str(exc)[:256]
        feasible=error is None and evaluation['feasible'];score=float(evaluation['score']) if error is None else None
        require(row.get('plan')==plan and row.get('evaluation_result')==evaluation and row.get('error')==error,'independent shared model replay')
        require(type(row.get('feasible')) is bool and row['feasible']==feasible and row.get('score')==score and row.get('model_called') is called,'paid result status')
        for key in ('objective_cpu_ms','objective_wall_ms','call_start_cpu_ms'):
            require(_finite(row.get(key)) and row[key]>=0,'nonnegative recorded call clock '+key)
        require(row['call_start_cpu_ms']>=last_start,'ordered call clock');last_start=row['call_start_cpu_ms']
        if call_id and limit is not None:require(row['call_start_cpu_ms']<limit,'no new call after observed CPU ceiling')
        vector_key=tuple(values);plan_key=_digest(plan) if plan is not None else None
        require(row.get('same_vector_first_call_id')==first_vectors.get(vector_key),'repeated vectors remain paid')
        require(row.get('same_plan_first_call_id')==(first_plans.get(plan_key) if plan_key else None),'structural aliases remain paid')
        first_vectors.setdefault(vector_key,call_id)
        if plan_key:first_plans.setdefault(plan_key,call_id)
        family=row.get('family_id');old=centres.get(family) if family is not None else None
        require(family is None or type(family) is int and 0<=family<3,'three-family label')
        require(row.get('family_center_before_call_id')==old,'current paid family centre')
        reference=trace[old] if old is not None else trace[parents[0]] if parents else None
        credit=0.
        if reference is not None and feasible and reference['feasible'] and score<reference['score']:
            credit=(reference['score']-score)/max(1.,abs(reference['score']))
        require(row.get('paid_improvement_credit')==credit,'credit from actual paid parent improvement')
        if method in FAMILY_METHODS:
            if call_id in (1,2):
                seed_block='sizing' if call_id==1 else 'topology'
                require(family==call_id and op=='independent_block_search' and parents==[0]
                    and row['proposal'].get('indices')==groups[seed_block],'paid coherent family seed')
            elif call_id>=3:
                require(family==(call_id-3)%3,'prospective family rotation')
                if op=='scout':require(not parents,'independent scout')
                elif op!='family_donation':require(parents==[old],'current paid family exploitation parent')
        elif call_id:
            require(family is None,'nonfamily control has no invented family centres')
        if method in ('greedy','multistart_local') and call_id:
            if op=='multistart_restart':
                require(method=='multistart_local' and not parents,'independent paid local restart')
                control_center=call_id
            else:
                require(parents==[control_center],'current paid first-improvement local parent')
                indices=row['proposal'].get('indices');target=row['proposal'].get('target')
                if op=='coordinate':
                    require(len(indices)==1 and target in [(j+.5)/architecture.gene_cardinalities(case)[indices[0]]
                        for j in range(architecture.gene_cardinalities(case)[indices[0]])],'full discrete coordinate grid')
                else:require(indices in (groups['topology'],groups['sizing']) and target in (.01,.5,.99),'coherent structural neighborhood')
                if _better(row,trace[control_center]):control_center=call_id
        if method in ('ga','pso','gwo'):
            if call_id==0 or op=='population_seed':
                require(call_id<12 and (not parents or call_id==0),'paid population initialization')
                population.append(call_id);personal.append(call_id);velocities.append([0.]*dimension)
            else:
                require(len(population)==12,'complete paid initial population')
                index=population_cursor%len(population);population_cursor+=1
                if op=='ga_offspring':
                    require(all(i in population for i in parents),'GA parents from current paid population')
                    worst=max(range(len(population)),key=lambda j:_rank(trace[population[j]]))
                    if _better(row,trace[population[worst]]):population[worst]=call_id
                elif op=='pso_step':
                    leader=min(personal,key=lambda i:_rank(trace[i]))
                    require(parents==[population[index],personal[index],leader]
                        and row['proposal'].get('velocity')==velocities[index],'current particle/personal/global paid ancestry')
                    velocities[index]=row['proposal']['state']['velocity_after'];population[index]=call_id
                    if _better(row,trace[personal[index]]):personal[index]=call_id
                else:
                    leaders=[r['call_id'] for r in sorted(trace[:call_id],key=_rank)[:3]]
                    require(parents==[population[index]]+leaders,'historical paid GWO leader ancestry')
                    population[index]=call_id
        counts[op]+=1;credits[op]+=credit
        after=old
        if family is not None and (old is None or _better(row,trace[old])):centres[family]=call_id;after=call_id
        require(row.get('family_center_after_call_id')==after,'strict delayed paid family update')
        if op=='family_donation':
            require(method!='no_cooperation' and len(parents)==2 and family is not None,'true cooperation only')
            donor_family=row.get('donor_family_id');block=row.get('donated_block')
            require(type(donor_family) is int and donor_family!=family and block in ('topology','sizing'),'distinct donor/coherent block')
            # Centre lookup uses BEFORE this call, so a successful recipient
            # update cannot retroactively provide its own ancestry.
            require(parents[0]==old and parents[1]==centres.get(donor_family),'actual current paid donor ancestry')
            require(row['proposal'].get('indices')==groups[block] and not set(groups[block]).issubset(frozen),'whole declared transferable block')
            rt=architecture.block_traits(trace[parents[0]]['plan'],block);dt=architecture.block_traits(trace[parents[1]]['plan'],block);child=architecture.block_traits(plan,block)
            require(child==dt and child!=rt and row.get('recipient_trait')==rt and row.get('donated_trait')==dt and row.get('child_trait')==child and row.get('genuine_trait_transfer') is True,'actual decoded donor trait transfer')
            donations+=1
        else:
            require(row.get('donor_family_id') is None and row.get('donated_block') is None and row.get('genuine_trait_transfer') is False,'no fictional donor attribution')
        require(method!='no_relocation' or op!='stagnation_relocation','declared relocation ablation')
        if feasible and (best is None or score<best['score']):best=row
    require(type(result.get('actual_model_calls')) is int and result['actual_model_calls']==model_calls,'all actual model invocations')
    require(result.get('operator_counts')==dict(counts) and result.get('operator_improvement_credits')==dict(credits),'all operator accounting')
    require(type(result.get('genuine_donation_calls')) is int and result['genuine_donation_calls']==donations,'all genuine transfers')
    require(math.isclose(result['objective_cpu_ms'],sum(r['objective_cpu_ms'] for r in trace),abs_tol=1e-8)
        and math.isclose(result['objective_wall_ms'],sum(r['objective_wall_ms'] for r in trace),abs_tol=1e-8),'objective interval sums')
    require(result['cpu_ms']+1e-6>=result['objective_cpu_ms'] and result['wall_ms']+1e-6>=result['objective_wall_ms'],'search contains objective intervals')
    require(result['cpu_overshoot_ms']==(0. if limit is None else max(0.,result['cpu_ms']-limit)),'honest soft-limit overrun')
    require(result.get('fitness_cache') is False,'no score cache')
    require(result.get('selected_call_id') is None or type(result['selected_call_id']) is int,'typed selected paid identifier')
    require(result.get('selected_call_id')==(None if best is None else best['call_id']),'earliest best feasible paid choice')
    for selected,field in (('selected_vector','vector'),('selected_plan','plan'),('selected_score','score'),('selected_evaluation','evaluation_result')):
        require(result.get(selected)==(None if best is None else best[field]),'selected paid field '+selected)
    reason=result.get('stop_reason')
    require(reason in ('evaluation_ceiling','cpu_ceiling_between_calls','retention_only','greedy_neighborhood_stationary'),'explicit stopping rule')
    if reason=='evaluation_ceiling':require(len(trace)==budget,'full evaluation ceiling')
    elif reason=='cpu_ceiling_between_calls':require(limit is not None and result['cpu_ms']>=limit,'observed CPU stop')
    elif reason=='greedy_neighborhood_stationary':require(method=='greedy','only greedy stationary stop')
    else:require(method=='retain','only strict retention stop')
    if method=='retain':require(len(trace)==1 and result.get('stop_reason')=='retention_only','strict retain one common paid call')
    return dict(valid=True,schema='stage6ad/search-trace-audit/v1',paid_evaluations_verified=len(trace),
        offline_model_calls=model_calls,genuine_donation_calls=donations,selected_call_id=result['selected_call_id'],
        scope='Independent proposal/paid-model/ancestry/first-best replay. These audit calls are outside search budgets and CPU; no held-out labels or live consensus.')
