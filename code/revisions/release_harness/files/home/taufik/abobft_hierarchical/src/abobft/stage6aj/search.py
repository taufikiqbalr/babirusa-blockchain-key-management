"""Public-path cooperative family search for the unchanged Level 2 model.

Families own complementary categorical tasks and contribute private paid
candidates to a shared complete context. This is sequential cooperative search,
not physical parallelism, MARL, a new BFT protocol or a fitness cache. The exact
work decomposition, bounded archive and dispatch rule are implementation
hypotheses; cooperative coevolution and migration have established precedents.
"""
from __future__ import annotations

from collections import Counter, deque
from copy import deepcopy
import hashlib
import json
import math
import random
from time import perf_counter, process_time

from abobft.common import ProtocolRejected
from abobft.stage6ad import architecture, model
from abobft.stage6ae import operators
from abobft.stage6ae.search import _active_axes, _descriptors


IMPLEMENTATION = 'stage6aj/public-path-cooperative-families/v1'
METHOD = 'babirusa_path_cooperative'
ROLES = ('topology', 'sizing', 'leaders')
FAMILY_COUNTS = (1, 2, 3, 6, 9)
SWITCHES = ('shared_context', 'complementary_work', 'work_reservation',
    'team_credit', 'contribution_allocation', 'donation', 'scouts', 'relocation',
    'honing', 'path_guidance', 'selective_relocation')
MAX_ADMISSION_CHECKS = 16
ARCHIVE_CAPACITY = 3
REWARD_WINDOW = 8
TEAM_STAGNATION_CALLS = 18
SWIM_COOLDOWN_CALLS = 18


def configuration(*, families=6, shared_context=True, complementary_work=True,
        work_reservation=True, team_credit=True, contribution_allocation=True,
        donation=True, scouts=True, relocation=True, honing=True,
        path_guidance=True, selective_relocation=True):
    """Return all prospective, independently removable mechanism switches."""
    return _config(dict(families=families, shared_context=shared_context,
        complementary_work=complementary_work, work_reservation=work_reservation,
        team_credit=team_credit, contribution_allocation=contribution_allocation,
        donation=donation, scouts=scouts, relocation=relocation, honing=honing,
        path_guidance=path_guidance, selective_relocation=selective_relocation))


def _config(value):
    if type(value) is not dict or set(value) != {'families', *SWITCHES}:
        raise ProtocolRejected('AJ exact declarative configuration required')
    if type(value['families']) is not int or value['families'] not in FAMILY_COUNTS:
        raise ProtocolRejected('AJ supported integer family count required')
    if any(type(value[key]) is not bool for key in SWITCHES):
        raise ProtocolRejected('AJ actual boolean switches required')
    return deepcopy(value)


def _canonical(value):
    return json.dumps(value, sort_keys=True, separators=(',', ':'), allow_nan=False).encode()


def _digest(value):
    return hashlib.sha256(_canonical(value)).hexdigest()


def _finite(value):
    return type(value) in (int, float) and math.isfinite(value)


def _rank(row):
    return (0 if row['feasible'] else 1,
        row['score'] if row['score'] is not None else math.inf, row['call_id'])


def _better(left, right):
    return _rank(left)[:2] < _rank(right)[:2]


def _owner(description, families):
    if description['geometry'] == 'count_pair':
        return (3*int(3*description['targets'][0])+int(3*description['targets'][1])) % families
    return description['indices'][0] % families


def _trait_distance(left, right):
    """Normalized categorical leaf mismatch, including absent active leaves."""
    def leaves(value, path=()):
        if isinstance(value, dict):
            if not value:
                return {path:('empty_dict',)}
            result = {}
            for key,item in value.items():
                result.update(leaves(item,path+(key,)))
            return result
        if isinstance(value,list):
            if not value:
                return {path:('empty_list',)}
            result = {}
            for key,item in enumerate(value):
                result.update(leaves(item,path+(key,)))
            return result
        return {path:(type(value).__name__,value)}
    lvalues,rvalues = leaves(left),leaves(right)
    keys = set(lvalues)|set(rvalues)
    return sum(key not in lvalues or key not in rvalues or lvalues[key] != rvalues[key]
        for key in keys)/max(1,len(keys))


def _chain_coordinates(case, plan):
    """Active whole-plan chains and the representation fields they control."""
    fields = architecture.layout(case)
    result = []
    for tier, chains in (('global', [plan['global_chain']]),
            ('regional', plan['regional_chains']), ('local', plan['local_chains'])):
        for index, chain in enumerate(chains):
            prefix = 'global' if tier == 'global' else tier
            suffix = '' if tier == 'global' else 's'
            result.append(dict(chain=chain,
                hub_index=fields[prefix+'_hub'+suffix][index],
                size_index=fields[prefix+'_size'+suffix][index],
                leader_index=fields[prefix+'_leader'+suffix][index]))
    return result


def _path_descriptors(case, center, active_role, rng):
    """Order and couple proposals using public metadata and PAID diagnostics.

    No alternative child is evaluated here. The maximum-availability leader is
    a transparent proposal heuristic; CPU factor and identity break ties. All
    assembled solutions still face the exact shared paid original objective.
    """
    base = _descriptors(case, center['plan'], active_role, rng)
    if center['plan'] is None:
        return base
    plan = center['plan']
    entries = _chain_coordinates(case, plan)
    components = (center.get('evaluation_result') or {}).get('components', {})
    metrics = {row['chain']:row for row in components.get('chain_metrics', [])}
    total = sum(site['rate_per_s'] for site in case['sites'])
    traffic_weights = Counter({'global-0':1.})
    for site_index, site in enumerate(case['sites']):
        shard = plan['site_to_shard'][site_index]
        weight = site['rate_per_s']/total
        traffic_weights[f'local-{shard}'] += weight
        traffic_weights[f'regional-{plan["shard_to_region"][shard]}'] += weight

    def importance(entry):
        row = metrics.get(entry['chain']['chain'], {})
        terms = [row.get(key) for key in ('application_order_wait_ms',
            'checkpoint_residual_wait_ms', 'export_order_wait_ms')]
        # Missing/overloaded diagnostics use only the installed public chain.
        value = sum(term for term in terms if _finite(term))
        return traffic_weights[entry['chain']['chain']]*value

    entries.sort(key=lambda entry:(-importance(entry), entry['chain']['chain']))
    priorities = {}
    coupled = []
    for priority, entry in enumerate(entries):
        chain = entry['chain']
        tier, hub, size = chain['tier'], chain['hub'], chain['n']
        for key in ('hub_index', 'size_index', 'leader_index'):
            priorities[entry[key]] = priority
        if active_role == 'leaders':
            pool = case['node_pools'][chain['chain']][str(hub)][:size]
            order = sorted(range(size), key=lambda j:(-pool[j]['availability'],
                pool[j]['cpu_factor'], pool[j]['id']))
            by_target = {(j+.5)/size:rank for rank,j in enumerate(order)}
            for description in base:
                if description['indices'] == [entry['leader_index']]:
                    description['public_leader_rank'] = by_target[description['targets'][0]]
        elif active_role in ('topology', 'sizing'):
            alternatives = (range(len(case[tier+'_hubs'])) if active_role == 'topology'
                else range(len(architecture.SIZES)))
            for alternative in alternatives:
                target_hub = alternative if active_role == 'topology' else hub
                requested_size = architecture.SIZES[alternative] if active_role == 'sizing' else size
                target_size = next(n for n in architecture.SIZES
                    if n >= requested_size and (n-1)//3 >= case['security']['f_min'][tier])
                pool = case['node_pools'][chain['chain']][str(target_hub)][:target_size]
                leader_index = min(range(target_size), key=lambda j:(-pool[j]['availability'],
                    pool[j]['cpu_factor'], pool[j]['id']))
                first_target = ((alternative+.5)/len(case[tier+'_hubs']) if active_role == 'topology'
                    else (alternative+.5)/len(architecture.SIZES))
                indices = ([entry['hub_index'],entry['size_index'],entry['leader_index']]
                    if active_role == 'topology' else [entry['size_index'],entry['leader_index']])
                targets = ([first_target,(architecture.SIZES.index(target_size)+.5)/len(architecture.SIZES),
                    (leader_index+.5)/target_size] if active_role == 'topology'
                    else [first_target,(leader_index+.5)/target_size])
                coupled.append(dict(indices=indices,
                    targets=targets,
                    geometry='public_hub_leader' if active_role == 'topology' else 'public_size_leader',
                    path_chain=chain['chain'], paid_path_priority=importance(entry),
                    public_target_hub=target_hub, public_target_n=target_size,
                    public_target_leader=pool[leader_index]['id'],
                    public_leader_availability=pool[leader_index]['availability'],
                    public_leader_cpu_factor=pool[leader_index]['cpu_factor'],
                    public_leader_rule='max_availability_then_min_cpu_then_id'))
    # Keep compact-trunk count-pair work first, then alternate compound and
    # singleton work. New coupled moves must not starve the original routing
    # geometry under a short common budget. Matched arms receive this order.
    base.sort(key=lambda description:(
        -1 if description['geometry'] == 'count_pair' else priorities.get(description['indices'][0],len(entries)),
        description.get('public_leader_rank',0)))
    counts = [description for description in base if description['geometry'] == 'count_pair']
    singles = [description for description in base if description['geometry'] != 'count_pair']
    result = counts[:]
    for position in range(max(len(coupled),len(singles))):
        if position < len(coupled):
            result.append(coupled[position])
        if position < len(singles):
            result.append(singles[position])
    return result


def _refresh_path_description(case, center, description):
    """Refresh coupled metadata for the current paid parent, retaining task ID.

    A geometry queue can outlive a hub/size improvement. Its original source is
    retained separately; target leader selection must use the current pool.
    """
    result = deepcopy(description)
    if result['geometry'] not in ('public_hub_leader','public_size_leader'):
        return result
    entry = next(entry for entry in _chain_coordinates(case,center['plan'])
        if entry['chain']['chain'] == result['path_chain'])
    chain = entry['chain']
    tier = chain['tier']
    topology = result['geometry'] == 'public_hub_leader'
    hub = result['public_target_hub'] if topology else chain['hub']
    requested = chain['n'] if topology else architecture.SIZES[min(2,int(3*result['targets'][0]))]
    size = next(n for n in architecture.SIZES
        if n >= requested and (n-1)//3 >= case['security']['f_min'][tier])
    pool = case['node_pools'][chain['chain']][str(hub)][:size]
    leader = min(range(size),key=lambda j:(-pool[j]['availability'],pool[j]['cpu_factor'],pool[j]['id']))
    result['indices'] = ([entry['hub_index'],entry['size_index'],entry['leader_index']]
        if topology else [entry['size_index'],entry['leader_index']])
    result['targets'] = ([result['targets'][0],(architecture.SIZES.index(size)+.5)/3,(leader+.5)/size]
        if topology else [result['targets'][0],(leader+.5)/size])
    result.update(public_target_hub=hub,public_target_n=size,
        public_target_leader=pool[leader]['id'],public_leader_availability=pool[leader]['availability'],
        public_leader_cpu_factor=pool[leader]['cpu_factor'],guidance_context_call_id=center['call_id'],
        path_priority_source_call_id=description.get('source_call_id',center['call_id']))
    return result


def _dispatch_event(histories, paid, count, visit, adaptive):
    width = count+count//2
    cycle,slot = divmod(visit,width)
    scores = {key:sum(histories[key])/max(1,len(histories[key])) for key in range(count)}
    if slot < count:
        chosen,reason = slot,'mandatory_family_floor'
    elif adaptive:
        chosen = min(range(count),key=lambda key:(-scores[key],paid[key],key))
        reason = 'recent_paid_team_gain_per_call'
    else:
        chosen = min(range(count),key=lambda key:(paid[key],key))
        reason = 'fixed_least_paid_rotation'
    return dict(visit_index=visit,cycle=cycle,slot=slot,cycle_width=width,
        family_id=chosen,reason=reason,
        recent_team_gain_means={str(key):scores[key] for key in range(count)},
        recent_team_gains={str(key):list(histories[key]) for key in range(count)},
        paid_before={str(key):paid[key] for key in range(count)})


class _Stop(Exception):
    pass


def optimize(case, *, config=None, method=METHOD, budget=256, seed=0,
        cpu_limit_ms=None):
    """Charge every complete proposal, failure and repeat to the total budget.

Native CPU includes dispatch, geometry, reservations, pure decoding, archive
maintenance and result construction. The soft ceiling is checked inside pure
admission work and between paid calls. The common incumbent is always paid.
"""
    return _run(case, config=configuration() if config is None else config,
        method=method, budget=budget, seed=seed, cpu_limit_ms=cpu_limit_ms)


def _run(case, *, config, method, budget, seed, cpu_limit_ms,
        audit_paid_ceiling=None):
    started, wall = process_time(), perf_counter()
    config = _config(config)
    if method != METHOD or type(seed) is not int or type(budget) is not int or not 1 <= budget <= 1000000:
        raise ProtocolRejected('AJ declared method, integer seed and positive evaluation ceiling required')
    if cpu_limit_ms is not None and (not _finite(cpu_limit_ms) or cpu_limit_ms <= 0):
        raise ProtocolRejected('AJ positive finite CPU ceiling required')
    dimension, count = architecture.dimensions(case), config['families']
    initial = operators.vector(architecture.initial_vector(case), dimension)
    groups, rng = architecture.blocks(case), random.Random(seed)
    trace, best = [], None
    homes = {key:0 for key in range(count)}
    explorers = {key:None for key in range(count)}
    archives = {key:[] for key in range(count)}
    histories = {key:deque(maxlen=REWARD_WINDOW) for key in range(count)}
    work_states, reservations = {}, set()
    attempts, credits, family_paid, family_visits = Counter(), Counter(), Counter(), Counter()
    roles_paid, decision_roles_paid, stagnation, relocation_counts = Counter(), Counter(), Counter(), Counter()
    first_vectors, first_plans = {}, {}
    counters = Counter()
    dispatch_log, context_adoptions = [], []
    family = role = visit = schedule = None
    pair_number = turn = 0
    last_swim_call = -SWIM_COOLDOWN_CALLS
    last_swim_sweep_count = 0
    stop_reason = 'evaluation_ceiling'

    def elapsed():
        return 1000*(process_time()-started)

    def remaining():
        nonlocal stop_reason
        if len(trace) >= budget:
            stop_reason = 'evaluation_ceiling'
            return False
        if audit_paid_ceiling is not None:
            return len(trace) < audit_paid_ceiling
        if cpu_limit_ms is not None and elapsed() >= cpu_limit_ms:
            stop_reason = 'cpu_ceiling_between_calls'
            return False
        return True

    def propose(operator, parents=(), *, indices=(), targets=(), **metadata):
        proposal_seed = rng.getrandbits(64)
        source = 'family_honing' if operator == 'random_ploughing' else operator
        values, state = operators.propose(source,
            [trace[key]['vector'] for key in parents], dimension=dimension,
            seed=proposal_seed, indices=indices, targets=targets)
        return values, dict(operator=operator, seed=proposal_seed, dimension=dimension,
            indices=list(indices), targets=list(targets), state=state, **deepcopy(metadata))

    def reward(before, after):
        if before is not None and after['feasible'] and before['feasible'] and after['score'] < before['score']:
            return (before['score']-after['score'])/max(1., abs(before['score']))
        return 0.

    def pay(values, operator, parents=(), *, proposal=None, action=None,
            behavior=None, pair=None, donor_family=None, donated_block=None,
            update=True, work=None, context=None):
        nonlocal best, stop_reason
        if operator == 'family_honing' and proposal is not None and proposal['operator'] == 'random_ploughing':
            operator = 'random_ploughing'
            if behavior in ('honing','cooperation_local_fallback'):
                behavior = 'replacement_random_ploughing'
        values = operators.vector(values, dimension)
        if trace and not remaining():
            raise _Stop
        if any(type(key) is not int or not 0 <= key < len(trace) for key in parents):
            raise ProtocolRejected('AJ unpaid proposal parent')
        call_id = len(trace)
        home_before = None if family is None else homes[family]
        archive_before = [] if family is None else archives[family][:]
        best_before = best
        begin, begin_wall = process_time(), perf_counter()
        start_cpu = 1000*(begin-started)
        if trace and audit_paid_ceiling is None and cpu_limit_ms is not None and start_cpu >= cpu_limit_ms:
            stop_reason = 'cpu_ceiling_between_calls'
            raise _Stop
        plan = evaluation = None
        error, called = None, False
        try:
            plan = architecture.decode(case, values)
            called = True
            counters['model_calls'] += 1
            evaluation = model.evaluate(case, plan)
            if not isinstance(evaluation, dict) or type(evaluation.get('feasible')) is not bool or not _finite(evaluation.get('score')):
                raise ValueError('shared evaluator must return boolean feasibility and finite score')
            _canonical(evaluation)
            _canonical(plan)
        except Exception as exc:
            error = type(exc).__name__+': '+str(exc)[:256]
        objective_cpu = 1000*(process_time()-begin)
        objective_wall = 1000*(perf_counter()-begin_wall)
        feasible = error is None and evaluation['feasible']
        score = float(evaluation['score']) if error is None else None
        plan_key = _digest(plan) if plan is not None else None
        row = dict(call_id=call_id, vector=values, operator=operator,
            action=action or operator, behavior=behavior or operator,
            parent_call_ids=list(parents), family_id=family, family_role=role,
            decision_role=('all' if operator == 'independent_scout' else
                proposal['relocation_role'] if operator == 'island_relocation' else role),
            family_visit_index=visit, context_call_id=context,
            paid_team_best_before_call_id=None if best_before is None else best_before['call_id'],
            family_home_before_call_id=home_before, family_home_after_call_id=home_before,
            family_archive_before_call_ids=archive_before, family_archive_after_call_ids=archive_before[:],
            archive_added=False, archive_removed_call_ids=[],
            family_center_before_call_id=parents[0] if parents else None,
            family_center_after_call_id=home_before, center_update_choices=[],
            exploration_pending_before=False if family is None else explorers[family] is not None,
            exploration_pending_after=False if family is None else explorers[family] is not None,
            home_return_after_call=False, schedule=deepcopy(schedule),
            proposal=deepcopy(proposal), pair=deepcopy(pair),
            path_guided=bool(proposal and (proposal.get('geometry') in
                ('public_hub_leader','public_size_leader') or 'public_leader_rank' in proposal)),
            donor_family_id=donor_family, donated_block=donated_block,
            genuine_trait_transfer=False, work=deepcopy(work),
            owner_family_id=None if work is None else work['owner_family_id'],
            work_borrowed=False if work is None else work['borrowed'],
            exact_paid_parent_phenotype_key=None if not parents else trace[parents[0]]['plan_key'],
            feasible=bool(feasible), score=score, plan=deepcopy(plan),
            evaluation_result=deepcopy(evaluation), error=error, model_called=called,
            plan_key=plan_key, objective_cpu_ms=objective_cpu, objective_wall_ms=objective_wall,
            call_start_cpu_ms=start_cpu, same_vector_first_call_id=first_vectors.get(tuple(values)),
            same_plan_first_call_id=first_plans.get(plan_key) if plan_key is not None else None)
        row['paid_parent_improvement_credit'] = reward(trace[parents[0]] if parents else None, row)
        row['paid_global_improvement_credit'] = reward(best_before, row)
        row['paid_improvement_credit'] = row['paid_parent_improvement_credit']
        row['path_proposal_realization'] = None
        if proposal is not None and 'path_chain' in proposal:
            actual = None if plan is None else next((chain for chain in
                plan['local_chains']+plan['regional_chains']+[plan['global_chain']]
                if chain['chain'] == proposal['path_chain']), None)
            row['path_proposal_realization'] = dict(chain=proposal['path_chain'],
                actual_hub=None if actual is None else actual['hub'],
                actual_n=None if actual is None else actual['n'],
                actual_leader=None if actual is None else actual['leader'],
                desired_traits_survived_repair=bool(actual is not None and
                    actual['hub'] == proposal['public_target_hub'] and
                    actual['n'] == proposal['public_target_n'] and
                    actual['leader'] == proposal['public_target_leader']))
        row['credited_improvement'] = row['paid_global_improvement_credit'] if config['team_credit'] else row['paid_parent_improvement_credit']
        if operator == 'family_donation':
            recipient, donor = (trace[key] for key in parents)
            row['recipient_trait'] = architecture.block_traits(recipient['plan'], donated_block)
            row['donated_trait'] = architecture.block_traits(donor['plan'], donated_block)
            row['child_trait'] = architecture.block_traits(plan, donated_block) if plan is not None else None
            row['genuine_trait_transfer'] = row['child_trait'] == row['donated_trait'] != row['recipient_trait']
        trace.append(row)
        first_vectors.setdefault(tuple(values), call_id)
        if plan_key is not None:
            first_plans.setdefault(plan_key, call_id)
        attempts[row['action']] += 1
        credits[row['action']] += row['credited_improvement']
        if feasible and (best is None or score < best['score']):
            best = row
        if family is not None:
            family_paid[family] += 1
            roles_paid[role] += 1
            decision_roles_paid[row['decision_role']] += 1
            histories[family].append(row['paid_global_improvement_credit'])
            if feasible:
                # Only this family's actual paid proposals enter its archive.
                previous = archives[family][:]
                archives[family] = [key for key in previous if trace[key]['plan_key'] != plan_key]+[call_id]
                archives[family] = archives[family][-ARCHIVE_CAPACITY:]
                row['archive_added'] = True
                row['archive_removed_call_ids'] = [key for key in previous if key not in archives[family]]
                row['family_archive_after_call_ids'] = archives[family][:]
            if update:
                row['center_update_choices'] = [call_id]
                if _better(row, trace[homes[family]]):
                    homes[family] = call_id
                row['family_home_after_call_id'] = homes[family]
                row['family_center_after_call_id'] = homes[family]
            if work is not None:
                reservations.add(work['reservation_key'])
                counters['work_loans'] += int(work['borrowed'])
        return row

    def geometry(center, active_role):
        axes = tuple(_active_axes(case, center['plan'], active_role))
        key = active_role if config['complementary_work'] else (family, active_role)
        state = work_states.get(key)
        if state is None or state['signature'] != axes or not any(state['queues'].values()):
            descriptions = (_path_descriptors(case, center, active_role, rng)
                if config['path_guidance'] else _descriptors(case, center['plan'], active_role, rng))
            queues = {key:deque() for key in range(count)}
            for description in descriptions:
                owner = _owner(description, count) if config['complementary_work'] else family
                queues[owner].append(dict(description, source_call_id=center['call_id']))
            state = dict(signature=axes, queues=queues,
                epoch=0 if state is None else state['epoch']+1)
            work_states[key] = state
            counters['active_descriptor_rebuilds'] += 1
        return state

    def local(center, active_role):
        if not config['honing']:
            # Paid one-step random mutation is the replacement, not a no-op,
            # descriptor sweep, donor, free incumbent or unpaid best lookup.
            axes = _active_axes(case, center['plan'], active_role)
            index, cardinality = rng.choice(axes)
            description = dict(indices=[index],targets=[(rng.randrange(cardinality)+.5)/cardinality],
                geometry='random_active_coordinate')
            if active_role == 'topology' and rng.randrange(len(axes)+1) == len(axes):
                description = dict(indices=[0,1],targets=[(rng.randrange(3)+.5)/3,
                    (rng.randrange(3)+.5)/3],geometry='random_count_pair')
            values, record = propose('random_ploughing',[center['call_id']],
                indices=description['indices'],targets=description['targets'],
                geometry=description['geometry'],geometry_source_call_id=center['call_id'])
            return values,record,None
        last = None
        checks = 0
        for _ in range(MAX_ADMISSION_CHECKS):
            if not remaining():
                raise _Stop
            state = geometry(center, active_role)
            available = [key for key in range(count) if state['queues'][key]]
            owner = family if state['queues'][family] else min(available,
                key=lambda key:((key-family) % count, key))
            description = _refresh_path_description(case,center,state['queues'][owner].popleft())
            if not state['queues'][owner]:
                counters['completed_task_sweeps'] += 1
            reservation = _digest(dict(parent=center['plan_key'], role=active_role,
                geometry=description['geometry'], indices=description['indices'], targets=description['targets']))
            checks += 1
            work = dict(owner_family_id=owner, acting_family_id=family,
                borrowed=owner != family, reservation_key=reservation,
                reservation_parent_key=center['plan_key'], role=active_role,
                descriptor_epoch=state['epoch'], admission_checks=checks,
                admission_exhausted=False)
            values, record = propose('family_honing', [center['call_id']],
                indices=description['indices'], targets=description['targets'],
                geometry_source_call_id=description['source_call_id'],
                **{key:value for key,value in description.items()
                    if key not in ('indices','targets','source_call_id')})
            last = values, record, work
            counters['descriptor_checks'] += 1
            if config['work_reservation'] and reservation in reservations:
                counters['reservation_skips'] += 1
                continue
            counters['proposal_decodes'] += 1
            try:
                candidate = architecture.decode(case, values)
            except (ProtocolRejected, KeyError, TypeError, ValueError):
                return last
            if candidate != center['plan']:
                return last
            counters['rejected_unchanged'] += 1
        last[2]['admission_exhausted'] = True
        return last

    def donation(center, active_role):
        # Quality and decoded trait difference use only already-paid candidates.
        # No donor's old score is treated as the assembled child's fitness.
        if count == 1 or center['plan'] is None:
            return None
        recipient_trait = architecture.block_traits(center['plan'], active_role)
        candidates = []
        for donor_family in range(count):
            if donor_family == family:
                continue
            for key in archives[donor_family]:
                donor = trace[key]
                trait = architecture.block_traits(donor['plan'], active_role)
                if trait == recipient_trait:
                    continue
                # Decoded categorical trait distance is used only to select
                # diverse paid archive entries, never as the objective.
                distance = _trait_distance(recipient_trait,trait)
                candidates.append((donor_family, donor, distance))
        if not candidates:
            return None
        quality = sorted(candidates, key=lambda item:(_rank(item[1]),item[0]))
        diversity = sorted(candidates, key=lambda item:(-item[2],_rank(item[1]),item[0]))
        qr = {item[1]['call_id']:rank for rank,item in enumerate(quality)}
        dr = {item[1]['call_id']:rank for rank,item in enumerate(diversity)}
        candidates.sort(key=lambda item:(qr[item[1]['call_id']]+dr[item[1]['call_id']],
            _rank(item[1]),item[0]))
        for donor_family, donor, distance in candidates[:MAX_ADMISSION_CHECKS]:
            if not remaining():
                raise _Stop
            values, record = propose('family_donation', [center['call_id'], donor['call_id']],
                indices=groups[active_role], geometry='coherent_private_paid_block',
                archive_trait_distance=distance, quality_rank=qr[donor['call_id']],
                diversity_rank=dr[donor['call_id']])
            counters['proposal_decodes'] += 1
            try:
                plan = architecture.decode(case, values)
                genuine = architecture.block_traits(plan, active_role) == architecture.block_traits(donor['plan'], active_role)
            except (ProtocolRejected, KeyError, TypeError, ValueError):
                genuine = False
            if genuine:
                return values, record, donor_family, donor['call_id']
        return None

    def dispatch():
        event = _dispatch_event(histories,family_paid,count,turn,config['contribution_allocation'])
        dispatch_log.append(event)
        return event['family_id'],event

    pay(initial, 'incumbent')
    try:
        while remaining():
            visit = turn
            family, dispatch_event = dispatch()
            # Role rotation is per actual family visit, including earned extra
            # visits; no family is restricted permanently to a single role.
            role = ROLES[(family_visits[family]+family) % 3]
            family_visits[family] += 1
            exploratory = explorers[family] is not None
            parent_id = explorers[family] if exploratory else (
                best['call_id'] if config['shared_context'] and best is not None else homes[family])
            center = trace[parent_id]
            if not exploratory and config['shared_context'] and parent_id != homes[family]:
                context_adoptions.append(dict(visit_index=visit, family_id=family,
                    previous_home_call_id=homes[family], context_call_id=parent_id,
                    position_next_paid_call_id=len(trace)))
            weights = [.80+credits['honing']/max(1,attempts['honing']),
                .14+credits['cooperation']/max(1,attempts['cooperation']),.06]
            team_stagnation = len(trace)-1-(0 if best is None else best['call_id'])
            swim_ready = (team_stagnation >= TEAM_STAGNATION_CALLS
                and len(trace)-last_swim_call >= SWIM_COOLDOWN_CALLS
                and (not config['honing'] or counters['completed_task_sweeps'] > last_swim_sweep_count))
            forced_relocation = (swim_ready if config['selective_relocation'] else
                visit >= 9 and stagnation[family] >= 9 and family_visits[family] % 3 == 0)
            if exploratory:
                requested = 'exploratory_refinement'
            elif forced_relocation:
                requested = 'relocation'
            elif visit < 9:
                requested = 'honing'
            else:
                requested = rng.choices(('honing','cooperation','scout'), weights=weights, k=1)[0]
            schedule = dict(requested=requested, weights=weights,
                dispatch=deepcopy(dispatch_event), family_stagnation=stagnation[family],
                family_visit_number=family_visits[family], total_visit=visit,
                exploratory_trial=exploratory, forced_relocation=forced_relocation,
                context_call_id=parent_id, team_stagnation_calls=team_stagnation,
                completed_task_sweeps=counters['completed_task_sweeps'],
                last_swim_call_id=last_swim_call,last_swim_sweep_count=last_swim_sweep_count,
                selective_relocation=config['selective_relocation'])
            turn += 1
            best_before_visit = best
            if requested == 'exploratory_refinement':
                values, record, work = local(center, role)
                row = pay(values, 'family_honing', [parent_id], proposal=record,
                    action='honing', behavior='exploratory_refinement', work=work, context=parent_id)
                explorers[family] = None
                row['exploration_pending_after'] = False
                row['home_return_after_call'] = True
            elif requested == 'cooperation':
                transfer = donation(center, role)
                if transfer is not None and budget-len(trace) >= 2:
                    pair_number += 1
                    local_values, local_record, local_work = local(center, role)
                    donor_values, donor_record, donor_family, donor_call = transfer
                    kind = 'donation_vs_local' if config['donation'] else 'local_vs_local'
                    alternative_work = None
                    if not config['donation']:
                        donor_values, donor_record, alternative_work = local(center, role)
                        donor_family = donor_call = None
                    labels = ['local','donor' if config['donation'] else 'alternative_local']
                    order_seed = rng.getrandbits(64)
                    random.Random(order_seed).shuffle(labels)
                    siblings = []
                    for label in labels:
                        if label == 'local':
                            values, record, work = local_values, local_record, local_work
                            parents, df, block = [parent_id],None,None
                        else:
                            values, record, work = donor_values, donor_record, alternative_work
                            parents = [parent_id]+([] if donor_call is None else [donor_call])
                            df, block = donor_family,role if donor_call is not None else None
                        pair = dict(pair_id=pair_number,kind=kind,recipient_call_id=parent_id,
                            order_seed=order_seed,order=labels[:],member=label,complete=False)
                        row = pay(values, record['operator'], parents, proposal=record,
                            action='cooperation', behavior='donation' if donor_call is not None and label != 'local' else 'local_audition',
                            pair=pair, donor_family=df, donated_block=block,
                            update=False, work=work, context=parent_id)
                        siblings.append(row)
                    last = siblings[-1]
                    last['center_update_choices'] = [row['call_id'] for row in siblings]
                    for row in siblings:
                        row['pair']['complete'] = True
                        if _better(row, trace[homes[family]]):
                            homes[family] = row['call_id']
                    last['family_home_after_call_id'] = homes[family]
                    last['family_center_after_call_id'] = homes[family]
                else:
                    values, record, work = local(center, role)
                    pay(values,'family_honing',[parent_id],proposal=record,
                        action='honing',behavior='cooperation_local_fallback',work=work,context=parent_id)
            elif requested == 'scout' and config['scouts']:
                values, record = propose('independent_scout')
                row = pay(values,'independent_scout',proposal=record,
                    action='scout',behavior='independent_scout',context=parent_id)
                explorers[family] = row['call_id'] if row['feasible'] else None
                row['exploration_pending_after'] = explorers[family] is not None
            elif requested == 'relocation' and config['relocation']:
                relocation_role = ROLES[(relocation_counts[family]+family)%3]
                relocation_counts[family] += 1
                values, record = propose('island_relocation',[parent_id],
                    indices=groups[relocation_role], geometry='rotating_role_relocation',
                    relocation_role=relocation_role)
                row = pay(values,'island_relocation',[parent_id],proposal=record,
                    action='relocation',behavior='relocation',context=parent_id)
                last_swim_call = row['call_id']
                last_swim_sweep_count = counters['completed_task_sweeps']
                explorers[family] = row['call_id'] if row['feasible'] else None
                row['exploration_pending_after'] = explorers[family] is not None
            else:
                values, record, work = local(center, role)
                pay(values,'family_honing',[parent_id],proposal=record,
                    action='honing',behavior='honing',work=work,context=parent_id)
            if best is not best_before_visit:
                stagnation[family] = 0
            else:
                stagnation[family] += 1
    except _Stop:
        pass

    lineage, stack = set(), [] if best is None else [best['call_id']]
    while stack:
        current = stack.pop()
        if current not in lineage:
            lineage.add(current)
            stack.extend(trace[current]['parent_call_ids'])
    pairs = {}
    for row in trace:
        if row['pair'] is not None:
            pairs.setdefault(row['pair']['pair_id'], []).append(row)
    summaries = []
    for pair_id, rows in pairs.items():
        complete = len(rows) == 2 and all(row['pair']['complete'] for row in rows)
        donated = next((row for row in rows if row['operator'] == 'family_donation'),None)
        local_row = next((row for row in rows if row['pair']['member'] == 'local'),None)
        summaries.append(dict(pair_id=pair_id,kind=rows[0]['pair']['kind'],complete=complete,
            call_ids=[row['call_id'] for row in rows],
            donor_minus_local_score=donated['score']-local_row['score'] if complete and donated is not None and local_row is not None and donated['feasible'] and local_row['feasible'] else None,
            donation_improved_recipient=bool(donated is not None and donated['paid_parent_improvement_credit'] > 0),
            donation_improved_team=bool(donated is not None and donated['paid_global_improvement_credit'] > 0),
            donation_in_selected_ancestry=bool(donated is not None and donated['call_id'] in lineage)))
    result = dict(schema=IMPLEMENTATION,method=method,config=config,family_count=count,
        budget=budget,seed=seed,cpu_limit_ms=cpu_limit_ms,case_digest=_digest(case),
        evaluations=len(trace),objective_calls=len(trace),actual_model_calls=counters['model_calls'],
        evaluation_log=trace,selected_call_id=None if best is None else best['call_id'],
        selected_vector=None if best is None else deepcopy(best['vector']),
        selected_plan=None if best is None else deepcopy(best['plan']),
        selected_score=None if best is None else best['score'],
        selected_evaluation=None if best is None else deepcopy(best['evaluation_result']),
        proposal_only_decodes=counters['proposal_decodes'],
        pure_decode_unchanged_rejections=counters['rejected_unchanged'],
        descriptor_checks=counters['descriptor_checks'],reservation_skips=counters['reservation_skips'],
        shared_descriptor_skips=counters['reservation_skips'],work_loans=counters['work_loans'],
        active_descriptor_rebuilds=counters['active_descriptor_rebuilds'],
        completed_task_sweeps=counters['completed_task_sweeps'],
        context_adoptions=context_adoptions,context_adoption_count=len(context_adoptions),
        dispatch_log=dispatch_log,role_counts=dict(roles_paid),decision_role_counts=dict(decision_roles_paid),
        family_paid_counts={str(key):family_paid[key] for key in range(count)},
        family_visit_counts={str(key):family_visits[key] for key in range(count)},
        final_family_home_call_ids={str(key):homes[key] for key in range(count)},
        final_family_center_call_ids={str(key):homes[key] for key in range(count)},
        final_family_archive_call_ids={str(key):archives[key] for key in range(count)},
        exploration_pending={str(key):explorers[key] is not None for key in range(count)},
        operator_counts=dict(Counter(row['operator'] for row in trace)),action_counts=dict(attempts),
        behavior_counts=dict(Counter(row['behavior'] for row in trace)),
        operator_improvement_credits=dict(credits),
        selected_donation_ancestor_call_ids=[key for key in sorted(lineage) if trace[key]['operator'] == 'family_donation'],
        selected_elite_ancestor_call_ids=[],
        genuine_donation_calls=sum(row['genuine_trait_transfer'] for row in trace),
        donation_paid_parent_improvements=sum(row['operator'] == 'family_donation' and row['paid_parent_improvement_credit'] > 0 for row in trace),
        donation_paid_team_improvements=sum(row['operator'] == 'family_donation' and row['paid_global_improvement_credit'] > 0 for row in trace),
        paired_auditions=summaries,
        relocation_role_counts=dict(Counter(row['proposal']['relocation_role'] for row in trace if row['operator'] == 'island_relocation')),
        stop_reason=stop_reason,fitness_cache=False,
        objective_cpu_ms=sum(row['objective_cpu_ms'] for row in trace),
        objective_wall_ms=sum(row['objective_wall_ms'] for row in trace),
        cpu_ms=0.,optimizer_cpu_ms=0.,wall_ms=0.,cpu_overshoot_ms=0.,
        algorithm_details=dict(
            context='Regular work uses the latest paid feasible whole-plan best; private-context ablation uses the family paid home. A feasible scout or swim gets one next-family-visit paid refinement before returning.',
            identity='Static raw-coordinate and count-pair task ownership modulo F, independent family visit/role state and private archive of up to3 distinct own paid feasible candidates. No free context copy enters an archive.',
            allocation='Each cycle gives every family one mandatory visit plus floor(F/2) extras. Adaptive extras maximize mean normalized paid team gain over last8 actual calls; ties use least paid then ID. Fixed arm gives extras to least-paid families. Sequential, no parallel hardware or RL.',
            work='Role cursors survive context improvements while active cardinalities match. Up to16 descriptor checks per paid local proposal; borrow another owner\'s remaining work if needed. Repaired-away/exhausted final repeats remain paid.',
            reservation='Only exact decoded parent phenotype plus role/descriptor metadata is reserved after payment; no objective values are stored or returned. New contexts permit the same descriptor again.',
            credit='Action weights use paid prefix-global-best improvement per charged call; parent-relative reward is an independent ablation. Contribution allocation always uses genuine team gain.',
            donation='Quality rank plus normalized decoded categorical leaf-path Hamming diversity rank chooses another family\'s own paid archived block; pure eligibility then same-parent paid local sibling, seeded random order and delayed home adoption. Donation-off replaces the child with a paid local sibling. This exact archive/ranking adaptation is ours; it does not reproduce online migration clustering.',
            honing='Systematic categorical descriptor coverage is tusk honing/local ploughing. Its isolated removal substitutes one paid random active-coordinate mutation (occasional random count pair for topology), with the explicit operator random_ploughing; it is not a free retain/no-op or another systematic sweep. The scheduled honing opportunity/action and its identical paid-credit update remain, so geometry removal does not silently remove credit feedback; actual operator and behavior distinguish the random replacement.',
            path_guidance='Paid center chain-path wait diagnostics order active chains at geometry generation. Count pairs stay first; coherent hub+size-anchor+leader or size+leader candidates alternate with old singleton work. Compound leader metadata is refreshed from the current paid parent at consumption, while cursor and paid priority source are logged. Target leaders maximize PUBLIC admitted-node availability, with CPU factor and ID ties. Leader singleton ordering uses the public ranking at its logged geometry source. Desired versus actual postrepair traits are reported. Every child is paid against the unchanged objective; no alternate-node cost model, future trace or free solution evaluation is called.',
            swimming='Selective swimming requires at least18 paid calls since the TEAM best, at least18 calls since the last swim and exhaustion of at least one more assigned owner queue since the previous swim (not a whole-role/search sweep; queue condition waived only when systematic honing is removed). A feasible swim retains one next-own-visit paid refinement, while the global best is protected. The selective-rule removal restores the historical family-stagnation>=9/every-third-family-visit trigger; swimming removal substitutes paid local work.',
            novelty_boundary='A coordinated architecture-search hypothesis grounded in existing cooperative optimization ideas, not a new mathematical primitive, agreement protocol or cryptographic scheme.'),
        scope='Public synthetic Level2 architecture search with unchanged AD representation, decoder, security floors, objective and future DES. No future labels, fitness caching, MARL or consensus voting changes.')
    result['cpu_ms'] = result['optimizer_cpu_ms'] = elapsed()
    result['wall_ms'] = 1000*(perf_counter()-wall)
    result['cpu_overshoot_ms'] = 0. if cpu_limit_ms is None else max(0.,result['cpu_ms']-cpu_limit_ms)
    return result


def audit_result(result, case):
    """Post-stop deterministic control replay and independent paid model calls.

Native clocks are sanity checked, not reproduced. A final interrupted pure
visit may contribute extra work/dispatch events without fabricating a call.
"""
    def require(value, message):
        if not value:
            raise ProtocolRejected('Stage6AJ search audit: '+message)
    require(type(result) is dict and result.get('schema') == IMPLEMENTATION,'schema')
    require(result.get('case_digest') == _digest(case),'exact public case')
    config = _config(result.get('config'))
    budget,seed,limit = result.get('budget'),result.get('seed'),result.get('cpu_limit_ms')
    require(result.get('method') == METHOD and type(budget) is int and budget >= 1 and type(seed) is int,'declared method/budget/seed')
    require(limit is None or _finite(limit) and limit > 0,'CPU ceiling')
    trace = result.get('evaluation_log')
    require(type(trace) is list and 1 <= len(trace) <= budget,'paid trace length')
    for key in ('cpu_ms','optimizer_cpu_ms','wall_ms','objective_cpu_ms','objective_wall_ms','cpu_overshoot_ms'):
        require(_finite(result.get(key)) and result[key] >= 0,'nonnegative interval '+key)
    require(result['cpu_ms'] == result['optimizer_cpu_ms'],'CPU alias')
    reason = 'evaluation_ceiling' if len(trace) == budget else 'cpu_ceiling_between_calls'
    require(result.get('stop_reason') == reason and (len(trace) == budget or limit is not None and result['cpu_ms'] >= limit),'actual stopping rule')
    require(result['cpu_overshoot_ms'] == (0. if limit is None else max(0.,result['cpu_ms']-limit)),'actual overshoot')
    last = -1.
    for index,row in enumerate(trace):
        for key in ('objective_cpu_ms','objective_wall_ms','call_start_cpu_ms'):
            require(_finite(row.get(key)) and row[key] >= 0,'paid interval '+key)
        require(last <= row['call_start_cpu_ms'] <= result['cpu_ms'],'chronological call starts')
        require(index == 0 or limit is None or row['call_start_cpu_ms'] < limit,'no call after CPU ceiling')
        last = row['call_start_cpu_ms']
    require(result['objective_cpu_ms'] == sum(row['objective_cpu_ms'] for row in trace),'CPU sum')
    require(result['objective_wall_ms'] == sum(row['objective_wall_ms'] for row in trace),'wall sum')
    require(result['cpu_ms']+1e-6 >= result['objective_cpu_ms'] and result['wall_ms']+1e-6 >= result['objective_wall_ms'],'search contains objectives')
    expected = _run(case,config=config,method=METHOD,budget=budget,seed=seed,
        cpu_limit_ms=limit,audit_paid_ceiling=len(trace))
    omit_row = {'objective_cpu_ms','objective_wall_ms','call_start_cpu_ms'}
    clean = lambda row:{key:value for key,value in row.items() if key not in omit_row}
    require([clean(row) for row in trace] == [clean(row) for row in expected['evaluation_log']],
        'exact paid proposals, independent model, context, ownership, archive, dispatch, rewards and ancestry')
    pure = {'proposal_only_decodes','pure_decode_unchanged_rejections','descriptor_checks',
        'reservation_skips','shared_descriptor_skips','active_descriptor_rebuilds','completed_task_sweeps'}
    trailing = {'dispatch_log','context_adoptions','context_adoption_count','family_visit_counts'}
    omit = {'evaluation_log','cpu_ms','optimizer_cpu_ms','wall_ms','objective_cpu_ms',
        'objective_wall_ms','cpu_overshoot_ms','stop_reason'} | pure | trailing
    require({key:value for key,value in result.items() if key not in omit} ==
        {key:value for key,value in expected.items() if key not in omit},'all derived paid endpoints and counters')
    for key in pure:
        require(type(result.get(key)) is int and result[key] >= expected[key],'pure-work lower bound '+key)
        if len(trace) == budget:
            require(result[key] == expected[key],'exact completed pure-work '+key)
    actual_dispatch = result.get('dispatch_log')
    minimum_dispatch = expected['dispatch_log']
    require(type(actual_dispatch) is list and actual_dispatch[:len(minimum_dispatch)] == minimum_dispatch and
        len(minimum_dispatch) <= len(actual_dispatch) <= len(minimum_dispatch)+1,'paid-prefix dispatch log')
    extra = len(actual_dispatch)-len(minimum_dispatch)
    expected_contexts = expected['context_adoptions'][:]
    next_family = None
    if extra:
        require(len(trace) < budget,'extra dispatch requires CPU interruption')
        histories = {key:deque(maxlen=REWARD_WINDOW) for key in range(config['families'])}
        paid = Counter()
        for row in trace[1:]:
            key = row['family_id']
            paid[key] += 1
            histories[key].append(row['paid_global_improvement_credit'])
        next_event = _dispatch_event(histories,paid,config['families'],len(minimum_dispatch),
            config['contribution_allocation'])
        require(actual_dispatch[-1] == next_event,'actual interrupted dispatch from the paid prefix')
        next_family = next_event['family_id']
        best_id = expected['selected_call_id']
        if config['shared_context'] and not expected['exploration_pending'][str(next_family)] and best_id is not None and best_id != expected['final_family_home_call_ids'][str(next_family)]:
            expected_contexts.append(dict(visit_index=next_event['visit_index'],family_id=next_family,
                previous_home_call_id=expected['final_family_home_call_ids'][str(next_family)],
                context_call_id=best_id,position_next_paid_call_id=len(trace)))
    require(result.get('context_adoptions') == expected_contexts,'all paid-prefix and interrupted context events')
    require(result.get('context_adoption_count') == len(result['context_adoptions']),'all context events counted')
    require(result['shared_descriptor_skips'] == result['reservation_skips'],'reservation count alias')
    require(result['pure_decode_unchanged_rejections'] <= result['proposal_only_decodes'],'pure aliases are decodes')
    visits = result.get('family_visit_counts')
    require(type(visits) is dict and set(visits) == set(expected['family_visit_counts']),'family visit slots')
    excess = 0
    for key,minimum in expected['family_visit_counts'].items():
        require(type(visits[key]) is int and minimum <= visits[key] <= minimum+1,'family visit boundary')
        require(visits[key] == minimum+int(extra and int(key) == next_family),'exact interrupted family visit')
        excess += visits[key]-minimum
        if len(trace) == budget:
            require(visits[key] == minimum,'exact completed visits')
    require(excess <= 1,'at most one interrupted visit')
    return dict(valid=True,schema='stage6aj/cooperative-search-audit/v1',
        evaluations=len(trace),actual_model_calls=expected['actual_model_calls'],
        family_count=config['families'],genuine_donation_calls=expected['genuine_donation_calls'],
        complete_paired_auditions=sum(pair['complete'] for pair in expected['paired_auditions']),
        incomplete_paired_auditions=sum(not pair['complete'] for pair in expected['paired_auditions']),
        work_loans=expected['work_loans'],role_counts=expected['role_counts'],
        selected_donation_ancestor_call_ids=expected['selected_donation_ancestor_call_ids'],
        audit_scope='Exact deterministic paid control replay with independent original-model evaluation; native clocks sanity checked only.')


audit = audit_result
