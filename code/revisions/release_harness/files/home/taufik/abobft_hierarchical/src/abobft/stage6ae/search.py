"""Specialized paid family descent for joint Level 2 deployment planning.

The unchanged AD controls remain available, including the original Babirusa.
Specialist families use categorical first-improvement honing, coherent paid
donation, independent scouts and stagnation relocation. Every model invocation
is paid, including failures and repeated phenotypes. A pure decoder may discard
an unchanged proposal; identical logic is available to the matched local control.
No future replay labels, score memoization or live consensus changes occur here.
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
from abobft.stage6ad import search as original
from . import operators


IMPLEMENTATION = 'stage6ae/specialized-paid-family-search/v2'
SPECIALIZED = ('babirusa_specialized', 'specialized_no_cooperation',
    'specialized_no_relocation', 'specialized_fixed_schedule', 'matched_local')
CONTROLS = ('babirusa', 'greedy', 'multistart_local', 'ga', 'pso', 'gwo', 'random', 'retain')
METHODS = SPECIALIZED + CONTROLS
ROLES = ('topology', 'sizing', 'leaders')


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


def _cooperative_elite_eligible(method, best, center):
    return method not in ('specialized_no_cooperation', 'matched_local') and best is not None and _better(best, center)


def _active_axes(case, plan, role):
    """Exact phenotype cardinalities, not maximum potential-vector bins.

    Inactive chains, repaired-away floor sizes and unused leader coordinates
    cannot be useful singleton probes. This is representation information, not
    objective information. Conditional repair can still alias a proposal; its
    pure decode check is accounted separately from actual paid evaluations.
    """
    fields = architecture.layout(case)
    if plan is None:
        return [(i, architecture.gene_cardinalities(case)[i])
            for i in architecture.blocks(case)[role]]
    if role == 'topology':
        return ([(fields['global_hub'][0], 3)]
            + [(i, 4) for i in fields['regional_hubs'][:plan['R']]]
            + [(i, 8) for i in fields['local_hubs'][:plan['S']]]
            + [(i, plan['S']) for i in fields['site_assignment']]
            + [(i, plan['R']) for i in fields['shard_regions'][:plan['S']]])
    if role == 'sizing':
        return ([(fields['global_size'][0], 3)]
            + [(i, 3) for i in fields['regional_sizes'][:plan['R']]]
            + [(i, 3) for i in fields['local_sizes'][:plan['S']]])
    return ([(fields['global_leader'][0], plan['global_chain']['n'])]
        + [(i, row['n']) for i, row in zip(fields['regional_leaders'], plan['regional_chains'])]
        + [(i, row['n']) for i, row in zip(fields['local_leaders'], plan['local_chains'])])


def _descriptors(case, plan, role, rng):
    """One role sweep; proposals are later applied to the current paid center.

    Coarse count pairs appear once per topology sweep. The cursor continues
    after an accepted first improvement, preventing count probes from starving
    leader/placement refinements. The next full sweep uses the new active axes.
    """
    result = []
    if role == 'topology':
        pairs = [(s, r) for s in range(3) for r in range(3)]
        # Broad small-to-large trunk search is prospectively fixed. The same
        # candidates and order are available to the matched local control.
        for s, r in pairs:
            result.append(dict(indices=[0, 1], targets=[(s+.5)/3, (r+.5)/3], geometry='count_pair'))
    for index, cardinality in _active_axes(case, plan, role):
        grid = [(j+.5)/cardinality for j in range(cardinality)]
        rng.shuffle(grid)
        for target in grid:
            result.append(dict(indices=[index], targets=[target], geometry='active_coordinate'))
    return result


def _descriptor_allowed(case, parent, role, description):
    if not isinstance(description, dict):
        return False
    indices, targets = description.get('indices'), description.get('targets')
    if description.get('geometry') == 'count_pair':
        return role == 'topology' and indices == [0, 1] and isinstance(targets, list) and len(targets) == 2 and all(
            target in [(j+.5)/3 for j in range(3)] for target in targets)
    if description.get('geometry') != 'active_coordinate' or not isinstance(indices, list) or len(indices) != 1:
        return False
    # A sweep may have begun before a paid donation/count change. Its recorded
    # paid source supplies the exact cardinality that generated this descriptor.
    index = indices[0]
    axes = dict(_active_axes(case, parent['plan'], role))
    if index not in axes or not isinstance(targets, list) or len(targets) != 1:
        return False
    cardinality = axes[index]
    return targets[0] in [(j+.5)/cardinality for j in range(cardinality)]


class _Stop(Exception):
    pass


def optimize(case, *, method='babirusa_specialized', budget=120, seed=0, cpu_limit_ms=None):
    """Return a paid endpoint and complete provenance; controls are unchanged.

    The CPU ceiling is soft between complete objective calls. Input validation,
    pure proposal admission, search, decoding, accounting and result construction
    count in native CPU; post-stop export, offline audit and replay do not.
    """
    if method in CONTROLS:
        return original.optimize(case, method=method, budget=budget, seed=seed, cpu_limit_ms=cpu_limit_ms)
    started, wall = process_time(), perf_counter()
    if method not in SPECIALIZED or type(seed) is not int or type(budget) is not int or not 1 <= budget <= 1000000:
        raise ProtocolRejected('AE declared method, integer seed and positive evaluation ceiling required')
    if cpu_limit_ms is not None and (not _finite(cpu_limit_ms) or cpu_limit_ms <= 0):
        raise ProtocolRejected('AE positive finite CPU ceiling required')
    dimension = architecture.dimensions(case)
    initial = operators.vector(architecture.initial_vector(case), dimension)
    groups = architecture.blocks(case)
    rng = random.Random(seed)
    trace, centers, queues = [], {}, {i: deque() for i in range(3)}
    elite_adoptions = []
    attempts, credits = Counter(), Counter()
    first_vectors, first_plans = {}, {}
    best = None
    model_calls = proposal_decodes = rejected_unchanged = 0
    stagnation, pair_number, turn = 0, 0, 0
    visit_index = None
    stop_reason = 'evaluation_ceiling'

    def elapsed():
        return 1000*(process_time()-started)

    def remaining():
        nonlocal stop_reason
        if len(trace) >= budget:
            stop_reason = 'evaluation_ceiling'
            return False
        if cpu_limit_ms is not None and elapsed() >= cpu_limit_ms:
            stop_reason = 'cpu_ceiling_between_calls'
            return False
        return True

    def pay(values, operator, parent_ids=(), family=None, proposal=None, *,
            donor_family=None, block=None, pair=None, adopt_ids=None, action=None):
        nonlocal best, model_calls, stagnation, stop_reason
        values = operators.vector(values, dimension)
        if trace and not remaining():
            raise _Stop
        if any(type(i) is not int or not 0 <= i < len(trace) for i in parent_ids):
            raise ProtocolRejected('AE unpaid parent')
        call_id = len(trace)
        begin, begin_wall = process_time(), perf_counter()
        start_cpu = 1000*(begin-started)
        if trace and cpu_limit_ms is not None and start_cpu >= cpu_limit_ms:
            stop_reason = 'cpu_ceiling_between_calls'
            raise _Stop
        plan = evaluation = None
        error, called = None, False
        try:
            plan = architecture.decode(case, values)
            called = True
            model_calls += 1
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
        old = centers.get(family) if family is not None else None
        row = dict(call_id=call_id, vector=values, operator=operator, parent_call_ids=list(parent_ids),
            family_id=family, family_role=None if family is None else ROLES[family],
            family_visit_index=visit_index if family is not None else None,
            donor_family_id=donor_family, donated_block=block, proposal=deepcopy(proposal),
            pair=deepcopy(pair), feasible=bool(feasible), score=score, error=error,
            plan=deepcopy(plan), evaluation_result=deepcopy(evaluation), model_called=called,
            objective_cpu_ms=objective_cpu, objective_wall_ms=objective_wall, call_start_cpu_ms=start_cpu,
            same_vector_first_call_id=first_vectors.get(tuple(values)),
            same_plan_first_call_id=first_plans.get(_digest(plan)) if plan is not None else None,
            family_center_before_call_id=old, family_center_after_call_id=old,
            center_update_choices=[], paid_improvement_credit=0., action=action or operator,
            genuine_trait_transfer=False)
        if operator == 'family_donation':
            recipient, donor = (trace[i] for i in parent_ids)
            row['recipient_trait'] = architecture.block_traits(recipient['plan'], block)
            row['donated_trait'] = architecture.block_traits(donor['plan'], block)
            row['child_trait'] = architecture.block_traits(plan, block) if plan is not None else None
            row['genuine_trait_transfer'] = row['child_trait'] == row['donated_trait'] and row['child_trait'] != row['recipient_trait']
        if parent_ids:
            reference = trace[parent_ids[0]]
            if feasible and reference['feasible'] and score < reference['score']:
                row['paid_improvement_credit'] = (reference['score']-score)/max(1., abs(reference['score']))
        trace.append(row)
        first_vectors.setdefault(tuple(values), call_id)
        if plan is not None:
            first_plans.setdefault(_digest(plan), call_id)
        attempts[row['action']] += 1
        credits[row['action']] += row['paid_improvement_credit']
        if feasible and (best is None or score < best['score']):
            best, stagnation = row, 0
        else:
            stagnation += 1
        if family is not None:
            choices = [call_id] if adopt_ids is None else list(adopt_ids)
            row['center_update_choices'] = choices
            for choice in choices:
                if not 0 <= choice <= call_id:
                    raise ProtocolRejected('AE family update from unpaid choice')
                if _better(trace[choice], trace[centers[family]]):
                    centers[family] = choice
            row['family_center_after_call_id'] = centers[family]
        return row

    def proposal(operator, parent_ids=(), **parameters):
        record = dict(operator=operator, seed=rng.getrandbits(64), dimension=dimension, **deepcopy(parameters))
        values, state = operators.propose(operator, [trace[i]['vector'] for i in parent_ids],
            **{k: v for k, v in record.items() if k != 'operator'})
        record['state'] = state
        return values, record

    def changed(values, parent):
        nonlocal proposal_decodes, rejected_unchanged
        proposal_decodes += 1
        try:
            candidate = architecture.decode(case, values)
        except (ProtocolRejected, KeyError, TypeError, ValueError):
            return True
        if candidate == parent['plan']:
            rejected_unchanged += 1
            return False
        return True

    def honing(family, center, matched=False):
        # Finite admission loop. If a role has only repaired-away aliases, the
        # last attempted choice is paid rather than obtaining free scores or
        # spinning forever. All three roles remain valid under every topology.
        last = None
        for _ in range(160):
            if trace and not remaining():
                raise _Stop
            if not queues[family]:
                descriptors = _descriptors(case, center['plan'], ROLES[family], rng)
                for descriptor in descriptors:
                    descriptor['source_call_id'] = center['call_id']
                queues[family].extend(descriptors)
            description = queues[family].popleft()
            op = 'matched_honing' if matched else 'family_honing'
            values, record = proposal(op, [center['call_id']], indices=description['indices'], targets=description['targets'])
            record['geometry'] = description['geometry']
            record['geometry_source_call_id'] = description['source_call_id']
            last = values, record
            if changed(values, center):
                return last
        return last

    def donation(family, center):
        nonlocal proposal_decodes
        donor_ids = [i for i in range(3) if i != family]
        donor_ids.sort(key=lambda i: (_rank(trace[centers[i]]), i))
        for donor_family in donor_ids:
            donor = trace[centers[donor_family]]
            block = ROLES[donor_family]
            try:
                rt = architecture.block_traits(center['plan'], block)
                dt = architecture.block_traits(donor['plan'], block)
            except (ProtocolRejected, KeyError, TypeError):
                continue
            if rt == dt:
                continue
            values, record = proposal('family_donation', [center['call_id'], donor['call_id']], indices=groups[block])
            proposal_decodes += 1
            try:
                candidate = architecture.decode(case, values)
                genuine = architecture.block_traits(candidate, block) == dt
            except (ProtocolRejected, KeyError, TypeError, ValueError):
                genuine = False
            if genuine:
                return values, record, donor_family, block, donor['call_id']
        return None

    # Common mandatory paid incumbent, including a genuine observed overshoot
    # when input validation alone exhausts an exceptionally tiny CPU ceiling.
    pay(initial, 'incumbent')
    centers.update({0: 0, 1: 0, 2: 0})
    try:
        while remaining():
            family = turn % 3
            visit_index = turn
            center = trace[centers[family]]
            if method == 'matched_local':
                # Same geometry and first-improvement admission. One coherent
                # center sees all roles; there is no free independent restart.
                center = trace[centers[0]]
                centers[family] = centers[0]
                values, record = honing(family, center, matched=True)
                row = pay(values, 'matched_honing', [center['call_id']], family, record, action='honing')
                for i in range(3):
                    centers[i] = row['family_center_after_call_id']
                turn += 1
                continue
            if _cooperative_elite_eligible(method, best, center):
                # Standard elitist inter-family cooperation, not a free model
                # call or a novel biological primitive. The complete accepted
                # architecture remains coherent while specialists refine it.
                # The event is retained even if CPU expires before the next
                # objective call; no unevaluated endpoint is manufactured.
                elite_adoptions.append(dict(position_next_paid_call_id=len(trace),
                    family_visit_index=visit_index, family_id=family, family_role=ROLES[family],
                    previous_center_call_id=center['call_id'], paid_best_call_id=best['call_id']))
                centers[family] = best['call_id']
                center = best
            if stagnation >= 18 and turn % 6 == 5:
                action = 'honing' if method == 'specialized_no_relocation' else 'relocation'
            elif turn < 9:
                action = 'honing'
            elif method == 'specialized_fixed_schedule':
                # Matched nominal action probabilities and RNG mechanism;
                # only the paid-improvement credit adjustment is removed.
                action = rng.choices(('honing', 'cooperation', 'scout'),
                    weights=(.80, .14, .06), k=1)[0]
            else:
                # Exploitation-dominant credit scheduling. Only already paid
                # relative improvements enter the two mutable weights.
                weights = [.80+credits['honing']/max(1, attempts['honing']),
                    .14+credits['cooperation']/max(1, attempts['cooperation']), .06]
                action = rng.choices(('honing', 'cooperation', 'scout'), weights=weights, k=1)[0]
            turn += 1
            if action == 'cooperation':
                transfer = donation(family, center)
                if transfer is not None and budget-len(trace) >= 2:
                    pair_number += 1
                    first_local = honing(family, center)
                    donor_values, donor_record, donor_family, block, donor_call = transfer
                    kind = 'donation_vs_local'
                    if method == 'specialized_no_cooperation':
                        donor_values, donor_record = honing(family, center)
                        donor_family = block = donor_call = None
                        kind = 'local_vs_local'
                    order_seed = rng.getrandbits(64)
                    order = ['local', 'donor' if kind == 'donation_vs_local' else 'alternative_local']
                    random.Random(order_seed).shuffle(order)
                    paid_pair = []
                    for label in order:
                        if label == 'local':
                            values, record = first_local
                            parents, df, db = [center['call_id']], None, None
                        else:
                            values, record = donor_values, donor_record
                            parents = [center['call_id']] if donor_call is None else [center['call_id'], donor_call]
                            df, db = donor_family, block
                        pair = dict(pair_id=pair_number, kind=kind, recipient_call_id=center['call_id'],
                            order_seed=order_seed, order=order[:], member=label, complete=False)
                        row = pay(values, record['operator'], parents, family, record,
                            donor_family=df, block=db, pair=pair, adopt_ids=[], action='cooperation')
                        paid_pair.append(row)
                    # Family selection is delayed until BOTH siblings are paid.
                    # The global endpoint already includes every paid sibling,
                    # so a CPU interruption cannot silently discard a result.
                    last = paid_pair[-1]
                    last['center_update_choices'] = [row['call_id'] for row in paid_pair]
                    for row in paid_pair:
                        row['pair']['complete'] = True
                        if _better(row, trace[centers[family]]):
                            centers[family] = row['call_id']
                    last['family_center_after_call_id'] = centers[family]
                    continue
                action = 'honing'
            if action == 'scout':
                values, record = proposal('independent_scout')
                pay(values, 'independent_scout', family=family, proposal=record, action='scout')
            elif action == 'relocation':
                # Cross an island's role subspace; the other two phenotype
                # blocks survive. No unevaluated valley points are claimed.
                values, record = proposal('island_relocation', [center['call_id']], indices=groups[ROLES[family]])
                pay(values, 'island_relocation', [center['call_id']], family, record, action='relocation')
                queues[family].clear()
            else:
                values, record = honing(family, center)
                pay(values, 'family_honing', [center['call_id']], family, record, action='honing')
    except _Stop:
        pass
    pair_rows = {}
    for row in trace:
        if row['pair'] is not None:
            pair_rows.setdefault(row['pair']['pair_id'], []).append(row)
    lineage = set()
    stack = [] if best is None else [best['call_id']]
    while stack:
        current = stack.pop()
        if current in lineage:
            continue
        lineage.add(current)
        stack.extend(trace[current]['parent_call_ids'])
    pair_summaries = []
    for pair_id, rows in pair_rows.items():
        complete = len(rows) == 2 and all(row['pair']['complete'] for row in rows)
        donor = next((row for row in rows if row['operator'] == 'family_donation'), None)
        local = next((row for row in rows if row['pair']['member'] == 'local'), None)
        pair_summaries.append(dict(pair_id=pair_id, kind=rows[0]['pair']['kind'], complete=complete,
            call_ids=[row['call_id'] for row in rows],
            donor_minus_local_score=(donor['score']-local['score']) if complete and donor is not None and local is not None and donor['feasible'] and local['feasible'] else None,
            donation_improved_recipient=bool(donor is not None and donor['paid_improvement_credit'] > 0),
            donation_in_selected_ancestry=bool(donor is not None and donor['call_id'] in lineage)))
    result = dict(schema=IMPLEMENTATION, method=method, budget=budget, seed=seed, cpu_limit_ms=cpu_limit_ms,
        case_digest=_digest(case), evaluations=len(trace), objective_calls=len(trace), actual_model_calls=model_calls,
        proposal_only_decodes=proposal_decodes, pure_decode_unchanged_rejections=rejected_unchanged,
        evaluation_log=trace, selected_call_id=None if best is None else best['call_id'],
        selected_vector=None if best is None else deepcopy(best['vector']), selected_plan=None if best is None else deepcopy(best['plan']),
        selected_score=None if best is None else best['score'], selected_evaluation=None if best is None else deepcopy(best['evaluation_result']),
        cpu_ms=0., wall_ms=0., objective_cpu_ms=sum(row['objective_cpu_ms'] for row in trace),
        objective_wall_ms=sum(row['objective_wall_ms'] for row in trace), cpu_overshoot_ms=0.,
        stop_reason=stop_reason, operator_counts=dict(Counter(row['operator'] for row in trace)),
        action_counts=dict(attempts), operator_improvement_credits=dict(credits),
        genuine_donation_calls=sum(row['genuine_trait_transfer'] for row in trace),
        donation_paid_parent_improvements=sum(row['operator']=='family_donation' and row['paid_improvement_credit']>0 for row in trace),
        selected_donation_ancestor_call_ids=[i for i in sorted(lineage) if trace[i]['operator']=='family_donation'],
        paired_auditions=pair_summaries,
        elite_adoptions=elite_adoptions,
        elite_adoption_count=len(elite_adoptions),
        paired_audition_rule='Seeded randomized order; same paid recipient; both calls charged; family adoption after complete pair only. All partial paid results remain globally eligible.',
        cpu_limit_scope='Soft between full calls; mandatory common incumbent always paid; pure-decode admission, proposal/accounting and result construction included.',
        algorithm_details=dict(families=list(ROLES), honing='Actual active discrete bins; count-pair trunk proposals; first improvement accepted without resetting the sweep cursor.',
            cooperation='Copy a coherent paid specialist block; pure decode verifies actual transfer; paired paid same-parent local audition.',
            elite_cooperation='Before each family visit, adopt the strictly better globally best already-paid whole plan; every event binds the current paid prefix. This is standard elitism.',
            no_cooperation_ablation='Composite sharing ablation: disables both paid-elite whole-plan adoption and coherent donor-block transfer; retains independent specialist honing/scouts/relocation and paid local-pair replacements.',
            schedule='First9 turns honing; then .80+mean_hone_credit / .14+mean_coop_credit / .06 weights for hone/cooperate/scout; relocation on stagnation>=18 and turn%6==5.',
            fixed_schedule_ablation='Same first9 honing turns, relocation trigger and seeded rng.choices; fixed nominal .80/.14/.06 probabilities without paid-improvement credit adjustments.',
            matched_local='Same honing geometry and alias admission; one shared first-improvement center, no scouts/cooperation/relocation.',
            novelty_boundary='Mechanism combination and application hypothesis; categorical descent, recombination and restarts have prior art.'),
        fitness_cache=False,
        scope='Synthetic joint deployment-plan search around unchanged AD objective/decoder. No future traces, live activation, voting rules, measured BFT latency or cryptographic changes.')
    result['cpu_ms'] = elapsed()
    result['wall_ms'] = 1000*(perf_counter()-wall)
    result['cpu_overshoot_ms'] = 0. if cpu_limit_ms is None else max(0., result['cpu_ms']-cpu_limit_ms)
    return result


def audit_result(result, case):
    """Post-stop independent objective/proposal/ancestry replay, never search.

    Recorded CPU intervals can be sanity-checked, not recreated. Pure admission
    attempts obtain no score; their aggregate count is not a claim that rejected
    proposals were explored by the objective pipeline.
    """
    if isinstance(result, dict) and result.get('schema') == original.IMPLEMENTATION:
        return original.audit_result(result, case)

    def require(ok, message):
        if not ok:
            raise ProtocolRejected('Stage6AE search audit: '+message)

    require(isinstance(result, dict) and result.get('schema') == IMPLEMENTATION, 'result schema')
    method, budget, seed = result.get('method'), result.get('budget'), result.get('seed')
    require(method in SPECIALIZED and type(budget) is int and budget > 0 and type(seed) is int, 'declared method/budget/seed')
    require(result.get('case_digest') == _digest(case), 'exact public case')
    limit = result.get('cpu_limit_ms')
    require(limit is None or _finite(limit) and limit > 0, 'CPU ceiling')
    for key in ('cpu_ms', 'wall_ms', 'objective_cpu_ms', 'objective_wall_ms', 'cpu_overshoot_ms'):
        require(_finite(result.get(key)) and result[key] >= 0, 'nonnegative interval '+key)
    trace = result.get('evaluation_log')
    require(type(trace) is list and 1 <= len(trace) <= budget, 'all paid attempts and ceiling')
    require(type(result.get('evaluations')) is int and type(result.get('objective_calls')) is int
        and result['evaluations'] == result['objective_calls'] == len(trace), 'paid accounting')
    require(type(result.get('proposal_only_decodes')) is int and result['proposal_only_decodes'] >= 0, 'proposal-only decoder count')
    require(type(result.get('pure_decode_unchanged_rejections')) is int and 0 <= result['pure_decode_unchanged_rejections'] <= result['proposal_only_decodes'], 'pure alias admissions')
    dimension = architecture.dimensions(case)
    initial = operators.vector(architecture.initial_vector(case), dimension)
    centers, vectors, plans, pairs = {0: 0, 1: 0, 2: 0}, {}, {}, {}
    adoptions = result.get('elite_adoptions')
    require(type(adoptions) is list and type(result.get('elite_adoption_count')) is int
        and result['elite_adoption_count'] == len(adoptions), 'complete elite-adoption events')
    adoption_cursor = 0
    previous_adoption_position = previous_adoption_visit = -1
    counts, actions, credits = Counter(), Counter(), Counter()
    best, actual_calls, donations, last_start = None, 0, 0, -1.
    previous_visit = -1

    def apply_elite_events(position, expected_family=None, expected_visit=None):
        nonlocal adoption_cursor, previous_adoption_position, previous_adoption_visit
        while adoption_cursor < len(adoptions):
            event = adoptions[adoption_cursor]
            require(isinstance(event, dict) and set(event) == {'position_next_paid_call_id',
                'family_visit_index', 'family_id', 'family_role', 'previous_center_call_id',
                'paid_best_call_id'}, 'exact elite-adoption event fields')
            event_position = event['position_next_paid_call_id']
            require(type(event_position) is int and 1 <= event_position <= len(trace), 'elite event paid-prefix position')
            if event_position > position:
                break
            require(event_position == position and event_position > previous_adoption_position,
                'strictly chronological elite events without unpaid hindsight')
            family, visit = event['family_id'], event['family_visit_index']
            require(method not in ('specialized_no_cooperation', 'matched_local')
                and type(family) is int and 0 <= family < 3 and event['family_role'] == ROLES[family]
                and type(visit) is int and visit > previous_adoption_visit and family == visit % 3,
                'declared cooperative family visit')
            require(expected_family is None or family == expected_family, 'elite adoption belongs to next paid family')
            require(expected_visit is None or visit == expected_visit, 'elite adoption belongs to next family visit')
            require(type(event['previous_center_call_id']) is int and event['previous_center_call_id'] == centers[family],
                'actual previous family center')
            require(best is not None and type(event['paid_best_call_id']) is int
                and event['paid_best_call_id'] == best['call_id'] and best['call_id'] < position
                and _better(best, trace[centers[family]]),
                'strict best feasible whole plan from the already-paid prefix')
            centers[family] = best['call_id']
            previous_adoption_position, previous_adoption_visit = position, visit
            adoption_cursor += 1
    for call_id, row in enumerate(trace):
        require(type(row.get('call_id')) is int and row['call_id'] == call_id, 'consecutive paid IDs')
        values = operators.vector(row.get('vector'), dimension)
        op, parents, family = row.get('operator'), row.get('parent_call_ids'), row.get('family_id')
        require(type(parents) is list and all(type(i) is int and 0 <= i < call_id for i in parents), 'prior paid parent IDs')
        if call_id == 0:
            require(op == 'incumbent' and values == initial and not parents and family is None and row.get('family_visit_index') is None and row.get('proposal') is None and row.get('pair') is None, 'mandatory common paid incumbent')
        else:
            require(type(family) is int and 0 <= family < 3 and row.get('family_role') == ROLES[family], 'specialist family role')
            visit = row.get('family_visit_index')
            pair = row.get('pair')
            second_sibling = (pair is not None and call_id > 1 and trace[call_id-1].get('pair') is not None
                and trace[call_id-1]['pair']['pair_id'] == pair['pair_id'])
            expected_visit = previous_visit if second_sibling else previous_visit + 1
            require(type(visit) is int and visit == expected_visit and family == visit % 3,
                'prospective specialist rotation and paired visit')
            apply_elite_events(call_id, family, visit)
            if not second_sibling:
                require(not _cooperative_elite_eligible(method, best, trace[centers[family]]),
                    'mandatory paid-elite adoption at cooperative family visit')
            previous_visit = visit
            allowed = {'matched_honing'} if method == 'matched_local' else {'family_honing', 'independent_scout', 'island_relocation', 'family_donation'}
            require(op in allowed, 'declared method operator')
            proposal = deepcopy(row.get('proposal'))
            require(isinstance(proposal, dict) and proposal.pop('operator', None) == op, 'recorded proposal operator')
            state = proposal.pop('state', None)
            geometry = proposal.pop('geometry', None)
            geometry_source = proposal.pop('geometry_source_call_id', None)
            expected, expected_state = operators.propose(op, [trace[i]['vector'] for i in parents], **proposal)
            require(values == expected and state == expected_state, 'seeded proposal replay')
            if op in ('family_honing', 'matched_honing'):
                require(type(geometry_source) is int and 0 <= geometry_source < call_id,
                    'paid source for active geometry sweep')
                description = dict(indices=proposal['indices'], targets=proposal['targets'], geometry=geometry)
                require(_descriptor_allowed(case, trace[geometry_source], ROLES[family], description), 'declared role categorical geometry')
            else:
                require(geometry is None and geometry_source is None, 'no invented honing geometry')
            if op == 'independent_scout':
                require(not parents, 'independent scout without paid parent')
            else:
                require(parents and parents[0] == centers[family], 'current paid recipient')
            if op == 'island_relocation':
                require(method != 'specialized_no_relocation' and proposal['indices'] == architecture.blocks(case)[ROLES[family]], 'declared relocation role/ablation')
        plan = evaluation = None
        error, called = None, False
        try:
            plan = architecture.decode(case, values)
            called = True
            actual_calls += 1
            evaluation = model.evaluate(case, plan)
            if not isinstance(evaluation, dict) or type(evaluation.get('feasible')) is not bool or not _finite(evaluation.get('score')):
                raise ValueError('shared evaluator must return boolean feasibility and finite score')
            _canonical(evaluation)
            _canonical(plan)
        except Exception as exc:
            error = type(exc).__name__+': '+str(exc)[:256]
        feasible = error is None and evaluation['feasible']
        score = float(evaluation['score']) if error is None else None
        require(row.get('plan') == plan and row.get('evaluation_result') == evaluation and row.get('error') == error, 'independent paid model replay')
        require(type(row.get('feasible')) is bool and row['feasible'] == feasible and row.get('score') == score and row.get('model_called') is called, 'paid result status')
        for key in ('objective_cpu_ms', 'objective_wall_ms', 'call_start_cpu_ms'):
            require(_finite(row.get(key)) and row[key] >= 0, 'actual call interval '+key)
        require(row['call_start_cpu_ms'] >= last_start, 'monotone call starts')
        last_start = row['call_start_cpu_ms']
        if call_id and limit is not None:
            require(row['call_start_cpu_ms'] < limit, 'no new paid call after observed CPU ceiling')
        vector_key, plan_key = tuple(values), _digest(plan) if plan is not None else None
        require(row.get('same_vector_first_call_id') == vectors.get(vector_key), 'repeated vectors paid')
        require(row.get('same_plan_first_call_id') == (plans.get(plan_key) if plan_key else None), 'repeated phenotypes paid')
        vectors.setdefault(vector_key, call_id)
        if plan_key:
            plans.setdefault(plan_key, call_id)
        before = centers[family] if family is not None else None
        require(row.get('family_center_before_call_id') == before, 'family center before paid call')
        credit = 0.
        if parents and feasible and trace[parents[0]]['feasible'] and score < trace[parents[0]]['score']:
            credit = (trace[parents[0]]['score']-score)/max(1., abs(trace[parents[0]]['score']))
        require(row.get('paid_improvement_credit') == credit, 'credit only from paid recipient improvement')
        action = row.get('action')
        require(action in ('incumbent', 'honing', 'cooperation', 'scout', 'relocation'), 'declared action')
        counts[op] += 1
        actions[action] += 1
        credits[action] += credit
        pair = row.get('pair')
        if pair is not None:
            require(type(pair.get('pair_id')) is int and pair['pair_id'] > 0 and pair.get('kind') in ('donation_vs_local', 'local_vs_local'), 'paired audition declaration')
            expected_order = ['local', 'donor' if pair['kind'] == 'donation_vs_local' else 'alternative_local']
            require(type(pair.get('order_seed')) is int, 'prospective sibling order seed')
            random.Random(pair['order_seed']).shuffle(expected_order)
            require(pair.get('order') == expected_order and pair.get('recipient_call_id') == before and action == 'cooperation', 'same-parent randomized sibling audit')
            rows = pairs.setdefault(pair['pair_id'], [])
            require(len(rows) < 2 and pair.get('member') == expected_order[len(rows)], 'declared sibling sequence')
            if rows:
                previous = rows[0]
                require(previous['call_id'] == call_id-1 and previous['family_id'] == family and previous['pair']['order_seed'] == pair['order_seed'] and previous['pair']['kind'] == pair['kind'], 'adjacent paired common-parent siblings')
            rows.append(row)
            require(type(pair.get('complete')) is bool, 'explicit paired completion')
        choices = row.get('center_update_choices')
        require(type(choices) is list and all(type(i) is int and 0 <= i <= call_id for i in choices), 'paid family update choices')
        if family is not None:
            expected_choices = [call_id]
            if pair is not None:
                expected_choices = [call_id-1, call_id] if len(pairs[pair['pair_id']]) == 2 else []
            require(choices == expected_choices, 'delayed sibling family adoption')
            for choice in choices:
                if _better(trace[choice], trace[centers[family]]):
                    centers[family] = choice
            require(row.get('family_center_after_call_id') == centers[family], 'best paid family adoption')
            if method == 'matched_local':
                for i in range(3):
                    centers[i] = centers[family]
        else:
            require(choices == [] and row.get('family_center_after_call_id') is None, 'incumbent center accounting')
        if op == 'family_donation':
            donor_family, block = row.get('donor_family_id'), row.get('donated_block')
            require(method != 'specialized_no_cooperation' and type(donor_family) is int and 0 <= donor_family < 3 and donor_family != family and block == ROLES[donor_family], 'paid specialist donor role')
            require(len(parents) == 2 and parents[1] == centers[donor_family] and row['proposal']['indices'] == architecture.blocks(case)[block], 'current paid coherent donor block')
            rt = architecture.block_traits(trace[parents[0]]['plan'], block)
            dt = architecture.block_traits(trace[parents[1]]['plan'], block)
            child = architecture.block_traits(plan, block)
            require(child == dt and child != rt and row.get('recipient_trait') == rt and row.get('donated_trait') == dt and row.get('child_trait') == child and row.get('genuine_trait_transfer') is True, 'genuine decoded donor trait transfer')
            require(pair is not None and pair['kind'] == 'donation_vs_local' and pair['member'] == 'donor', 'donation has paid paired audition')
            donations += 1
        else:
            require(row.get('donor_family_id') is None and row.get('donated_block') is None and row.get('genuine_trait_transfer') is False, 'no fictional cooperation attribution')
        if feasible and (best is None or score < best['score']):
            best = row
    # A family can adopt a paid elite immediately before pure proposal work
    # exhausts CPU. Preserve and verify that final event without adding a fake
    # objective evaluation or treating the adopted state as new evidence.
    if adoption_cursor < len(adoptions):
        require(result.get('stop_reason') == 'cpu_ceiling_between_calls' and limit is not None,
            'final no-new-call adoption requires observed CPU interruption')
    apply_elite_events(len(trace), expected_visit=previous_visit+1)
    require(adoption_cursor == len(adoptions), 'all elite events replayed')
    lineage = set()
    stack = [] if best is None else [best['call_id']]
    while stack:
        current = stack.pop()
        if current in lineage:
            continue
        lineage.add(current)
        stack.extend(trace[current]['parent_call_ids'])
    summaries = []
    for pair_id, rows in pairs.items():
        complete = len(rows) == 2
        require(all(row['pair']['complete'] == complete for row in rows), 'partial pair never claims complete attribution')
        if not complete:
            require(rows[0]['call_id'] == len(trace)-1, 'only final pair may be incomplete')
        donor = next((row for row in rows if row['operator'] == 'family_donation'), None)
        local = next((row for row in rows if row['pair']['member'] == 'local'), None)
        summaries.append(dict(pair_id=pair_id, kind=rows[0]['pair']['kind'], complete=complete,
            call_ids=[row['call_id'] for row in rows],
            donor_minus_local_score=(donor['score']-local['score']) if complete and donor is not None and local is not None and donor['feasible'] and local['feasible'] else None,
            donation_improved_recipient=bool(donor is not None and donor['paid_improvement_credit'] > 0),
            donation_in_selected_ancestry=bool(donor is not None and donor['call_id'] in lineage)))
    require(result.get('paired_auditions') == summaries, 'all complete/partial paid sibling summaries')
    require(result.get('operator_counts') == dict(counts) and result.get('action_counts') == dict(actions) and result.get('operator_improvement_credits') == dict(credits), 'all operator counts and paid credits')
    require(result.get('genuine_donation_calls') == donations and result.get('donation_paid_parent_improvements') == sum(row['operator']=='family_donation' and row['paid_improvement_credit']>0 for row in trace), 'transfer versus paid improvement attribution')
    require(result.get('selected_donation_ancestor_call_ids') == [i for i in sorted(lineage) if trace[i]['operator']=='family_donation'], 'retained donor ancestry')
    require(type(result.get('actual_model_calls')) is int and result['actual_model_calls'] == actual_calls, 'all actual model calls')
    require(result.get('fitness_cache') is False, 'no fitness cache')
    require(result.get('selected_call_id') is None or type(result['selected_call_id']) is int, 'typed paid endpoint')
    require(result.get('selected_call_id') == (None if best is None else best['call_id']), 'earliest best feasible paid endpoint')
    for selected, field in (('selected_vector', 'vector'), ('selected_plan', 'plan'), ('selected_score', 'score'), ('selected_evaluation', 'evaluation_result')):
        require(result.get(selected) == (None if best is None else best[field]), 'selected paid field '+selected)
    require(math.isclose(result['objective_cpu_ms'], sum(row['objective_cpu_ms'] for row in trace), abs_tol=1e-8) and math.isclose(result['objective_wall_ms'], sum(row['objective_wall_ms'] for row in trace), abs_tol=1e-8), 'actual objective interval sums')
    require(result['cpu_ms']+1e-6 >= result['objective_cpu_ms'] and result['wall_ms']+1e-6 >= result['objective_wall_ms'], 'native search contains objective intervals')
    require(result['cpu_overshoot_ms'] == (0. if limit is None else max(0., result['cpu_ms']-limit)), 'honest soft-ceiling overshoot')
    reason = result.get('stop_reason')
    require(reason in ('evaluation_ceiling', 'cpu_ceiling_between_calls'), 'explicit stopping rule')
    require(len(trace) == budget if reason == 'evaluation_ceiling' else limit is not None and result['cpu_ms'] >= limit, 'observed stopping condition')
    return dict(valid=True, schema='stage6ae/specialized-search-audit/v1', paid_evaluations_verified=len(trace),
        offline_model_calls=actual_calls, genuine_donation_calls=donations,
        complete_paired_auditions=sum(row['complete'] for row in summaries),
        incomplete_paired_auditions=sum(not row['complete'] for row in summaries), selected_call_id=result['selected_call_id'],
        scope='Post-stop paid objective, proposal, geometry, ancestry and paired-order replay; no recreated CPU guarantee or empirical blockchain claim.')
