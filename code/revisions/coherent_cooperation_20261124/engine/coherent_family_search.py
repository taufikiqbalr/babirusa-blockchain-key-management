"""Sequential coherent-chain cooperation around the frozen family engine.

All whole-candidate evaluations are paid.  Selection uses public telemetry and
already-paid rows only.  Recorded visit CPU observations make the otherwise
clock-sensitive scheduling decisions replayable, not clock independent.

Derived from family_cooperation_20261124/engine/family_cooperation_search.py.
Existing cooperation visits pay a local move first and then construct a
coherent-chain transfer from the better paid family context. The control pays
a second local move instead. All proposal, admission and objective work is
charged; stage-two credit is realized improvement, not a causal donor effect.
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
from abobft.stage6ae.search import _active_axes
from abobft.stage6aj import search as aj
import architecture_moves as semantic
import cooperation_policy as policy
import coherent_transfer as linked

SCHEMA = 'adaptive-private-families/sequential-coherent-cooperation/v1'
METHOD = 'babirusa_coherent_cooperation'
REVISION = 'coherent-cooperation-20261124/local-first-single-chain-v1'
NATURE_ACTION_LABELS = dict(honing='Mud ploughing', donation='Family cooperation',
    scout='Solitary scouting', swim='Swimming')
SCREENING_POLICY = dict(
    ordinary_role_swimming='unseen_paid_plan_and_changed_parent_role',
    scouts_and_topology_swimming='unseen_paid_plan_and_distinct_active_topology',
    auxiliary_activation='feasible_seed_with_distinct_active_topology',
    donation='exact_paid_first_local_vector_precheck_and_within_visit_transfer_deduplication',
    persistent_rejection_memory=False, objective_reuse=False)
ROLES = aj.ROLES
PARAMETERS = dict(max_families=3, stagnation_calls=18, retirement_calls=12,
    probe_period=24, reward_window=8, admission_checks=16, archive_capacity=3,
    activation_attempts_per_private_slot=1, probation_paid_calls=4,
    competitive_fraction=.02, seed_improvement_fraction=.005,
    private_share_denominator=5, private_ordinary_dispatch_period=4)
SWITCHES = ('adaptive_families', 'cooperation', 'cost_scheduler', 'scouts', 'swimming', 'architecture_moves')
ROW_CLOCKS = {'objective_cpu_ms', 'objective_wall_ms', 'call_start_cpu_ms'}
RESULT_CLOCKS = {'cpu_ms', 'optimizer_cpu_ms', 'wall_ms', 'objective_cpu_ms',
    'objective_wall_ms', 'cpu_overshoot_ms', 'stop_reason'}
POLICY_METADATA = dict(version='decoded-context-v1',
    donor_selections=['current'], archive_modes=['recent'],
    revised_descriptor_order='score_then_role_distance_then_family_and_call',
    uniform_selection='uniform_admissible_donor_then_uniform_admissible_descriptor',
    context_selection='minimum_mean_decoded_surrounding_mismatch_then_recipient_relevance',
    context_threshold=None, descriptor_limit=16, archive_capacity_per_family=3,
    hard_admission='exact_physical_chain_transfer_unseen_paid_plan_distinct_first_paid_local',
    physical_chain_identity='fixed_tier_index_no_relabeling',
    objective_reuse=False, learned_model=False)
GEOMETRIES = ('triplet',)
COOPERATION_MODES = ('sequential_donor', 'sequential_local')
POLICY_METADATA.update(version='local-first-single-chain-v1', geometries=list(GEOMETRIES),
    cooperation_modes=list(COOPERATION_MODES),
    sequence='paid_local_then_second_paid_candidate',
    second_parent='lower_cost_original_family_center_or_first_local_ties_retain_center',
    second_credit='realized_gain_beyond_presequence_team_incumbent_and_first_local_not_counterfactual',
    linked_target='canonical_decoded_hub_size_leader_of_same_physical_chain',
    linked_order='single_physical_chain_in_canonical_order',
    control='second_paid_local_continuation_on_same_sequential_schedule',
    unchanged_fields='chain_counts_site_routes_and_shard_parents',
    recipient_policy='better_paid_original_family_center_or_first_local_ties_retain_center')


def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(',', ':'), allow_nan=False).encode()


def digest(value):
    return hashlib.sha256(canonical(value)).hexdigest()


def finite(value):
    return type(value) in (int, float) and math.isfinite(value)


def configuration(*, adaptive_families=True, cooperation=True, cost_scheduler=True,
        scouts=True, swimming=True, architecture_moves=True, max_families=3,
        donor_selection='current', archive_mode='recent', cooperation_geometry='triplet',
        cooperation_mode='sequential_donor'):
    return _config(dict(adaptive_families=adaptive_families,
        cooperation=cooperation, cost_scheduler=cost_scheduler,
        scouts=scouts, swimming=swimming, architecture_moves=architecture_moves, max_families=max_families,
        donor_selection=donor_selection, archive_mode=archive_mode,
        cooperation_geometry=cooperation_geometry, cooperation_mode=cooperation_mode))


def _config(config):
    if type(config) is not dict:
        raise ProtocolRejected('Exact adaptive-family policy configuration required')
    config = dict(config)
    config.setdefault('donor_selection','current')
    config.setdefault('archive_mode','recent')
    config.setdefault('cooperation_geometry','triplet')
    config.setdefault('cooperation_mode','sequential_donor')
    if set(config) != {*SWITCHES, 'max_families', 'donor_selection', 'archive_mode', 'cooperation_geometry', 'cooperation_mode'} or any(
            type(config[key]) is not bool for key in SWITCHES) or type(config['max_families']) is not int or config['max_families'] not in (1, 2, 3):
        raise ProtocolRejected('Exact adaptive-family boolean configuration required')
    if config['donor_selection'] not in policy.DONOR_SELECTIONS or config['archive_mode'] not in policy.ARCHIVE_MODES:
        raise ProtocolRejected('Declared donor selection and archive mode required')
    if config['cooperation_mode'] not in COOPERATION_MODES:
        raise ProtocolRejected('Declared sequential cooperation mode required')
    if config['cooperation_geometry'] not in GEOMETRIES:
        raise ProtocolRejected('Declared cooperation geometry required')
    if config['cooperation_geometry'] != 'legacy' and (config['donor_selection'] != 'current' or config['archive_mode'] != 'recent'):
        raise ProtocolRejected('Linked geometry requires original donor ordering and recent retention')
    return deepcopy(config)


def _score(row):
    return row['score'] if row is not None and row['feasible'] and finite(row['score']) else math.inf


def _gain(before, rows):
    return max(0., _score(before)-min((_score(row) for row in rows), default=math.inf)) if finite(_score(before)) else 0.


def private_capacity(private_paid, total_paid, proposed_calls):
    """Exact every-prefix quota; denominator includes the actual paid incumbent."""
    return PARAMETERS['private_share_denominator']*(private_paid+proposed_calls) <= total_paid+proposed_calls


def probation_evidence(state, trace, best):
    """Only already-paid home/seed/team rows; no alternative model lookup."""
    home = _score(trace[state['home']])
    seed = _score(trace[state['seed_call_id']])
    team = _score(best)
    competitive = finite(home) and finite(team) and home <= team+PARAMETERS['competitive_fraction']*abs(team)
    improved_seed = finite(seed) and finite(home) and seed-home >= PARAMETERS['seed_improvement_fraction']*abs(seed)
    return dict(team_gain_observed=state['team_gain_observed'], home_score=home if finite(home) else None,
        seed_score=seed if finite(seed) else None, team_score=team if finite(team) else None,
        competitive=competitive, improved_seed=improved_seed,
        promote=state['team_gain_observed'] or competitive and improved_seed)


class Efficiency:
    """Completed, non-overlapping paid rewards; no learned value or free score."""
    def __init__(self, config):
        self.config = config
        self.history = {key:deque(maxlen=PARAMETERS['reward_window'])
            for key in ('honing', 'donation', 'scout', 'swim')}

    def observe(self, action, gain, calls, cpu_ms):
        if action not in self.history or not finite(gain) or gain < 0 or type(calls) is not int or calls < 1 or not finite(cpu_ms) or cpu_ms <= 0:
            raise ProtocolRejected('Finite completed action gain/cost observation required')
        self.history[action].append(dict(gain=float(gain), calls=calls, cpu_ms=float(cpu_ms)))

    def estimates(self):
        result = {}
        for action, rows in self.history.items():
            calls, cpu, gain = sum(row['calls'] for row in rows), sum(row['cpu_ms'] for row in rows), sum(row['gain'] for row in rows)
            per_call = gain/max(1, calls)
            per_ms = gain/max(.001, cpu)
            result[action] = dict(gain_per_paid_evaluation=per_call,
                gain_per_cpu_ms=per_ms, observations=len(rows),
                utility=math.sqrt(per_call*per_ms) if self.config['cost_scheduler'] else per_call)
        return result

    def weights(self, *, donors, exploration):
        q = self.estimates()
        h = q['honing']['utility']
        def share(action):
            value = q[action]['utility']
            return value/(h+value) if h+value > 0 else 0.
        if self.config['cost_scheduler']:
            donation = .01+.09*share('donation') if donors else 0.
            scout = .01+.03*share('scout') if exploration and self.config['scouts'] else 0.
            swim = .01+.03*share('swim') if exploration and self.config['swimming'] else 0.
        else:
            donation, scout, swim = (.10 if donors else 0.), (.04 if exploration and self.config['scouts'] else 0.), (.04 if exploration and self.config['swimming'] else 0.)
        return dict(honing=1.-donation-scout-swim, donation=donation, scout=scout, swim=swim)


def optimize(case, *, config=None, method=METHOD, budget=256, seed=0,
        cpu_limit_ms=None, initial_vector=None):
    return _run(case, config=configuration() if config is None else config,
        method=method, budget=budget, seed=seed, cpu_limit_ms=cpu_limit_ms,
        initial_vector=initial_vector)


def _run(case, *, config, method, budget, seed, cpu_limit_ms, initial_vector,
        replay_clocks=None, audit_paid_ceiling=None):
    started, wall = process_time(), perf_counter()
    config = _config(config)
    if method != METHOD or type(seed) is not int or type(budget) is not int or not 1 <= budget <= 1000000:
        raise ProtocolRejected('Declared method, integer seed and positive evaluation ceiling required')
    if cpu_limit_ms is not None and (not finite(cpu_limit_ms) or cpu_limit_ms <= 0):
        raise ProtocolRejected('Positive finite CPU ceiling required')
    dimension = architecture.dimensions(case)
    initial = operators.vector(architecture.initial_vector(case) if initial_vector is None else initial_vector, dimension)
    rng, groups = random.Random(seed), architecture.blocks(case)
    trace, best, visits, first_vectors, first_plans = [], None, 0, {}, {}
    families = {key:dict(active=key == 0, home=0, paid=0, visits=0,
        since_gain=0, archive=[], generation=0, activation_attempts=0,
        probation_status='backbone' if key == 0 else 'unused',
        seed_call_id=None, team_gain_observed=False) for key in range(config['max_families'])}
    queues, reservations, counters = {}, set(), Counter()
    family_events, decisions, clock_observations, observations, pairs, uncredited_episodes = [], [], [], [], [], []
    cooperation_events, cooperation_clocks, archive_events = [], [], []
    cooperation_episodes, episode_clocks = [], []
    pending = None
    last_probe = last_activation = ordinary_dispatches = 0
    last_explorer = 'swim'
    efficiency = Efficiency(config)
    stop_reason = 'evaluation_ceiling'

    def elapsed():
        return 1000*(process_time()-started)

    def available():
        nonlocal stop_reason
        ceiling = budget if audit_paid_ceiling is None else audit_paid_ceiling
        if len(trace) >= ceiling:
            stop_reason = 'evaluation_ceiling' if len(trace) >= budget else 'cpu_ceiling_between_calls'
            return False
        if audit_paid_ceiling is None and trace and cpu_limit_ms is not None and elapsed() >= cpu_limit_ms:
            stop_reason = 'cpu_ceiling_between_calls'
            return False
        return True

    def private_paid():
        return sum(state['paid'] for key,state in families.items() if key)

    def capacity(family, calls):
        if family == 0:
            return True
        state = families[family]
        probation_room = state['probation_status'] != 'probation' or state['paid']+calls <= PARAMETERS['probation_paid_calls']
        return probation_room and private_capacity(private_paid(), len(trace), calls)

    def propose(operator, parent_ids=(), *, indices=(), targets=(), **metadata):
        proposal_seed = rng.getrandbits(64)
        if operator == 'family_donation' and metadata.get('linked_chain_transfer'):
            if len(parent_ids) != 2 or not indices or len(indices) != len(targets):
                raise ProtocolRejected('Two paid parents and exact linked targets required')
            values = architecture.encode(case, trace[parent_ids[0]]['plan'])
            checked = operators.vector(targets)
            for axis, target in zip(indices, checked):
                if type(axis) is not int or not 0 <= axis < dimension:
                    raise ProtocolRejected('Linked target coordinate outside representation')
                values[axis] = target
            state = dict(canonical_recipient_encoding=True)
        else:
            values, state = operators.propose(operator, [trace[key]['vector'] for key in parent_ids],
                dimension=dimension, seed=proposal_seed, indices=indices, targets=targets)
        return values, dict(operator=operator, seed=proposal_seed, dimension=dimension,
            indices=list(indices), targets=list(targets), state=state, **deepcopy(metadata))

    def pay(values, operator, *, family=None, role=None, parents=(), proposal=None,
            behavior=None, pair=None, donor_family=None, episode=None):
        nonlocal best, stop_reason
        if trace and not available():
            return None
        if family not in (None,0) and not capacity(family,1):
            raise ProtocolRejected('Private paid prefix would exceed quota or probation admission')
        values = operators.vector(values, dimension)
        if any(type(key) is not int or not 0 <= key < len(trace) for key in parents):
            raise ProtocolRejected('Unpaid candidate parent')
        call_id, before = len(trace), best
        begin, begin_wall = process_time(), perf_counter()
        start_cpu = 1000*(begin-started)
        if trace and audit_paid_ceiling is None and cpu_limit_ms is not None and start_cpu >= cpu_limit_ms:
            stop_reason = 'cpu_ceiling_between_calls'
            return None
        plan = evaluation = error = None
        called = False
        try:
            plan = architecture.decode(case, values)
            called = True
            counters['model_calls'] += 1
            evaluation = model.evaluate(case, plan)
            if type(evaluation) is not dict or type(evaluation.get('feasible')) is not bool or not finite(evaluation.get('score')):
                raise ValueError('Common evaluator requires finite score and boolean feasibility')
            canonical(plan); canonical(evaluation)
        except Exception as exc:
            error = type(exc).__name__+': '+str(exc)[:256]
        objective_cpu, objective_wall = 1000*(process_time()-begin), 1000*(perf_counter()-begin_wall)
        feasible = error is None and evaluation['feasible']
        value = float(evaluation['score']) if error is None else None
        key = digest(plan) if plan is not None else None
        row = dict(call_id=call_id, vector=values, operator=operator, action=operator,
            behavior=behavior or operator, family_id=family, family_role=role,
            family_visit_index=None if family is None else visits,
            parent_call_ids=list(parents), proposal=deepcopy(proposal), pair=deepcopy(pair),
            episode=deepcopy(episode),
            donor_family_id=donor_family, donated_block=role if operator == 'family_donation' else None,
            paid_team_best_before_call_id=None if before is None else before['call_id'],
            feasible=bool(feasible), score=value, plan=deepcopy(plan), evaluation_result=deepcopy(evaluation),
            error=error, model_called=called, plan_key=key,
            same_vector_first_call_id=first_vectors.get(tuple(values)),
            same_plan_first_call_id=first_plans.get(key) if key is not None else None,
            objective_cpu_ms=objective_cpu, objective_wall_ms=objective_wall,
            call_start_cpu_ms=start_cpu, genuine_trait_transfer=False)
        row['paid_global_improvement_credit'] = _gain(before, [row])/max(1., abs(_score(before))) if finite(_score(before)) else 0.
        row['paid_parent_improvement_credit'] = _gain(trace[parents[0]], [row])/max(1., abs(_score(trace[parents[0]]))) if parents and finite(_score(trace[parents[0]])) else 0.
        row['path_guided'] = bool(proposal and (proposal.get('geometry') in ('public_hub_leader', 'public_size_leader', 'semantic_count_pair') or 'public_leader_rank' in proposal))
        if operator == 'family_donation' and plan is not None:
            recipient, donor = (trace[key] for key in parents)
            if proposal.get('linked_chain_transfer'):
                row['cooperation_structural_valid'] = linked.genuine_transfer(recipient['plan'],donor['plan'],plan,proposal)
                row['genuine_trait_transfer'] = row['cooperation_structural_valid'] and not proposal.get('random_control',False)
                row['donated_block'] = list(proposal['chain_ids'])
            else:
                row['genuine_trait_transfer'] = (semantic.genuine_branch_transfer(recipient['plan'],donor['plan'],plan,proposal)
                    if proposal.get('geometry') == 'paid_local_branch_transfer' else
                    architecture.block_traits(plan, role) == architecture.block_traits(donor['plan'], role) != architecture.block_traits(recipient['plan'], role))
        trace.append(row)
        first_vectors.setdefault(tuple(values), call_id)
        if key is not None:
            first_plans.setdefault(key, call_id)
        if feasible and (best is None or value < best['score']):
            best = row
        if family is not None:
            state = families[family]
            state['paid'] += 1
            state['since_gain'] = 0 if best is not before else state['since_gain']+1
            if family and before is not None and finite(_score(before)) and _gain(before,[row]) > 0:
                state['team_gain_observed'] = True
            if feasible:
                state['archive'], archive_event = policy.update_archive(trace,state['archive'],call_id,
                    mode=config['archive_mode'],capacity=PARAMETERS['archive_capacity'])
                archive_events.append(dict(archive_event,paid_call_id=call_id,family_id=family))
                if _score(row) < _score(trace[state['home']]):
                    state['home'] = call_id
        return row

    def local(center, family, role):
        """Shared current-parent semantic/AJ geometry; every candidate remains paid."""
        signature = tuple(_active_axes(case, center['plan'], role))
        key = (family, role)
        last = None
        for attempt in range(PARAMETERS['admission_checks']):
            state = queues.get(key)
            if state is None or state['signature'] != signature or not state['queue']:
                descriptions = (semantic.descriptors(case,center,role,rng) if config['architecture_moves']
                    else aj._path_descriptors(case, center, role, rng))
                state = dict(signature=signature, queue=deque(dict(description,
                    source_call_id=center['call_id']) for description in descriptions))
                queues[key] = state
                counters['descriptor_rebuilds'] += 1
            description = (semantic.refresh(case,center,state['queue'].popleft()) if config['architecture_moves']
                else aj._refresh_path_description(case, center, state['queue'].popleft()))
            reservation = digest(dict(parent=center['plan_key'], role=role,
                geometry=description['geometry'], indices=description['indices'], targets=description['targets']))
            values, record = propose('family_honing', [center['call_id']],
                indices=description['indices'], targets=description['targets'],
                **{k:v for k,v in description.items() if k not in ('indices', 'targets')})
            record.update(reservation_key=reservation, admission_checks=attempt+1)
            last = values, record
            counters['descriptor_checks'] += 1
            if reservation in reservations:
                counters['reservation_skips'] += 1
                continue
            counters['proposal_only_decodes'] += 1
            try:
                if architecture.decode(case, values) != center['plan']:
                    return last
            except (ProtocolRejected, KeyError, TypeError, ValueError):
                return last
            counters['unchanged_rejections'] += 1
        record['admission_exhausted'] = True
        return last

    def diverse_seed(center, kind, role, active, *, activation=False):
        last = None
        require_topology = activation or kind == 'scout' or role == 'topology'
        for attempt in range(PARAMETERS['admission_checks']):
            values, record = (propose('independent_scout') if kind == 'scout' else
                propose('island_relocation', [center['call_id']], indices=groups[role],
                    relocation_role=role, geometry='private_role_relocation'))
            last = values, record
            counters['proposal_only_decodes'] += 1
            counters['exploration_seed_decodes'] += 1
            counters['exploration_seed_decodes_'+role] += 1
            try:
                plan = architecture.decode(case, values)
                distinct = digest(plan) not in first_plans
                trait = architecture.block_traits(plan, 'topology')
                active_centers = [best if key == 0 and best is not None else trace[families[key]['home']] for key in active]
                distinct_topology = all(trait != architecture.block_traits(row['plan'], 'topology')
                    for row in active_centers if row['plan'] is not None)
                changed_role = center['plan'] is not None and architecture.block_traits(plan, role) != architecture.block_traits(center['plan'], role)
            except (ProtocolRejected, KeyError, TypeError, ValueError):
                distinct = distinct_topology = changed_role = False
            admitted = distinct and (distinct_topology if require_topology else changed_role)
            record.update(admission_checks=attempt+1, distinct_paid_identity=distinct,
                distinct_active_topology=distinct_topology,
                changed_relocation_role=changed_role,
                diversity_requirement='distinct_active_topology' if require_topology else 'changed_parent_role',
                diversity_admitted=admitted)
            if admitted:
                break
        if not admitted:
            counters['exploration_seed_admission_exhausted'] += 1
        return last

    def donor(center, family, role, local_values):
        if not config['cooperation'] or center['plan'] is None:
            return None
        selection_begin = process_time()
        decode_cpu = context_cpu = 0.
        mode = config['donor_selection']
        geometry = config['cooperation_geometry']
        recipient_trait = architecture.block_traits(center['plan'], role)
        candidates = [(other, trace[key]) for other, state in families.items() if other != family
            for key in state['archive'] if geometry != 'legacy' or architecture.block_traits(trace[key]['plan'], role) != recipient_trait]
        if mode == 'current':
            candidates.sort(key=lambda item:(_score(item[1]),
                -aj._trait_distance(recipient_trait, architecture.block_traits(item[1]['plan'], role)), item[0], item[1]['call_id']))
        else:
            candidates.sort(key=lambda item:(item[0],item[1]['call_id']))
        event = dict(visit_index=visits,recipient_call_id=center['call_id'],family_id=family,
            role=role,donor_selection=mode,archive_mode=config['archive_mode'],
            cooperation_geometry=geometry,
            available_donor_rows=len(candidates),available_donor_call_ids=[row['call_id'] for _,row in candidates],
            descriptor_checks=0,eligible_descriptors=0,eligible_donors=0,
            selected_descriptor_index=None,selected_donor_call_id=None,
            fallback_reason=None,descriptors=[])
        decode_begin = process_time()
        counters['proposal_only_decodes'] += 1
        try:
            local_key = digest(architecture.decode(case, local_values))
        except (ProtocolRejected, KeyError, TypeError, ValueError):
            local_key = None
        decode_cpu += 1000*(process_time()-decode_begin)

        def descriptions(other, row):
            if geometry != 'legacy':
                result = linked.descriptors(case, center, row, mode='triplet' if geometry == 'triplet' else 'linked')
                return [(other,row,description) for description in result]
            result = (semantic.branch_descriptors(case,center,row)
                if config['architecture_moves'] and role == 'topology' else [])
            result.append(dict(indices=groups[role],geometry='coherent_private_paid_block'))
            return [(other,row,description) for description in result]

        # Preserve current's lazy ordering exactly. Revised controls use the
        # same neutral round robin so a donor with many branches cannot consume
        # all sixteen screens before another donor receives its first screen.
        def stream():
            if mode == 'current':
                for other,row in candidates[:PARAMETERS['admission_checks']]:
                    yield from descriptions(other,row)
            else:
                queues = [deque(descriptions(other,row)) for other,row in candidates]
                while any(queues):
                    for queue in queues:
                        if queue:
                            yield queue.popleft()

        screened_transfers, admitted = set(), []
        for other, row, description in stream():
            if event['descriptor_checks'] >= PARAMETERS['admission_checks']:
                break
            index = event['descriptor_checks']
            event['descriptor_checks'] += 1
            counters['donation_screen_attempts'] += 1
            if geometry == 'random_linked':
                description = linked.random_control(case, center, description, rng)
            if geometry != 'legacy':
                description = dict(description, linked_chain_transfer=True)
            entry = dict(index=index,donor_family_id=other,donor_call_id=row['call_id'],
                geometry=description['geometry'],branch=description.get('branch'),
                status=None,genuine_trait_transfer=False,context=None,selection_rank=None,
                outside_role_trait_distances=None)
            event['descriptors'].append(entry)
            values, record = propose('family_donation', [center['call_id'], row['call_id']],
                indices=description['indices'],
                **{key:value for key,value in description.items() if key != 'indices'})
            if values == local_values:
                counters['donation_exact_local_vector_skips'] += 1
                entry['status'] = 'exact_local_vector'
                continue
            expected_trait = (description['expected_chain_traits'] if geometry != 'legacy' else description['donor_branch_trait']
                if description['geometry'] == 'paid_local_branch_transfer'
                else architecture.block_traits(row['plan'], role))
            transfer_key = (tuple(values), description['geometry'],
                description.get('branch'), digest(expected_trait))
            if transfer_key in screened_transfers:
                counters['donation_within_visit_duplicate_skips'] += 1
                entry['status'] = 'within_visit_duplicate'
                continue
            screened_transfers.add(transfer_key)
            counters['proposal_only_decodes'] += 1
            counters['donation_transfer_decodes'] += 1
            decode_begin = process_time()
            try:
                plan = architecture.decode(case, values)
                key = digest(plan)
                genuine = (linked.genuine_transfer(center['plan'],row['plan'],plan,record) if geometry != 'legacy' else
                    semantic.genuine_branch_transfer(center['plan'],row['plan'],plan,record)
                    if description['geometry'] == 'paid_local_branch_transfer' else
                    architecture.block_traits(plan, role) == architecture.block_traits(row['plan'], role) != recipient_trait)
                entry['genuine_trait_transfer'] = bool(genuine) and geometry != 'random_linked'
                if geometry != 'legacy':
                    entry['cooperation_structural_valid'] = bool(genuine)
                entry['outside_role_trait_distances'] = {other_role:aj._trait_distance(
                    architecture.block_traits(center['plan'],other_role),architecture.block_traits(plan,other_role))
                    for other_role in ROLES if other_role != role}
                entry['status'] = ('trait_not_preserved' if not genuine else
                    'paid_identity' if key in first_plans else
                    'prepared_local_identity' if key == local_key else 'eligible')
            except (ProtocolRejected, KeyError, TypeError, ValueError):
                entry['status'] = 'decode_rejected'
            decode_cpu += 1000*(process_time()-decode_begin)
            if entry['status'] != 'eligible':
                continue
            if mode != 'current':
                context_begin = process_time()
                entry['context'] = policy.compatibility_features(case,center,row,plan,role,description)
                context_cpu += 1000*(process_time()-context_begin)
            record.update(admitted_unpaid_identity=True, distinct_prepared_local=True)
            admitted.append((values,record,other,row['call_id'],entry))
            if mode == 'current':
                break
        event['eligible_descriptors'] = len(admitted)
        donor_ids = sorted({item[3] for item in admitted})
        event['eligible_donors'] = len(donor_ids)
        selected = None
        if admitted:
            ranked = admitted if mode == 'current' else sorted(admitted,key=lambda item:(item[4]['context']['mismatch'],
                -item[4]['context']['recipient_relevance'],item[2],item[3],item[4]['index']))
            for rank,item in enumerate(ranked):
                item[4]['selection_rank'] = rank
            if mode == 'current':
                selected = admitted[0]
            elif mode == 'uniform_admissible':
                donor_id = rng.choice(donor_ids)
                selected = rng.choice([item for item in admitted if item[3] == donor_id])
            else:
                selected = ranked[0]
            event.update(selected_descriptor_index=selected[4]['index'],selected_donor_call_id=selected[3])
        else:
            event['fallback_reason'] = 'no_changed_donor_role' if not candidates else 'no_admissible_descriptor_in_bounded_screen'
        counters['cooperation_eligible_descriptors'] += len(admitted)
        counters['cooperation_eligible_donors'] += len(donor_ids)
        counters['cooperation_empty_admissible_pools'] += int(not admitted)
        cooperation_events.append(event)
        cooperation_clocks.append(dict(visit_index=visits,
            selection_cpu_ms=max(0.,1000*(process_time()-selection_begin)),
            descriptor_decode_cpu_ms=max(0.,decode_cpu),context_cpu_ms=max(0.,context_cpu)))
        return None if selected is None else selected[:4]

    def observe(action, gain, calls, cpu, call_ids, reason):
        efficiency.observe(action, gain, calls, cpu)
        observations.append(dict(action=action, normalized_gain=gain, paid_evaluations=calls,
            cpu_ms=cpu, call_ids=list(call_ids), reason=reason, position_next_paid_call_id=len(trace)))

    pay(initial, 'incumbent')
    while available():
        operation_begin = process_time()
        cooperation_start = len(cooperation_events)
        first, before = len(trace), best
        if best is None:
            # Preserve budget and allow recovery from an infeasible incumbent.
            parent = trace[0]
        else:
            parent = best
        active = [key for key, state in families.items() if state['active']]
        stalled = len(trace)-1-(best['call_id'] if best is not None else 0)
        retiring = [key for key in active if key and families[key]['since_gain'] >= PARAMETERS['retirement_calls']]
        activation = None
        ordinary = False
        if pending is not None:
            family, role, requested, reason = pending['family'], pending['role'], 'refinement', 'finish_paid_exploration_episode'
            center = trace[pending['seed_call_id']]
        else:
            inactive = [key for key, state in families.items() if key and not state['active'] and state['activation_attempts'] < PARAMETERS['activation_attempts_per_private_slot']]
            can_activate = config['adaptive_families'] and config['swimming'] and inactive and stalled >= PARAMETERS['stagnation_calls'] and len(trace)-last_activation >= PARAMETERS['stagnation_calls'] and budget-len(trace) >= 2 and private_capacity(private_paid(),len(trace),2)
            if can_activate:
                family, role, requested, reason = inactive[0], 'topology', 'swim', 'stagnation_activates_diverse_private_family'
                activation, center = family, parent
            else:
                available_families = [key for key in active if key not in retiring] or [0]
                ordinary = True
                # Three backbone dispatches per ordinary satellite opportunity;
                # actual paid calls additionally obey the every-prefix quota.
                satellites = [key for key in available_families if key and capacity(key,1)]
                period = PARAMETERS['private_ordinary_dispatch_period']
                family = satellites[(ordinary_dispatches//period) % len(satellites)] if satellites and ordinary_dispatches % period == period-1 else 0
                state = families[family]
                role = ROLES[(state['visits']+family) % 3]
                center = parent if family == 0 else trace[state['home']]
                donors = config['cooperation'] and any(key != family and state['archive'] for key, state in families.items()) and budget-len(trace) >= 2 and capacity(family,2)
                exploration = budget-len(trace) >= 2 and visits >= 9 and (config['scouts'] or config['swimming']) and capacity(family,2)
                weights = efficiency.weights(donors=donors, exploration=exploration)
                if exploration and len(trace)-last_probe >= PARAMETERS['probe_period']:
                    requested = ('scout' if last_explorer == 'swim' else 'swim') if config['scouts'] and config['swimming'] else ('scout' if config['scouts'] else 'swim')
                    reason = 'bounded_alternating_exploration_probe'
                elif visits < 9:
                    requested, reason = 'honing', 'nine_visit_guided_local_warmup'
                else:
                    requested = rng.choices(tuple(weights), weights=tuple(weights.values()), k=1)[0]
                    reason = 'recent_gain_per_call_and_cpu' if config['cost_scheduler'] else 'fixed_action_weights'
        estimates_before = efficiency.estimates()
        decision = dict(visit_index=visits, position_next_paid_call_id=first,
            family_id=family, role=role, requested=requested, reason=reason,
            context_call_id=center['call_id'], active_before=active,
            proposed_retirements=retiring if pending is None else [],
            proposed_activation=activation, team_stagnation_calls=stalled,
            ordinary_dispatch=ordinary, ordinary_dispatch_index=ordinary_dispatches,
            private_paid_before=private_paid(), total_paid_before=len(trace),
            quota_denominator_includes_paid_incumbent=True,
            efficiency_before=estimates_before,
            weights=efficiency.weights(donors=config['cooperation'] and any(key != family and state['archive'] for key, state in families.items()) and budget-first >= 2 and capacity(family,2),
                exploration=budget-first >= 2 and visits >= 9 and capacity(family,2)))
        complete_pair = False
        sequence_episode = None
        first_stage_end = second_stage_end = None
        actual = requested
        if requested in ('honing', 'refinement', 'donation'):
            values, record = local(center, family, role)
            if requested == 'donation':
                episode_id = len(cooperation_episodes)
                first_row = pay(values, 'family_honing', family=family, role=role,
                    parents=[center['call_id']], proposal=record, behavior='cooperation_first_local',
                    episode=dict(episode_id=episode_id, member='first_local', complete=False))
                if first_row is not None:
                    reservations.add(record['reservation_key'])
                    # Choose only among paid family-context states, preserving
                    # private families instead of silently replacing their homes.
                    intermediate = first_row if _score(first_row) < _score(center) else center
                    first_stage_end = process_time()
                    second_row = None
                    second_kind = None
                    if available():
                        if config['cooperation_mode'] == 'sequential_donor':
                            transfer = donor(intermediate, family, role, first_row['vector'])
                        else:
                            transfer = None
                        if transfer is not None:
                            second_values, second_record, other, donor_id = transfer
                            second_parents, donor_family = [intermediate['call_id'], donor_id], other
                            proposed_kind = 'donor'
                        else:
                            second_values, second_record = local(intermediate, family, role)
                            second_parents, donor_family = [intermediate['call_id']], None
                            proposed_kind = ('local_control' if config['cooperation_mode'] == 'sequential_local'
                                else 'local_fallback')
                        second_row = pay(second_values, second_record['operator'], family=family, role=role,
                            parents=second_parents, proposal=second_record,
                            behavior='cooperation_second_'+proposed_kind, donor_family=donor_family,
                            episode=dict(episode_id=episode_id, member='second', complete=True))
                        if second_row is not None:
                            second_kind = proposed_kind
                            if second_record.get('reservation_key'):
                                reservations.add(second_record['reservation_key'])
                    if second_row is None:
                        # An uncommitted second proposal may consume CPU, but it
                        # contributes no objective or unobserved outcome. Exact
                        # audit replay stops at this paid prefix; pure-work
                        # counters and full native CPU retain the extra cost.
                        del cooperation_events[cooperation_start:]
                        del cooperation_clocks[cooperation_start:]
                    second_stage_end = process_time()
                    complete_pair = second_row is not None
                    first_row['episode']['complete'] = complete_pair
                    sequence_episode = dict(episode_id=episode_id,
                        call_ids=[first_row['call_id']]+([] if second_row is None else [second_row['call_id']]),
                        complete=complete_pair,
                        initial_recipient_call_id=center['call_id'],
                        intermediate_parent_call_id=intermediate['call_id'],
                        frozen_team_best_call_id=None if before is None else before['call_id'],
                        second_kind=second_kind, normalized_allocation_gain=None,
                        genuine_trait_transfer=bool(second_row is not None and second_row['genuine_trait_transfer']))
                    cooperation_episodes.append(sequence_episode)
            else:
                row = pay(values, 'family_honing', family=family, role=role, parents=[center['call_id']], proposal=record,
                    behavior='exploratory_refinement' if requested == 'refinement' else 'honing')
                if row is not None:
                    reservations.add(record['reservation_key'])
        else:
            relocation_role = 'topology' if activation is not None else ROLES[(visits+family) % 3]
            values, record = diverse_seed(center, requested, relocation_role, active,
                activation=activation is not None)
            row = pay(values, record['operator'], family=family, role=role,
                parents=[] if requested == 'scout' else [center['call_id']], proposal=record,
                behavior='family_activation_seed' if activation is not None else requested)
        rows = trace[first:]
        if not rows:
            # A CPU stop after pure screening has no committed visit. Counters
            # retain all charged work; exact event replay covers paid visits.
            del cooperation_events[cooperation_start:]
            del cooperation_clocks[cooperation_start:]
            break
        # Only committed, paid visits modify public family/event state.
        if pending is None:
            for key in retiring:
                families[key]['active'] = False
                families[key]['probation_status'] = 'retired_after_stagnation'
                family_events.append(dict(event='retirement', family_id=key, position_next_paid_call_id=first,
                    generation=families[key]['generation'], reason='twelve_own_paid_calls_without_team_gain'))
            if activation is not None:
                families[family]['activation_attempts'] += 1
                activated = rows[0]['feasible'] and rows[0]['proposal']['distinct_active_topology']
                if activated:
                    families[family].update(active=True, home=rows[0]['call_id'], since_gain=0,
                        generation=families[family]['generation']+1, probation_status='probation',
                        seed_call_id=rows[0]['call_id'])
                    for key in list(queues):
                        if key[0] == family:
                            del queues[key]
                family_events.append(dict(event='activation' if activated else 'activation_failed',
                    family_id=family, seed_call_id=rows[0]['call_id'], feasible=rows[0]['feasible'],
                    generation=families[family]['generation'], position_next_paid_call_id=first,
                    reason=reason, distinct_active_topology=rows[0]['proposal']['distinct_active_topology'],
                    attempt_allowance_used=families[family]['activation_attempts'],
                    reserved_private_calls=2, private_paid_after=private_paid(), total_paid_after=len(trace)))
                if not activated:
                    families[family]['probation_status'] = 'failed_activation'
                # Cool down actual paid attempts as well as successes. Failed
                # identity admission must not immediately retry every visit.
                last_activation = first
        families[family]['visits'] += 1
        if ordinary:
            ordinary_dispatches += 1
        # Judge only after four actual own payments, including paid seed and
        # refinement. A failure retires the family without deleting its archive.
        if family and families[family]['active'] and families[family]['probation_status'] == 'probation' and families[family]['paid'] >= PARAMETERS['probation_paid_calls']:
            state = families[family]
            evidence = probation_evidence(state,trace,best)
            state['probation_status'] = 'promoted' if evidence['promote'] else 'retired_after_probation'
            if not evidence['promote']:
                state['active'] = False
            family_events.append(dict(event='promotion' if evidence['promote'] else 'retirement',
                family_id=family, generation=state['generation'],
                position_next_paid_call_id=len(trace), own_paid_calls=state['paid'],
                seed_call_id=state['seed_call_id'], home_call_id=state['home'],
                team_call_id=None if best is None else best['call_id'],
                reason='four_paid_call_probation_evidence' if evidence['promote'] else 'four_paid_call_probation_insufficient_evidence',
                evidence=evidence))
        operation_end = process_time()
        measured_cpu = max(.001, 1000*(operation_end-operation_begin))
        if replay_clocks is not None:
            if visits >= len(replay_clocks):
                raise ProtocolRejected('Missing recorded visit CPU observation')
            measured_cpu = replay_clocks[visits]['cpu_ms']
            if not finite(measured_cpu) or measured_cpu <= 0:
                raise ProtocolRejected('Invalid recorded visit CPU observation')
        clock = dict(visit_index=visits, first_call_id=first,
            last_call_id=rows[-1]['call_id'], cpu_ms=measured_cpu)
        if replay_clocks is not None and clock != replay_clocks[visits]:
            raise ProtocolRejected('Recorded CPU observation is not aligned with paid visit')
        clock_observations.append(clock)
        denominator = max(1., abs(_score(before))) if finite(_score(before)) else 1.
        if requested == 'refinement':
            episode = pending
            episode_rows = [trace[episode['seed_call_id']], *rows]
            gain = episode['direct_gain']+_gain(before, rows)
            if episode['reward_eligible']:
                observe(episode['kind'], gain/episode['denominator'], 1+len(rows),
                    episode['cpu_ms']+measured_cpu, [row['call_id'] for row in episode_rows], 'completed_seed_plus_private_refinement')
            else:
                uncredited_episodes.append(dict(action=episode['kind'],
                    call_ids=[row['call_id'] for row in episode_rows], paid_evaluations=1+len(rows),
                    cpu_ms=episode['cpu_ms']+measured_cpu,
                    reason='preseed_feasible_baseline_undefined', position_next_paid_call_id=len(trace)))
            pending = None
        elif actual in ('scout', 'swim'):
            last_probe, last_explorer = first, actual
            if rows[0]['feasible']:
                pending = dict(kind=actual, family=family, role=ROLES[(ROLES.index(role)+1)%3],
                    seed_call_id=rows[0]['call_id'], direct_gain=_gain(before, rows),
                    denominator=denominator, cpu_ms=measured_cpu,
                    reward_eligible=finite(_score(before)))
            else:
                observe(actual, _gain(before, rows)/denominator, len(rows), measured_cpu,
                    [row['call_id'] for row in rows], 'failed_paid_exploration_seed')
        elif complete_pair:
            local_row, second_row = rows
            local_gain = _gain(before, [local_row])
            marginal = max(0., min(_score(before), _score(local_row))-_score(second_row)) if finite(min(_score(before), _score(local_row))) else 0.
            # Identical allocation credit in donor and local-control arms.
            # This is observed second-step gain, not a comparison with the
            # unobserved alternative second-step candidate.
            sequence_episode['normalized_allocation_gain'] = marginal/denominator
            observe('honing', local_gain/denominator, 2, measured_cpu,
                [local_row['call_id']], 'first_paid_local_component_of_sequence')
            observe('donation', marginal/denominator, 2, measured_cpu,
                [row['call_id'] for row in rows], 'realized_second_step_allocation_gain_not_causal_donor_credit')
        elif actual == 'honing':
            observe('honing', _gain(before, rows)/denominator, len(rows), measured_cpu,
                [row['call_id'] for row in rows], 'ordinary_paid_honing')
            if requested == 'donation':
                observe('donation', 0., len(rows), measured_cpu,
                    [row['call_id'] for row in rows], 'closed_identity_or_trait_admission_failure')
        # Censored cooperation pairs retain paid rows and receive no invented
        # counterfactual reward. The visit clock remains fully reported.
        if sequence_episode is not None:
            # Exclusive native stage ledger. Stage one includes dispatch and
            # first local construction; stage two includes donor screening or
            # local continuation; completion includes family bookkeeping.
            first_cpu = max(0., 1000*(first_stage_end-operation_begin))
            second_cpu = max(0., 1000*(second_stage_end-first_stage_end))
            completion_cpu = max(0., 1000*(operation_end-second_stage_end))
            episode_clocks.append(dict(episode_id=sequence_episode['episode_id'], visit_index=visits,
                call_ids=list(sequence_episode['call_ids']), first_stage_cpu_ms=first_cpu,
                second_stage_cpu_ms=second_cpu, completion_cpu_ms=completion_cpu,
                cpu_ms=first_cpu+second_cpu+completion_cpu))
        decision.update(actual=actual, paid_call_ids=[row['call_id'] for row in rows],
            active_after=[key for key, state in families.items() if state['active']],
            selected_call_id_after=None if best is None else best['call_id'],
            completed_pair=False, completed_sequence=complete_pair, pending_after=deepcopy(pending))
        decision.update(private_paid_after=private_paid(), total_paid_after=len(trace))
        decisions.append(decision)
        visits += 1

    result = dict(schema=SCHEMA, method=method, revision=REVISION,
        nature_action_labels=deepcopy(NATURE_ACTION_LABELS), screening_policy=deepcopy(SCREENING_POLICY),
        cooperation_policy=deepcopy(POLICY_METADATA),cooperation_events=cooperation_events,
        cooperation_clock_observations=cooperation_clocks,archive_events=archive_events,
        config=config, parameters=deepcopy(PARAMETERS),
        case_digest=digest(case), seed=seed, budget=budget, cpu_limit_ms=cpu_limit_ms,
        initial_vector=initial, family_count=config['max_families'],
        evaluations=len(trace), objective_calls=len(trace), actual_model_calls=counters['model_calls'],
        evaluation_log=trace, selected_call_id=None if best is None else best['call_id'],
        selected_vector=None if best is None else deepcopy(best['vector']),
        selected_plan=None if best is None else deepcopy(best['plan']),
        selected_score=None if best is None else best['score'],
        selected_evaluation=None if best is None else deepcopy(best['evaluation_result']),
        controller_decisions=decisions, family_events=family_events,
        clock_observations=clock_observations, efficiency_observations=observations,
        efficiency_final=efficiency.estimates(), final_family_state={str(key):deepcopy(value) for key,value in families.items()},
        pending_exploration=deepcopy(pending), paired_auditions=pairs,
        cooperation_episodes=cooperation_episodes, episode_clock_observations=episode_clocks,
        uncredited_exploration_episodes=uncredited_episodes,
        family_paid_counts={str(key):state['paid'] for key,state in families.items()},
        total_private_paid=private_paid(), total_paid_including_incumbent=len(trace),
        private_share=private_paid()/len(trace), ordinary_dispatches=ordinary_dispatches,
        family_visit_counts={str(key):state['visits'] for key,state in families.items()},
        operator_counts=dict(Counter(row['operator'] for row in trace)),
        action_counts=dict(Counter(row['action'] for row in trace)),
        diagnostic_counters=dict(counters),
        fitness_cache=False, stop_reason=stop_reason,
        objective_cpu_ms=sum(row['objective_cpu_ms'] for row in trace),
        objective_wall_ms=sum(row['objective_wall_ms'] for row in trace),
        cpu_ms=0., optimizer_cpu_ms=0., wall_ms=0., cpu_overshoot_ms=0.,
        scope='Level2 semantic topology/shard/size architecture selection; unchanged decoder, security floors and BFT voting. Public telemetry and paid diagnostics only; no future labels, cache, MARL or cryptographic extension.',
        timing_scope='Native CPU includes proposal, pure admission, paid decoding/model, controller and result construction. Visit CPU observations include dispatch through paid update, excluding subsequent observation logging. Completed visit costs steer later decisions and are replay inputs, not independently reproducible clock measurements.')
    result['cpu_ms'] = result['optimizer_cpu_ms'] = elapsed()
    result['wall_ms'] = 1000*(perf_counter()-wall)
    result['cpu_overshoot_ms'] = 0. if cpu_limit_ms is None else max(0., result['cpu_ms']-cpu_limit_ms)
    return result


def audit_result(result, case):
    """Re-evaluate all paid rows and replay controls with recorded CPU costs."""
    def require(value, message):
        if not value:
            raise ProtocolRejected('Adaptive-family audit: '+message)
    require(type(result) is dict and result.get('schema') == SCHEMA, 'schema')
    require(result.get('case_digest') == digest(case), 'public case digest')
    trace = result.get('evaluation_log')
    require(type(trace) is list and 1 <= len(trace) <= result['budget'], 'paid trace length')
    for key in RESULT_CLOCKS-{'stop_reason'}:
        require(finite(result.get(key)) and result[key] >= 0, 'finite native clock '+key)
    require(result['cpu_ms'] == result['optimizer_cpu_ms'], 'native CPU alias')
    limit = result['cpu_limit_ms']
    require(result['stop_reason'] == ('evaluation_ceiling' if len(trace) == result['budget'] else 'cpu_ceiling_between_calls'), 'stop reason')
    require(len(trace) == result['budget'] or limit is not None and result['cpu_ms'] >= limit, 'CPU stopping condition')
    previous = -1.
    private_prefix = 0
    for row in trace:
        for key in ROW_CLOCKS:
            require(finite(row.get(key)) and row[key] >= 0, 'paid clock '+key)
        require(previous <= row['call_start_cpu_ms'] <= result['cpu_ms'], 'chronological paid call')
        require(row['call_id'] == 0 or limit is None or row['call_start_cpu_ms'] < limit, 'no new paid call beyond CPU ceiling')
        private_prefix += int(row.get('family_id') not in (None,0))
        require(PARAMETERS['private_share_denominator']*private_prefix <= row['call_id']+1, 'every actual paid prefix respects private quota')
        previous = row['call_start_cpu_ms']
    require(result['total_private_paid'] == private_prefix and result['total_paid_including_incumbent'] == len(trace), 'actual private and total payment counts')
    require(result['objective_cpu_ms'] == sum(row['objective_cpu_ms'] for row in trace), 'objective CPU sum')
    require(result['objective_wall_ms'] == sum(row['objective_wall_ms'] for row in trace), 'objective wall sum')
    require(result['cpu_ms']+1e-6 >= result['objective_cpu_ms'] and result['wall_ms']+1e-6 >= result['objective_wall_ms'], 'native intervals contain objective work')
    require(sum(row['cpu_ms'] for row in result['clock_observations']) <= result['cpu_ms']+1e-6, 'disjoint measured visit CPU intervals fit native CPU')
    expected = _run(case, config=result['config'], method=METHOD, budget=result['budget'],
        seed=result['seed'], cpu_limit_ms=limit, initial_vector=result['initial_vector'],
        replay_clocks=result['clock_observations'], audit_paid_ceiling=len(trace))
    clean = lambda row:{key:value for key,value in row.items() if key not in ROW_CLOCKS}
    require([clean(row) for row in trace] == [clean(row) for row in expected['evaluation_log']], 'exact paid proposals and independently re-evaluated full objective')
    cooperation_times = result.get('cooperation_clock_observations')
    require(type(cooperation_times) is list and len(cooperation_times) == len(result['cooperation_events']),
        'cooperation clock/event alignment')
    for clock,event in zip(cooperation_times,result['cooperation_events']):
        require(clock['visit_index'] == event['visit_index'], 'cooperation visit alignment')
        for name in ('selection_cpu_ms','descriptor_decode_cpu_ms','context_cpu_ms'):
            require(finite(clock.get(name)) and clock[name] >= 0, 'finite cooperation clock '+name)
        require(clock['descriptor_decode_cpu_ms']+clock['context_cpu_ms'] <= clock['selection_cpu_ms']+1e-6,
            'cooperation subinterval containment')
        require(clock['selection_cpu_ms'] <= result['clock_observations'][clock['visit_index']]['cpu_ms']+1e-6,
            'cooperation charged to complete visit CPU')
    episode_times = result.get('episode_clock_observations')
    require(type(episode_times) is list and len(episode_times) == len(result['cooperation_episodes']),
        'episode clock/event alignment')
    for episode, clock in zip(result['cooperation_episodes'], episode_times):
        require(clock['episode_id'] == episode['episode_id'] and clock['call_ids'] == episode['call_ids'],
            'episode paid call alignment')
        names = ('first_stage_cpu_ms', 'second_stage_cpu_ms', 'completion_cpu_ms')
        require(all(finite(clock.get(name)) and clock[name] >= 0 for name in (*names, 'cpu_ms')),
            'finite exclusive episode clocks')
        require(abs(sum(clock[name] for name in names)-clock['cpu_ms']) <= 1e-6,
            'exclusive episode stage sum')
        visit = result['clock_observations'][clock['visit_index']]
        require(visit['first_call_id'] == episode['call_ids'][0] and visit['last_call_id'] == episode['call_ids'][-1],
            'episode aligns with full visit')
        require(abs(clock['cpu_ms']-visit['cpu_ms']) <= .001001,
            'exclusive episode clock equals full measured visit')
        first_row = trace[episode['call_ids'][0]]
        require(first_row['objective_cpu_ms'] <= clock['first_stage_cpu_ms']+1e-6,
            'first objective inside first stage')
        if episode['complete']:
            second_row = trace[episode['call_ids'][1]]
            require(second_row['objective_cpu_ms'] <= clock['second_stage_cpu_ms']+1e-6,
                'second objective inside second stage')
    omit = RESULT_CLOCKS | {'evaluation_log', 'diagnostic_counters','cooperation_clock_observations',
        'episode_clock_observations'}
    require({key:value for key,value in result.items() if key not in omit} ==
        {key:value for key,value in expected.items() if key not in omit}, 'exact CPU-journal-conditioned controls, families and endpoints')
    # A CPU-interrupted proposal may do additional pure admission work; no
    # unrecorded objective call is allowed, and completed-budget work is exact.
    for key, minimum in expected['diagnostic_counters'].items():
        actual = result['diagnostic_counters'].get(key)
        require(type(actual) is int and actual >= minimum, 'pure-work lower bound '+key)
        if len(trace) == result['budget'] or key == 'model_calls':
            require(actual == minimum, 'exact completed count '+key)
    return dict(valid=True, schema=SCHEMA+'/audit', evaluations=len(trace),
        actual_model_calls=expected['actual_model_calls'], clock_observations=len(expected['clock_observations']),
        activations=sum(event['event'] == 'activation' for event in result['family_events']),
        retirements=sum(event['event'] == 'retirement' for event in result['family_events']),
        scope='Exact paid proposals, objective values and journal-conditioned scheduling; recorded native CPU measurements are checked, not independently recreated.')


audit = audit_result
