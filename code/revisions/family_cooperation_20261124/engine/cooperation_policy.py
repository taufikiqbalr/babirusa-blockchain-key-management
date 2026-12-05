"""Bounded, deterministic structural policy; never invokes the objective.

See POLICY.md for the frozen definitions and prior-art boundary. Physical chain
names are keys, never exchangeable labels. No learned state or objective cache.
"""
from __future__ import annotations

from itertools import combinations
import math

from abobft.stage6ad import architecture
from abobft.stage6aj.search import _trait_distance

DONOR_SELECTIONS = ('current', 'uniform_admissible', 'context_compatible')
ARCHIVE_MODES = ('recent', 'quality_diversity')


def _chains(plan):
    return plan['local_chains'] + plan['regional_chains'] + [plan['global_chain']]


def _relative(left, right):
    return abs(left-right)/max(abs(left), abs(right), 1e-12)


def _mean(values):
    values = list(values)
    return sum(values)/len(values) if values else 0.


def plan_distance(left, right):
    """Equal-role mean normalized categorical decoded-phenotype distance."""
    return _mean(_trait_distance(architecture.block_traits(left, role),
        architecture.block_traits(right, role)) for role in ('topology', 'sizing', 'leaders'))


def _rates(case, plan):
    """Public traffic routing/batching, without any service/fitness evaluation."""
    parameters = case['parameters']
    local = [0.]*plan['S']
    for site, shard in zip(case['sites'], plan['site_to_shard']):
        local[shard] += site['rate_per_s']
    def checkpoints(rates, tier):
        return [rate/max(1., min(parameters['batch_limits'][tier],
            rate*parameters['flush_ms'][tier]/1000))/parameters['checkpoint_every_blocks'][tier]
            for rate in rates]
    local_out = checkpoints(local, 'local')
    regional = [0.]*plan['R']
    for shard, parent in enumerate(plan['shard_to_region']):
        regional[parent] += local_out[shard]
    global_rate = sum(checkpoints(regional, 'regional'))
    return dict(local=local, local_out=local_out, regional=regional, global_rate=global_rate)


def _rate_map(rates):
    return {**{'local-'+str(i):rate for i,rate in enumerate(rates['local'])},
        **{'regional-'+str(i):rate for i,rate in enumerate(rates['regional'])},
        'global-0':rates['global_rate']}


def _rate_distance(left, right):
    return _mean(_relative(left.get(key, 0.), right.get(key, 0.))
        for key in sorted(set(left) | set(right)))


def _pool_context(case, chain, *, include_size=True, include_leader=True):
    """Actual decoded pool and node metadata, indexed by physical chain name."""
    nodes = {node['id']:node for node in case['node_pools'][chain['chain']][str(chain['hub'])]}
    selected = [nodes[identity] for identity in chain['members']]
    result = dict(chain=chain['chain'], hub=chain['hub'])
    if include_size:
        result.update(n=chain['n'], members=chain['members'])
    if include_leader:
        leader = nodes[chain['leader']]
        result.update(leader=chain['leader'], leader_cpu_factor=leader['cpu_factor'],
            leader_availability=leader['availability'])
    # Public admitted members matter to a transferred leader or committee size;
    # these are attributes, not a predicted chain service or fitness value.
    result.update(member_cpu_mean=_mean(node['cpu_factor'] for node in selected),
        member_availability_mean=_mean(node['availability'] for node in selected))
    return result


def _headroom(case, plan):
    return max(0., case['resource_budget']-plan['resource_units'])/case['resource_budget']


def compatibility_features(case, recipient, donor, child_plan, role, description):
    """Recipient-conditioned mismatch from decoded surroundings, before payment.

    Lower mismatch is preferred; relevance breaks equal mismatch. No fitted
    threshold deletes an otherwise structurally admissible donor. All terms
    lie in [0,1], are equally weighted, and no complete-donor score is used.
    """
    source, target = donor['plan'], child_plan
    target_rates, source_rates = _rates(case, target), _rates(case, source)
    recipient_rates = _rates(case, recipient['plan'])
    terms = {}
    if description['geometry'] == 'paid_local_branch_transfer':
        branch = description['branch']
        parent = source['shard_to_region'][branch]
        target_parent = target['shard_to_region'][branch]
        terms['upstream_committees'] = _trait_distance(
            [target['regional_chains'][target_parent], target['global_chain']],
            [source['regional_chains'][parent], source['global_chain']])
        terms['upstream_sibling_traffic'] = _relative(
            target_rates['regional'][target_parent]-target_rates['local_out'][branch],
            source_rates['regional'][parent]-source_rates['local_out'][branch])
        terms['global_checkpoint_traffic'] = _relative(target_rates['global_rate'], source_rates['global_rate'])
        hub = source['local_chains'][branch]['hub']
        def peers(plan, rates):
            return sum(rates['local'][index] for index,chain in enumerate(plan['local_chains'])
                if index != branch and chain['hub'] == hub)
        terms['shared_local_hub_traffic'] = _relative(peers(target,target_rates), peers(source,source_rates))
        terms['resource_headroom'] = abs(_headroom(case,target)-_headroom(case,source))
        relevance = recipient_rates['local'][branch]/sum(recipient_rates['local'])
        surrounding = ['regional-'+str(parent), 'global-0']
    else:
        target_chains = {chain['chain']:chain for chain in _chains(target)}
        source_chains = {chain['chain']:chain for chain in _chains(source)}
        names = sorted(set(target_chains) | set(source_chains))
        if role == 'topology':
            # Topology supplies hub pools and routes, while size and leader
            # coordinates remain recipient choices. Compare actual retained
            # sizes and physical leader slots after decoding at the new hubs.
            def retained(plan):
                return {chain['chain']:dict(n=chain['n'],
                    leader_slot=chain['members'].index(chain['leader'])) for chain in _chains(plan)}
            terms['retained_size_and_leader_slot'] = _trait_distance(retained(target),retained(source))
            def leader_attributes(plan):
                return {chain['chain']:_pool_context(case,chain) for chain in _chains(plan)}
            terms['decoded_validator_context'] = _trait_distance(leader_attributes(target),leader_attributes(source))
        else:
            terms['retained_topology'] = _trait_distance(architecture.block_traits(target,'topology'),
                architecture.block_traits(source,'topology'))
            def contexts(plan):
                return {chain['chain']:_pool_context(case, chain,
                    include_size=role == 'leaders', include_leader=role == 'sizing') for chain in _chains(plan)}
            terms['decoded_validator_context'] = _trait_distance(contexts(target),contexts(source))
        terms['physical_chain_traffic'] = _rate_distance(_rate_map(target_rates),_rate_map(source_rates))
        terms['resource_headroom'] = abs(_headroom(case,target)-_headroom(case,source))
        # Whole-role blocks cover all currently active paths; branch relevance
        # is a strict subset and is never confused with a measured benefit.
        relevance = 1.
        surrounding = names
    return dict(components=terms, mismatch=_mean(terms.values()),
        recipient_relevance=relevance, surrounding_physical_chains=surrounding,
        rule='decoded_surroundings_equal_weight_distance_no_threshold')


def specialist_evidence(row, reference):
    """Best observed per-chain wait advantage over the quality anchor.

    Uses only already-paid feasible complete-architecture diagnostics. It is
    an archive retention heuristic, never a transplanted component objective.
    """
    def waits(candidate):
        metrics = (candidate.get('evaluation_result') or {}).get('components', {}).get('chain_metrics', [])
        result = {}
        for item in metrics:
            values = [item.get(name) for name in ('application_order_wait_ms',
                'checkpoint_residual_wait_ms', 'export_order_wait_ms')]
            if all(type(value) in (int,float) and math.isfinite(value) and value >= 0 for value in values):
                result[item['chain']] = sum(values)
        return result
    source, anchor = waits(row), waits(reference)
    choices = [dict(chain=chain, source_wait_ms=source[chain], anchor_wait_ms=anchor[chain],
        relative_advantage=max(0.,anchor[chain]-source[chain])/max(1.,abs(anchor[chain])))
        for chain in sorted(set(source) & set(anchor))]
    if not choices:
        return dict(chain=None, source_wait_ms=None, anchor_wait_ms=None, relative_advantage=0.)
    return min(choices, key=lambda item:(-item['relative_advantage'], item['chain']))


def archive_diversity(rows):
    distances = [plan_distance(left['plan'],right['plan']) for left,right in combinations(rows,2)]
    topologies = [architecture.block_traits(row['plan'],'topology') for row in rows]
    return dict(size=len(rows), pairwise_distance_min=min(distances,default=0.),
        pairwise_distance_mean=_mean(distances),
        distinct_topologies=sum(trait not in topologies[:index] for index,trait in enumerate(topologies)))


def update_archive(trace, archive_ids, new_call_id, *, mode='recent', capacity=3):
    """Select from at most the previous three distinct plans plus one paid row."""
    if mode not in ARCHIVE_MODES or capacity != 3:
        raise ValueError('Declared archive policy at fixed capacity three required')
    row = trace[new_call_id]
    if not row['feasible']:
        raise ValueError('Only feasible paid complete rows can enter the archive')
    candidate_ids = [identity for identity in archive_ids
        if trace[identity]['plan_key'] != row['plan_key']] + [new_call_id]
    roles = {}
    if mode == 'recent':
        retained = candidate_ids[-capacity:]
    else:
        quality = min(candidate_ids,key=lambda identity:(trace[identity]['score'],identity))
        retained = [quality]
        roles['quality'] = quality
        remaining = [identity for identity in candidate_ids if identity != quality]
        if remaining:
            diverse = min(remaining,key=lambda identity:(-plan_distance(trace[identity]['plan'],trace[quality]['plan']),
                trace[identity]['score'],identity))
            retained.append(diverse)
            roles['diversity'] = diverse
            remaining.remove(diverse)
        if remaining:
            def specialist_key(identity):
                advantage = specialist_evidence(trace[identity],trace[quality])['relative_advantage']
                spread = min(plan_distance(trace[identity]['plan'],trace[other]['plan']) for other in retained)
                return (-advantage,-spread,trace[identity]['score'],identity)
            specialist = min(remaining,key=specialist_key)
            retained.append(specialist)
            roles['specialist'] = specialist
            roles['specialist_evidence'] = specialist_evidence(trace[specialist],trace[quality])
        # Stable paid chronology avoids injecting slot ordering into donor scans.
        retained.sort()
    # Journals retain exact paid identities so distance reporting can happen
    # offline. Recency never pays QD distance work merely for instrumentation.
    return retained, dict(policy=mode, capacity=capacity, candidate_call_ids=candidate_ids,
        retained_call_ids=retained[:], roles=roles)
