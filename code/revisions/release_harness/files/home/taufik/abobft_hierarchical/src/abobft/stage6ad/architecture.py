"""Shared discrete deployment representation, without fitness-aware repair.

This is an offline architecture planner. Its varying chain sets and security
sizes are not executable transitions of the historical fixed-size epoch kernel.
Administrative fault domains are distinct from physical hub placement.
"""
from __future__ import annotations

from copy import deepcopy
import math
import random

from abobft.common import ProtocolRejected, canonical

SCHEMA = 'stage6ad/joint-deployment-plan/v1'
CASE_SCHEMA = 'stage6ad/joint-deployment-case/v1'
SHARDS = (2, 4, 8)
REGIONS = (1, 2, 4)
SIZES = (4, 7, 10)
TIER_WEIGHTS = {'local': 1.0, 'regional': 1.5, 'global': 2.0}


def _require(value, message):
    if not value:
        raise ProtocolRejected('stage6ad architecture: ' + message)


def _finite(value):
    return type(value) in (int, float) and math.isfinite(value)


def _index(value, count):
    return min(count - 1, int(max(0.0, min(1.0, value)) * count))


def _coordinate(index, count):
    return (index + .5) / count


def _case_check(case):
    _require(type(case) is dict and case.get('schema') == CASE_SCHEMA, 'case schema')
    _require(case.get('site_count') in (8, 16) and type(case['site_count']) is int, 'site count')
    _require(len(case['sites']) == case['site_count'], 'site cardinality')
    for tier, count in [('local', 8), ('regional', 4), ('global', 3)]:
        hubs = case[tier + '_hubs']
        _require(len(hubs) == count and len({h['id'] for h in hubs}) == count, 'hub cardinality')
        _require(all(_finite(h[k]) for h in hubs for k in ('x', 'y')), 'finite hub positions')
        floor = case['security']['f_min'][tier]
        _require(type(floor) is int and floor in (1, 2, 3), 'supported fault floor')
    _require(case['security']['f_min']['global'] >= 2, 'global fault floor must be at least two')
    _require(case['security'].get('max_per_domain') == 1, 'one member per administrative domain')
    _require(_finite(case['resource_budget']) and case['resource_budget'] > 0, 'positive resource budget')
    _require(all(_finite(s[k]) for s in case['sites'] for k in ('x', 'y', 'rate_per_s'))
        and all(s['rate_per_s'] > 0 for s in case['sites']), 'positive finite public site rates')


def make_case(seed, profile='balanced', site_count=8):
    _require(type(seed) is int and seed >= 0, 'nonnegative integer seed')
    _require(profile in ('balanced', 'hotspot', 'mobile'), 'known public profile')
    _require(type(site_count) is int and site_count in (8, 16), '8 or 16 sites required')
    rng = random.Random(seed)
    sites = []
    for index in range(site_count):
        columns = 4
        x = 12.5 + 25 * (index % columns) + rng.uniform(-5, 5)
        y = (25 if site_count == 8 else 12.5) + (50 if site_count == 8 else 25) * (index // columns) + rng.uniform(-5, 5)
        rate = rng.uniform(18, 30)
        if profile == 'hotspot':
            rate = rng.uniform(65, 90) if index < max(2, site_count // 4) else rng.uniform(8, 16)
        sites.append(dict(id=f'site-{index:02d}', x=x, y=y, rate_per_s=rate))
    hubs = {
        'local': [dict(id=f'local-hub-{i}', x=12.5 + 25*(i % 4), y=25 + 50*(i // 4)) for i in range(8)],
        'regional': [dict(id=f'regional-hub-{i}', x=25 + 50*(i % 2), y=25 + 50*(i // 2)) for i in range(4)],
        'global': [dict(id=f'global-hub-{i}', x=x, y=y) for i, (x, y) in enumerate([(50, 50), (20, 50), (80, 50)])],
    }
    pools = {}
    for tier, count in [('local', 8), ('regional', 4), ('global', 1)]:
        for index in range(count):
            chain = f'{tier}-{index}'
            pools[chain] = {}
            for hub_index, hub in enumerate(hubs[tier]):
                nodes = []
                for slot in range(12):
                    angle = 2*math.pi*slot/12
                    availability = rng.uniform(.93, .995)
                    if profile == 'mobile':
                        availability = rng.uniform(.78, .97)
                    nodes.append(dict(id=f'{chain}/hub{hub_index}/v{slot:02d}',
                        domain=f'admin-domain-{slot:02d}', x=hub['x'] + 6*math.cos(angle),
                        y=hub['y'] + 6*math.sin(angle), cpu_factor=rng.uniform(.75, 1.3),
                        availability=availability))
                pools[chain][str(hub_index)] = nodes
    regional_floor = 2 if profile == 'hotspot' or seed % 2 else 1
    parameters = dict(
        batch_limits={'local':16, 'regional':8, 'global':8},
        flush_ms={'local':120.0, 'regional':140.0, 'global':180.0},
        checkpoint_every_blocks=dict(local=2, regional=2),
        order_amplification={'local':2.0, 'regional':2.0, 'global':1.0},
        network_base_ms=.4, network_ms_per_unit=.15, bandwidth_bytes_per_ms=100000.0,
        key_record_bytes=512, checkpoint_record_bytes=2048, phase_vote_bytes=160,
        signature_verify_ms=.065, operation_verify_ms=.045, serialization_ms_per_byte=.000003,
        retry_timeout_ms=60.0, hub_cpu_budget_ms_per_s={'local':5000.0, 'regional':7000.0, 'global':9000.0},
        resource_weight_ms=.5, availability_weight_ms=1200.0, utilization_limit=.95,
        infeasible_penalty=1000000000.0,
    )
    case = dict(schema=CASE_SCHEMA, seed=seed, profile=profile, site_count=site_count, sites=sites,
        local_hubs=hubs['local'], regional_hubs=hubs['regional'], global_hubs=hubs['global'], node_pools=pools,
        security=dict(f_min={'local':1, 'regional':regional_floor, 'global':2}, max_per_domain=1,
            assumption='Each committee independently satisfies its configured Byzantine bound; availability is not Byzantine probability.'),
        resource_budget=112.0 if profile == 'hotspot' else 100.0, parameters=parameters,
        scope='Public synthetic deployment case only; no future replay trace, measured service calibration, caching or MARL.')
    _case_check(case)
    validate_plan(case, decode(case, initial_vector(case)))
    return case


def dimensions(case):
    return 49 + case['site_count']


def layout(case):
    n = case['site_count']
    return dict(shard_count=[0], region_count=[1], global_hub=[2], global_size=[3],
        local_hubs=list(range(4, 12)), regional_hubs=list(range(12, 16)),
        local_sizes=list(range(16, 24)), regional_sizes=list(range(24, 28)),
        site_assignment=list(range(28, 28+n)), shard_regions=list(range(28+n, 36+n)),
        local_leaders=list(range(36+n, 44+n)), regional_leaders=list(range(44+n, 48+n)), global_leader=[48+n])


def blocks(case):
    fields = layout(case)
    leaders = fields['local_leaders'] + fields['regional_leaders'] + fields['global_leader']
    sizing = fields['global_size'] + fields['local_sizes'] + fields['regional_sizes']
    return dict(topology=[i for i in range(dimensions(case)) if i not in leaders and i not in sizing],
        sizing=sizing, leaders=leaders)


def gene_cardinalities(case):
    result = [3] * dimensions(case)
    fields = layout(case)
    for name, cardinality in [('local_hubs', 8), ('regional_hubs', 4), ('site_assignment', 8),
            ('shard_regions', 4), ('local_leaders', 10), ('regional_leaders', 10), ('global_leader', 10)]:
        for index in fields[name]:
            result[index] = cardinality
    return result


def initial_vector(case):
    _case_check(case)
    vector = [0.0] * dimensions(case)
    fields = layout(case)
    vector[0], vector[1] = _coordinate(1, 3), _coordinate(1, 3)  # Four shards, two regions.
    vector[2], vector[3] = _coordinate(0, 3), _coordinate(1, 3)
    for index, value in zip(fields['local_hubs'], range(0, 16, 2)):
        vector[index] = _coordinate(value % 8, 8)
    for index, value in zip(fields['regional_hubs'], (0, 3, 1, 2)):
        vector[index] = _coordinate(value, 4)
    regional_size = 7 if case['security']['f_min']['regional'] == 2 else 4
    for index in fields['regional_sizes']:
        vector[index] = _coordinate(SIZES.index(regional_size), 3)
    for site, index in enumerate(fields['site_assignment']):
        vector[index] = _coordinate(site % 4, 4)
    for shard, index in enumerate(fields['shard_regions']):
        vector[index] = _coordinate(shard % 2, 2)
    return vector


def _surjective(values, count):
    result = list(values)
    for missing in sorted(set(range(count)) - set(result)):
        counts = [result.count(i) for i in range(count)]
        donor = max((i for i in range(len(result)) if counts[result[i]] > 1),
            key=lambda i: (counts[result[i]], i))
        result[donor] = missing
    return result


def _chain(case, tier, index, hub, size, leader_coordinate):
    floor = case['security']['f_min'][tier]
    size = next(n for n in SIZES if n >= size and (n-1)//3 >= floor)
    chain = f'{tier}-{index}'
    pool = case['node_pools'][chain][str(hub)]
    _require(len(pool) >= size, 'insufficient admitted pool')
    selected = pool[:size]
    _require(len({n['id'] for n in selected}) == size and len({n['domain'] for n in selected}) == size,
        'pool identities/domains are not distinct')
    members = [n['id'] for n in selected]
    return dict(chain=chain, tier=tier, hub=hub, n=size, f=(size-1)//3, q=2*((size-1)//3)+1,
        members=members, domains=[n['domain'] for n in selected], leader=members[_index(leader_coordinate, size)])


def _resource(chains):
    return sum(row['n'] * TIER_WEIGHTS[row['tier']] for row in chains)


def decode(case, vector):
    _case_check(case)
    _require(isinstance(vector, (list, tuple)) and len(vector) == dimensions(case), 'fixed vector length')
    _require(all(_finite(x) for x in vector), 'finite numeric vector coordinates, excluding booleans')
    vector = [max(0.0, min(1.0, x)) for x in vector]
    fields = layout(case)
    shards = SHARDS[_index(vector[0], 3)]
    regions = min(REGIONS[_index(vector[1], 3)], shards)
    site_assignment = _surjective([_index(vector[i], shards) for i in fields['site_assignment']], shards)
    shard_regions = _surjective([_index(vector[i], regions) for i in fields['shard_regions'][:shards]], regions)
    locals_ = [_chain(case, 'local', j, _index(vector[fields['local_hubs'][j]], 8),
        max(SIZES[_index(vector[fields['local_sizes'][j]], 3)], 3*case['security']['f_min']['local']+1),
        vector[fields['local_leaders'][j]]) for j in range(shards)]
    regional = [_chain(case, 'regional', j, _index(vector[fields['regional_hubs'][j]], 4),
        max(SIZES[_index(vector[fields['regional_sizes'][j]], 3)], 3*case['security']['f_min']['regional']+1),
        vector[fields['regional_leaders'][j]]) for j in range(regions)]
    global_ = _chain(case, 'global', 0, _index(vector[2], 3), max(SIZES[_index(vector[3], 3)],
        3*case['security']['f_min']['global']+1), vector[fields['global_leader'][0]])
    chains = locals_ + regional + [global_]
    # Repair only the declared resource inequality. No latency, load, score or
    # future-trace information is consulted. Security floors are never reduced.
    while _resource(chains) > case['resource_budget']:
        choices = [(TIER_WEIGHTS[r['tier']] * (r['n'] - SIZES[SIZES.index(r['n'])-1]), j)
            for j, r in enumerate(chains) if SIZES.index(r['n']) > 0
            and (SIZES[SIZES.index(r['n'])-1]-1)//3 >= case['security']['f_min'][r['tier']]]
        _require(choices, 'resource budget cannot support this topology at security floors')
        _, index = max(choices)
        old = chains[index]
        new_size = SIZES[SIZES.index(old['n'])-1]
        leader = old['members'].index(old['leader'])
        replacement = _chain(case, old['tier'], int(old['chain'].split('-')[-1]), old['hub'], new_size,
            _coordinate(min(leader, new_size-1), new_size))
        old.clear();old.update(replacement)
    plan = dict(schema=SCHEMA, S=shards, R=regions, site_to_shard=site_assignment,
        shard_to_region=shard_regions, local_chains=locals_, regional_chains=regional,
        global_chain=global_, resource_units=_resource(chains))
    return plan


def validate_plan(case, plan):
    try:
        _case_check(case)
        _require(type(plan) is dict and set(plan) == {'schema', 'S', 'R', 'site_to_shard', 'shard_to_region',
            'local_chains', 'regional_chains', 'global_chain', 'resource_units'}, 'plan fields')
        _require(plan['schema'] == SCHEMA and type(plan['S']) is int and plan['S'] in SHARDS
            and type(plan['R']) is int and plan['R'] in REGIONS and plan['R'] <= plan['S'], 'chain counts')
        for values, length, count in [(plan['site_to_shard'], case['site_count'], plan['S']),
                (plan['shard_to_region'], plan['S'], plan['R'])]:
            _require(type(values) is list and len(values) == length
                and all(type(x) is int and 0 <= x < count for x in values) and set(values) == set(range(count)),
                'assignment must be surjective and in range')
        _require(len(plan['local_chains']) == plan['S'] and len(plan['regional_chains']) == plan['R'], 'chain list sizes')
        chains = plan['local_chains'] + plan['regional_chains'] + [plan['global_chain']]
        identities = []
        for tier, rows in [('local', plan['local_chains']), ('regional', plan['regional_chains']), ('global', [plan['global_chain']])]:
            for index, row in enumerate(rows):
                _require(type(row) is dict and set(row) == {'chain','tier','hub','n','f','q','members','domains','leader'}, 'committee fields')
                _require(row['chain'] == f'{tier}-{index}' and row['tier'] == tier, 'chain identity/tier')
                _require(type(row['hub']) is int and 0 <= row['hub'] < len(case[tier+'_hubs']), 'hub index')
                _require(type(row['n']) is int and row['n'] in SIZES and type(row['f']) is int
                    and row['n'] == 3*row['f']+1 and type(row['q']) is int and row['q'] == 2*row['f']+1
                    and row['f'] >= case['security']['f_min'][tier], 'security form/floor')
                pool = case['node_pools'][row['chain']][str(row['hub'])][:row['n']]
                _require(row['members'] == [n['id'] for n in pool] and row['domains'] == [n['domain'] for n in pool]
                    and len(set(row['members'])) == row['n'] and len(set(row['domains'])) == row['n']
                    and row['leader'] in row['members'], 'canonical admitted members/domains/leader')
                identities.extend(row['members'])
        _require(len(identities) == len(set(identities)), 'identity reused across committees')
        _require(_finite(plan['resource_units']) and plan['resource_units'] == _resource(chains)
            and plan['resource_units'] <= case['resource_budget'], 'resource accounting/budget')
    except (KeyError, IndexError, TypeError, ValueError, StopIteration) as exc:
        raise ProtocolRejected('stage6ad architecture: malformed plan/case') from exc


def encode(case, plan):
    validate_plan(case, plan)
    result = initial_vector(case);fields = layout(case)
    result[0], result[1] = _coordinate(SHARDS.index(plan['S']), 3), _coordinate(REGIONS.index(plan['R']), 3)
    result[2], result[3] = _coordinate(plan['global_chain']['hub'], 3), _coordinate(SIZES.index(plan['global_chain']['n']), 3)
    for j, shard in enumerate(plan['site_to_shard']):result[fields['site_assignment'][j]] = _coordinate(shard, plan['S'])
    for j, region in enumerate(plan['shard_to_region']):result[fields['shard_regions'][j]] = _coordinate(region, plan['R'])
    for tier, rows in [('local', plan['local_chains']), ('regional', plan['regional_chains']), ('global', [plan['global_chain']])]:
        for j, row in enumerate(rows):
            if tier != 'global':
                result[fields[tier+'_hubs'][j]] = _coordinate(row['hub'], len(case[tier+'_hubs']))
                result[fields[tier+'_sizes'][j]] = _coordinate(SIZES.index(row['n']), 3)
                result[fields[tier+'_leaders'][j]] = _coordinate(row['members'].index(row['leader']), row['n'])
            else:
                result[fields['global_leader'][0]] = _coordinate(row['members'].index(row['leader']), row['n'])
    _require(canonical(decode(case, result)) == canonical(plan), 'phenotype roundtrip failed')
    return result


def block_traits(plan, block):
    if block == 'sizing':
        return dict(local=[r['n'] for r in plan['local_chains']], regional=[r['n'] for r in plan['regional_chains']],
            global_size=plan['global_chain']['n'])
    if block == 'leaders':
        return [r['leader'] for r in plan['local_chains'] + plan['regional_chains'] + [plan['global_chain']]]
    _require(block == 'topology', 'unknown decision block')
    return dict(S=plan['S'], R=plan['R'], site_to_shard=deepcopy(plan['site_to_shard']),
        shard_to_region=deepcopy(plan['shard_to_region']), local_hubs=[r['hub'] for r in plan['local_chains']],
        regional_hubs=[r['hub'] for r in plan['regional_chains']], global_hub=plan['global_chain']['hub'])
