"""Common public timer/recovery-aware forecast for offline joint deployment.

The service primitive is PBFT-inspired, including a stable ORDER exchange.
Availability assumes independent responsive nodes; it is not Byzantine honesty.
The first-arrival Poisson batch calculation is analytic. Poisson checkpoint
aggregation, queueing, responsive-set recovery and service estimates remain
approximations, not measured IoT performance or a protocol proof. No future
replay input is read. This common objective is used for every selector.
"""
from __future__ import annotations

import math
from copy import deepcopy

from abobft.common import ProtocolRejected
from abobft.stage6ad.architecture import decode, validate_plan

SCHEMA = 'stage6ak/public-timer-recovery-objective/v1'

SCOPE = ('Synthetic engineering model: capped first-arrival Poisson batching, independent '
    'responsive-window recovery, deterministic link/CPU costs and M/D/1 queue approximation; '
    'no measured calibration, Byzantine '
    'probability, view-change execution, cumulative-history growth or live size-changing activation.')


def configuration(*, timer_aware=True, recovery_aware=True):
    return _config(dict(schema=SCHEMA,timer_aware=timer_aware,recovery_aware=recovery_aware))


def _config(value):
    if (type(value) is not dict or set(value) != {'schema','timer_aware','recovery_aware'}
            or value['schema'] != SCHEMA or type(value['timer_aware']) is not bool
            or type(value['recovery_aware']) is not bool):
        raise ProtocolRejected('stage6ak exact Boolean objective configuration required')
    return deepcopy(value)


def with_public_assumptions(case, *, availability_window_ms=500.0):
    """Return a copy with a prospectively declared public window assumption."""
    _require(_positive(availability_window_ms),'positive finite public availability window')
    result = deepcopy(case)
    result['parameters']['availability_window_ms'] = float(availability_window_ms)
    return result


def poisson_batch_statistics(rate_per_ms, timeout_ms, limit):
    """Exact capped first-arrival Poisson batch mean and record-average wait.

    An idle batch starts its timer on its first arrival. At cap L it flushes
    immediately; otherwise it flushes T later. Zero intensity is interpreted as
    the sparse-arrival limit for a batch that has just received its first item.
    Positive-term tail series avoid 1-CDF cancellation when the tail is small.
    """
    _require(type(rate_per_ms) in (int,float) and math.isfinite(rate_per_ms)
        and rate_per_ms >= 0,'nonnegative finite per-ms arrival rate')
    _require(_positive(timeout_ms),'positive finite timer')
    _require(type(limit) is int and limit >= 1,'positive integer batch cap')
    if limit == 1:
        return dict(mean_batch_size=1.0,mean_record_wait_ms=0.0,arrival_mass=rate_per_ms*timeout_ms,
            tail_probabilities=[],assumption='First-arrival timer, Poisson later arrivals, hard cap')
    if rate_per_ms == 0:
        return dict(mean_batch_size=1.0,mean_record_wait_ms=float(timeout_ms),arrival_mass=0.0,
            tail_probabilities=[0.0]*(limit-1),
            assumption='Sparse-arrival limit after the first item starts its timer')
    mass = rate_per_ms*timeout_ms
    _require(math.isfinite(mass),'finite Poisson arrival mass')
    if mass == 0:
        return poisson_batch_statistics(0.,timeout_ms,limit)
    tails = []
    for j in range(1,limit):
        if mass < j:
            # P(N>=j)=p_j*(1+a/(j+1)+a²/((j+1)(j+2))+...).
            first = math.exp(-mass+j*math.log(mass)-math.lgamma(j+1))
            term = total = first
            k = j
            while term > max(1e-323,abs(total)*2e-16):
                k += 1
                term *= mass/k
                previous = total
                total += term
                if total == previous:
                    break
            tails.append(min(1.,max(0.,total)))
        else:
            # Here the survival probability is substantial; subtracting this
            # short lower-tail CDF is stable. exp(-a) may safely underflow.
            term = cumulative = math.exp(-mass)
            for k in range(1,j):
                term *= mass/k
                cumulative += term
            tails.append(min(1.,max(0.,1.-cumulative)))
    batch = 1.+math.fsum(tails)
    total_wait = math.fsum((j+1)*tail for j,tail in enumerate(tails))/rate_per_ms
    wait = total_wait/batch
    _require(math.isfinite(batch) and math.isfinite(wait) and wait >= 0,'finite timer moments')
    return dict(mean_batch_size=batch,mean_record_wait_ms=wait,arrival_mass=mass,
        tail_probabilities=tails,
        assumption='First-arrival timer, Poisson later arrivals, hard cap')


def recovery_wait_ms(probability, window_ms):
    """Uniform initial window phase followed by independent responsive windows.

    This estimates waiting for an available installed leader/quorum. It does
    not model crossing-window stable-quorum failure or prove protocol liveness.
    """
    _require(type(probability) in (int,float) and math.isfinite(probability)
        and 0 < probability <= 1,'responsive probability in (0,1]')
    _require(_positive(window_ms),'positive finite public availability window')
    return window_ms*(1-probability)*(1/probability-.5)


def _require(value, message):
    if not value:
        raise ProtocolRejected('stage6ad model: ' + message)


def _positive(value):
    return type(value) in (int, float) and math.isfinite(value) and value > 0


def link_ms(case, source, destination, payload_bytes=0):
    p = case['parameters']
    _require(type(payload_bytes) in (int, float) and math.isfinite(payload_bytes) and payload_bytes >= 0,
        'nonnegative finite payload')
    return p['network_base_ms'] + p['network_ms_per_unit'] * math.hypot(
        source['x']-destination['x'], source['y']-destination['y']) + payload_bytes/p['bandwidth_bytes_per_ms']


def _nodes(case, chainplan):
    pool = case['node_pools'][chainplan['chain']][str(chainplan['hub'])]
    by_id = {node['id']: node for node in pool}
    selected = [by_id[identity] for identity in chainplan['members']]
    _require(all(type(node['id']) is str and type(node['domain']) is str
        and _positive(node['cpu_factor']) and all(type(node[k]) in (int,float) and math.isfinite(node[k]) for k in ('x','y'))
        for node in selected), 'finite admitted node metadata')
    return selected


def _parameters(case):
    p = case['parameters']
    for key in ('network_base_ms', 'network_ms_per_unit', 'bandwidth_bytes_per_ms', 'key_record_bytes',
            'checkpoint_record_bytes', 'phase_vote_bytes', 'signature_verify_ms', 'operation_verify_ms',
            'serialization_ms_per_byte', 'retry_timeout_ms', 'resource_weight_ms', 'availability_weight_ms',
            'infeasible_penalty'):
        _require(_positive(p[key]), 'positive finite ' + key)
    for tier in ('local', 'regional', 'global'):
        _require(type(p['batch_limits'][tier]) is int and p['batch_limits'][tier] >= 1, 'positive integer batch limit')
        for key in ('flush_ms', 'order_amplification', 'hub_cpu_budget_ms_per_s'):
            _require(_positive(p[key][tier]), 'positive finite ' + key)
    for tier in ('local', 'regional'):
        _require(type(p['checkpoint_every_blocks'][tier]) is int and p['checkpoint_every_blocks'][tier] >= 1,
            'positive checkpoint block interval')
    _require(_positive(p['utilization_limit']) and p['utilization_limit'] < 1, 'utilization limit strictly below one')
    return p


def _cpu_ms(case, chainplan, batch_size):
    p = case['parameters'];n, q = chainplan['n'], chainplan['q']
    record_bytes = p['key_record_bytes'] if chainplan['tier']=='local' else p['checkpoint_record_bytes']
    payload = batch_size * record_bytes
    # Independent phase checks and full stable-ORDER evidence are explicit
    # work terms; these coefficients do not assert a measured implementation.
    units = (batch_size*p['operation_verify_ms'] + (3*n + 2*q)*p['signature_verify_ms']
        + payload*p['serialization_ms_per_byte'])
    return {node['id']: node['cpu_factor']*units for node in _nodes(case, chainplan)}


def chain_service_ms(case, chainplan, batch_size=None, available_members=None):
    """Normal-path service for one chain order, or None without leader/quorum.

    Queue/flush waits and retry expectation are excluded. A supplied responsive
    subset never reduces the installed q. This primitive does not sign votes.
    """
    p = _parameters(case);tier = chainplan['tier']
    batch_size = p['batch_limits'][tier] if batch_size is None else batch_size
    _require(_positive(batch_size) and batch_size <= p['batch_limits'][tier], 'batch size within configured bound')
    nodes = _nodes(case, chainplan);by_id = {node['id']: node for node in nodes}
    if available_members is None:
        available = set(by_id)
    else:
        _require(isinstance(available_members, (list, tuple, set, frozenset)), 'responsive member identities')
        _require(all(type(identity) is str for identity in available_members)
            and len(available_members)==len(set(available_members)) and set(available_members)<=set(by_id),
            'responsive subset must use distinct installed identities')
        available = set(available_members)
    if chainplan['leader'] not in available or len(available) < chainplan['q']:
        return None
    selected = [node for node in nodes if node['id'] in available]
    leader = by_id[chainplan['leader']];q = chainplan['q']
    cpu = _cpu_ms(case, chainplan, batch_size)
    payload = batch_size*(p['key_record_bytes'] if tier=='local' else p['checkpoint_record_bytes'])
    proposal = sorted(0.25*cpu[n['id']] + (0 if n['id']==leader['id'] else link_ms(case, leader, n, payload))
        for n in selected)[q-1]
    phase = sorted(0.15*cpu[n['id']] + (0 if n['id']==leader['id'] else
        2*link_ms(case, leader, n, p['phase_vote_bytes'])) for n in selected)[q-1]
    stable = sorted(0.25*cpu[n['id']] + (0 if n['id']==leader['id'] else
        link_ms(case, n, leader, payload + q*p['phase_vote_bytes'])) for n in selected)[q-1]
    return proposal + 2*phase + stable + cpu[leader['id']]


def availability_probability(case, chainplan):
    nodes = _nodes(case, chainplan)
    by_id = {node['id']: node for node in nodes}
    leader_probability = by_id[chainplan['leader']]['availability']
    distribution = [1.0]
    for node in nodes:
        probability = node['availability']
        _require(type(probability) in (int,float) and math.isfinite(probability) and 0 < probability <= 1,
            'responsive probability in (0,1]')
        if node['id']==chainplan['leader']:
            continue
        following = [0.0]*(len(distribution)+1)
        for count, mass in enumerate(distribution):
            following[count] += mass*(1-probability)
            following[count+1] += mass*probability
        distribution = following
    return min(1.0, max(0.0, leader_probability*sum(distribution[chainplan['q']-1:])))


def _batch(case, tier, rate, config):
    p = case['parameters']
    if config['timer_aware']:
        return poisson_batch_statistics(rate/1000.,p['flush_ms'][tier],p['batch_limits'][tier])
    return dict(mean_batch_size=max(1.,min(p['batch_limits'][tier],rate*p['flush_ms'][tier]/1000.)),
        mean_record_wait_ms=p['flush_ms'][tier]/2,
        assumption='Historical steady-rate batch and half-timer approximation')


def _checkpoint(case, tier, rate, batch, config):
    p = case['parameters']
    cap = p['checkpoint_every_blocks'][tier]
    if config['timer_aware']:
        return poisson_batch_statistics(rate/batch/1000.,cap*p['flush_ms'][tier],cap)
    return dict(mean_batch_size=float(cap),
        mean_record_wait_ms=(cap-1)*1000.*batch/rate/2,
        assumption='Historical fixed checkpoint interval, no idle export timer')


def _arrival_rates(case, plan, config):
    p = case['parameters']
    local = [0.0]*plan['S']
    for site, shard in zip(case['sites'], plan['site_to_shard']):
        local[shard] += site['rate_per_s']
    local_batch = [_batch(case,'local',rate,config)['mean_batch_size'] for rate in local]
    local_checkpoint = [rate/batch/_checkpoint(case,'local',rate,batch,config)['mean_batch_size']
        for rate,batch in zip(local,local_batch)]
    regional = [0.0]*plan['R']
    for shard, region in enumerate(plan['shard_to_region']):
        regional[region] += local_checkpoint[shard]
    regional_batch = [_batch(case,'regional',rate,config)['mean_batch_size'] for rate in regional]
    upper = [rate/batch/_checkpoint(case,'regional',rate,batch,config)['mean_batch_size']
        for rate,batch in zip(regional,regional_batch)]
    return local, regional, sum(upper)


def evaluate(case, plan, *, config=None):
    config = configuration() if config is None else _config(config)
    penalty = 1000000000.0
    try:
        validate_plan(case, plan);p = _parameters(case);penalty = p['infeasible_penalty']
        if config['recovery_aware']:
            _require(_positive(p.get('availability_window_ms')),'positive prospectively public availability window')
        local_rates, regional_rates, global_rate = _arrival_rates(case, plan, config)
        _require(all(math.isfinite(rate) and rate > 0 for rate in local_rates + regional_rates + [global_rate]),
            'finite positive derived traffic')
        chains = plan['local_chains'] + plan['regional_chains'] + [plan['global_chain']]
        metrics = [];violations=[];by_chain={};hub_cpu={};max_util=0.0
        for chain in chains:
            tier = chain['tier'];index = int(chain['chain'].split('-')[-1])
            rate = local_rates[index] if tier=='local' else regional_rates[index] if tier=='regional' else global_rate
            batch_stats = _batch(case,tier,rate,config)
            batch = batch_stats['mean_batch_size']
            service = chain_service_ms(case, chain, batch)
            probability = availability_probability(case, chain)
            _require(probability > 0 and service is not None, 'no responsive normal-path model')
            recovery = (recovery_wait_ms(probability,p['availability_window_ms'])
                if config['recovery_aware'] else p['retry_timeout_ms']*(1/probability-1))
            expected = service/probability + recovery
            # Queued jobs share an outage: a residual-window latency wait is
            # not fresh server work for every queued order. The recovery-aware
            # capacity/queue closure uses availability-adjusted normal work.
            # Historical retry mode retains its original combined closure.
            capacity_service = service/probability if config['recovery_aware'] else expected
            checkpoint_stats = None if tier == 'global' else _checkpoint(case,tier,rate,batch,config)
            amplification = ((1. if tier == 'global' else 1.+2./checkpoint_stats['mean_batch_size'])
                if config['timer_aware'] else p['order_amplification'][tier])
            orders = rate/batch*amplification
            utilization = orders*capacity_service/1000
            _require(math.isfinite(utilization), 'finite utilization')
            max_util = max(max_util, utilization)
            if utilization >= p['utilization_limit']:
                violations.append(dict(kind='chain_capacity',chain=chain['chain'],utilization=utilization,limit=p['utilization_limit']))
            # Queue time is undefined for overload. A finite diagnostic cap is
            # not a substitute for feasibility; such plans are never valid wins.
            queue = utilization*capacity_service/(2*(1-utilization)) if utilization < 1 else None
            # Checkpoints group APPLICATION blocks, not consecutive consensus
            # service slots. At low input rates their residual interval can be
            # much longer than one order's service. Export orders themselves
            # share the same modeled server/queue. Receipt traffic contributes
            # to order_amplification but is not on upward visibility's path.
            block_interval = 1000*batch/rate
            checkpoint_wait = 0.0 if tier=='global' else checkpoint_stats['mean_record_wait_ms']
            application_wait = None if queue is None else expected+queue+batch_stats['mean_record_wait_ms']
            export_wait = 0.0 if tier=='global' else None if queue is None else expected+queue
            cpu_rate = sum(_cpu_ms(case, chain, batch).values())*orders/probability
            key = (tier,chain['hub']);hub_cpu[key] = hub_cpu.get(key,0.0) + cpu_rate
            row = dict(chain=chain['chain'],tier=tier,hub=chain['hub'],n=chain['n'],q=chain['q'],
                batch_limit=p['batch_limits'][tier],effective_batch_size=batch,flush_ms=p['flush_ms'][tier],
                mean_application_flush_wait_ms=batch_stats['mean_record_wait_ms'],
                mean_checkpoint_batch_blocks=None if checkpoint_stats is None else checkpoint_stats['mean_batch_size'],
                order_amplification=amplification,estimated_recovery_wait_ms=recovery,
                capacity_service_ms=capacity_service,
                capacity_service_includes_recovery_wait=not config['recovery_aware'],
                service_ms=service,expected_service_ms=expected,arrival_rate_per_s=rate,
                order_rate_per_s=orders,availability_probability=probability,utilization=utilization,
                queue_wait_ms=queue,cpu_ms_per_s=cpu_rate,
                application_block_interval_ms=block_interval,checkpoint_residual_wait_ms=checkpoint_wait,
                application_order_wait_ms=application_wait,export_order_wait_ms=export_wait,
                capacity_records_per_s=p['batch_limits'][tier]*1000/capacity_service/amplification)
            metrics.append(row);by_chain[chain['chain']] = row
        hub_rows=[]
        for (tier,hub),cpu in sorted(hub_cpu.items()):
            utilization=cpu/p['hub_cpu_budget_ms_per_s'][tier]
            max_util=max(max_util,utilization)
            hub_rows.append(dict(tier=tier,hub=hub,cpu_ms_per_s=cpu,utilization=utilization))
            if utilization >= p['utilization_limit']:
                violations.append(dict(kind='hub_cpu_capacity',tier=tier,hub=hub,utilization=utilization,limit=p['utilization_limit']))
        components=dict(chain_metrics=metrics,hub_metrics=hub_rows,
            traffic=dict(local_input_rates=local_rates,regional_checkpoint_rates=regional_rates,global_checkpoint_rate=global_rate),
            assumptions=SCOPE,objective_schema=SCHEMA,objective_configuration=config,
            queue_approximation='M/D/1 using application-batch work for APP/EXPORT/RECEIPT orders; recovery-aware capacity uses service/p with residual-window wait added only to path latency; historical retry mode retains its combined service/retry queue closure. Not a multiclass M/G/1 or vacation-queue solution.')
        if violations:
            return dict(feasible=False,score=penalty+1000000*min(max_util,1000000.0),
                metrics=dict(forecast_global_ms=None,resource_units=plan['resource_units'],max_utilization=max_util,
                    availability_probability=None),components=components,violations=violations,scope=SCOPE)
        weighted=0.0;availability=0.0;site_paths=[];total_rate=sum(s['rate_per_s'] for s in case['sites'])
        for site_index,site in enumerate(case['sites']):
            shard=plan['site_to_shard'][site_index];region=plan['shard_to_region'][shard]
            local=plan['local_chains'][shard];regional=plan['regional_chains'][region];global_=plan['global_chain']
            route=[local,regional,global_]
            hubs=[case[r['tier']+'_hubs'][r['hub']] for r in route]
            access=link_ms(case,site,hubs[0],p['key_record_bytes'])
            links=link_ms(case,hubs[0],hubs[1],p['checkpoint_record_bytes']) + link_ms(case,hubs[1],hubs[2],p['checkpoint_record_bytes'])
            application_orders=0.0;checkpoint_waits=0.0;export_orders=0.0;probability=1.0
            for r in route:
                m=by_chain[r['chain']]
                application_orders += m['application_order_wait_ms']
                checkpoint_waits += m['checkpoint_residual_wait_ms']
                export_orders += m['export_order_wait_ms']
                probability *= m['availability_probability']
            value=access+links+application_orders+checkpoint_waits+export_orders
            weighted += site['rate_per_s']*value;availability += site['rate_per_s']*probability
            site_paths.append(dict(site=site['id'],shard=shard,region=region,forecast_global_ms=value,
                access_ms=access,cross_tier_link_ms=links,application_orders_ms=application_orders,
                checkpoint_residual_wait_ms=checkpoint_waits,export_orders_ms=export_orders,
                path_availability_probability=probability))
        forecast=weighted/total_rate;availability/=total_rate
        resource_cost=p['resource_weight_ms']*plan['resource_units']
        old_availability_utility=p['availability_weight_ms']*(1-availability)
        score=forecast+resource_cost
        _require(math.isfinite(score) and score>=0, 'finite objective')
        components.update(site_paths=site_paths,latency_ms=forecast,resource_penalty_ms=resource_cost,
            availability_penalty_ms=0.,historical_availability_utility_ms=old_availability_utility,
            service_objective='Forecast global visibility plus resource penalty; historical separate availability utility excluded')
        return dict(feasible=True,score=score,metrics=dict(forecast_global_ms=forecast,
            resource_units=plan['resource_units'],max_utilization=max_util,availability_probability=availability),
            components=components,violations=[],scope=SCOPE)
    except (ProtocolRejected,KeyError,ValueError,TypeError,IndexError,OverflowError) as exc:
        return dict(feasible=False,score=penalty,metrics={},components={},violations=[dict(kind='invalid_structure_or_model',reason=str(exc))],scope=SCOPE)


def objective(case, vector, *, config=None):
    try:
        plan=decode(case,vector)
    except (ProtocolRejected,KeyError,ValueError,TypeError,IndexError,OverflowError):
        return 1000000000.0
    return evaluate(case,plan,config=config)['score']
