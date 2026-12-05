"""Frozen future-workload replay of static Level-2 deployment plans.

This is a discrete-event engineering model, not a running BFT network. It shares
the declared synthetic normal-path service primitive with the forecast, but
not its steady-state queue formula or future arrivals. APP, EXPORT and receipt
orders share a serialized chain server. Receipts never establish key finality.
"""
from __future__ import annotations

from collections import deque
from copy import deepcopy
import heapq
import math
import random

from abobft.common import ProtocolRejected, digest
from .architecture import validate_plan
from .model import chain_service_ms, link_ms

SCOPE = (
    'Synthetic static-deployment discrete-event replay, not measured BFT throughput: '
    'shared uncalibrated normal-path service primitive; independent frozen future '
    'arrivals and responsive-node windows; fixed-leader recovery waits, no executed '
    'view changes, signatures, certificate verification or Byzantine attack proof. '
    'Reliable links and bounded abstract delta-checkpoint packets exclude cumulative '
    'history/proof growth. APP/EXPORT/receipt orders share each chain server; '
    'shared-hub CPU is a forecast admission constraint, not an executed OS scheduler. '
    'Physical mobility preserves pinned owner-to-shard routing. No live resizing, '
    'migration, caching, MARL or new cryptography. Search CPU is reported separately '
    'and is not added to deployment service latency.'
)


def _require(condition, message):
    if not condition:
        raise ProtocolRejected('stage6ad replay: ' + message)


def _number(value):
    return type(value) in (int, float) and math.isfinite(value)


def _body(value, key):
    return {k: v for k, v in value.items() if k != key}


def make_trace(case, seed, scenario='baseline'):
    """Pre-realize all arrivals and physical availability before any search.

    The caller must keep this object outside the public optimizer case. Each
    owner has a register/rotate/revoke lifecycle within the offered interval.
    Stress traces are additional replays, not independent case replications.
    """
    _require(type(seed) is int, 'integer trace seed')
    _require(scenario in ('baseline', 'burst', 'mobility'), 'known scenario')
    rng = random.Random(seed)
    offered_ms, cutoff_ms, horizon_ms = 12000.0, 22000.0, 8000.0
    records = []
    for site_index, site in enumerate(case['sites']):
        rate = site['rate_per_s'] / 3.0 / 1000.0
        time_ms = 0.0
        owner_index = 0
        # Thinning realizes a piecewise intensity without a discontinuity bias.
        max_multiplier = 1.8 if scenario == 'burst' else 1.0
        while True:
            time_ms += rng.expovariate(rate * max_multiplier)
            if time_ms >= offered_ms:
                break
            multiplier = 1.8 if scenario == 'burst' and time_ms >= 6000 else 1.0
            if rng.random() > multiplier / max_multiplier:
                continue
            rotation = time_ms + rng.uniform(600, 1000)
            revocation = rotation + rng.uniform(600, 1000)
            if revocation > offered_ms:
                continue
            owner = f'site-{site_index:02d}/owner-{owner_index:05d}'
            owner_index += 1
            for version, (kind, issued) in enumerate((('register', time_ms),
                    ('rotate', rotation), ('revoke', revocation)), 1):
                position = [site['x'], site['y']]
                if (scenario == 'mobility' or case['profile'] == 'mobile') and issued >= 6000:
                    position = [min(100.0, max(0.0, position[0] + rng.uniform(-35, 35))),
                        min(100.0, max(0.0, position[1] + rng.uniform(-35, 35)))]
                records.append(dict(operation_id=f'{owner}/{version}', owner_id=owner,
                    site=site_index, kind=kind, version=version,
                    issued_ms=issued, position=position))
    records.sort(key=lambda row: (row['issued_ms'], row['operation_id']))
    # This is a frozen physical-world trace, not a fitness or key-record cache.
    nodes = {}
    for pools in case['node_pools'].values():
        for pool in pools.values():
            for node in pool:
                nodes[node['id']] = node['availability']
    window_ms = 500.0
    unavailable = []
    physical = random.Random(seed ^ 0x6AD0A11)
    for window in range(math.ceil(cutoff_ms / window_ms) + 1):
        down = []
        for identity, probability in sorted(nodes.items()):
            adjusted = probability
            if scenario == 'mobility' and window * window_ms >= 6000:
                adjusted = max(0.0, probability - 0.06)
            if physical.random() > adjusted:
                down.append(identity)
        unavailable.append(down)
    trace = dict(schema='stage6ad/frozen-future-trace/v1', seed=seed,
        scenario=scenario, case_digest=digest(case), offered_ms=offered_ms,
        cutoff_ms=cutoff_ms, horizon_ms=horizon_ms, records=records,
        availability=dict(window_ms=window_ms, unavailable_by_window=unavailable,
            assumption='Independent responsiveness, not Byzantine honesty; fixed leader waits for recovery.'))
    trace['trace_digest'] = digest(trace)
    return trace


def validate_trace(case, trace):
    _require(trace.get('schema') == 'stage6ad/frozen-future-trace/v1', 'trace schema')
    _require(trace.get('case_digest') == digest(case), 'public case binding')
    _require(trace.get('trace_digest') == digest(_body(trace, 'trace_digest')), 'trace digest')
    for key in ('offered_ms', 'cutoff_ms', 'horizon_ms'):
        _require(_number(trace[key]) and trace[key] > 0, 'positive finite ' + key)
    _require(trace['cutoff_ms'] >= trace['offered_ms'] + trace['horizon_ms'], 'mature complete cohort')
    seen = set()
    owners = {}
    for row in trace['records']:
        _require(type(row['operation_id']) is str and row['operation_id'] not in seen, 'unique original operation')
        seen.add(row['operation_id'])
        _require(type(row['site']) is int and 0 <= row['site'] < case['site_count'], 'pinned source site')
        _require(_number(row['issued_ms']) and 0 <= row['issued_ms'] <= trace['offered_ms'], 'offered issue time')
        _require(len(row['position']) == 2 and all(_number(v) for v in row['position']), 'finite physical position')
        _require(row['kind'] in ('register', 'rotate', 'revoke') and type(row['version']) is int, 'lifecycle operation')
        owners.setdefault(row['owner_id'], []).append(row)
    for rows in owners.values():
        rows.sort(key=lambda row: row['version'])
        _require([r['kind'] for r in rows] == ['register', 'rotate', 'revoke']
            and [r['version'] for r in rows] == [1, 2, 3]
            and len({r['site'] for r in rows}) == 1
            and rows[0]['issued_ms'] < rows[1]['issued_ms'] < rows[2]['issued_ms'], 'complete pinned lifecycle')
    availability = trace['availability']
    _require(_number(availability['window_ms']) and availability['window_ms'] > 0, 'availability window')
    windows = availability['unavailable_by_window']
    _require(len(windows) >= math.ceil(trace['cutoff_ms'] / availability['window_ms']), 'availability covers cutoff')
    known = {n['id'] for pools in case['node_pools'].values() for pool in pools.values() for n in pool}
    _require(all(isinstance(w, list) and len(w) == len(set(w)) and set(w) <= known for w in windows), 'physical node schedule')


def _cohort(records, tier, horizon):
    count = len(records)
    delays = [None if r[tier + '_ms'] is None else r[tier + '_ms'] - r['issued_ms'] for r in records]
    observed = sum(d is not None for d in delays)
    clipped = [horizon if d is None else min(horizon, max(0.0, d)) for d in delays]
    return dict(offered=count, observed=observed,
        timely=sum(d is not None and d <= horizon for d in delays),
        H8_ms=sum(clipped) / count if count else None,
        # Conservative identification: do not calculate successful-only p95.
        p95_ms=sorted(delays)[math.ceil(0.95 * count) - 1] if count and observed == count else None)


def replay(case, plan, trace):
    """Replay a static plan, retaining all originals and right-censored misses."""
    validate_plan(case, plan)
    validate_trace(case, trace)
    p = case['parameters']
    cutoff, horizon = trace['cutoff_ms'], trace['horizon_ms']
    records = [dict(deepcopy(r), local_ms=None, regional_ms=None, global_ms=None)
        for r in trace['records']]
    by_id = {r['operation_id']: r for r in records}
    chains = plan['local_chains'] + plan['regional_chains'] + [plan['global_chain']]
    plans = {c['chain']: c for c in chains}
    parents = {c['chain']: plan['regional_chains'][plan['shard_to_region'][i]]['chain']
        for i, c in enumerate(plan['local_chains'])}
    parents.update({c['chain']: plan['global_chain']['chain'] for c in plan['regional_chains']})
    states = {c['chain']: dict(pending=deque(), ready=deque(), busy=False,
        app_token=0, export_token=0, export_ids=[], app_blocks=0, next_checkpoint=0,
        debt={}, completed=dict(APP=0, EXPORT=0, RECEIPT=0),
        normal_service_ms=0.0, recovery_wait_ms=0.0, blocked_jobs=0)
        for c in chains}
    heap = []
    serial = 0
    event_count = 0
    windows = [set(w) for w in trace['availability']['unavailable_by_window']]
    window_ms = trace['availability']['window_ms']

    def push(time_ms, kind, chain, value=None):
        nonlocal serial
        if time_ms <= cutoff:
            serial += 1
            heapq.heappush(heap, (time_ms, serial, kind, chain, value))

    def hub(chain):
        c = plans[chain]
        return case[c['tier'] + '_hubs'][c['hub']]

    def link(source, destination):
        return link_ms(case, hub(source), hub(destination), p['checkpoint_record_bytes'])

    def service_finish(chain, job, now):
        c = plans[chain]
        start = now
        size = len(job['items']) if job['kind'] == 'APP' else 1
        while start < cutoff:
            first = min(int(start // window_ms), len(windows) - 1)
            responsive = set(c['members']) - windows[first]
            duration = chain_service_ms(case, c, size, sorted(responsive))
            if duration is not None:
                # The same responsive quorum/leader must survive the service.
                for _ in range(4):
                    last = min(int((start + duration) // window_ms), len(windows) - 1)
                    stable = set(c['members'])
                    for index in range(first, last + 1):
                        stable.difference_update(windows[index])
                    following = chain_service_ms(case, c, size, sorted(stable))
                    if following is None:
                        duration = None
                        break
                    if following <= duration + 1e-9:
                        duration = following
                        break
                    duration = following
                else:
                    duration = None
                if duration is not None and start + duration <= cutoff:
                    return start + duration, duration, start - now
            start = (first + 1) * window_ms
        return None, 0.0, cutoff - now

    def dispatch(chain, now):
        state = states[chain]
        if state['busy'] or not state['ready']:
            return
        job = state['ready'].popleft()
        state['busy'] = True
        finish, service, wait = service_finish(chain, job, now)
        state['normal_service_ms'] += service
        state['recovery_wait_ms'] += wait
        if finish is None:
            state['blocked_jobs'] += 1
        else:
            push(finish, 'finish', chain, job)

    def queue_job(chain, job, now):
        states[chain]['ready'].append(job)
        dispatch(chain, now)

    def flush_app(chain, now):
        state = states[chain]
        size = p['batch_limits'][plans[chain]['tier']]
        while state['pending']:
            items = [state['pending'].popleft() for _ in range(min(size, len(state['pending'])))]
            queue_job(chain, dict(kind='APP', items=items), now)
        state['app_token'] += 1

    def arrival(chain, packet, now):
        state = states[chain]
        first = not state['pending']
        state['pending'].append(packet)
        limit = p['batch_limits'][plans[chain]['tier']]
        if len(state['pending']) >= limit:
            flush_app(chain, now)
        elif first:
            state['app_token'] += 1
            push(now + p['flush_ms'][plans[chain]['tier']], 'app_flush', chain, state['app_token'])

    def flush_export(chain, now):
        state = states[chain]
        if state['export_ids']:
            checkpoint = f'{chain}/checkpoint-{state["next_checkpoint"]:06d}'
            state['next_checkpoint'] += 1
            ids = state['export_ids']
            state['export_ids'] = []
            state['app_blocks'] = 0
            state['debt'][checkpoint] = ids
            queue_job(chain, dict(kind='EXPORT', ids=ids, checkpoint=checkpoint), now)
        state['export_token'] += 1

    for r in records:
        chain = plan['local_chains'][plan['site_to_shard'][r['site']]]['chain']
        r['source_chain'] = chain
        delay = link_ms(case, dict(x=r['position'][0], y=r['position'][1]), hub(chain), p['key_record_bytes'])
        push(r['issued_ms'] + delay, 'arrival', chain, dict(ids=[r['operation_id']], source=None, checkpoint=None))
    while heap:
        now, _, event, chain, value = heapq.heappop(heap)
        event_count += 1
        state = states[chain]
        if event == 'arrival':
            arrival(chain, value, now)
        elif event == 'app_flush':
            if value == state['app_token']:
                flush_app(chain, now)
        elif event == 'export_flush':
            if value == state['export_token']:
                flush_export(chain, now)
        elif event == 'receipt':
            queue_job(chain, dict(kind='RECEIPT', checkpoint=value), now)
        elif event == 'finish':
            state['busy'] = False
            kind = value['kind']
            state['completed'][kind] += 1
            if kind == 'APP':
                ids = [identity for packet in value['items'] for identity in packet['ids']]
                tier = plans[chain]['tier']
                for identity in ids:
                    _require(by_id[identity][tier + '_ms'] is None, 'original finalized once per tier')
                    by_id[identity][tier + '_ms'] = now
                for packet in value['items']:
                    if packet['source'] is not None:
                        push(now + link(chain, packet['source']), 'receipt', packet['source'], packet['checkpoint'])
                if chain in parents:
                    first = not state['export_ids']
                    state['export_ids'].extend(ids)
                    state['app_blocks'] += 1
                    if state['app_blocks'] >= p['checkpoint_every_blocks'][tier]:
                        flush_export(chain, now)
                    elif first:
                        state['export_token'] += 1
                        # Bounded idle export, so sparse tail lifecycles progress.
                        push(now + p['checkpoint_every_blocks'][tier] * p['flush_ms'][tier],
                            'export_flush', chain, state['export_token'])
            elif kind == 'EXPORT':
                parent = parents[chain]
                packet = dict(ids=value['ids'], source=chain, checkpoint=value['checkpoint'])
                push(now + link(chain, parent), 'arrival', parent, packet)
            elif kind == 'RECEIPT':
                _require(value['checkpoint'] in state['debt'], 'receipt corresponds to exported checkpoint')
                del state['debt'][value['checkpoint']]
            dispatch(chain, now)
        else:
            raise ProtocolRejected('stage6ad replay: unknown event')
    summaries = {tier: _cohort(records, tier, horizon) for tier in ('local', 'regional', 'global')}
    revocations = [r for r in records if r['kind'] == 'revoke']
    rev = _cohort(revocations, 'global', horizon)
    for r in records:
        delay = None if r['global_ms'] is None else r['global_ms'] - r['issued_ms']
        r['global_H8_ms'] = horizon if delay is None else min(horizon, max(0.0, delay))
        r['global_timely'] = delay is not None and delay <= horizon
    metrics = dict(offered=len(records), global_observed=summaries['global']['observed'],
        global_timely=summaries['global']['timely'], global_H8_ms=summaries['global']['H8_ms'],
        global_p95_ms=summaries['global']['p95_ms'], revocations_offered=len(revocations),
        revocations_observed=rev['observed'], revocations_timely=rev['timely'],
        revocation_H8_ms=rev['H8_ms'], local_H8_ms=summaries['local']['H8_ms'],
        regional_H8_ms=summaries['regional']['H8_ms'],
        global_completion_fraction=summaries['global']['observed']/len(records) if records else None,
        resource_units=plan['resource_units'], S=plan['S'], R=plan['R'])
    chain_stats = []
    for chain, state in states.items():
        chain_stats.append(dict(chain=chain, tier=plans[chain]['tier'], completed=state['completed'],
            queued_jobs=len(state['ready']), blocked_jobs=state['blocked_jobs'],
            pending_app_packets=len(state['pending']), unexported_originals=len(state['export_ids']),
            unreceipted_checkpoints=len(state['debt']), normal_service_ms=state['normal_service_ms'],
            recovery_wait_ms=state['recovery_wait_ms']))
    return dict(schema='stage6ad/future-replay/v1', case_digest=digest(case),
        architecture_digest=digest(plan), trace_digest=trace['trace_digest'],
        horizon_ms=horizon, cutoff_ms=cutoff, metrics=metrics, tier_summaries=summaries,
        records=records, chain_stats=chain_stats, event_count=event_count, scope=SCOPE)
