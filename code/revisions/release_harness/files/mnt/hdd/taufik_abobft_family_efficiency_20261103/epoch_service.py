"""Continuous administrative epoch replay for Level 2 architecture experiments.

One event heap and one original cohort survive every transition.  This is not a
certified live migration protocol and changes no BFT quorum or voting rule.
"""
from __future__ import annotations

from collections import deque
from copy import deepcopy
import hashlib
import heapq
import importlib.util
import inspect
import math
import random
from pathlib import Path

from abobft.common import ProtocolRejected, digest
from abobft.stage6ad import architecture, model, simulation

_HANDOVER_PATH = Path('/mnt/hdd/taufik_abobft_confirmatory_20261103/deployment.py')
_spec = importlib.util.spec_from_file_location('_frozen_confirmatory_deployment', _HANDOVER_PATH)
_handover_model = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(_handover_model)
SCHEMA = 'adaptive-families/continuous-administrative-epoch-replay/v1'
SCOPE = (
    'Continuous synthetic Level 2 topology, shard-count and committee-size service experiment. '
    'At an exogenous epoch boundary new ingress buffers; all old APP, EXPORT and receipt '
    'work must drain before measured selector outer wall time and modeled handover are '
    'charged. One original cohort, event heap, absolute responsiveness clock and physical '
    'service primitive persist. Requests serialize. No queue or missed original is reset. '
    'Conservative administrative stop-and-redeploy, not Byzantine-certified live migration, '
    'new voting/quorum rules, physical deployment, caching, MARL or new cryptography. '
    'A failed drain leaves subsequent requests uninstalled and originals censored at cutoff. '
    'Selector telemetry is separate from frozen future arrivals and availability. '
    'Handover retains the prior public synthetic 256-key/site state assumption; no empirical '
    'migration calibration or cumulative state/proof growth is claimed. '
    'Full-duplex ingress/egress serialization uses independent resources, without shared '
    'host CPU or physical-link contention, and normal all-responsive migration control orders.'
)


def _require(condition, message):
    if not condition:
        raise ProtocolRejected('continuous epoch replay: ' + message)


def _finite(value, minimum=0.):
    return type(value) in (int, float) and math.isfinite(value) and value >= minimum


def _physical_projection(case):
    """Telemetry may vary, but must not replace the simulated physical world."""
    return dict(site_count=case['site_count'],
        sites=[{k: v for k, v in r.items() if k != 'rate_per_s'} for r in case['sites']],
        local_hubs=case['local_hubs'], regional_hubs=case['regional_hubs'], global_hubs=case['global_hubs'],
        node_pools={c: {h: [{k: v for k, v in n.items() if k != 'availability'} for n in pool]
            for h, pool in pools.items()} for c, pools in case['node_pools'].items()},
        parameters=case['parameters'], security=case['security'], resource_budget=case['resource_budget'])


def configuration():
    return dict(schema='adaptive-families/continuous-epoch-service-configuration/v1',
        drain='buffer-new-ingress; flush-all-old-APP-and-EXPORT; await-all-old-receipts',
        selection_clock='actual-saved-native-outer-wall-ms',
        handover_configuration=_handover_model.configuration(),
        handover_scope=_handover_model.SCOPE,
        public_snapshot_inventory='fixed legacy keys/site; no cumulative history growth',
        request_order='nondecreasing requested_ms, then declared epoch order',
        selector_future_access=False, handover_source_sha256=hashlib.sha256(_HANDOVER_PATH.read_bytes()).hexdigest(),
        primitive_source_sha256=hashlib.sha256(inspect.getsource(simulation.replay).encode()).hexdigest())


def burst_trace(case, trace, *, boundaries=(0., 3000., 6000., 9000., 12000.),
                compressed_end_fraction=.125, burst_window_fraction=.025):
    """Freeze a monotone, label-blind boundary-burst workload before optimization.

    Each interval's first and final 12.5% are each compressed into its first
    and final 2.5% (75 ms at either end of a 3-second epoch). The middle
    expands monotonically. All boundaries, IDs,
    lifecycle order, positions, owners, pinned sites and physical windows stay
    fixed. The returned issue times become immutable originals of this trace.
    """
    simulation.validate_trace(case, trace)
    boundaries = list(boundaries)
    _require(len(boundaries) >= 2 and boundaries[0] == 0.
        and boundaries[-1] == trace['offered_ms']
        and all(_finite(x) for x in boundaries)
        and all(a < b for a, b in zip(boundaries, boundaries[1:])), 'strict full-cohort burst boundaries')
    _require(_finite(compressed_end_fraction) and _finite(burst_window_fraction)
        and 0 < burst_window_fraction < compressed_end_fraction < .5, 'strict monotone burst fractions')
    result = deepcopy(trace)
    for record in result['records']:
        issued = record['issued_ms']
        if issued == boundaries[-1]:
            continue
        index = next(i for i, (a, b) in enumerate(zip(boundaries, boundaries[1:])) if a <= issued < b)
        a, b = boundaries[index:index+2]
        u = (issued - a) / (b - a)
        mass, width = compressed_end_fraction, burst_window_fraction
        if u < mass:
            v = width*u/mass
        elif u < 1-mass:
            v = width+(1-2*width)*(u-mass)/(1-2*mass)
        else:
            v = 1-width+width*(u-(1-mass))/mass
        record['issued_ms'] = a + (b - a) * v
    result['records'].sort(key=lambda r: (r['issued_ms'], r['operation_id']))
    result['scenario'] = 'epoch-boundary-burst'
    result['burst_generation'] = dict(source_trace_digest=trace['trace_digest'], boundaries_ms=boundaries,
        compressed_end_fraction=compressed_end_fraction, burst_window_fraction=burst_window_fraction,
        ends='symmetric first/last tails in every interval',
        method='strict monotone piecewise-linear timewarp; no operation labels or selector outcomes',
        physical_availability_unchanged=True)
    result.pop('trace_digest')
    result['trace_digest'] = digest(result)
    simulation.validate_trace(case, result)
    return result


def make_trace(case, seed, workload='ordinary', public_cases=None):
    """Freeze a complete independent lifecycle workload and physical windows.

    Optional four public epoch snapshots define an announced synthetic mean
    process, never realized future labels. AD creates complete lifecycles at
    each site's mean rate; a site-wise inverse piecewise-constant rate CDF maps
    all issue times monotonically into the announced 3-second phases. This is
    an explicit synthetic timewarp, not a claim of exact nonstationary Poisson
    lifecycles. A detached RNG draws absolute physical windows against the
    announced responsiveness probabilities; epoch 3 persists to cutoff.
    """
    _require(workload in ('ordinary', 'boundary_burst'), 'known declared workload')
    if public_cases is None:
        trace = simulation.make_trace(case, seed, scenario='baseline')
    else:
        _require(type(public_cases) is list and len(public_cases) == 4,
            'four announced 3-second public snapshots')
        for public in public_cases:
            _require(_physical_projection(public) == _physical_projection(case),
                'public trace snapshots preserve physical world')
            architecture._case_check(public)
        mean_case = deepcopy(case)
        for site in range(case['site_count']):
            mean_case['sites'][site]['rate_per_s'] = math.fsum(
                c['sites'][site]['rate_per_s'] for c in public_cases)/4
        trace = simulation.make_trace(mean_case, seed, scenario='baseline')
        for record in trace['records']:
            rates = [c['sites'][record['site']]['rate_per_s'] for c in public_cases]
            masses = [rate/math.fsum(rates) for rate in rates]
            quantile = record['issued_ms']/trace['offered_ms']
            cumulative = 0.
            for epoch,mass in enumerate(masses):
                if quantile <= cumulative+mass or epoch == 3:
                    record['issued_ms'] = 3000.*(epoch+(quantile-cumulative)/mass)
                    break
                cumulative += mass
        trace['records'].sort(key=lambda r:(r['issued_ms'],r['operation_id']))
        probabilities = []
        for public in public_cases:
            probabilities.append({n['id']: n['availability']
                for pools in public['node_pools'].values() for pool in pools.values() for n in pool})
        _require(all(type(p) in (int,float) and math.isfinite(p) and 0 < p <= 1
            for probability in probabilities for p in probability.values()),
            'announced responsiveness probabilities')
        physical = random.Random(seed ^ 0xAFA11)
        window_ms = trace['availability']['window_ms']
        trace['availability']['unavailable_by_window'] = [
            [identity for identity,p in sorted(probabilities[min(3,int(index*window_ms//3000.))].items())
                if physical.random() > p]
            for index in range(math.ceil(trace['cutoff_ms']/window_ms)+1)]
        trace['case_digest'] = digest(case)
        trace['announced_process_generation'] = dict(public_case_digests=[digest(c) for c in public_cases],
            mean_case_digest=digest(mean_case),epoch_boundaries_ms=[0.,3000.,6000.,9000.,12000.],
            issue_time_method='site-wise inverse announced-rate CDF of complete mean-rate AD lifecycles',
            availability_method='separate RNG seed xor 0xAFA11; absolute 500-ms windows; phase 3 persists',
            realized_trace_visible_to_selector=False)
        trace.pop('trace_digest')
        trace['trace_digest'] = digest(trace)
        simulation.validate_trace(case,trace)
    if workload == 'boundary_burst':
        trace = burst_trace(case, trace)
    return trace


def _cohort_diagnostics(records, horizon, episodes):
    """Descriptive issue-time exposures, never successful-only latency summaries."""
    boundaries = [0.,3000.,6000.,9000.,12000.]
    def cohort(rows):
        return dict(offered=len(rows), tier_summaries={tier: simulation._cohort(rows,tier,horizon)
            for tier in ('local','regional','global')},
            revocations=simulation._cohort([r for r in rows if r['kind']=='revoke'],'global',horizon))
    epochs = [dict(epoch=i,start_ms=a,end_ms=b,**cohort([r for r in records
        if a <= r['issued_ms'] < b or (i == 3 and r['issued_ms'] == b)]))
        for i,(a,b) in enumerate(zip(boundaries,boundaries[1:]))]
    def exposed(record, phase):
        t = record['issued_ms']
        for e in episodes:
            if e.get('started_ms') is None or e.get('noop'):
                continue
            if phase == 'drain':
                a,b = e['started_ms'],e.get('drain_finished_ms',e.get('cutoff_ms',22000.))
            else:
                if 'drain_finished_ms' not in e:
                    continue
                a,b = e['drain_finished_ms'],e.get('installed_ms',min(e['ready_ms'],22000.))
            if a <= t < b:
                return True
        return False
    return dict(by_issue_epoch=epochs,
        startup_first_second=cohort([r for r in records if r['issued_ms'] < 1000.]),
        post_startup=cohort([r for r in records if r['issued_ms'] >= 1000.]),
        issue_exposure=dict(during_drain=cohort([r for r in records if exposed(r,'drain')]),
            during_selection_and_handover=cohort([r for r in records if exposed(r,'pause')]),
            within_150ms_before_boundaries=cohort([r for r in records
                if any(0 <= b-r['issued_ms'] <= 150. for b in boundaries[1:-1])]),
            within_150ms_after_boundaries=cohort([r for r in records
                if any(0 <= r['issued_ms']-b <= 150. for b in boundaries[:-1])])),
        scope='Descriptive all-original issue-time subcohorts; not independent case replications.')


def _decisions(case, initial_plan, trace, decisions):
    _require(type(decisions) is list, 'declared ordered decisions')
    normalized = []
    previous = -1.
    for index, row in enumerate(decisions):
        _require(type(row) is dict and set(row) <= {'epoch', 'requested_ms', 'plan', 'selection_wall_ms', 'case', 'decision_metadata'}
            and {'epoch', 'requested_ms', 'plan', 'selection_wall_ms'} <= set(row), 'decision schema')
        _require(type(row['epoch']) is int and row['epoch'] == index, 'consecutive declared epoch identifiers')
        _require(_finite(row['requested_ms']) and previous <= row['requested_ms'] <= trace['offered_ms'],
            'nondecreasing epoch requests in offered interval')
        _require(_finite(row['selection_wall_ms']), 'nonnegative measured selector outer wall')
        public = row.get('case', case)
        _require(_physical_projection(public) == _physical_projection(case), 'public snapshots preserve physical world')
        architecture.validate_plan(public, row['plan'])
        architecture.validate_plan(case, row['plan'])
        normalized.append(dict(deepcopy(row), case=deepcopy(public)))
        previous = row['requested_ms']
    return normalized


def replay(case, initial_plan, trace, decisions, *, handover_scale=1.):
    """Replay complete original lifecycles through serialized administrative epochs.

    Decision rows: {epoch: 0..K-1, requested_ms, plan, selection_wall_ms,
    case?: public telemetry snapshot, decision_metadata?: saved neutral metadata}.
    The root scheduler must have saved these choices before reading this trace.
    Selection and transition forecasts are never recomputed as optimizer calls.
    """
    architecture.validate_plan(case, initial_plan)
    simulation.validate_trace(case, trace)
    _require(_finite(handover_scale, 1e-300), 'positive finite handover scale')
    decisions = _decisions(case, initial_plan, trace, decisions)
    p = case['parameters']
    cutoff, horizon = trace['cutoff_ms'], trace['horizon_ms']
    records = [dict(deepcopy(r), local_ms=None, regional_ms=None, global_ms=None) for r in trace['records']]
    by_id = {r['operation_id']: r for r in records}
    active_plan = deepcopy(initial_plan)
    plans, parents, states = {}, {}, {}
    generation = 0
    heap, serial, event_count, network_inflight = [], 0, 0, 0
    mode, current_episode = 'serving', None
    pending_requests, buffered = deque(), deque()
    episodes, history = [], []
    windows = [set(w) for w in trace['availability']['unavailable_by_window']]
    window_ms = trace['availability']['window_ms']

    def initialize(plan):
        nonlocal plans, parents, states
        chains = plan['local_chains'] + plan['regional_chains'] + [plan['global_chain']]
        plans = {c['chain']: c for c in chains}
        parents = {c['chain']: plan['regional_chains'][plan['shard_to_region'][i]]['chain']
            for i, c in enumerate(plan['local_chains'])}
        parents.update({c['chain']: plan['global_chain']['chain'] for c in plan['regional_chains']})
        states = {c['chain']: dict(pending=deque(), ready=deque(), busy=False,
            app_token=0, export_token=0, export_ids=[], app_blocks=0, next_checkpoint=0,
            debt={}, completed=dict(APP=0, EXPORT=0, RECEIPT=0), normal_service_ms=0.,
            recovery_wait_ms=0., blocked_jobs=0) for c in chains}

    def push(time_ms, kind, chain=None, value=None, *, gen=None):
        nonlocal serial, network_inflight
        if time_ms > cutoff:
            return False
        serial += 1
        heapq.heappush(heap, (time_ms, serial, kind, chain, value, generation if gen is None else gen))
        if kind in ('arrival', 'receipt'):
            network_inflight += 1
        return True

    def hub(chain):
        c = plans[chain]
        return case[c['tier'] + '_hubs'][c['hub']]

    def link(source, destination):
        return model.link_ms(case, hub(source), hub(destination), p['checkpoint_record_bytes'])

    def service_finish(chain, job, now):
        # Same declared primitive/stability algorithm as frozen static replay.
        c = plans[chain]
        start = now
        size = len(job['items']) if job['kind'] == 'APP' else 1
        while start < cutoff:
            first = min(int(start // window_ms), len(windows) - 1)
            responsive = set(c['members']) - windows[first]
            duration = model.chain_service_ms(case, c, size, sorted(responsive))
            if duration is not None:
                for _ in range(4):
                    last = min(int((start + duration) // window_ms), len(windows) - 1)
                    stable = set(c['members'])
                    for index in range(first, last + 1):
                        stable.difference_update(windows[index])
                    following = model.chain_service_ms(case, c, size, sorted(stable))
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
        return None, 0., cutoff - now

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
        if len(state['pending']) >= limit or mode == 'draining':
            flush_app(chain, now)
        elif first:
            state['app_token'] += 1
            push(now + p['flush_ms'][plans[chain]['tier']], 'app_flush', chain, state['app_token'])

    def flush_export(chain, now):
        state = states[chain]
        if state['export_ids']:
            checkpoint = f'g{generation}/{chain}/checkpoint-{state["next_checkpoint"]:06d}'
            state['next_checkpoint'] += 1
            ids = state['export_ids']
            state['export_ids'] = []
            state['app_blocks'] = 0
            state['debt'][checkpoint] = ids
            queue_job(chain, dict(kind='EXPORT', ids=ids, checkpoint=checkpoint), now)
        state['export_token'] += 1

    def route_record(record, now):
        chain = active_plan['local_chains'][active_plan['site_to_shard'][record['site']]]['chain']
        record['source_chain'] = chain
        record['source_generation'] = generation
        delay = model.link_ms(case, dict(x=record['position'][0], y=record['position'][1]), hub(chain), p['key_record_bytes'])
        push(now + delay, 'arrival', chain, dict(ids=[record['operation_id']], source=None, checkpoint=None))

    def chain_snapshot():
        return [dict(generation=generation, chain=chain, tier=plans[chain]['tier'], completed=deepcopy(s['completed']),
            queued_jobs=len(s['ready']), blocked_jobs=s['blocked_jobs'], pending_app_packets=len(s['pending']),
            unexported_originals=len(s['export_ids']), unreceipted_checkpoints=len(s['debt']),
            normal_service_ms=s['normal_service_ms'], recovery_wait_ms=s['recovery_wait_ms'])
            for chain, s in states.items()]

    def drained():
        return network_inflight == 0 and all(not s['busy'] and not s['ready'] and not s['pending']
            and not s['export_ids'] and not s['debt'] for s in states.values())

    def maybe_complete_drain(now):
        nonlocal mode
        if mode != 'draining' or not drained():
            return
        row = decisions[current_episode['epoch']]
        transition = _handover_model.handover(row['case'], active_plan, row['plan'])
        current_episode.update(drain_finished_ms=now, drain_ms=now-current_episode['started_ms'],
            handover=transition, modeled_handover_ms=transition['duration_ms'],
            charged_handover_ms=handover_scale*transition['duration_ms'],
            administrative_pause_ms=row['selection_wall_ms']+handover_scale*transition['duration_ms'],
            ready_ms=now+row['selection_wall_ms']+handover_scale*transition['duration_ms'],
            drain_completed=True, pending_network_at_drain=network_inflight,
            previous_chain_stats=chain_snapshot())
        mode = 'paused'
        push(current_episode['ready_ms'], 'install', value=row['epoch'], gen=-1)

    def begin_request(now):
        nonlocal mode, current_episode
        if mode != 'serving' or not pending_requests:
            return
        index = pending_requests.popleft()
        row = decisions[index]
        current_episode = dict(epoch=index, requested_ms=row['requested_ms'], started_ms=now,
            request_queue_ms=now-row['requested_ms'], selection_wall_ms=row['selection_wall_ms'],
            source_plan_digest=digest(active_plan), proposed_plan_digest=digest(row['plan']),
            public_case_digest=digest(row['case']), started_generation=generation,
            drain_completed=False, installed=False, buffered_at_start=len(buffered))
        episodes.append(current_episode)
        if active_plan == row['plan'] and row['selection_wall_ms'] == 0:
            # Cost-free unchanged decisions have no scientific reason to disturb batching.
            current_episode.update(noop=True, drain_completed=True, drain_finished_ms=now, drain_ms=0.,
                modeled_handover_ms=0., charged_handover_ms=0., administrative_pause_ms=0., ready_ms=now,
                installed=True, installed_ms=now, completed_generation=generation, buffered_at_install=len(buffered))
            current_episode = None
            begin_request(now)
            return
        current_episode['noop'] = False
        mode = 'draining'
        for chain in list(states):
            flush_app(chain, now)
            flush_export(chain, now)
        maybe_complete_drain(now)

    initialize(active_plan)
    # Boundary events precede equal-time ingress, a policy declared independently of method.
    for row in decisions:
        push(row['requested_ms'], 'epoch_request', value=row['epoch'], gen=-1)
    for record in records:
        push(record['issued_ms'], 'ingress', value=record['operation_id'], gen=-1)
    while heap:
        now, _, event, chain, value, event_generation = heapq.heappop(heap)
        event_count += 1
        if event in ('arrival', 'receipt'):
            network_inflight -= 1
        if event == 'epoch_request':
            pending_requests.append(value)
            begin_request(now)
            continue
        if event == 'ingress':
            if mode == 'serving':
                route_record(by_id[value], now)
            else:
                buffered.append(value)
            continue
        if event == 'install':
            _require(mode == 'paused' and current_episode['epoch'] == value and drained(), 'install only after completed old drain')
            history.extend(chain_snapshot())
            active_plan = deepcopy(decisions[value]['plan'])
            generation += 1
            initialize(active_plan)
            current_episode.update(installed=True, installed_ms=now, completed_generation=generation,
                buffered_at_install=len(buffered), total_boundary_delay_ms=now-current_episode['requested_ms'])
            current_episode = None
            mode = 'serving'
            # Queued requests are processed in declaration order before releasing ingress.
            if pending_requests:
                begin_request(now)
            if mode == 'serving':
                while buffered:
                    route_record(by_id[buffered.popleft()], now)
            continue
        if event_generation != generation:
            # Old sparse flush timers may outlive a fully drained topology. They
            # cannot act on a reused chain name or token in the new generation.
            _require(event in ('app_flush', 'export_flush'), 'only drained stale timers may survive install')
            continue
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
                    _require(by_id[identity][tier+'_ms'] is None, 'each original finalized once per tier across all epochs')
                    by_id[identity][tier+'_ms'] = now
                for packet in value['items']:
                    if packet['source'] is not None:
                        push(now+link(chain, packet['source']), 'receipt', packet['source'], packet['checkpoint'])
                if chain in parents:
                    first = not state['export_ids']
                    state['export_ids'].extend(ids)
                    state['app_blocks'] += 1
                    if mode == 'draining' or state['app_blocks'] >= p['checkpoint_every_blocks'][tier]:
                        flush_export(chain, now)
                    elif first:
                        state['export_token'] += 1
                        push(now+p['checkpoint_every_blocks'][tier]*p['flush_ms'][tier],
                            'export_flush', chain, state['export_token'])
            elif kind == 'EXPORT':
                parent = parents[chain]
                push(now+link(chain,parent), 'arrival', parent,
                    dict(ids=value['ids'],source=chain,checkpoint=value['checkpoint']))
            elif kind == 'RECEIPT':
                _require(value['checkpoint'] in state['debt'], 'receipt matches surviving original checkpoint debt')
                del state['debt'][value['checkpoint']]
            dispatch(chain, now)
        else:
            raise ProtocolRejected('continuous epoch replay: unknown event')
        maybe_complete_drain(now)
    history.extend(chain_snapshot())
    if current_episode is not None:
        current_episode.update(failure='drain incomplete at cutoff' if mode == 'draining' else 'administrative pause exceeds cutoff',
            cutoff_ms=cutoff, buffered_at_cutoff=len(buffered), outstanding_network_at_cutoff=network_inflight,
            final_chain_stats=chain_snapshot())
    requested_indices = {e['epoch'] for e in episodes}
    for index in pending_requests:
        _require(index not in requested_indices, 'each queued request starts once at most')
        episodes.append(dict(epoch=index, requested_ms=decisions[index]['requested_ms'], installed=False,
            drain_completed=False, failure='earlier request incomplete at cutoff', started_ms=None, cutoff_ms=cutoff))
    summaries = {tier: simulation._cohort(records,tier,horizon) for tier in ('local','regional','global')}
    revocations = [r for r in records if r['kind']=='revoke']
    rev = simulation._cohort(revocations,'global',horizon)
    for record in records:
        delay = None if record['global_ms'] is None else record['global_ms']-record['issued_ms']
        record['global_H8_ms'] = horizon if delay is None else min(horizon,max(0.,delay))
        record['global_timely'] = delay is not None and delay <= horizon
    for source, observed in zip(trace['records'],records):
        _require(all(observed[k] == v for k,v in source.items()), 'all immutable original record fields preserved')
    metrics = dict(offered=len(records), global_observed=summaries['global']['observed'],
        global_timely=summaries['global']['timely'], global_H8_ms=summaries['global']['H8_ms'],
        global_p95_ms=summaries['global']['p95_ms'], revocations_offered=len(revocations),
        revocations_observed=rev['observed'],revocations_timely=rev['timely'],revocation_H8_ms=rev['H8_ms'],
        local_H8_ms=summaries['local']['H8_ms'],regional_H8_ms=summaries['regional']['H8_ms'],
        global_completion_fraction=summaries['global']['observed']/len(records) if records else None,
        resource_units=active_plan['resource_units'],S=active_plan['S'],R=active_plan['R'],
        transition_requests=len(decisions),installed_requests=sum(e['installed'] for e in episodes),
        changed_installs=sum(e['installed'] and not e.get('noop',False) and e['source_plan_digest']!=e['proposed_plan_digest'] for e in episodes),
        measured_selection_wall_ms=math.fsum(r['selection_wall_ms'] for r in decisions),
        modeled_handover_ms=math.fsum(e.get('modeled_handover_ms',0.) for e in episodes),
        charged_handover_ms=math.fsum(e.get('charged_handover_ms',0.) for e in episodes),
        drain_ms=math.fsum(e.get('drain_ms',cutoff-e['started_ms'] if e['started_ms'] is not None else 0.) for e in episodes),
        buffered_originals_at_cutoff=len(buffered))
    return dict(schema=SCHEMA,case_digest=digest(case),initial_architecture_digest=digest(initial_plan),
        final_architecture_digest=digest(active_plan),trace_digest=trace['trace_digest'],decision_digest=digest(decisions),
        horizon_ms=horizon,cutoff_ms=cutoff,metrics=metrics,tier_summaries=summaries,records=records,
        chain_stats=history,event_count=event_count,transition_episodes=episodes,scope=SCOPE,
        cohort_diagnostics=_cohort_diagnostics(records,horizon,episodes),
        deployment=dict(configuration=configuration(),handover_scale=float(handover_scale),
            original_issue_times_preserved=True,absolute_availability_windows_preserved=True,
            one_continuous_event_heap=True,no_originals_dropped=True,selector_objective_calls=0,
            drain_control='administrative; no new Byzantine-certified reconfiguration protocol'))
