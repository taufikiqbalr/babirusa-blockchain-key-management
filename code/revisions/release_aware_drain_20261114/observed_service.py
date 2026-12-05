"""Causal release-state observer over the unchanged E service chronology.

Only a whitelisted processed-event observation reaches the controller. The
physical replay privately retains its frozen future trace; its oracle-derived
service/wait diagnostics are never online telemetry. No BFT rule is changed.
The added release state contains packet counts, queue order and already-sent
public network delays, never original IDs or physical finish predictions.
"""
from collections import Counter, deque
from copy import deepcopy
import heapq
import math
import time

from abobft.common import ProtocolRejected, digest
from abobft.stage6ad import architecture, model, simulation
import epoch_service as frozen

SCHEMA = 'level2/causal-online-administrative-service/v1'
OBSERVATION_SCHEMA = 'level2/processed-event-observation/v1'
RELEASE_SCHEMA = 'level2/causal-release-state/v1'
KINDS = ('APP', 'EXPORT', 'RECEIPT')
SCOPE = ('Synthetic Level 2 online architecture control; unchanged BFT service primitive and quorum floors. '
    'Measured callback selection buffers new ingress while already admitted work continues. Retention does not '
    'force flush or change generation; a switch then drains old work before modeled administrative handover. '
    'Actual installed architecture warm-starts the next callback. No future trace, scheduled physical finish '
    'times or oracle-derived service/wait counters enter controller observations. No empirical deployment, '
    'certified live migration, new consensus protocol, caching, MARL or new cryptography is claimed.')


def _require(value, message):
    if not value:
        raise ProtocolRejected('online epoch service: ' + message)


def _finite(value):
    return type(value) in (int, float) and math.isfinite(value) and value >= 0


def _requests(case, trace, requests):
    _require(type(requests) is list, 'ordered request list')
    previous, result = -1., []
    for i, row in enumerate(requests):
        _require(type(row) is dict and set(row) == {'epoch', 'requested_ms', 'public_case', 'next_boundary_ms'},
            'exact public request schema')
        _require(type(row['epoch']) is int and row['epoch'] == i, 'consecutive request epochs')
        _require(_finite(row['requested_ms']) and previous <= row['requested_ms'] < trace['offered_ms'],
            'ordered requests before offered end')
        _require(_finite(row['next_boundary_ms']) and row['requested_ms'] < row['next_boundary_ms'] <= trace['offered_ms'],
            'declared following boundary within offered interval')
        public = row['public_case']
        architecture._case_check(public)
        _require(frozen._physical_projection(public) == frozen._physical_projection(case),
            'public snapshot preserves physical world')
        result.append(deepcopy(row)); previous = row['requested_ms']
    return result


def replay_online(case, initial_plan, trace, requests, controller, *, handover_scale=1.0, clock=None):
    """Run one continuous cohort with live causal controller callbacks.

    ``clock`` is None for real clocks, or a deterministic fixture callable
    returning ``(wall_ms, cpu_ms)``. Exactly two reads surround causal telemetry
    construction, input copies, callback, candidate-plan copy and validation.
    Simulated event processing, returned audit copying and journal logging are
    excluded. Fixture clocks must never be used for performance experiments.
    """
    architecture.validate_plan(case, initial_plan)
    simulation.validate_trace(case, trace)
    _require(_finite(handover_scale) and handover_scale > 0, 'positive finite handover scale')
    _require(callable(controller), 'controller callback required')
    _require(clock is None or callable(clock), 'clock is a fixture callable or None')
    requests = _requests(case, trace, requests)
    clock_kind = 'native-perf_counter-and-process_time' if clock is None else 'deterministic-test-fixture'
    read_clock = (lambda: (1000. * time.perf_counter(), 1000. * time.process_time())) if clock is None else clock
    p = case['parameters']
    cutoff, horizon = trace['cutoff_ms'], trace['horizon_ms']
    records = [dict(deepcopy(row), local_ms=None, regional_ms=None, global_ms=None) for row in trace['records']]
    by_id = {row['operation_id']: row for row in records}
    active_plan = deepcopy(initial_plan)
    plans, parents, states = {}, {}, {}
    generation, serial, event_count, network_inflight = 0, 0, 0, 0
    heap, episodes, history, controller_decisions = [], [], [], []
    sent_network = {}
    pending_requests, buffered = deque(), deque()
    mode, current_episode = 'serving', None
    windows = [set(window) for window in trace['availability']['unavailable_by_window']]
    window_ms = trace['availability']['window_ms']
    ingress_log, ingress_by_site = [], [0] * case['site_count']
    ingress_kinds = dict(register=0, rotate=0, revoke=0)
    finalized = {'local': 0, 'regional': 0, 'global': 0}
    finished_history = []

    def initialize(plan):
        nonlocal plans, parents, states
        chains = plan['local_chains'] + plan['regional_chains'] + [plan['global_chain']]
        plans = {c['chain']: c for c in chains}
        parents = {c['chain']: plan['regional_chains'][plan['shard_to_region'][i]]['chain']
            for i, c in enumerate(plan['local_chains'])}
        parents.update({c['chain']: plan['global_chain']['chain'] for c in plan['regional_chains']})
        states = {c['chain']: dict(pending=deque(), ready=deque(), busy=False, active_job=None, active_descriptor=None,
            app_token=0, export_token=0, export_ids=[], app_blocks=0, next_checkpoint=0,
            debt={}, debt_created={}, completed={kind: 0 for kind in KINDS},
            completed_observed_ms={kind: 0. for kind in KINDS},
            app_flush_due_ms=None, export_flush_due_ms=None,
            normal_service_ms=0., recovery_wait_ms=0., blocked_jobs=0) for c in chains}

    def push(at, kind, chain=None, value=None, *, gen=None, known_send=None):
        nonlocal serial, network_inflight
        if at > cutoff:
            return False
        serial += 1
        heapq.heappush(heap, (at, serial, kind, chain, value, generation if gen is None else gen))
        if kind in ('arrival', 'receipt'):
            network_inflight += 1
            _require(known_send is not None, 'public send description accompanies network event')
            _require(at == known_send['sent_ms'] + known_send['public_delay_ms'], 'known public delivery duration')
            sent_network[serial] = dict(kind=kind, destination=chain, **deepcopy(known_send))
        return True

    def hub(chain):
        c = plans[chain]
        return case[c['tier'] + '_hubs'][c['hub']]

    def link(source, destination):
        return model.link_ms(case, hub(source), hub(destination), p['checkpoint_record_bytes'])

    def service_finish(chain, job, now):
        # Exact frozen physical service algorithm. This look-ahead is private
        # simulator mechanics, never controller information.
        c, start = plans[chain], now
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
                        duration = None; break
                    if following <= duration + 1e-9:
                        duration = following; break
                    duration = following
                else:
                    duration = None
                if duration is not None and start + duration <= cutoff:
                    return start + duration, duration, start - now
            start = (first + 1) * window_ms
        return None, 0., cutoff - now

    def job_size(job):
        return len(job['items']) if job['kind'] == 'APP' else 1

    def job_originals(job):
        return (sum(len(packet['ids']) for packet in job['items']) if job['kind'] == 'APP'
            else len(job['ids']) if job['kind'] == 'EXPORT' else 0)

    def packet_descriptor(packet):
        return dict(originals=len(packet['ids']), source=packet['source'], checkpoint=packet['checkpoint'])

    def job_descriptor(job):
        if job['kind'] == 'APP':
            return dict(kind='APP', items=[packet_descriptor(packet) for packet in job['items']])
        if job['kind'] == 'EXPORT':
            return dict(kind='EXPORT', originals=len(job['ids']), checkpoint=job['checkpoint'])
        _require(job['kind'] == 'RECEIPT', 'known public job kind')
        return dict(kind='RECEIPT', checkpoint=job['checkpoint'])

    def dispatch(chain, now):
        state = states[chain]
        if state['busy'] or not state['ready']:
            return
        job = state['ready'].popleft()
        state['busy'] = True
        state['active_job'] = dict(kind=job['kind'], size=job_size(job), originals=job_originals(job), started_ms=now)
        state['active_descriptor'] = job_descriptor(job)
        finish, service, wait = service_finish(chain, job, now)
        # Keep these historical output diagnostics private; they use the
        # simulator's future schedule and must not be copied into observation.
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
        state['app_flush_due_ms'] = None

    def arrival(chain, packet, now):
        state = states[chain]
        first = not state['pending']
        state['pending'].append(packet)
        if len(state['pending']) >= p['batch_limits'][plans[chain]['tier']] or mode == 'draining':
            flush_app(chain, now)
        elif first:
            state['app_token'] += 1
            state['app_flush_due_ms'] = now + p['flush_ms'][plans[chain]['tier']]
            push(state['app_flush_due_ms'], 'app_flush', chain, state['app_token'])

    def flush_export(chain, now):
        state = states[chain]
        if state['export_ids']:
            checkpoint = f'g{generation}/{chain}/checkpoint-{state["next_checkpoint"]:06d}'
            state['next_checkpoint'] += 1
            ids = state['export_ids']; state['export_ids'] = []; state['app_blocks'] = 0
            state['debt'][checkpoint] = ids; state['debt_created'][checkpoint] = now
            queue_job(chain, dict(kind='EXPORT', ids=ids, checkpoint=checkpoint), now)
        state['export_token'] += 1
        state['export_flush_due_ms'] = None

    def route_record(record, now):
        chain = active_plan['local_chains'][active_plan['site_to_shard'][record['site']]]['chain']
        record['source_chain'], record['source_generation'] = chain, generation
        delay = model.link_ms(case, dict(x=record['position'][0], y=record['position'][1]), hub(chain), p['key_record_bytes'])
        packet = dict(ids=[record['operation_id']], source=None, checkpoint=None)
        push(now + delay, 'arrival', chain, packet,
            known_send=dict(source=None, sent_ms=now, public_delay_ms=delay, payload=packet_descriptor(packet)))

    def chain_snapshot():
        # Final diagnostics only, never the input to a controller callback.
        return [dict(generation=generation, chain=chain, tier=plans[chain]['tier'], completed=deepcopy(s['completed']),
            queued_jobs=len(s['ready']), blocked_jobs=s['blocked_jobs'], pending_app_packets=len(s['pending']),
            unexported_originals=len(s['export_ids']), unreceipted_checkpoints=len(s['debt']),
            normal_service_ms=s['normal_service_ms'], recovery_wait_ms=s['recovery_wait_ms'])
            for chain, s in states.items()]

    def observation(row, public, public_at, now):
        observed_chains = []
        for chain, state in states.items():
            active = state['active_job']
            busy = None if active is None else dict(kind=active['kind'], size=active['size'],
                originals=active['originals'], elapsed_ms=now-active['started_ms'])
            counts = Counter(job['kind'] for job in state['ready'])
            observed_chains.append(dict(chain=chain, tier=plans[chain]['tier'], busy_job=busy,
                queued_jobs={kind: counts[kind] for kind in KINDS},
                queued_job_sizes={kind: [job_size(job) for job in state['ready'] if job['kind'] == kind] for kind in KINDS},
                pending_packets=len(state['pending']), pending_originals=sum(len(packet['ids']) for packet in state['pending']),
                unexported_originals=len(state['export_ids']), checkpoint_debt_count=len(state['debt']),
                checkpoint_debt_originals=sum(len(ids) for ids in state['debt'].values()),
                oldest_debt_age_ms=max((now-at for at in state['debt_created'].values()), default=0.),
                app_blocks_since_checkpoint=state['app_blocks'], app_flush_due_ms=state['app_flush_due_ms'],
                export_flush_due_ms=state['export_flush_due_ms'], completed=deepcopy(state['completed']),
                completed_observed_ms=deepcopy(state['completed_observed_ms'])))
        start = max(0., now-3000.)
        recent = [(at, site, kind) for at, site, kind in ingress_log if start <= at <= now]
        recent_by_site = [0] * case['site_count']
        for _, site, _ in recent:
            recent_by_site[site] += 1
        release_chains = []
        for chain, state in states.items():
            active = state['active_job']
            descriptor = None if active is None else dict(deepcopy(state['active_descriptor']), elapsed_ms=now-active['started_ms'])
            release_chains.append(dict(chain=chain, tier=plans[chain]['tier'], active=descriptor,
                ready=[job_descriptor(job) for job in state['ready']],
                pending=[packet_descriptor(packet) for packet in state['pending']],
                unexported_originals=len(state['export_ids']), app_blocks=state['app_blocks'],
                app_flush_due_ms=state['app_flush_due_ms'], export_flush_due_ms=state['export_flush_due_ms'],
                debts=[dict(checkpoint=checkpoint, originals=len(ids)) for checkpoint, ids in state['debt'].items()]))
        _require(len(sent_network) == network_inflight, 'causal sent-packet journal matches outstanding network count')
        release_state = dict(schema=RELEASE_SCHEMA, now_ms=now, chains=release_chains,
            network=[deepcopy(packet) for packet in sent_network.values()])
        return dict(schema=OBSERVATION_SCHEMA, epoch=row['epoch'], requested_ms=row['requested_ms'], now_ms=now,
            next_boundary_ms=row['next_boundary_ms'], horizon_ms=max(0., row['next_boundary_ms']-now),
            generation=generation, installed_plan_digest=digest(active_plan), public_case_digest=digest(public),
            public_case_announced_ms=public_at, queued_request_count=len(pending_requests),
            network_inflight_packets=network_inflight, buffered_originals=len(buffered), chains=observed_chains,
            observed_ingress=dict(total=len(ingress_log), by_site=list(ingress_by_site), kinds=dict(ingress_kinds),
                window_start_ms=start, window_ms=now-start, window_count=len(recent), window_by_site=recent_by_site),
            completed_originals_by_tier=dict(finalized), history=deepcopy(finished_history), release_state=release_state)

    def drained():
        return network_inflight == 0 and all(not s['busy'] and not s['ready'] and not s['pending']
            and not s['export_ids'] and not s['debt'] for s in states.values())

    def maybe_complete_drain(now):
        nonlocal mode
        if mode != 'draining' or not drained():
            return
        decision = controller_decisions[current_episode['decision_index']]
        transition = frozen._handover_model.handover(decision['public_case'], active_plan, decision['result']['candidate_plan'])
        charged = handover_scale * transition['duration_ms']
        current_episode.update(drain_finished_ms=now, drain_ms=now-current_episode['drain_started_ms'],
            handover=transition, modeled_handover_ms=transition['duration_ms'], charged_handover_ms=charged,
            administrative_pause_ms=current_episode['selection_wall_ms']+charged, ready_ms=now+charged,
            drain_completed=True, pending_network_at_drain=network_inflight, previous_chain_stats=chain_snapshot())
        mode = 'paused'
        push(now+charged, 'install', value=current_episode['epoch'], gen=-1)

    def finish_request(now):
        nonlocal mode, current_episode
        finished_history.append({key: deepcopy(current_episode[key]) for key in (
            'epoch', 'action', 'requested_ms', 'started_ms', 'selection_finished_ms', 'selection_wall_ms',
            'selection_cpu_ms', 'drain_ms', 'charged_handover_ms', 'installed_ms', 'completed_generation',
            'source_plan_digest', 'proposed_plan_digest')})
        current_episode = None; mode = 'serving'
        if pending_requests:
            begin_request(now)
        if mode == 'serving':
            while buffered:
                route_record(by_id[buffered.popleft()], now)

    def begin_request(now):
        nonlocal mode, current_episode
        if mode != 'serving' or not pending_requests:
            return
        index = pending_requests.popleft(); row = requests[index]
        start = read_clock()
        _require(type(start) in (tuple, list) and len(start) == 2 and all(_finite(x) for x in start), 'finite starting clocks')
        # A delayed request uses the latest announced snapshot actually
        # available at its start. Original request/horizon remain explicit.
        latest = max((r for r in requests if r['requested_ms'] <= now),
            key=lambda r: (r['requested_ms'], r['epoch']))
        public = latest['public_case']
        obs = observation(row, public, latest['requested_ms'], now)
        actual_installed = deepcopy(active_plan)
        returned = controller(deepcopy(public), deepcopy(actual_installed), deepcopy(obs))
        _require(type(returned) is dict and set(returned) == {'action', 'candidate_plan', 'decision_metadata', 'native_audit'},
            'exact controller return schema')
        action, candidate = returned['action'], deepcopy(returned['candidate_plan'])
        _require(action in ('retain', 'switch'), 'retain or switch action')
        _require(type(returned['decision_metadata']) is dict and type(returned['native_audit']) is dict,
            'dictionary decision metadata and native audit')
        architecture.validate_plan(public, candidate)
        architecture.validate_plan(case, candidate)
        _require((action == 'retain') == (candidate == actual_installed),
            'retention exactly preserves installed architecture; switch changes it')
        end = read_clock()
        _require(type(end) in (tuple, list) and len(end) == 2 and all(_finite(x) for x in end)
            and all(b >= a for a, b in zip(start, end)), 'finite nondecreasing ending clocks')
        wall, cpu = end[0]-start[0], end[1]-start[1]
        # Native candidate ledgers are reproducibility logs. Copying their
        # potentially method-dependent volume is outside deployed service cost.
        decision = deepcopy(returned)
        decision['candidate_plan'] = candidate
        journal = dict(epoch=index, requested_ms=row['requested_ms'], started_ms=now,
            next_boundary_ms=row['next_boundary_ms'], public_case=deepcopy(public), installed_plan=actual_installed,
            observation=obs, observation_digest=digest(obs), result=decision, wall_ms=wall, cpu_ms=cpu,
            callback_clock=clock_kind)
        controller_decisions.append(journal)
        current_episode = dict(epoch=index, decision_index=len(controller_decisions)-1, action=decision['action'],
            requested_ms=row['requested_ms'], started_ms=now, request_queue_ms=now-row['requested_ms'],
            selection_wall_ms=wall, selection_cpu_ms=cpu, selection_ready_ms=now+wall,
            source_plan_digest=digest(active_plan), proposed_plan_digest=digest(decision['candidate_plan']),
            public_case_digest=digest(public), started_generation=generation, drain_completed=False,
            installed=False, buffered_at_start=len(buffered), noop=decision['action'] == 'retain' and wall == 0)
        episodes.append(current_episode)
        mode = 'selecting'
        push(now+wall, 'selection_complete', value=index, gen=-1)

    initialize(active_plan)
    # Requests precede equal-time ingress and later-scheduled completions.
    for request in requests:
        push(request['requested_ms'], 'epoch_request', value=request['epoch'], gen=-1)
    for record in records:
        push(record['issued_ms'], 'ingress', value=record['operation_id'], gen=-1)
    while heap:
        now, event_serial, event, chain, value, event_generation = heapq.heappop(heap)
        event_count += 1
        if event in ('arrival', 'receipt'):
            network_inflight -= 1
            _require(event_serial in sent_network, 'delivery corresponds to previously sent public packet')
            del sent_network[event_serial]
        if event == 'epoch_request':
            pending_requests.append(value); begin_request(now); continue
        if event == 'ingress':
            original = by_id[value]
            ingress_log.append((now, original['site'], original['kind']))
            ingress_by_site[original['site']] += 1; ingress_kinds[original['kind']] += 1
            if mode == 'serving':
                route_record(original, now)
            else:
                buffered.append(value)
            continue
        if event == 'selection_complete':
            _require(mode == 'selecting' and current_episode['epoch'] == value, 'selection completes active request')
            current_episode['selection_finished_ms'] = now
            if current_episode['action'] == 'retain':
                current_episode.update(drain_completed=True, drain_ms=0., drain_finished_ms=now,
                    modeled_handover_ms=0., charged_handover_ms=0., administrative_pause_ms=current_episode['selection_wall_ms'],
                    ready_ms=now, installed=True, installed_ms=now, completed_generation=generation,
                    buffered_at_install=len(buffered), total_boundary_delay_ms=now-current_episode['requested_ms'])
                finish_request(now)
            else:
                mode = 'draining'; current_episode['drain_started_ms'] = now
                for active_chain in list(states):
                    flush_app(active_chain, now); flush_export(active_chain, now)
                maybe_complete_drain(now)
            continue
        if event == 'install':
            _require(mode == 'paused' and current_episode['epoch'] == value and drained(), 'install after complete old drain')
            history.extend(chain_snapshot())
            active_plan = deepcopy(controller_decisions[current_episode['decision_index']]['result']['candidate_plan'])
            generation += 1; initialize(active_plan)
            current_episode.update(installed=True, installed_ms=now, completed_generation=generation,
                buffered_at_install=len(buffered), total_boundary_delay_ms=now-current_episode['requested_ms'])
            finish_request(now); continue
        if event_generation != generation:
            _require(event in ('app_flush', 'export_flush'), 'only stale flush timers survive drained installation')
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
            kind = value['kind']; state['completed'][kind] += 1
            state['completed_observed_ms'][kind] += now-state['active_job']['started_ms']
            state['active_job'] = None
            state['active_descriptor'] = None
            if kind == 'APP':
                ids = [identity for packet in value['items'] for identity in packet['ids']]
                tier = plans[chain]['tier']
                for identity in ids:
                    _require(by_id[identity][tier+'_ms'] is None, 'each original finalizes once per tier')
                    by_id[identity][tier+'_ms'] = now; finalized[tier] += 1
                for packet in value['items']:
                    if packet['source'] is not None:
                        delay = link(chain, packet['source'])
                        push(now+delay, 'receipt', packet['source'], packet['checkpoint'],
                            known_send=dict(source=chain, sent_ms=now, public_delay_ms=delay,
                                payload=dict(checkpoint=packet['checkpoint'])))
                if chain in parents:
                    first = not state['export_ids']; state['export_ids'].extend(ids); state['app_blocks'] += 1
                    if mode == 'draining' or state['app_blocks'] >= p['checkpoint_every_blocks'][tier]:
                        flush_export(chain, now)
                    elif first:
                        state['export_token'] += 1
                        state['export_flush_due_ms'] = now+p['checkpoint_every_blocks'][tier]*p['flush_ms'][tier]
                        push(state['export_flush_due_ms'], 'export_flush', chain, state['export_token'])
            elif kind == 'EXPORT':
                delay = link(chain, parents[chain])
                packet = dict(ids=value['ids'], source=chain, checkpoint=value['checkpoint'])
                push(now+delay, 'arrival', parents[chain], packet,
                    known_send=dict(source=chain, sent_ms=now, public_delay_ms=delay, payload=packet_descriptor(packet)))
            elif kind == 'RECEIPT':
                _require(value['checkpoint'] in state['debt'], 'receipt matches existing checkpoint debt')
                del state['debt'][value['checkpoint']]; del state['debt_created'][value['checkpoint']]
            dispatch(chain, now)
        else:
            raise ProtocolRejected('online epoch service: unknown event')
        maybe_complete_drain(now)

    history.extend(chain_snapshot())
    if current_episode is not None:
        current_episode.update(failure={'selecting': 'selection exceeds cutoff', 'draining': 'drain incomplete at cutoff',
            'paused': 'handover exceeds cutoff'}[mode], cutoff_ms=cutoff, buffered_at_cutoff=len(buffered),
            outstanding_network_at_cutoff=network_inflight, final_chain_stats=chain_snapshot())
    for index in pending_requests:
        episodes.append(dict(epoch=index, requested_ms=requests[index]['requested_ms'], installed=False,
            drain_completed=False, failure='earlier request incomplete at cutoff', started_ms=None, cutoff_ms=cutoff,
            controller_invoked=False))
    summaries = {tier: simulation._cohort(records, tier, horizon) for tier in ('local', 'regional', 'global')}
    revocations = [r for r in records if r['kind'] == 'revoke']
    rev = simulation._cohort(revocations, 'global', horizon)
    for record in records:
        delay = None if record['global_ms'] is None else record['global_ms']-record['issued_ms']
        record['global_H8_ms'] = horizon if delay is None else min(horizon, max(0., delay))
        record['global_timely'] = delay is not None and delay <= horizon
    for original, observed in zip(trace['records'], records):
        _require(all(observed[k] == v for k, v in original.items()), 'immutable original fields preserved')
    metrics = dict(offered=len(records), global_observed=summaries['global']['observed'],
        global_timely=summaries['global']['timely'], global_H8_ms=summaries['global']['H8_ms'],
        global_p95_ms=summaries['global']['p95_ms'], revocations_offered=len(revocations),
        revocations_observed=rev['observed'], revocations_timely=rev['timely'], revocation_H8_ms=rev['H8_ms'],
        local_H8_ms=summaries['local']['H8_ms'], regional_H8_ms=summaries['regional']['H8_ms'],
        global_completion_fraction=summaries['global']['observed']/len(records) if records else None,
        resource_units=active_plan['resource_units'], S=active_plan['S'], R=active_plan['R'],
        transition_requests=len(requests), controller_invocations=len(controller_decisions),
        installed_requests=sum(e['installed'] for e in episodes),
        changed_installs=sum(e['installed'] and e.get('action') == 'switch' for e in episodes),
        measured_selection_wall_ms=math.fsum(r['wall_ms'] for r in controller_decisions),
        measured_selection_cpu_ms=math.fsum(r['cpu_ms'] for r in controller_decisions),
        modeled_handover_ms=math.fsum(e.get('modeled_handover_ms', 0.) for e in episodes),
        charged_handover_ms=math.fsum(e.get('charged_handover_ms', 0.) for e in episodes),
        drain_ms=math.fsum(e.get('drain_ms', cutoff-e['drain_started_ms'] if 'drain_started_ms' in e else 0.) for e in episodes),
        buffered_originals_at_cutoff=len(buffered))
    matched = []
    for decision in controller_decisions:
        obs = decision['observation']; start, stop = obs['now_ms'], obs['now_ms']+obs['horizon_ms']
        cohort = [r for r in records if start <= r['issued_ms'] < stop]
        matched.append(dict(epoch=decision['epoch'], start_ms=start, end_ms=stop, offered=len(cohort),
            tier_summaries={tier: simulation._cohort(cohort, tier, horizon) for tier in ('local', 'regional', 'global')},
            revocations=simulation._cohort([r for r in cohort if r['kind'] == 'revoke'], 'global', horizon),
            observation_digest=decision['observation_digest'],
            scope='Posthoc all-original issue-time cohort matching the callback forecast interval; not available to the controller.'))
    return dict(schema=SCHEMA, case_digest=digest(case), initial_architecture_digest=digest(initial_plan),
        final_architecture_digest=digest(active_plan), final_plan=deepcopy(active_plan), trace_digest=trace['trace_digest'],
        request_digest=digest(requests), horizon_ms=horizon, cutoff_ms=cutoff, metrics=metrics,
        tier_summaries=summaries, records=records, chain_stats=history, event_count=event_count,
        transition_episodes=episodes, controller_decisions=controller_decisions, prediction_cohorts=matched, scope=SCOPE,
        deployment=dict(handover_scale=float(handover_scale), callback_clock=clock_kind,
            original_issue_times_preserved=True, absolute_availability_windows_preserved=True,
            one_continuous_event_heap=True, no_originals_dropped=True, actual_installed_warm_start=True,
            selecting='buffer ingress; continue admitted work', retention='release ingress; no forced flush',
            switch='after selection, drain old APP/EXPORT/receipt work; charge handover; install',
            drain_control='administrative; no new Byzantine-certified reconfiguration protocol'))
