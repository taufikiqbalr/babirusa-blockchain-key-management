"""Causal two-phase drain prediction, not an objective or a consensus engine.

Only admitted packets, FIFO jobs, known timers and completed-service estimates
enter this closed pipeline. It runs ordinary releases during selection, then
the existing administrative forced flush, including parent queues and receipts.
Service estimates remain uncertain; this is not an upper bound on fault delay.
"""
from collections import deque
from copy import deepcopy
import heapq
import math

from abobft.common import ProtocolRejected, digest
from abobft.stage6ad import model
import causal_forecast as legacy


def require(ok, message):
    if not ok:
        raise ProtocolRejected('release forecast: ' + message)


def finite(value):
    return type(value) in (int, float) and math.isfinite(value) and value >= 0


def prepare(case, incumbent, observation, *, backlog=None):
    """Build a JSON-stable projection from public/completed information only."""
    require(observation.get('installed_plan_digest') == digest(incumbent['plan']), 'installed reference')
    require(observation.get('public_case_digest') == digest(case), 'matching public case')
    release = observation.get('release_state')
    require(isinstance(release, dict) and release.get('schema') == 'level2/causal-release-state/v1',
        'enriched causal release state required; no invented legacy dependencies')
    require(release['now_ms'] == observation['now_ms'], 'matching causal snapshot time')
    plan, p = incumbent['plan'], case['parameters']
    chain_plans = plan['local_chains'] + plan['regional_chains'] + [plan['global_chain']]
    identities = [c['chain'] for c in chain_plans]
    require(len(set(identities)) == len(identities), 'unique chains')
    require({s['chain'] for s in release['chains']} == set(identities)
        and len(release['chains']) == len(identities), 'complete installed chain state')
    require(len(release['network']) == observation['network_inflight_packets'], 'inflight ledger matches count')
    backlog = legacy._backlog(case, incumbent, observation) if backlog is None else backlog
    estimates = {r['chain']: r for r in backlog['chains']}
    parents = {c['chain']: plan['regional_chains'][plan['shard_to_region'][i]]['chain']
        for i, c in enumerate(plan['local_chains'])}
    parents.update({c['chain']: plan['global_chain']['chain'] for c in plan['regional_chains']})
    hubs = {c['chain']: case[c['tier'] + '_hubs'][c['hub']] for c in chain_plans}
    links = {child: model.link_ms(case, hubs[child], hubs[parent], p['checkpoint_record_bytes'])
        for child, parent in parents.items()}
    chains = []
    observed = {s['chain']: s for s in release['chains']}
    for c in chain_plans:
        identity, tier = c['chain'], c['tier']
        service = estimates[identity]['blended_completed_order_ms']
        require(finite(service) and service > 0, 'positive public/completed order service')
        state = observed[identity]
        require(state['tier'] == tier, 'installed tier matches observation')
        chains.append(dict(chain=identity, tier=tier, order_ms=service,
            batch_limit=p['batch_limits'][tier], flush_ms=p['flush_ms'][tier],
            checkpoint_every_blocks=p['checkpoint_every_blocks'].get(tier),
            state=deepcopy(state)))
    return dict(schema='level2/release-projection-spec/v1', now_ms=release['now_ms'],
        chains=chains, parents=parents, links_ms=links, network=deepcopy(release['network']),
        residual_floor_fraction=legacy.configuration()['residual_floor_fraction'],
        service_assumption='Same prior-four completed-job blended order estimate as frozen legacy; no future availability.',
        tie_rule='Stable chain order, active jobs then timers, sent network order; selection after initial events; future events FIFO.')


def project(spec, selection_wall_ms):
    """Return remaining forced-drain time after normal releases for ``wall``.

    Stale timers do not keep a drained pipeline alive. Checkpoint debt is a
    completion obligation, not an extra order: its single receipt clears it.
    No new arrivals are generated. Already-sent admitted arrivals are retained.
    """
    require(finite(selection_wall_ms), 'finite nonnegative selection duration')
    require(spec.get('schema') == 'level2/release-projection-spec/v1', 'projection schema')
    configs = {c['chain']: c for c in spec['chains']}
    states = {}
    for c in spec['chains']:
        s = c['state']
        states[c['chain']] = dict(active=deepcopy(s['active']), ready=deque(deepcopy(s['ready'])),
            pending=deque(deepcopy(s['pending'])), unexported=s['unexported_originals'],
            app_blocks=s['app_blocks'], debts={d['checkpoint']: d['originals'] for d in s['debts']},
            app_token=0, export_token=0, next_checkpoint=0)
    parents, links = spec['parents'], spec['links_ms']
    heap, serial, processed, network_count = [], 0, 0, 0
    draining = False
    counts = dict(APP=0, EXPORT=0, RECEIPT=0)

    def push(at, event, chain=None, value=None):
        nonlocal serial, network_count
        require(finite(at), 'finite projected event time')
        serial += 1
        heapq.heappush(heap, (at, serial, event, chain, value))
        if event in ('arrival', 'receipt'):
            network_count += 1

    def dispatch(chain, now):
        s = states[chain]
        if s['active'] is not None or not s['ready']:
            return
        s['active'] = s['ready'].popleft()
        push(now + configs[chain]['order_ms'], 'finish', chain, s['active'])

    def queue(chain, job, now):
        states[chain]['ready'].append(job)
        dispatch(chain, now)

    def flush_app(chain, now):
        s, size = states[chain], configs[chain]['batch_limit']
        while s['pending']:
            items = [s['pending'].popleft() for _ in range(min(size, len(s['pending'])))]
            queue(chain, dict(kind='APP', items=items), now)
        s['app_token'] += 1

    def flush_export(chain, now):
        s = states[chain]
        if s['unexported']:
            require(chain in parents, 'global cannot export')
            # Prefix cannot collide with any actual checkpoint token.
            checkpoint = ('shadow', chain, s['next_checkpoint'])
            s['next_checkpoint'] += 1
            originals = s['unexported']; s['unexported'] = 0; s['app_blocks'] = 0
            s['debts'][checkpoint] = originals
            queue(chain, dict(kind='EXPORT', originals=originals, checkpoint=checkpoint), now)
        s['export_token'] += 1

    def arrive(chain, packet, now):
        s, c = states[chain], configs[chain]
        first = not s['pending']
        s['pending'].append(packet)
        if len(s['pending']) >= c['batch_limit'] or draining:
            flush_app(chain, now)
        elif first:
            s['app_token'] += 1
            push(now + c['flush_ms'], 'app_flush', chain, s['app_token'])

    def drained():
        return network_count == 0 and all(s['active'] is None and not s['ready'] and not s['pending']
            and not s['unexported'] and not s['debts'] for s in states.values())

    def result(now):
        return dict(remaining_drain_ms=max(0., now-selection_wall_ms),
            completion_ms=max(now, selection_wall_ms), event_count=processed,
            completed_orders=counts, outstanding_at_completion=0,
            model='ordinary release then forced flush; public/completed service; no future input')

    # Existing queued jobs stay FIFO, including different order kinds.
    for c in spec['chains']:
        identity, source = c['chain'], c['state']
        active = states[identity]['active']
        if active is not None:
            elapsed = active.pop('elapsed_ms')
            require(finite(elapsed), 'nonnegative elapsed active service')
            residual = max(spec['residual_floor_fraction']*c['order_ms'], c['order_ms']-elapsed)
            push(residual, 'finish', identity, active)
        else:
            dispatch(identity, 0.)
        for field, event, token in (('app_flush_due_ms', 'app_flush', 'app_token'),
                ('export_flush_due_ms', 'export_flush', 'export_token')):
            if source[field] is not None:
                push(max(0., source[field]-spec['now_ms']), event, identity, states[identity][token])
    for packet in spec['network']:
        require(packet['kind'] in ('arrival', 'receipt') and packet['destination'] in states,
            'admitted network delivery')
        require(finite(packet['sent_ms']) and finite(packet['public_delay_ms'])
            and packet['sent_ms'] <= spec['now_ms'], 'only already-sent traffic')
        remaining = max(0., packet['sent_ms']+packet['public_delay_ms']-spec['now_ms'])
        payload = deepcopy(packet['payload'])
        push(remaining, packet['kind'], packet['destination'], payload)
    push(selection_wall_ms, 'select_end')
    if drained():
        return result(0.)
    while heap:
        now, _, event, chain, value = heapq.heappop(heap)
        processed += 1
        require(processed <= 1000000, 'finite closed-pipeline projection event budget')
        if event in ('arrival', 'receipt'):
            network_count -= 1
        if event == 'select_end':
            draining = True
            for identity in states:
                flush_app(identity, now); flush_export(identity, now)
        elif event == 'arrival':
            arrive(chain, value, now)
        elif event == 'receipt':
            queue(chain, dict(kind='RECEIPT', checkpoint=value['checkpoint']), now)
        elif event in ('app_flush', 'export_flush'):
            token = 'app_token' if event == 'app_flush' else 'export_token'
            if value == states[chain][token]:
                (flush_app if event == 'app_flush' else flush_export)(chain, now)
        elif event == 'finish':
            s, kind = states[chain], value['kind']
            s['active'] = None
            counts[kind] += 1
            if kind == 'APP':
                originals = sum(item['originals'] for item in value['items'])
                for packet in value['items']:
                    if packet['source'] is not None:
                        source = packet['source']
                        require(parents.get(source) == chain, 'checkpoint follows installed parent')
                        push(now+links[source], 'receipt', source, {'checkpoint': packet['checkpoint']})
                if chain in parents:
                    first = not s['unexported']
                    s['unexported'] += originals; s['app_blocks'] += 1
                    c = configs[chain]
                    if draining or s['app_blocks'] >= c['checkpoint_every_blocks']:
                        flush_export(chain, now)
                    elif first:
                        s['export_token'] += 1
                        push(now+c['checkpoint_every_blocks']*c['flush_ms'], 'export_flush', chain, s['export_token'])
            elif kind == 'EXPORT':
                push(now+links[chain], 'arrival', parents[chain], dict(originals=value['originals'],
                    source=chain, checkpoint=value['checkpoint']))
            elif kind == 'RECEIPT':
                require(value['checkpoint'] in s['debts'], 'one receipt per outstanding checkpoint')
                del s['debts'][value['checkpoint']]
            else:
                raise ProtocolRejected('release forecast: unknown order kind')
            dispatch(chain, now)
        else:
            raise ProtocolRejected('release forecast: unknown event')
        # If all admitted work clears before selection completes, later flushing
        # adds no work. Do not wait for irrelevant stale release timers.
        if drained():
            return result(now)
    raise ProtocolRejected('release forecast: unresolved causal dependency; incomplete snapshot')
