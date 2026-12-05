"""Declared administrative stop-and-redeploy model for Level 2 validation.

This is a synthetic deployment cost model, never an authorization, certified
handover, migration implementation or new BFT voting rule. Original issue times
and absolute responsive-node windows survive the initial dispatch barrier.
"""
from __future__ import annotations

import ast
from collections import defaultdict
from copy import deepcopy
import hashlib
import inspect
import math
import textwrap

from abobft.common import ProtocolRejected, digest
from abobft.stage6ad import architecture, model, simulation

SCHEMA = 'confirmatory/administrative-handover/v1'
CONFIG_SCHEMA = 'confirmatory/public-deployment-cost-assumptions/v1'
SCOPE = (
    'Synthetic administrative stop-and-redeploy experiment for Level 2 hierarchy, '
    'shard-count and committee-size optimization. Complete measured selector outer '
    'wall time and modeled handover are charged once before any chain dispatch. '
    'Public fixed snapshots, normal-path all-responsive old/new control orders, '
    'reliable full-duplex endpoint-serialized transfers and routing acknowledgments '
    'are engineering assumptions, not measured or Byzantine-certified migration. '
    'Source-egress and recipient-ingress serialization use independent modeled '
    'resources, including their byte-work terms; shared host CPU contention is absent. '
    'No old-architecture service after time zero. Original issue times and absolute '
    'future availability windows are unchanged; pending batches may form while '
    'dispatch is paused. New topology migration is not implemented in live replicas. '
    'Unchanged BFT voting, unchanged synthetic service primitive, no new cryptography.'
)


def _require(condition, message):
    if not condition:
        raise ProtocolRejected('confirmatory deployment: ' + message)


def _finite(value, *, minimum=0.):
    return type(value) in (int, float) and math.isfinite(value) and value >= minimum


def configuration(*, active_keys_per_site=256, upstream_checkpoints_per_site=1,
                  transfer_header_bytes=256, routing_control_bytes=4096):
    return _config(dict(schema=CONFIG_SCHEMA, active_keys_per_site=active_keys_per_site,
        upstream_checkpoints_per_site=upstream_checkpoints_per_site,
        transfer_header_bytes=transfer_header_bytes, routing_control_bytes=routing_control_bytes))


def _config(config):
    keys = {'schema', 'active_keys_per_site', 'upstream_checkpoints_per_site',
        'transfer_header_bytes', 'routing_control_bytes'}
    _require(type(config) is dict and set(config) == keys
        and config['schema'] == CONFIG_SCHEMA, 'exact declared configuration')
    _require(all(type(config[k]) is int and config[k] > 0
        for k in keys - {'schema'}), 'positive integer public snapshot/control assumptions')
    return deepcopy(config)


def _chains(plan):
    return plan['local_chains'] + plan['regional_chains'] + [plan['global_chain']]


def _path(plan, site):
    local = plan['site_to_shard'][site]
    regional = plan['shard_to_region'][local]
    return (plan['local_chains'][local], plan['regional_chains'][regional], plan['global_chain'])


def _hub(case, chain):
    return case[chain['tier'] + '_hubs'][chain['hub']]


def _nodes(case, plan):
    return {node['id']: node for chain in _chains(plan)
        for node in case['node_pools'][chain['chain']][str(chain['hub'])]
        if node['id'] in chain['members']}


def _transfer_schedule(case, flow_bodies, nodes, config):
    """A feasible deterministic full-duplex endpoint resource schedule.

    Source serialization plus transmission reserve that source's egress. The
    recipient ingress is reserved from first-byte arrival through receipt-side
    serialization. Disjoint source/recipient resources may overlap. Propagation
    shifts the recipient interval; no physical-link shared contention is modeled.
    Egress and ingress serialization are independent modeled resources even at
    the same node. Their byte-work terms do not execute a shared CPU scheduler.
    """
    source_free, recipient_free = defaultdict(float), defaultdict(float)
    rows = []
    p = case['parameters']
    for body in sorted(flow_bodies, key=lambda row: (row['source'], row['recipient'])):
        row = deepcopy(body)
        source, target = nodes[row['source']], nodes[row['recipient']]
        size = row['state_bytes'] + config['transfer_header_bytes']
        encode_ms = size * p['serialization_ms_per_byte'] * source['cpu_factor']
        decode_ms = size * p['serialization_ms_per_byte'] * target['cpu_factor']
        transmission_ms = size / p['bandwidth_bytes_per_ms']
        propagation_ms = model.link_ms(case, source, target, 0)
        begin = max(0., source_free[row['source']],
            recipient_free[row['recipient']] - encode_ms - propagation_ms)
        sent = begin + encode_ms + transmission_ms
        receipt_begin = begin + encode_ms + propagation_ms
        finish = receipt_begin + transmission_ms + decode_ms
        _require(begin + 1e-9 >= source_free[row['source']]
            and receipt_begin + 1e-9 >= recipient_free[row['recipient']],
            'nonoverlapping endpoint transfer resources')
        source_free[row['source']], recipient_free[row['recipient']] = sent, finish
        row.update(wire_bytes=size, source_serialization_ms=encode_ms,
            recipient_serialization_ms=decode_ms, transmission_ms=transmission_ms,
            propagation_ms=propagation_ms, start_ms=begin,
            source_release_ms=sent, recipient_start_ms=receipt_begin, finish_ms=finish)
        rows.append(row)
    return rows, max((row['finish_ms'] for row in rows), default=0.)


def handover(case, old_plan, new_plan, config=None):
    """Public per-site state conservation plus an explicit four-phase barrier.

    H = max(old affected normal control orders) + endpoint-scheduled transfer
        + max(new affected normal control orders) + max(routing control RTT).
    An identical plan is the only zero-cost transition. No future trace is read.
    """
    config = configuration() if config is None else _config(config)
    architecture.validate_plan(case, old_plan)
    architecture.validate_plan(case, new_plan)
    old_by_id, new_by_id = ({row['chain']: row for row in _chains(plan)}
        for plan in (old_plan, new_plan))
    changed_sites = [site for site in range(case['site_count'])
        if _path(old_plan, site) != _path(new_plan, site)]
    changed = old_plan != new_plan
    _require(bool(changed_sites) == changed, 'every architecture change maps to site paths')
    affected_old, affected_new = set(), set()
    for site in changed_sites:
        affected_old.update(row['chain'] for row in _path(old_plan, site))
        affected_new.update(row['chain'] for row in _path(new_plan, site))
    mappings, transfers = [], {}
    p = case['parameters']
    for site in range(case['site_count']):
        for before, after in zip(_path(old_plan, site), _path(new_plan, site)):
            size = (config['active_keys_per_site'] * p['key_record_bytes']
                if before['tier'] == 'local' else
                config['upstream_checkpoints_per_site'] * p['checkpoint_record_bytes'])
            already = [member for member in after['members'] if member in before['members']]
            recipients = [member for member in after['members'] if member not in before['members']]
            mapping = dict(site=site, tier=before['tier'], old_chain=before['chain'],
                new_chain=after['chain'], old_leader=before['leader'],
                logical_state_bytes=size, already_present_recipients=already,
                transfer_recipients=recipients, destination_copies=after['n'])
            _require(len(already) + len(recipients) == after['n'], 'complete destination multiplicity')
            mappings.append(mapping)
            for target in recipients:
                key = before['leader'], target
                flow = transfers.setdefault(key, dict(source=before['leader'], recipient=target,
                    source_chain=before['chain'], destination_chain=after['chain'],
                    state_bytes=0, contributions=[]))
                flow['state_bytes'] += size
                flow['contributions'].append(dict(site=site, tier=before['tier'], state_bytes=size))
    nodes = {**_nodes(case, old_plan), **_nodes(case, new_plan)}
    flows, transfer_ms = _transfer_schedule(case, list(transfers.values()), nodes, config)
    expected = math.fsum(row['logical_state_bytes'] * len(row['transfer_recipients'])
        for row in mappings)
    _require(math.fsum(row['state_bytes'] for row in flows) == expected,
        'state-transfer byte conservation')
    old_orders = [dict(chain=identity, duration_ms=model.chain_service_ms(case,
        old_by_id[identity], batch_size=1)) for identity in sorted(affected_old)]
    new_orders = [dict(chain=identity, duration_ms=model.chain_service_ms(case,
        new_by_id[identity], batch_size=1)) for identity in sorted(affected_new)]
    routing = {}
    for site in changed_sites:
        local, regional, global_chain = _path(new_plan, site)
        route = [(f'site-{site}', local['chain'], case['sites'][site], _hub(case, local)),
            (local['chain'], regional['chain'], _hub(case, local), _hub(case, regional)),
            (regional['chain'], global_chain['chain'], _hub(case, regional), _hub(case, global_chain))]
        for source, destination, a, b in route:
            routing[(source, destination)] = dict(source=source, destination=destination,
                control_bytes=config['routing_control_bytes'],
                round_trip_ms=2 * model.link_ms(case, a, b, config['routing_control_bytes']))
    phases = dict(old_freeze_ms=max((r['duration_ms'] for r in old_orders), default=0.),
        state_transfer_ms=transfer_ms,
        new_activation_ms=max((r['duration_ms'] for r in new_orders), default=0.),
        routing_ack_ms=max((r['round_trip_ms'] for r in routing.values()), default=0.))
    duration = math.fsum(phases.values())
    _require(_finite(duration) and (duration > 0 if changed else duration == 0),
        'changed/unchanged transition duration')
    totals = {tier: math.fsum(r['logical_state_bytes'] for r in mappings if r['tier'] == tier)
        for tier in ('local', 'regional', 'global')}
    result = dict(schema=SCHEMA, case_digest=digest(case), old_plan_digest=digest(old_plan),
        new_plan_digest=digest(new_plan), configuration=config, changed=changed,
        changed_sites=changed_sites, added_chains=sorted(set(new_by_id) - set(old_by_id)),
        deleted_chains=sorted(set(old_by_id) - set(new_by_id)),
        affected_old_chains=sorted(affected_old), affected_new_chains=sorted(affected_new),
        phases=phases, duration_ms=duration, old_freeze_orders=old_orders,
        new_activation_orders=new_orders, state_mappings=mappings,
        logical_snapshot_bytes_by_tier=totals,
        transfer_state_bytes=expected, transfer_wire_bytes=sum(r['wire_bytes'] for r in flows),
        transfer_flows=flows, routing_acknowledgments=[routing[k] for k in sorted(routing)],
        scope=SCOPE)
    result['transition_digest'] = digest(result)
    return result


def _compile_gated_replay():
    """An isolated AST clone with two verified insertion points, no source edit."""
    source = textwrap.dedent(inspect.getsource(simulation.replay))
    tree = ast.parse(source)
    function = tree.body[0]
    _require(isinstance(function, ast.FunctionDef) and function.name == 'replay', 'known DES function')
    function.name = '_gated_replay'
    function.args.args.append(ast.arg(arg='ready_ms'))
    function.body.insert(0, ast.parse('deployment_waiting = set()').body[0])
    dispatches = [node for node in ast.walk(function)
        if isinstance(node, ast.FunctionDef) and node.name == 'dispatch']
    _require(len(dispatches) == 1, 'exactly one original dispatch function')
    dispatch = dispatches[0]
    _require(isinstance(dispatch.body[1], ast.If)
        and isinstance(dispatch.body[2], ast.Assign)
        and ast.unparse(dispatch.body[2].value) == "state['ready'].popleft()",
        'known dispatch insertion boundary')
    dispatch.body[2:2] = ast.parse('''
if now < ready_ms:
    if chain not in deployment_waiting:
        deployment_waiting.add(chain)
        push(ready_ms, 'deployment_ready', chain)
    return
''').body
    branches = [node for node in ast.walk(function)
        if isinstance(node, ast.If) and ast.unparse(node.test) == "event == 'arrival'"]
    _require(len(branches) == 1, 'exactly one original event dispatch branch')
    original = branches[0]
    replacement = ast.parse('''
if event == 'deployment_ready':
    deployment_waiting.discard(chain)
    dispatch(chain, now)
''').body[0]
    replacement.orelse = [original]
    class Replace(ast.NodeTransformer):
        def visit_If(self, node):
            if node is original:
                return replacement
            return self.generic_visit(node)
    tree = Replace().visit(tree)
    ast.fix_missing_locations(tree)
    namespace = dict(simulation.replay.__globals__)
    exec(compile(tree, '<confirmatory-isolated-gated-des>', 'exec'), namespace)
    provenance = dict(original_source_sha256=hashlib.sha256(source.encode()).hexdigest(),
        transformation='Two insertions: dispatch ready-time gate; deployment_ready event branch.',
        source_file_unchanged=True, readiness_wakeups='One queued wake per blocked chain.')
    return namespace['_gated_replay'], provenance


_GATED_REPLAY, _AST_PROVENANCE = _compile_gated_replay()


def replay(case, new_plan, trace, selection_wall_ms, transition, scale=1.0):
    """Charge measured selection and scaled modeled transition on the DES clock."""
    _require(_finite(selection_wall_ms), 'nonnegative finite measured selection outer wall')
    _require(_finite(scale, minimum=1e-300), 'positive finite handover sensitivity scale')
    _require(type(transition) is dict and transition.get('schema') == SCHEMA,
        'saved declared transition ledger')
    _require(transition.get('transition_digest') == digest({k: v for k, v in transition.items()
        if k != 'transition_digest'}), 'transition ledger digest')
    _require(transition['case_digest'] == digest(case)
        and transition['new_plan_digest'] == digest(new_plan), 'transition case and new-plan bindings')
    _require(_finite(transition['duration_ms'])
        and transition['duration_ms'] == math.fsum(transition['phases'].values()),
        'nonoverlapping complete transition phases')
    ready_ms = selection_wall_ms + scale * transition['duration_ms']
    _require(_finite(ready_ms), 'finite deployment ready time')
    result = _GATED_REPLAY(case, new_plan, trace, ready_ms)
    for record in result['records']:
        _require(all(record[tier + '_ms'] is None or record[tier + '_ms'] + 1e-9 >= ready_ms
            for tier in ('local', 'regional', 'global')), 'no consensus finality before readiness')
    result['schema'] = 'confirmatory/deployment-oriented-future-replay/v1'
    result['scope'] = SCOPE
    result['deployment'] = dict(selection_outer_wall_ms=selection_wall_ms,
        modeled_handover_ms=transition['duration_ms'], handover_scale=float(scale),
        charged_handover_ms=scale * transition['duration_ms'], ready_ms=ready_ms,
        transition_digest=transition['transition_digest'],
        original_issue_times_preserved=True, absolute_availability_windows_preserved=True,
        selector_objective_calls=0, post_stop_only=True,
        ast_provenance=deepcopy(_AST_PROVENANCE))
    return result
