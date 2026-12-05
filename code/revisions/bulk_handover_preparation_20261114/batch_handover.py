"""Exact per-stage factorization of the frozen administrative handover model.

Only installed-side work is shared inside one call. No search objective is
evaluated or stored, and no state survives this call. Each returned transition
has the complete original schema, ordering, float arithmetic and digest.
"""
from copy import deepcopy
import math

from abobft.common import digest
from abobft.stage6ad import architecture, model
import deployment as original


def handovers(case, old_plan, new_plans, config=None):
    """Return the original handover ledger for every supplied plan, in order.

    Validating the installed plan, resolving its paths and nodes, hashing public
    inputs, and normal control orders depend only on the installed state. They
    are factored across this batch; all candidate-specific work remains exact.
    Duplicate candidates are deliberately retained by this low-level function.
    """
    config = original.configuration() if config is None else original._config(config)
    architecture.validate_plan(case, old_plan)
    original._require(type(new_plans) in (list, tuple), 'ordered candidate plan sequence')
    for plan in new_plans:
        architecture.validate_plan(case, plan)
    if not new_plans:
        return []
    old_by_id = {row['chain']: row for row in original._chains(old_plan)}
    old_paths = [original._path(old_plan, site) for site in range(case['site_count'])]
    old_nodes = original._nodes(case, old_plan)
    case_digest, old_digest = digest(case), digest(old_plan)
    specifications, old_union = [], set()
    for plan in new_plans:
        new_paths = [original._path(plan, site) for site in range(case['site_count'])]
        changed_sites = [site for site in range(case['site_count'])
            if old_paths[site] != new_paths[site]]
        changed = old_plan != plan
        original._require(bool(changed_sites) == changed, 'every architecture change maps to site paths')
        affected_old, affected_new = set(), set()
        for site in changed_sites:
            affected_old.update(row['chain'] for row in old_paths[site])
            affected_new.update(row['chain'] for row in new_paths[site])
        old_union.update(affected_old)
        specifications.append((plan, new_paths, changed_sites, changed, affected_old, affected_new))
    old_durations = {identity: model.chain_service_ms(case, old_by_id[identity], batch_size=1)
        for identity in sorted(old_union)}
    results = []
    for plan, new_paths, changed_sites, changed, affected_old, affected_new in specifications:
        new_by_id = {row['chain']: row for row in original._chains(plan)}
        mappings, transfers = [], {}
        p = case['parameters']
        for site in range(case['site_count']):
            for before, after in zip(old_paths[site], new_paths[site]):
                size = (config['active_keys_per_site'] * p['key_record_bytes']
                    if before['tier'] == 'local' else
                    config['upstream_checkpoints_per_site'] * p['checkpoint_record_bytes'])
                already = [member for member in after['members'] if member in before['members']]
                recipients = [member for member in after['members'] if member not in before['members']]
                mapping = dict(site=site, tier=before['tier'], old_chain=before['chain'],
                    new_chain=after['chain'], old_leader=before['leader'],
                    logical_state_bytes=size, already_present_recipients=already,
                    transfer_recipients=recipients, destination_copies=after['n'])
                original._require(len(already) + len(recipients) == after['n'], 'complete destination multiplicity')
                mappings.append(mapping)
                for target in recipients:
                    key = before['leader'], target
                    flow = transfers.setdefault(key, dict(source=before['leader'], recipient=target,
                        source_chain=before['chain'], destination_chain=after['chain'],
                        state_bytes=0, contributions=[]))
                    flow['state_bytes'] += size
                    flow['contributions'].append(dict(site=site, tier=before['tier'], state_bytes=size))
        nodes = {**old_nodes, **original._nodes(case, plan)}
        flows, transfer_ms = original._transfer_schedule(case, list(transfers.values()), nodes, config)
        expected = math.fsum(row['logical_state_bytes'] * len(row['transfer_recipients'])
            for row in mappings)
        original._require(math.fsum(row['state_bytes'] for row in flows) == expected,
            'state-transfer byte conservation')
        old_orders = [dict(chain=identity, duration_ms=old_durations[identity])
            for identity in sorted(affected_old)]
        new_orders = [dict(chain=identity, duration_ms=model.chain_service_ms(case,
            new_by_id[identity], batch_size=1)) for identity in sorted(affected_new)]
        routing = {}
        for site in changed_sites:
            local, regional, global_chain = new_paths[site]
            route = [(f'site-{site}', local['chain'], case['sites'][site], original._hub(case, local)),
                (local['chain'], regional['chain'], original._hub(case, local), original._hub(case, regional)),
                (regional['chain'], global_chain['chain'], original._hub(case, regional), original._hub(case, global_chain))]
            for source, destination, a, b in route:
                routing[(source, destination)] = dict(source=source, destination=destination,
                    control_bytes=config['routing_control_bytes'],
                    round_trip_ms=2 * model.link_ms(case, a, b, config['routing_control_bytes']))
        phases = dict(old_freeze_ms=max((r['duration_ms'] for r in old_orders), default=0.),
            state_transfer_ms=transfer_ms,
            new_activation_ms=max((r['duration_ms'] for r in new_orders), default=0.),
            routing_ack_ms=max((r['round_trip_ms'] for r in routing.values()), default=0.))
        duration = math.fsum(phases.values())
        original._require(original._finite(duration) and (duration > 0 if changed else duration == 0),
            'changed/unchanged transition duration')
        totals = {tier: math.fsum(r['logical_state_bytes'] for r in mappings if r['tier'] == tier)
            for tier in ('local', 'regional', 'global')}
        result = dict(schema=original.SCHEMA, case_digest=case_digest, old_plan_digest=old_digest,
            new_plan_digest=digest(plan), configuration=deepcopy(config), changed=changed,
            changed_sites=changed_sites, added_chains=sorted(set(new_by_id) - set(old_by_id)),
            deleted_chains=sorted(set(old_by_id) - set(new_by_id)),
            affected_old_chains=sorted(affected_old), affected_new_chains=sorted(affected_new),
            phases=phases, duration_ms=duration, old_freeze_orders=old_orders,
            new_activation_orders=new_orders, state_mappings=mappings,
            logical_snapshot_bytes_by_tier=totals,
            transfer_state_bytes=expected, transfer_wire_bytes=sum(r['wire_bytes'] for r in flows),
            transfer_flows=flows, routing_acknowledgments=[routing[k] for k in sorted(routing)],
            scope=original.SCOPE)
        result['transition_digest'] = digest(result)
        results.append(result)
    return results
