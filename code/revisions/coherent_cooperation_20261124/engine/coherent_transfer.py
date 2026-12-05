"""Small physical-chain donation masks; no objective or decoder calls.

Donors and recipients are already paid rows from the same objective context.
The caller owns bounded structural screening, all CPU charges, fresh complete
evaluation, and acceptance. See review/MATHEMATICAL_REVIEW.md for prior art.
"""
from __future__ import annotations

from copy import deepcopy

from abobft.common import ProtocolRejected
from abobft.stage6ad import architecture

VERSION = 'family-coherent-chain-mixing/v1'
MODES = ('triplet', 'linked')


def chains(plan):
    """Physical chain identity -> decoded committee, preserving tier order."""
    return {row['chain']: row for row in plan['local_chains']
            + plan['regional_chains'] + [plan['global_chain']]}


def _coordinates(case, row):
    """Encode actual decoded categories, never inherit raw latent keys."""
    tier = row['tier']
    index = int(row['chain'].rsplit('-', 1)[1])
    fields = architecture.layout(case)
    if tier == 'global':
        indices = [fields['global_hub'][0], fields['global_size'][0],
                   fields['global_leader'][0]]
    else:
        indices = [fields[tier + suffix][index]
                   for suffix in ('_hubs', '_sizes', '_leaders')]
    targets = [(row['hub'] + .5) / len(case[tier + '_hubs']),
               (architecture.SIZES.index(row['n']) + .5) / len(architecture.SIZES),
               (row['members'].index(row['leader']) + .5) / row['n']]
    return indices, targets


def _descriptor(case, recipient, donor, names, kind):
    source = chains(donor['plan'])
    indices, targets = [], []
    for name in names:
        positions, values = _coordinates(case, source[name])
        indices.extend(positions)
        targets.extend(values)
    return dict(indices=indices, targets=targets,
                geometry='physical_chain_triplet_transfer',
                block_kind=kind, chain_ids=list(names), changed_chain_count=len(names),
                donor_call_id=donor['call_id'], recipient_call_id=recipient['call_id'],
                expected_chain_traits={name: deepcopy(source[name]) for name in names},
                canonical_donor_coordinates=True, linked_cooperation_version=VERSION,
                source_policy='paid_donor', random_control=False,
                descriptor_order='interleaved_pair_single' if kind != 'single_chain'
                else 'physical_chain_order')


def descriptors(case, recipient, donor, *, mode='linked'):
    """Return semantic single-chain masks or interleaved pair/single masks.

    Pairs are local--regional followed by regional--global in physical order;
    the result interleaves pair[0], single[0], pair[1], single[1], ... . Both
    source chains must change. Local parent identity must match in both plans.
    Total active counts need not match. No candidate is decoded or scored.
    """
    if mode not in MODES:
        raise ProtocolRejected('Declared chain cooperation mode required')
    target, source = recipient.get('plan'), donor.get('plan')
    if target is None or source is None:
        return []
    old, new = chains(target), chains(source)
    changed = [name for name in old if name in new and old[name] != new[name]]
    changed_set = set(changed)
    singles = [_descriptor(case, recipient, donor, [name], 'single_chain')
               for name in changed]
    if mode == 'triplet':
        return singles
    pairs = []
    for shard in range(min(target['S'], source['S'])):
        parent = target['shard_to_region'][shard]
        names = [f'local-{shard}', f'regional-{parent}']
        if source['shard_to_region'][shard] == parent and all(
                name in changed_set for name in names):
            pairs.append(_descriptor(case, recipient, donor, names, 'local_regional'))
    for region in range(min(target['R'], source['R'])):
        names = [f'regional-{region}', 'global-0']
        if all(name in changed_set for name in names):
            pairs.append(_descriptor(case, recipient, donor, names, 'regional_global'))
    result = []
    for index in range(max(len(singles), len(pairs))):
        if index < len(pairs):
            result.append(pairs[index])
        if index < len(singles):
            result.append(singles[index])
    for row in result:
        row['descriptor_order'] = 'interleaved_pair_single'
    return result


def _public_chain(case, name, hub, size, leader_slot):
    tier = name.rsplit('-', 1)[0]
    members = case['node_pools'][name][str(hub)][:size]
    ids = [member['id'] for member in members]
    return dict(chain=name, tier=tier, hub=hub, n=size, f=(size - 1) // 3,
                q=2 * ((size - 1) // 3) + 1, members=ids,
                domains=[member['domain'] for member in members],
                leader=ids[leader_slot])


def random_control(case, recipient, descriptor, rng):
    """Same chosen mask, public random triplets independent of donor values.

    Uniform over valid (hub,size,leader-slot) triples excluding the recipient
    triple for each chain. Safety floors and admitted pool sizes are enforced;
    whole-architecture resource feasibility is left to the identical decoder
    screen. Availability of this shared mask is donor-conditioned, so this is
    a source-information control, not a donor-free scheduling baseline.
    """
    old = chains(recipient['plan'])
    result = deepcopy(descriptor)
    result['source_policy'] = 'public_random_same_mask'
    result['random_control'] = True
    result['mask_donor_call_id'] = result.pop('donor_call_id')
    result['canonical_donor_coordinates'] = False
    result['random_sampling'] = 'uniform_public_triplets_excluding_recipient'
    result['expected_chain_traits'] = {}
    result['indices'], result['targets'] = [], []
    for name in result['chain_ids']:
        current = old[name]
        tier = current['tier']
        options = []
        for hub in range(len(case[tier + '_hubs'])):
            pool = case['node_pools'][name][str(hub)]
            for size in architecture.SIZES:
                if (size - 1) // 3 < case['security']['f_min'][tier] or len(pool) < size:
                    continue
                for slot in range(size):
                    if (hub, size, pool[slot]['id']) != (
                            current['hub'], current['n'], current['leader']):
                        options.append((hub, size, slot))
        if not options:
            raise ProtocolRejected('No changed public chain triplet available')
        hub, size, slot = options[rng.randrange(len(options))]
        row = _public_chain(case, name, hub, size, slot)
        result['expected_chain_traits'][name] = row
        positions, values = _coordinates(case, row)
        result['indices'].extend(positions)
        result['targets'].extend(values)
    return result


def genuine_transfer(recipient, donor, child, descriptor):
    """Exact target and outside preservation after the caller's decoder.

    For random controls, donor values are deliberately ignored; expected
    traits are independently sampled public values. Physical identities,
    adjacency, both changed members of a pair, counts and routes are checked.
    The caller still must perform ordinary full-plan feasibility validation.
    """
    if child is None or recipient is None or descriptor.get('geometry') != 'physical_chain_triplet_transfer':
        return False
    try:
        names = descriptor['chain_ids']
        if not names or len(names) not in (1, 2) or len(set(names)) != len(names):
            return False
        if descriptor['changed_chain_count'] != len(names):
            return False
        if any(child[key] != recipient[key]
               for key in ('schema', 'S', 'R', 'site_to_shard', 'shard_to_region')):
            return False
        old, result = chains(recipient), chains(child)
        expected = descriptor['expected_chain_traits']
        if old.keys() != result.keys() or set(expected) != set(names):
            return False
        if any(name not in old or result[name] != expected[name]
               or result[name] == old[name] for name in names):
            return False
        if any(result[name] != row for name, row in old.items() if name not in names):
            return False
        kind = descriptor['block_kind']
        if len(names) == 1:
            if kind != 'single_chain':
                return False
        elif kind == 'local_regional':
            shard = int(names[0].removeprefix('local-'))
            region = int(names[1].removeprefix('regional-'))
            if names != [f'local-{shard}', f'regional-{region}'] or recipient['shard_to_region'][shard] != region:
                return False
            if donor is None or shard >= donor['S'] or donor['shard_to_region'][shard] != region:
                return False
        elif kind == 'regional_global':
            region = int(names[0].removeprefix('regional-'))
            if names != [f'regional-{region}', 'global-0']:
                return False
        else:
            return False
        if descriptor['source_policy'] == 'paid_donor':
            source = chains(donor)
            return all(name in source and source[name] == expected[name] for name in names)
        return descriptor['source_policy'] == 'public_random_same_mask'
    except (KeyError, ValueError, TypeError, IndexError):
        return False
