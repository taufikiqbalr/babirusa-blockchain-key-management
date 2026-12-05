"""Semantic Level 2 neighborhoods using public metadata and paid parent plans.

This module never evaluates the objective. Split/merge descriptors are refreshed
from the current parent; all accepted proposals still require a complete paid
objective call. Biological names describe the optimizer, not these engineering
representation operations.
"""
from __future__ import annotations

from copy import deepcopy
from math import hypot

from abobft.common import ProtocolRejected
from abobft.stage6ad import architecture
from abobft.stage6aj import search as aj

VERSION = 'semantic-level2-neighborhood/v1'


def _coord(index, count):
    return (index + .5) / count


def _center(points, weights, members):
    total = sum(weights[i] for i in members)
    return tuple(sum(weights[i]*points[i][axis] for i in members)/total for axis in (0,1))


def _distance(left, right):
    return hypot(left[0]-right[0], left[1]-right[1])


def _resize_labels(labels, target, points, weights):
    """Append splits/remove final labels while preserving unaffected labels.

    Splits choose the largest offered-load splittable group and its farthest
    public point as the new seed. Two nearest-seed groups keep both seed points,
    so occupancy needs no arbitrary decoder repair. A merge removes the highest
    label into the nearest lower-label weighted centroid. No cost oracle is used.
    """
    labels = list(labels)
    count = max(labels)+1
    events = []
    while count < target:
        groups = [[i for i,label in enumerate(labels) if label == k] for k in range(count)]
        choices = [k for k,members in enumerate(groups) if len(members) > 1]
        if not choices:
            raise ProtocolRejected('No occupied group can be split')
        parent = min(choices, key=lambda k:(-sum(weights[i] for i in groups[k]),k))
        members = groups[parent]
        centroid = _center(points,weights,members)
        first = min(members,key=lambda i:(_distance(points[i],centroid),i))
        second = min((i for i in members if i != first),
            key=lambda i:(-_distance(points[i],points[first]),i))
        moved = [i for i in members if i == second or i != first and
            _distance(points[i],points[second]) < _distance(points[i],points[first])]
        for i in moved:
            labels[i] = count
        events.append(dict(kind='split', source=parent, destination=count, moved_items=moved))
        count += 1
    while count > target:
        removed = count-1
        members = [i for i,label in enumerate(labels) if label == removed]
        origin = _center(points,weights,members)
        destination = min(range(removed), key=lambda k:(
            _distance(origin,_center(points,weights,[i for i,label in enumerate(labels) if label == k])),k))
        for i in members:
            labels[i] = destination
        events.append(dict(kind='merge', source=removed,destination=destination,moved_items=members))
        count -= 1
    return labels,events


def _repair_occupancy(labels, count, weights):
    """Stable explicit repair after removed shards empty a retained region.

    Move the least-load shard from an occupied group with more than one shard.
    This is deterministic structural admission, never a fitness calculation.
    """
    labels = list(labels)
    events = []
    for empty in sorted(set(range(count))-set(labels)):
        candidates = [i for i,label in enumerate(labels) if labels.count(label) > 1]
        chosen = min(candidates,key=lambda i:(weights[i],i))
        previous = labels[chosen]
        labels[chosen] = empty
        events.append(dict(kind='restore_occupancy',source=previous,destination=empty,moved_items=[chosen]))
    return labels,events


def _set_chain(case, vector, tier, index, *, hub, size, leader=None):
    fields = architecture.layout(case)
    size = max(size,3*case['security']['f_min'][tier]+1)
    pool = case['node_pools'][f'{tier}-{index}'][str(hub)][:size]
    if leader is None:
        leader = min(range(size), key=lambda i:(-pool[i]['availability'],pool[i]['cpu_factor'],pool[i]['id']))
    if tier == 'global':
        hub_axis,size_axis,leader_axis = fields['global_hub'][0],fields['global_size'][0],fields['global_leader'][0]
    else:
        hub_axis,size_axis,leader_axis = fields[tier+'_hubs'][index],fields[tier+'_sizes'][index],fields[tier+'_leaders'][index]
    vector[hub_axis] = _coord(hub,len(case[tier+'_hubs']))
    vector[size_axis] = _coord(architecture.SIZES.index(size),len(architecture.SIZES))
    vector[leader_axis] = _coord(leader,size)


def _nearest_hub(case,tier,position):
    return min(range(len(case[tier+'_hubs'])),key=lambda i:(
        _distance(position,(case[tier+'_hubs'][i]['x'],case[tier+'_hubs'][i]['y'])),i))


def count_transition(case, center, shards, regions):
    """Build one complete semantic count move, without decoding alternatives.

    Existing labels survive a split; merging removes final labels. Only chain
    groups whose public membership changes are recentered. New committees start
    at the configured safety floor. Existing sizes persist subject to the common
    decoder's resource repair, and every candidate still pays that decoder/model.
    """
    if shards not in architecture.SHARDS or regions not in architecture.REGIONS or regions > shards:
        raise ProtocolRejected('Supported ordered shard/region counts required')
    plan = center['plan']
    if plan is None:
        raise ProtocolRejected('A decoded paid parent is required')
    vector = architecture.encode(case,plan)
    fields = architecture.layout(case)
    points = [(site['x'],site['y']) for site in case['sites']]
    weights = [site['rate_per_s'] for site in case['sites']]
    sites,local_events = _resize_labels(plan['site_to_shard'],shards,points,weights)
    vector[0],vector[1] = _coord(architecture.SHARDS.index(shards),3),_coord(architecture.REGIONS.index(regions),3)
    for i,label in enumerate(sites):
        vector[fields['site_assignment'][i]] = _coord(label,shards)
    shard_weights = [sum(weight for weight,label in zip(weights,sites) if label == k) for k in range(shards)]
    local_points = []
    initial_regions = plan['shard_to_region'][:shards]
    for event in local_events:
        if event['kind'] == 'split':
            initial_regions.append(initial_regions[event['source']])
    for k in range(shards):
        members = [i for i,label in enumerate(sites) if label == k]
        old_members = [i for i,label in enumerate(plan['site_to_shard']) if label == k]
        if k < plan['S'] and members == old_members:
            row = plan['local_chains'][k]
            hub = row['hub']
        else:
            hub = _nearest_hub(case,'local',_center(points,weights,members))
            size = plan['local_chains'][k]['n'] if k < plan['S'] else 3*case['security']['f_min']['local']+1
            _set_chain(case,vector,'local',k,hub=hub,size=size)
        local_points.append((case['local_hubs'][hub]['x'],case['local_hubs'][hub]['y']))
    # When a smaller local tier leaves fewer shards than old regions, first
    # explicitly coalesce high region labels; lower labels retain their identity.
    old_regions = min(plan['R'],shards)
    initial_regions = [min(value,old_regions-1) for value in initial_regions]
    initial_regions,occupancy_events = _repair_occupancy(initial_regions,old_regions,shard_weights)
    regional_labels,regional_events = _resize_labels(initial_regions,regions,local_points,shard_weights)
    for i,label in enumerate(regional_labels):
        vector[fields['shard_regions'][i]] = _coord(label,regions)
    for k in range(regions):
        members = [i for i,label in enumerate(regional_labels) if label == k]
        old_members = [i for i,label in enumerate(plan['shard_to_region']) if label == k]
        changed_local = any(plan['local_chains'][i]['hub'] != min(7,int(vector[fields['local_hubs'][i]]*8))
            for i in members if i < plan['S'])
        if k >= plan['R'] or members != old_members or changed_local:
            hub = _nearest_hub(case,'regional',_center(local_points,shard_weights,members))
            size = plan['regional_chains'][k]['n'] if k < plan['R'] else 3*case['security']['f_min']['regional']+1
            _set_chain(case,vector,'regional',k,hub=hub,size=size)
    indices = [i for i,(old,new) in enumerate(zip(center['vector'],vector)) if old != new]
    # No-op descriptors are explicit paid candidates if admission exhausts.
    if not indices:
        indices = [0,1]
    return dict(indices=indices,targets=[vector[i] for i in indices],geometry='semantic_count_pair',
        target_shards=shards,target_regions=regions,
        guidance_context_call_id=center['call_id'],local_transitions=local_events,
        regional_transitions=occupancy_events+regional_events,
        public_rule='label_preserving_load_split_geometry_merge',
        public_leader_rule='max_availability_then_min_cpu_then_id',neighborhood_version=VERSION)


def descriptors(case,center,role,rng):
    """Alternate semantic count work and unchanged AJ non-count work."""
    original = aj._path_descriptors(case,center,role,rng)
    if role != 'topology' or center['plan'] is None:
        return original
    # Eight distinct feasible count pairs; (S=2,R=4) aliases (2,2) in the decoder.
    count_tasks = [dict(geometry='semantic_count_pair',target_shards=s,target_regions=r,
        indices=[0,1],targets=[_coord(si,3),_coord(ri,3)])
        for si,s in enumerate(architecture.SHARDS) for ri,r in enumerate(architecture.REGIONS) if r <= s]
    other = [row for row in original if row['geometry'] != 'count_pair']
    result=[]
    for i in range(max(len(count_tasks),len(other))):
        if i < len(count_tasks):
            result.append(count_tasks[i])
        if i < len(other):
            result.append(other[i])
    return result


def refresh(case,center,description):
    if description['geometry'] != 'semantic_count_pair':
        return aj._refresh_path_description(case,center,description)
    result = count_transition(case,center,description['target_shards'],description['target_regions'])
    result['source_call_id'] = description.get('source_call_id',center['call_id'])
    return result


def branch_trait(plan,branch):
    return dict(branch=branch,sites=[i for i,label in enumerate(plan['site_to_shard']) if label == branch],
        parent_region=plan['shard_to_region'][branch],chain=deepcopy(plan['local_chains'][branch]))


def branch_descriptors(case,recipient,donor):
    """Paid donor branch fragments, ordered by public recipient offered load.

    Fixed index transplantation is attempted only for equal active chain counts.
    Admission later rejects repair that changes any unrelated committee, any
    untouched site's route, or any other shard's regional parent.
    """
    old,source=recipient['plan'],donor['plan']
    if old is None or source is None or (old['S'],old['R']) != (source['S'],source['R']):
        return []
    fields=architecture.layout(case)
    order=sorted(range(old['S']),key=lambda k:(-sum(case['sites'][i]['rate_per_s']
        for i,label in enumerate(old['site_to_shard']) if label == k),k))
    result=[]
    for k in order:
        if branch_trait(old,k) == branch_trait(source,k):
            continue
        affected=[i for i in range(case['site_count']) if old['site_to_shard'][i] == k or source['site_to_shard'][i] == k]
        indices=[fields[name][k] for name in ('local_hubs','local_sizes','local_leaders','shard_regions')]
        indices += [fields['site_assignment'][i] for i in affected]
        result.append(dict(indices=indices,geometry='paid_local_branch_transfer',branch=k,
            affected_sites=affected,donor_call_id=donor['call_id'],recipient_call_id=recipient['call_id'],
            donor_branch_trait=branch_trait(source,k),neighborhood_version=VERSION))
    return result


def genuine_branch_transfer(recipient,donor,child,description):
    if child is None:
        return False
    k=description['branch']
    if (child['S'],child['R']) != (recipient['S'],recipient['R']):
        return False
    if branch_trait(child,k) != branch_trait(donor,k) or branch_trait(child,k) == branch_trait(recipient,k):
        return False
    if child['regional_chains'] != recipient['regional_chains'] or child['global_chain'] != recipient['global_chain']:
        return False
    if any(child['local_chains'][i] != recipient['local_chains'][i] or
           child['shard_to_region'][i] != recipient['shard_to_region'][i]
           for i in range(child['S']) if i != k):
        return False
    affected=set(description['affected_sites'])
    return all(child['site_to_shard'][i] == recipient['site_to_shard'][i]
        for i in range(len(child['site_to_shard'])) if i not in affected)
