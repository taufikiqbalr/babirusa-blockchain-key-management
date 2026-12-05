"""Common installed-reference Level 2 restrictions and public pilot proposals.

No objective is called in this module. Every candidate submitted by the common
controller, including repeated/failed candidates, is separately paid.
"""
from contextlib import contextmanager
from copy import deepcopy
from math import hypot
import threading

from abobft.common import ProtocolRejected
from abobft.stage6ad import architecture
import architecture_moves as semantic

MODES=('fixed_topology','fixed_counts','full')
_ORIGINAL=architecture.decode
_LOCK=threading.Lock()


def check(case,plan,reference,mode):
    if mode not in MODES:raise ProtocolRejected('Unknown installed architecture mode')
    architecture.validate_plan(case,plan)
    if mode=='fixed_topology' and architecture.block_traits(plan,'topology')!=architecture.block_traits(reference,'topology'):
        raise ProtocolRejected('Installed topology restriction violated')
    if mode in ('fixed_topology','fixed_counts') and (plan['S'],plan['R'])!=(reference['S'],reference['R']):
        raise ProtocolRejected('Installed count restriction violated')
    return True


def allowed(case,plan,reference,mode):
    try:return check(case,plan,reference,mode)
    except (ProtocolRejected,KeyError,TypeError,ValueError,IndexError):return False


@contextmanager
def context(case,reference,mode):
    if mode not in MODES:raise ProtocolRejected('Unknown installed architecture mode')
    if not _LOCK.acquire(blocking=False):raise ProtocolRejected('Controller modes require isolated nonnested contexts')
    previous=architecture.decode
    try:
        if previous is not _ORIGINAL:raise ProtocolRejected('Unexpected preexisting decoder replacement')
        architecture.validate_plan(case,reference)
        vector=architecture.encode(case,reference)
        indices=architecture.blocks(case)['topology'] if mode=='fixed_topology' else [0,1] if mode=='fixed_counts' else []
        locked={i:vector[i] for i in indices}
        def decode(other,values):
            if other is not case:raise ProtocolRejected('Controller restriction belongs to one public case')
            values=list(values)
            if len(values)!=architecture.dimensions(case):raise ProtocolRejected('Controller vector dimension')
            for i,value in locked.items():values[i]=value
            result=_ORIGINAL(case,values)
            check(case,result,reference,mode)
            return result
        architecture.decode=decode
        yield
    finally:
        architecture.decode=previous
        _LOCK.release()


def restored():return not _LOCK.locked() and architecture.decode is _ORIGINAL


def _center(points,weights):
    total=sum(weights)
    return tuple(sum(point[k]*weight for point,weight in zip(points,weights))/total for k in (0,1))


def _nearest(hubs,point):
    return min(range(len(hubs)),key=lambda i:(hypot(hubs[i]['x']-point[0],hubs[i]['y']-point[1]),i))


def _all_leaders(case,reference,vector,floors=False):
    fields=architecture.layout(case)
    for tier,rows in (('local',reference['local_chains']),('regional',reference['regional_chains']),('global',[reference['global_chain']])):
        for index,row in enumerate(rows):
            size=3*case['security']['f_min'][tier]+1 if floors else row['n']
            semantic._set_chain(case,vector,tier,index,hub=row['hub'],size=size)
    return vector


def _placement(case,reference,*,reroute):
    vector=architecture.encode(case,reference);fields=architecture.layout(case)
    points=[(site['x'],site['y']) for site in case['sites']]
    weights=[site['rate_per_s'] for site in case['sites']]
    assignments=list(reference['site_to_shard'])
    if reroute:
        hubs=[case['local_hubs'][row['hub']] for row in reference['local_chains']]
        assignments=architecture._surjective([_nearest(hubs,p) for p in points],reference['S'])
    local_positions=[];local_weights=[]
    for shard,row in enumerate(reference['local_chains']):
        members=[i for i,k in enumerate(assignments) if k==shard]
        point=_center([points[i] for i in members],[weights[i] for i in members])
        hub=_nearest(case['local_hubs'],point)
        semantic._set_chain(case,vector,'local',shard,hub=hub,size=row['n'])
        local_positions.append((case['local_hubs'][hub]['x'],case['local_hubs'][hub]['y']))
        local_weights.append(sum(weights[i] for i in members))
    parents=list(reference['shard_to_region'])
    if reroute:
        hubs=[case['regional_hubs'][row['hub']] for row in reference['regional_chains']]
        parents=architecture._surjective([_nearest(hubs,p) for p in local_positions],reference['R'])
    regional_positions=[];regional_weights=[]
    for region,row in enumerate(reference['regional_chains']):
        members=[i for i,k in enumerate(parents) if k==region]
        point=_center([local_positions[i] for i in members],[local_weights[i] for i in members])
        hub=_nearest(case['regional_hubs'],point)
        semantic._set_chain(case,vector,'regional',region,hub=hub,size=row['n'])
        regional_positions.append((case['regional_hubs'][hub]['x'],case['regional_hubs'][hub]['y']))
        regional_weights.append(sum(local_weights[i] for i in members))
    hub=_nearest(case['global_hubs'],_center(regional_positions,regional_weights))
    semantic._set_chain(case,vector,'global',0,hub=hub,size=reference['global_chain']['n'])
    for i,label in enumerate(assignments):vector[fields['site_assignment'][i]]=(label+.5)/reference['S']
    for i,label in enumerate(parents):vector[fields['shard_regions'][i]]=(label+.5)/reference['R']
    return vector


def pilot_specs(case,installed):
    """Seven prospectively fixed pure proposals shared by every selector/policy."""
    initial=architecture.encode(case,installed)
    center=dict(call_id=0,plan=installed,vector=initial)
    specs=[dict(name='incumbent',mode='fixed_topology',vector=initial),
        dict(name='public_leaders',mode='fixed_topology',vector=_all_leaders(case,installed,initial[:])),
        dict(name='floor_sizes_public_leaders',mode='fixed_topology',vector=_all_leaders(case,installed,initial[:],True)),
        dict(name='public_centroid_placement',mode='fixed_counts',vector=_placement(case,installed,reroute=False)),
        dict(name='public_nearest_routing_placement',mode='fixed_counts',vector=_placement(case,installed,reroute=True))]
    si=architecture.SHARDS.index(installed['S']);ri=architecture.REGIONS.index(installed['R'])
    for delta,name in ((-1,'semantic_smaller_counts'),(1,'semantic_larger_counts')):
        shards=architecture.SHARDS[max(0,min(2,si+delta))]
        regions=min(shards,architecture.REGIONS[max(0,min(2,ri+delta))])
        desc=semantic.count_transition(case,center,shards,regions)
        vector=initial[:]
        for index,value in zip(desc['indices'],desc['targets']):vector[index]=value
        specs.append(dict(name=name,mode='full',vector=vector,description=desc))
    return specs
