"""Representation-matched proposal operators; no objective or feasibility calls.

Normalized genes describe a deployment plan. Biological action names are search
mechanisms, never voting rules or authority. Randomness is local to the recorded
proposal seed so paid ancestry can be independently reconstructed.
"""
from __future__ import annotations

import math
import random

from abobft.common import ProtocolRejected


def vector(values, dimension=None):
    if not isinstance(values, (list, tuple)) or dimension is not None and len(values) != dimension:
        raise ProtocolRejected('normalized deployment vector shape differs')
    if not values or any(type(x) not in (int, float) or not math.isfinite(x) or not 0 <= x <= 1 for x in values):
        raise ProtocolRejected('normalized deployment genes must be finite in [0,1]')
    return [float(x) for x in values]


def clamp(values):
    return [min(1., max(0., x)) for x in values]


def propose(operator, parents, *, dimension, seed, indices=(), scale=.08,
            a=2., velocity=(), inertia=.729, c1=1.49445, c2=1.49445,
            target=None):
    """Return a detached vector and operator state, without looking at fitness."""
    if type(seed) is not int or type(dimension) is not int or dimension < 1:
        raise ProtocolRejected('integer proposal seed/dimension required')
    rng = random.Random(seed)
    parents = [vector(p, dimension) for p in parents]
    indices = list(indices)
    if any(type(i) is not int or not 0 <= i < dimension for i in indices) or len(set(indices)) != len(indices):
        raise ProtocolRejected('proposal block indices differ')
    state = {}
    if operator in {'scout', 'random', 'multistart_restart', 'population_seed', 'family_seed'}:
        result = [rng.random() for _ in range(dimension)]
    elif operator in {'honing', 'independent_block_search', 'stagnation_relocation'}:
        if len(parents) != 1:
            raise ProtocolRejected('single paid search parent required')
        result = parents[0][:]
        chosen = indices or [rng.randrange(dimension)]
        for i in chosen:
            result[i] = rng.random() if operator != 'honing' else result[i] + rng.gauss(0., scale)
    elif operator == 'topology_move':
        if len(parents) != 1 or not indices:
            raise ProtocolRejected('paid topology parent/block required')
        result = parents[0][:]
        # A coarse change to a topology coordinate can alter shard/tier counts,
        # assignments or hubs; the shared decoder alone decides its geometry.
        chosen = rng.choice(indices)
        result[chosen] += rng.choice((-1., 1.)) * rng.uniform(.34, .75)
    elif operator == 'family_donation':
        if len(parents) != 2 or not indices:
            raise ProtocolRejected('two paid parents and coherent donor block required')
        result = parents[0][:]
        for i in indices:
            result[i] = parents[1][i]
    elif operator in {'coordinate', 'structural'}:
        if len(parents) != 1 or not indices or type(target) not in (int, float) or not math.isfinite(target) or not 0 <= target <= 1:
            raise ProtocolRejected('paid deterministic neighborhood required')
        result = parents[0][:]
        for i in indices:
            result[i] = float(target)
    elif operator == 'ga_offspring':
        if len(parents) != 2:
            raise ProtocolRejected('two paid GA parents required')
        result = []
        for left, right in zip(*parents):
            alpha = rng.random()
            x = alpha * left + (1 - alpha) * right
            if rng.random() < 1 / dimension:
                x += rng.gauss(0., .15)
            result.append(x)
    elif operator == 'pso_step':
        if len(parents) != 3 or len(velocity) != dimension:
            raise ProtocolRejected('particle/personal/global paid parents and velocity required')
        if any(type(x) not in (int, float) or not math.isfinite(x) for x in velocity):
            raise ProtocolRejected('finite particle velocity required')
        particle, personal, best = parents
        velocities = [max(-.25, min(.25, inertia*v + c1*rng.random()*(p-x) + c2*rng.random()*(g-x)))
                      for x,p,g,v in zip(particle,personal,best,velocity)]
        result = [x+v for x,v in zip(particle, velocities)]
        state['velocity_after'] = velocities
    elif operator == 'gwo_step':
        if len(parents) != 4 or type(a) not in (int, float) or not math.isfinite(a) or not 0 <= a <= 2:
            raise ProtocolRejected('wolf and three paid leaders plus a in [0,2] required')
        wolf, *leaders = parents
        result = []
        for i in range(dimension):
            points=[]
            for leader in leaders:
                A=2*a*rng.random()-a;C=2*rng.random()
                points.append(leader[i]-A*abs(C*leader[i]-wolf[i]))
            result.append(sum(points)/3)
    else:
        raise ProtocolRejected('unknown deployment proposal operator')
    return clamp(result), state


def restrict(values, initial, indices):
    """Prospectively fixed decision genes; never invokes decoder or objective."""
    result=vector(values,len(initial));initial=vector(initial)
    for i in indices:
        result[i]=initial[i]
    return result
