"""Pure, replayable categorical proposals for specialized family search.

These functions never call the deployment decoder, cost model, a future trace,
or a feasibility oracle. Whole-block donation is an existing recombination idea;
the biological analogy does not make it a new mathematical primitive.
"""
from __future__ import annotations

import random

from abobft.common import ProtocolRejected
from abobft.stage6ad.operators import vector


def propose(operator, parents, *, dimension, seed, indices=(), targets=()):
    if type(seed) is not int or type(dimension) is not int or dimension < 1:
        raise ProtocolRejected('AE integer proposal seed/dimension required')
    rows = [vector(row, dimension) for row in parents]
    indices = list(indices)
    if len(indices) != len(set(indices)) or any(type(i) is not int or not 0 <= i < dimension for i in indices):
        raise ProtocolRejected('AE distinct valid proposal coordinates required')
    rng = random.Random(seed)
    if operator == 'independent_scout':
        if rows or indices or targets:
            raise ProtocolRejected('AE scout has no paid parent or fixed coordinates')
        return [rng.random() for _ in range(dimension)], {}
    if operator == 'family_donation':
        if len(rows) != 2 or not indices or targets:
            raise ProtocolRejected('AE donation requires two paid parents and whole block')
        child = rows[0][:]
        for index in indices:
            child[index] = rows[1][index]
        return child, {}
    if operator in ('family_honing', 'matched_honing'):
        if len(rows) != 1 or not indices or len(targets) != len(indices):
            raise ProtocolRejected('AE categorical honing requires one paid parent and targets')
        child = rows[0][:]
        checked = vector(targets)
        for index, target in zip(indices, checked):
            child[index] = target
        return child, {}
    if operator == 'island_relocation':
        if len(rows) != 1 or not indices or targets:
            raise ProtocolRejected('AE relocation requires one paid parent and declared block')
        child = rows[0][:]
        for index in indices:
            child[index] = rng.random()
        return child, {}
    raise ProtocolRejected('AE unknown categorical proposal operator')
