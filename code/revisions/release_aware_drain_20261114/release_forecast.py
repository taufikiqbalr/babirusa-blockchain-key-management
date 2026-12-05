"""Isolated release-aware replacement of the legacy drain term only."""
from copy import copy
import causal_forecast as legacy
import release_scheduler

configuration = legacy.configuration
metrics = legacy.metrics
prepare_candidates = legacy.prepare_candidates


def prepare(case, incumbent_row, observation, kind='causal'):
    p = legacy.prepare(case, incumbent_row, observation, kind)
    if kind == 'causal':
        p['release_projection'] = release_scheduler.prepare(case, incumbent_row, observation, backlog=p['backlog'])
    p['forecast_variant'] = 'release_aware'
    return p


def choose(case, paid_rows, prepared, selection_wall_ms, *, candidates=None):
    projection = (release_scheduler.project(prepared['release_projection'], selection_wall_ms)
        if prepared['kind'] == 'causal' else None)
    # Adapt only the residual-drain input to the frozen gate. This algebraic
    # injection leaves its horizon, retain cost, thresholds and candidate set
    # unchanged. The original envelope remains an explicitly labelled diagnostic.
    injected = copy(prepared)
    if projection is not None:
        injected['predicted_initial_drain_ms'] = selection_wall_ms + projection['remaining_drain_ms']
    out = legacy.choose(case, paid_rows, injected, selection_wall_ms, candidates=candidates)
    out['predicted_initial_drain_ms'] = prepared['predicted_initial_drain_ms']
    out['initial_drain_label'] = 'Legacy immediate-flush envelope, diagnostic only for this variant'
    out['forecast_variant'] = 'release_aware'
    out['drain_projection'] = projection
    return out
