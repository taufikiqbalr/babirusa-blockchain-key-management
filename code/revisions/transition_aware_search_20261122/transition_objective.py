"""Stationary reconfiguration-aware fitness shared by every selector.

The underlying service objective and feasibility constraints are preserved.
One public-state snapshot fixes the recovery forecast during a search; measured
full callback wall time still enters the unchanged installation gate. No future
service outcomes, objective memoization, or BFT voting changes are introduced.
"""
from contextlib import contextmanager
from copy import deepcopy
import math
import threading

from abobft.common import ProtocolRejected, digest
from abobft.stage6ad import model
import deployment
import release_scheduler
from service_gate import waiting_cost

SCHEMA = 'level2/reconfiguration-aware-search-objective/v1'
VARIANTS = ('steady', 'transition')
_LOCK = threading.Lock()


def _require(condition, message):
    if not condition:
        raise ProtocolRejected('transition objective: ' + message)


def _finite(value):
    return type(value) in (int, float) and math.isfinite(value) and value >= 0


def prepare(case, prepared_forecast, selection_wall_ms):
    """Freeze only information visible before the search starts."""
    p = prepared_forecast
    _require(p['kind'] == 'causal', 'causal public forecast required')
    _require(digest(case) == p['case_digest'], 'matching public case')
    _require(_finite(selection_wall_ms), 'nonnegative search-start elapsed time')
    projection = release_scheduler.project(p['release_projection'], selection_wall_ms)
    return dict(schema=SCHEMA, case_digest=p['case_digest'],
        installed_plan_digest=digest(p['installed_plan']),
        observation_digest=p['observation_digest'],
        search_start_wall_ms=float(selection_wall_ms),
        horizon_ms=p['horizon_ms'],
        remaining_drain_ms=projection['remaining_drain_ms'],
        switch_base_pause_ms=selection_wall_ms + projection['remaining_drain_ms'],
        retain_pause_ms=selection_wall_ms + p['backlog']['transient_excess_ms'],
        release_projection_digest=digest(projection),
        score_definition='steady latency plus resource penalty plus finite-horizon recovery waiting cost',
        scope='Stationary public-state approximation; final gate uses actual elapsed selection time.')


def score(case, plan, evaluation, installed_plan, snapshot):
    """Add the same deterministic transition term to one already-paid objective.

    The exact handover model is recomputed for each feasible changed candidate.
    Its CPU and elapsed time belong to that candidate's objective call. Invalid
    and repeated proposals remain paid by the search engine as before.
    """
    _require(snapshot.get('schema') == SCHEMA, 'known snapshot schema')
    _require(digest(case) == snapshot['case_digest'], 'snapshot public case')
    _require(digest(installed_plan) == snapshot['installed_plan_digest'], 'snapshot installed plan')
    _require(type(evaluation) is dict and type(evaluation.get('feasible')) is bool
        and _finite(evaluation.get('score')), 'complete finite paid objective')
    out = deepcopy(evaluation)
    if not evaluation['feasible']:
        out['transition_search'] = dict(schema=SCHEMA, applied=False,
            reason='infeasible_service_objective', steady_score=evaluation['score'],
            snapshot_digest=digest(snapshot))
        return out
    values = evaluation['metrics']
    utilization = values['max_utilization']
    _require(_finite(utilization) and utilization < 1, 'stable finite utilization')
    changed = plan != installed_plan
    transition = deployment.handover(case, installed_plan, plan) if changed else None
    handover_ms = transition['duration_ms'] if transition else 0.
    pause = snapshot['switch_base_pause_ms'] + handover_ms if changed else snapshot['retain_pause_ms']
    recovery_ms = waiting_cost(pause, utilization, max(1e-9, snapshot['horizon_ms']))
    _require(_finite(recovery_ms), 'finite nonnegative recovery cost')
    out['score'] = evaluation['score'] + recovery_ms
    out['transition_search'] = dict(schema=SCHEMA, applied=True,
        snapshot_digest=digest(snapshot), changed=changed,
        steady_score=evaluation['score'], steady_latency_ms=values['forecast_global_ms'],
        resource_penalty_ms=evaluation['components']['resource_penalty_ms'],
        recovery_wait_ms=recovery_ms, handover_ms=handover_ms,
        pause_ms=pause, remaining_drain_ms=snapshot['remaining_drain_ms'] if changed else 0.,
        horizon_ms=snapshot['horizon_ms'],
        transition_digest=transition['transition_digest'] if transition else None)
    return out


@contextmanager
def context(case, prepared_forecast, snapshot, variant):
    """Wrap the already-installed common service evaluator, then restore it."""
    _require(variant in VARIANTS, 'known objective variant')
    _require(snapshot == prepare(case, prepared_forecast, snapshot['search_start_wall_ms']),
        'unmodified public-state snapshot')
    if not _LOCK.acquire(blocking=False):
        raise ProtocolRejected('transition objective requires serial nonnested contexts')
    previous = model.evaluate
    try:
        def evaluate(other_case, plan):
            _require(other_case is case, 'one public case per search')
            evaluation = previous(other_case, plan)
            return (score(other_case, plan, evaluation, prepared_forecast['installed_plan'], snapshot)
                if variant == 'transition' else evaluation)
        model.evaluate = evaluate
        yield
    finally:
        model.evaluate = previous
        _LOCK.release()


def restored():
    return not _LOCK.locked()
