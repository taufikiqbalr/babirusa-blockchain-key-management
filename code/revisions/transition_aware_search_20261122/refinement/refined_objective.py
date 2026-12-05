"""The identical reconfiguration-aware score without per-candidate full ledgers.

Public installed-state preparation is paid once per search for both objective
variants. Candidate-specific recovery durations are independently recomputed.
The complete final installation gate is unchanged. Offline auditing additionally
checks every feasible candidate duration against the original full ledger.
"""
from contextlib import contextmanager
import threading

from abobft.common import ProtocolRejected, digest
from abobft.stage6ad import model
from service_gate import waiting_cost
import prepared_handover
import transition_objective as original

SCHEMA = 'level2/reconfiguration-aware-search-objective/prepared-duration-v1'
VARIANTS = original.VARIANTS
prepare = original.prepare
_LOCK = threading.Lock()


def _score(plan, evaluation, prepared, snapshot, snapshot_digest, *, audit_full=False):
    original._require(type(evaluation) is dict and type(evaluation.get('feasible')) is bool
        and original._finite(evaluation.get('score')), 'complete finite paid objective')
    # Service evaluation returns a fresh object; a shallow outer copy preserves
    # all existing metric/component objects unchanged and does not mutate them.
    out = dict(evaluation)
    if not evaluation['feasible']:
        out['transition_search'] = dict(schema=SCHEMA, applied=False,
            reason='infeasible_service_objective', steady_score=evaluation['score'],
            snapshot_digest=snapshot_digest)
        return out
    values = evaluation['metrics']; utilization = values['max_utilization']
    original._require(original._finite(utilization) and utilization < 1, 'stable finite utilization')
    changed = plan != prepared.installed
    transition = prepared_handover.duration(prepared, plan) if changed else None
    if audit_full and changed:
        prepared_handover.verify_against_full(prepared, plan, transition)
    handover_ms = transition['duration_ms'] if transition else 0.
    pause = snapshot['switch_base_pause_ms'] + handover_ms if changed else snapshot['retain_pause_ms']
    recovery_ms = waiting_cost(pause, utilization, max(1e-9, snapshot['horizon_ms']))
    original._require(original._finite(recovery_ms), 'finite nonnegative recovery cost')
    out['score'] = evaluation['score'] + recovery_ms
    out['transition_search'] = dict(schema=SCHEMA, applied=True,
        snapshot_digest=snapshot_digest, changed=changed,
        steady_score=evaluation['score'], steady_latency_ms=values['forecast_global_ms'],
        resource_penalty_ms=evaluation['components']['resource_penalty_ms'],
        recovery_wait_ms=recovery_ms, handover_ms=handover_ms,
        pause_ms=pause, remaining_drain_ms=snapshot['remaining_drain_ms'] if changed else 0.,
        horizon_ms=snapshot['horizon_ms'], handover_evaluation='exact_duration_full_ledger_checked_offline')
    return out


@contextmanager
def context(case, prepared_forecast, snapshot, variant, *, audit_full=False):
    original._require(variant in VARIANTS, 'known objective variant')
    original._require(snapshot == prepare(case, prepared_forecast, snapshot['search_start_wall_ms']),
        'unmodified public-state snapshot')
    if not _LOCK.acquire(blocking=False):
        raise ProtocolRejected('refined objective requires serial nonnested contexts')
    previous = model.evaluate
    try:
        # This measured setup occurs before allocating the remaining engine CPU.
        # It is identical for the transition and steady-objective controls.
        prepared = prepared_handover.prepare(case, prepared_forecast['installed_plan'])
        original._require(prepared.case_digest == snapshot['case_digest'] and
            prepared.installed_digest == snapshot['installed_plan_digest'], 'prepared public context')
        snapshot_digest = digest(snapshot)
        def evaluate(other_case, plan):
            original._require(other_case is case, 'one public case per search')
            evaluation = previous(other_case, plan)
            return (_score(plan, evaluation, prepared, snapshot, snapshot_digest, audit_full=audit_full)
                if variant == 'transition' else evaluation)
        model.evaluate = evaluate
        yield
    finally:
        model.evaluate = previous
        _LOCK.release()


def restored():
    return not _LOCK.locked()
