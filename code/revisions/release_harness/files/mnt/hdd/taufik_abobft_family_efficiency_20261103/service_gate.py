"""Common public, dimensionally consistent installation gate for Level 2.

No future trace or extra objective call is permitted here. Candidate forecasts
come exclusively from the selector's paid ledger. Handover forecasts use the
unchanged declared administrative engineering model.
"""
from copy import deepcopy
import math
from abobft.common import ProtocolRejected, digest
import deployment


def configuration():
    return dict(horizon_ms=3000., hysteresis_fraction=.02,
        minimum_improvement_ms=5., candidate_limit=5,
        drain_proxy='paid_incumbent_forecast_global_ms',
        utilization_proxy='paid_max_utilization', snapshot=deployment.configuration())


def waiting_cost(pause_ms, utilization, horizon_ms):
    if not (math.isfinite(pause_ms) and pause_ms >= 0 and
            math.isfinite(utilization) and 0 <= utilization < 1 and
            math.isfinite(horizon_ms) and horizon_ms > 0):
        raise ProtocolRejected('Finite nonnegative pause, subcritical utilization and positive horizon required')
    a = min(horizon_ms, pause_ms / (1. - utilization))
    return (pause_ms * a - (1. - utilization) * a * a / 2.) / horizon_ms


def _metrics(row):
    if not row.get('feasible') or row.get('error') is not None:
        return None
    values = (row.get('evaluation_result') or {}).get('metrics', {})
    latency, utilization = values.get('forecast_global_ms'), values.get('max_utilization')
    if not (type(latency) in (int, float) and math.isfinite(latency) and latency >= 0
            and type(utilization) in (int, float) and math.isfinite(utilization)
            and 0 <= utilization < 1):
        return None
    return float(latency), float(utilization)


def prepare(case, native, installed_plan, config=None):
    cfg = configuration() if config is None else deepcopy(config)
    if cfg != configuration():
        raise ProtocolRejected('Exactly the declared common installation gate is required')
    rows = native['evaluation_log']
    if not rows or rows[0]['plan'] != installed_plan or rows[0]['operator'] != 'incumbent':
        raise ProtocolRejected('Common paid installed incumbent must be first')
    by_identity = {}
    for row in rows:
        values = _metrics(row)
        if values is None:
            continue
        key = digest(row['plan'])
        if key not in by_identity:
            by_identity[key] = row
    ranked = sorted(by_identity.values(), key=lambda row: (
        _metrics(row)[0], row['score'], row['call_id']))
    candidates = []
    for row in ranked:
        if row['plan'] == installed_plan:
            continue
        transition = deployment.handover(case, installed_plan, row['plan'], cfg['snapshot'])
        latency, utilization = _metrics(row)
        candidates.append(dict(call_id=row['call_id'], plan=deepcopy(row['plan']),
            score=row['score'], forecast_global_ms=latency, utilization=utilization,
            handover_ms=transition['duration_ms'], transition=transition))
        if len(candidates) == cfg['candidate_limit']:
            break
    incumbent = rows[0]
    values = _metrics(incumbent)
    return dict(configuration=cfg, installed_plan=deepcopy(installed_plan),
        incumbent_call_id=0, incumbent_score=incumbent['score'],
        incumbent_feasible=values is not None,
        incumbent_forecast_ms=None if values is None else values[0],
        incumbent_utilization=None if values is None else values[1],
        public_drain_proxy_ms=cfg['horizon_ms'] if values is None else values[0],
        candidates=candidates, objective_calls=0)


def choose(prepared, selection_wall_ms, *, enabled=True):
    if not (type(selection_wall_ms) in (int, float) and
            math.isfinite(selection_wall_ms) and selection_wall_ms >= 0):
        raise ProtocolRejected('Actual elapsed selection wall required')
    p = prepared
    cfg = p['configuration']
    base_pause = p['public_drain_proxy_ms'] + selection_wall_ms
    incumbent_cost = None
    if p['incumbent_feasible']:
        incumbent_cost = p['incumbent_forecast_ms'] + waiting_cost(
            base_pause, p['incumbent_utilization'], cfg['horizon_ms'])
    options = []
    for candidate in p['candidates']:
        cost = candidate['forecast_global_ms'] + waiting_cost(
            base_pause + candidate['handover_ms'], candidate['utilization'], cfg['horizon_ms'])
        options.append(dict(call_id=candidate['call_id'], predicted_cost_ms=cost))
    best = min(options, key=lambda row: (row['predicted_cost_ms'], row['call_id'])) if options else None
    threshold = None if incumbent_cost is None else max(
        cfg['minimum_improvement_ms'], cfg['hysteresis_fraction'] * incumbent_cost)
    accepted = best is not None and (not enabled or incumbent_cost is None or
        incumbent_cost - best['predicted_cost_ms'] > threshold + 1e-9)
    selected = next((row for row in p['candidates'] if best and row['call_id'] == best['call_id']), None) if accepted else None
    return dict(schema='adaptive-families/public-installation-gate/v1', enabled=enabled,
        installed_changed=accepted, chosen_call_id=0 if selected is None else selected['call_id'],
        plan=deepcopy(p['installed_plan'] if selected is None else selected['plan']),
        installed_score=p['incumbent_score'] if selected is None else selected['score'],
        handover_ms=0. if selected is None else selected['handover_ms'],
        transition=None if selected is None else selected['transition'],
        elapsed_selection_at_decision_ms=selection_wall_ms,
        public_drain_proxy_ms=p['public_drain_proxy_ms'], predicted_retain_cost_ms=incumbent_cost,
        predicted_selected_cost_ms=incumbent_cost if selected is None else best['predicted_cost_ms'],
        required_improvement_ms=threshold, candidate_assessments=options,
        reason=('recovery_from_forecast_infeasibility' if accepted and incumbent_cost is None
            else 'predicted_net_service_benefit' if accepted else 'retain_after_common_assessment'),
        objective_calls=0, scope='Public approximate latency/queue gate; no future labels, live safety transition or new voting rule.')
