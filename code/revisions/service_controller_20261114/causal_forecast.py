"""Pure common installation forecast; consumes paid fitness and causal telemetry.

Search still uses the frozen AK complete-path objective. This module makes no
objective calls. Its finite-horizon fluid approximation is a decision heuristic,
not a calibrated prediction of capped H8 or a new consensus protocol.
"""
from copy import deepcopy
import math

from abobft.common import ProtocolRejected, digest
import deployment
from service_gate import waiting_cost


def configuration():
    return dict(schema='service-controller/forecast/v1', static_horizon_ms=3000.,
        minimum_improvement_ms=5., hysteresis_fraction=.02,
        observed_service_prior_jobs=4., residual_floor_fraction=.25,
        candidate_limit=None, objective_calls=0,
        scope='Paid steady objective unchanged; causal external fluid transition gate.')


def _require(condition, message):
    if not condition:
        raise ProtocolRejected('causal forecast: ' + message)


def _number(value, default=0.):
    return float(value) if type(value) in (int, float) and math.isfinite(value) and value >= 0 else default


def metrics(row):
    if not row.get('feasible') or row.get('error') is not None:
        return None
    values = (row.get('evaluation_result') or {}).get('metrics', {})
    latency, utilization = values.get('forecast_global_ms'), values.get('max_utilization')
    if not (type(latency) in (int, float) and math.isfinite(latency) and latency >= 0
            and type(utilization) in (int, float) and math.isfinite(utilization) and 0 <= utilization < 1):
        return None
    return float(latency), float(utilization)


def _backlog(case, incumbent, observation):
    """Dependency envelope for currently observed work, without future finishes.

    Work already in upstream queues may generate downstream APP/EXPORT/RECEIPT
    orders. We approximate the longest tier path rather than summing independent
    chains. Checkpoint debts can overlap downstream work: this is a conservative
    envelope, whose error is reported against actual drains. Pending timers are
    not charged to forced-drain work. Recent completed service times shrink toward
    the public estimate; ongoing jobs never contribute their scheduled finish.
    """
    cfg = configuration()
    components = (incumbent.get('evaluation_result') or {}).get('components', {})
    predicted = {r['chain']: r for r in components.get('chain_metrics', [])}
    plan = incumbent['plan']
    observations = {r['chain']: r for r in observation.get('chains', [])}
    chain_plans = {r['chain']: r for r in plan['local_chains'] + plan['regional_chains'] + [plan['global_chain']]}
    work, excess, services, detail = {}, {}, {}, []
    for identity, chain in chain_plans.items():
        row, obs = predicted.get(identity, {}), observations.get(identity, {})
        public = _number(row.get('capacity_service_ms'), _number(row.get('service_ms'), 1.))
        completed = sum(_number(v) for v in obs.get('completed', {}).values())
        observed = sum(_number(v) for v in obs.get('completed_observed_ms', {}).values())
        service = (cfg['observed_service_prior_jobs'] * public + observed) / (cfg['observed_service_prior_jobs'] + completed)
        services[identity] = service
        busy = obs.get('busy_job')
        residual = max(cfg['residual_floor_fraction'] * service, service - _number(busy.get('elapsed_ms'))) if busy else 0.
        ready = sum(_number(v) for v in obs.get('queued_jobs', {}).values())
        pending = _number(obs.get('pending_packets'))
        app_orders = math.ceil(pending / max(1., _number(row.get('batch_limit'), 1.)))
        # A pending application completion can generate an export at non-global tiers.
        export = int(chain['tier'] != 'global' and (pending > 0 or obs.get('unexported_originals', 0) > 0 or
            (busy is not None and busy.get('kind') == 'APP') or obs.get('queued_jobs', {}).get('APP', 0) > 0))
        debt = _number(obs.get('checkpoint_debt_count'))
        work[identity] = residual + (ready + app_orders + export + debt) * service
        # Only the transient amount above the steady queue estimate is added.
        # It enters the fluid recovery area, not a second steady queue penalty.
        queue_work = residual + (ready + app_orders) * service
        excess[identity] = max(0., queue_work - _number(row.get('queue_wait_ms')))
        detail.append(dict(chain=identity, public_order_ms=public, blended_completed_order_ms=service,
            estimated_busy_residual_ms=residual, queued_orders=ready, pending_app_orders=app_orders,
            export_envelope=export, receipt_envelope=debt, current_work_ms=work[identity],
            transient_excess_queue_ms=excess[identity]))
    paths = components.get('site_paths', [])
    rates = [max(0., _number(s.get('rate_per_s'))) for s in case['sites']]
    weighted_excess, weight, drain = 0., 0., 0.
    any_work = any(v > 0 for v in work.values()) or observation.get('network_inflight_packets', 0) > 0
    for site in range(case['site_count']):
        local = plan['site_to_shard'][site]
        region = plan['shard_to_region'][local]
        ids = [plan['local_chains'][local]['chain'], plan['regional_chains'][region]['chain'], plan['global_chain']['chain']]
        path = next((p for p in paths if p['site'] == case['sites'][site]['id']), {})
        links = _number(path.get('access_ms')) + 2. * _number(path.get('cross_tier_link_ms'))
        # Descendant/receipt envelopes cover dependency work not queued yet.
        local_path = work[ids[0]] + 2. * services[ids[1]] + services[ids[2]] + 2. * services[ids[0]] + links if work[ids[0]] else 0.
        regional_path = work[ids[1]] + services[ids[2]] + services[ids[1]] + links if work[ids[1]] else 0.
        drain = max(drain, local_path, regional_path, work[ids[2]])
        if observation.get('network_inflight_packets', 0):
            drain = max(drain, sum(services[i] for i in ids) + links)
        weighted_excess += rates[site] * sum(excess[i] for i in ids)
        weight += rates[site]
    return dict(predicted_initial_drain_ms=drain if any_work else 0.,
        transient_excess_ms=weighted_excess / weight if weight else 0., chains=detail,
        approximation='Public/completed-service dependency envelope; no future finish times; not physical calibration.')


def prepare(case, incumbent_row, observation, kind='causal'):
    _require(kind in ('causal', 'static'), 'known forecast kind')
    _require(incumbent_row.get('plan') is not None, 'paid installed incumbent')
    _require(observation.get('installed_plan_digest') == digest(incumbent_row['plan']), 'actual installed incumbent matches causal observation')
    actual_horizon = _number(observation.get('horizon_ms'))
    values = metrics(incumbent_row)
    backlog = _backlog(case, incumbent_row, observation)
    return dict(schema='service-controller/prepared-forecast/v1', kind=kind,
        configuration=configuration(), installed_plan=deepcopy(incumbent_row['plan']),
        incumbent=deepcopy(incumbent_row), observation_digest=digest(observation),
        case_digest=digest(case), actual_horizon_ms=actual_horizon,
        horizon_ms=actual_horizon if kind == 'causal' else configuration()['static_horizon_ms'],
        incumbent_metrics=None if values is None else list(values), backlog=backlog,
        predicted_initial_drain_ms=backlog['predicted_initial_drain_ms'] if kind == 'causal' else
            (values[0] if values is not None else configuration()['static_horizon_ms']),
        objective_calls=0)


def prepare_candidates(case, paid_rows, prepared):
    """Charge transition preparation before taking the final gate clock.

    Repeated objective evaluations remain paid. Only identical installation
    options are collapsed here within this one decision, with no cross-call
    fitness storage or objective reuse.
    """
    _require(digest(case) == prepared['case_digest'], 'matching public case')
    options, unique = [], set()
    for row in paid_rows:
        values = metrics(row)
        if values is None or row.get('plan') is None:
            continue
        key = digest(row['plan'])
        if key in unique:
            continue
        unique.add(key)
        changed = row['plan'] != prepared['installed_plan']
        transition = deployment.handover(case, prepared['installed_plan'], row['plan']) if changed else None
        options.append(dict(row=row, values=values, plan_digest=key, changed=changed, transition=transition))
    return options


def choose(case, paid_rows, prepared, selection_wall_ms, *, candidates=None):
    _require(type(selection_wall_ms) in (int, float) and math.isfinite(selection_wall_ms) and selection_wall_ms >= 0,
        'nonnegative measured selection wall')
    _require(digest(case) == prepared['case_digest'], 'matching public case')
    p, cfg = prepared, prepared['configuration']
    horizon = p['horizon_ms']
    active = p['installed_plan']
    causal = p['kind'] == 'causal'
    initial_drain = p['predicted_initial_drain_ms']
    remaining_drain = max(0., initial_drain - selection_wall_ms) if causal else initial_drain
    base_pause = selection_wall_ms + remaining_drain
    expired = p['actual_horizon_ms'] <= selection_wall_ms
    # A small positive mathematical horizon is used only to provide finite diagnostics
    # on expired requests; such requests are unconditionally retained.
    horizon_for_cost = max(1e-9, horizon)
    incumbent_values = p['incumbent_metrics']
    retain = None
    if incumbent_values is not None:
        retain_pause = selection_wall_ms + p['backlog']['transient_excess_ms'] if causal else base_pause
        retain = incumbent_values[0] + waiting_cost(retain_pause, incumbent_values[1], horizon_for_cost)
    options = []
    best = None
    candidates = prepare_candidates(case, paid_rows, prepared) if candidates is None else candidates
    for candidate in candidates:
        row, values, key = candidate['row'], candidate['values'], candidate['plan_digest']
        changed, transition = candidate['changed'], candidate['transition']
        handover = transition['duration_ms'] if transition else 0.
        cost = values[0] + waiting_cost(base_pause + handover, values[1], horizon_for_cost) if changed else retain
        option = dict(call_id=row['call_id'], plan_digest=key, changed=changed,
            predicted_cost_ms=cost, steady_latency_ms=values[0], handover_ms=handover,
            predicted_drain_ms=remaining_drain if changed else 0.)
        options.append(option)
        if changed and (best is None or (cost, row['call_id']) < (best[0], best[1]['call_id'])):
            best = cost, row, transition
    threshold = cfg['minimum_improvement_ms'] if retain is None else max(cfg['minimum_improvement_ms'], cfg['hysteresis_fraction'] * retain)
    accept = not expired and best is not None and (retain is None or retain - best[0] > threshold + 1e-9)
    selected = best[1] if accept else p['incumbent']
    return dict(schema='service-controller/forecast-choice/v1', kind=p['kind'],
        chosen_plan=deepcopy(selected['plan']), chosen_row=deepcopy(selected), changed=accept,
        forecast_cost_ms=best[0] if accept else retain, retain_cost_ms=retain,
        benefit_ms=None if retain is None or best is None else retain - best[0], threshold_ms=threshold,
        horizon_ms=horizon, actual_horizon_ms=p['actual_horizon_ms'],
        predicted_initial_drain_ms=initial_drain, predicted_drain_ms=remaining_drain if accept else 0.,
        predicted_handover_ms=best[2]['duration_ms'] if accept else 0.,
        transition=best[2] if accept else None, selection_wall_at_gate_ms=selection_wall_ms,
        candidate_assessments=options, objective_calls=0,
        reason='expired_public_horizon' if expired else 'forecast_recovery' if accept and retain is None else
            'predicted_net_service_benefit' if accept else 'retain_after_paid_assessment',
        prediction_target='Approximate mean latency of future arrivals in the remaining public interval; not expected capped H8.')
