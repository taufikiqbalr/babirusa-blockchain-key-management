"""Frozen synthetic four-epoch workload inputs, including actual 48-second load.

The selector receives only ``base`` and ``cases``.  ``futures`` must be saved
before search and remain detached until replay.  No BFT/service code is changed.
"""
from __future__ import annotations

from copy import deepcopy
import math
import random

from abobft.common import ProtocolRejected, digest
from abobft.stage6ad import architecture, simulation
import epoch_service
import public_scenarios

SCHEMA = 'architecture-neighborhood/synthetic-duration-stress/v1'
FUTURE_SEED_OFFSET = 1_000_000
DURATIONS_MS = (12000., 48000.)


def _require(condition, message):
    if not condition:
        raise ProtocolRejected('architecture duration workload: ' + message)


def _duration(value):
    _require(type(value) in (int, float) and value in DURATIONS_MS,
        'duration must be exactly 12000 or 48000 ms')
    return float(value)


def _complete_lifecycles(case, seed, offered_ms):
    """Parameterize AD's baseline sampler without stretching its arrival clock.

    stage6ad.simulation.make_trace has no duration parameter. This isolated
    extension preserves its baseline owner intensity, thinning draw, complete
    lifecycle admission, random gaps and mobility-onset rule.  At 12 seconds
    its record list is exactly the original baseline sampler's record list.
    """
    rng = random.Random(seed)
    records = []
    for site_index, site in enumerate(case['sites']):
        owner_rate_per_ms = site['rate_per_s'] / 3. / 1000.
        issued = 0.
        owner_index = 0
        while True:
            issued += rng.expovariate(owner_rate_per_ms)
            if issued >= offered_ms:
                break
            # Retain the AD baseline thinning RNG draw even though its
            # acceptance probability is one. It is part of seed provenance.
            if rng.random() > 1.:
                continue
            rotation = issued + rng.uniform(600., 1000.)
            revocation = rotation + rng.uniform(600., 1000.)
            if revocation > offered_ms:
                continue
            owner = f'site-{site_index:02d}/owner-{owner_index:05d}'
            owner_index += 1
            for version, (kind, time_ms) in enumerate((('register', issued),
                    ('rotate', rotation), ('revoke', revocation)), 1):
                position = [site['x'], site['y']]
                if case['profile'] == 'mobile' and time_ms >= 6000.:
                    position = [min(100., max(0., position[0] + rng.uniform(-35., 35.))),
                        min(100., max(0., position[1] + rng.uniform(-35., 35.)))]
                records.append(dict(operation_id=f'{owner}/{version}', owner_id=owner,
                    site=site_index, kind=kind, version=version,
                    issued_ms=time_ms, position=position))
    records.sort(key=lambda row: (row['issued_ms'], row['operation_id']))
    return records


def _inverse_rate_cdf(time_ms, rates, offered_ms):
    """Strict monotone site-specific mapping into four equal public phases."""
    total = math.fsum(rates)
    _require(len(rates) == 4 and all(type(r) in (int, float) and
        math.isfinite(r) and r > 0 for r in rates), 'four positive finite public rates')
    _require(0 <= time_ms <= offered_ms, 'mean-process time lies in offered interval')
    quantile, cumulative = time_ms / offered_ms, 0.
    for epoch, rate in enumerate(rates):
        mass = rate / total
        if quantile <= cumulative + mass or epoch == 3:
            return (offered_ms / 4.) * (epoch + (quantile - cumulative) / mass)
        cumulative += mass
    raise AssertionError('complete inverse CDF')


def duration_trace(base, cases, seed, duration_ms=48000.):
    """Freeze a complete ordinary workload before optimizer invocation.

    Its target source rate is records/s; complete-lifecycle truncation at the
    final boundary lowers realized counts. The source owner process runs for
    the actual duration, so 48 seconds adds arrivals rather than dilating a
    12-second cohort. This is not an exact nonstationary Poisson record model.
    """
    duration_ms = _duration(duration_ms)
    _require(type(seed) is int, 'integer future seed')
    _require(type(cases) is list and len(cases) == 4, 'four public snapshots')
    for case in cases:
        architecture._case_check(case)
        _require(epoch_service._physical_projection(case) ==
            epoch_service._physical_projection(base), 'public snapshots preserve physical world')
    expected_epochs = [duration_ms * i / 4. for i in range(4)]
    _require([case['announced_request_ms'] for case in cases] == expected_epochs,
        'public snapshot times match workload duration')
    # Preserve byte-for-byte original generation in the standard-duration arm.
    if duration_ms == 12000.:
        return epoch_service.make_trace(base, seed, public_cases=cases)

    mean_case = deepcopy(base)
    for site_index, site in enumerate(mean_case['sites']):
        site['rate_per_s'] = math.fsum(c['sites'][site_index]['rate_per_s'] for c in cases) / 4.
    records = _complete_lifecycles(mean_case, seed, duration_ms)
    raw_record_digest = digest(records)
    for record in records:
        rates = [c['sites'][record['site']]['rate_per_s'] for c in cases]
        record['issued_ms'] = _inverse_rate_cdf(record['issued_ms'], rates, duration_ms)
    records.sort(key=lambda row: (row['issued_ms'], row['operation_id']))
    probabilities = [{node['id']: node['availability']
        for pools in case['node_pools'].values() for pool in pools.values() for node in pool}
        for case in cases]
    _require(all(type(p) in (int, float) and math.isfinite(p) and 0 < p <= 1
        for phase in probabilities for p in phase.values()), 'valid responsiveness probabilities')
    window_ms, horizon_ms, cutoff_ms = 500., 8000., duration_ms + 10000.
    physical = random.Random(seed ^ 0xAFA11)
    unavailable = [[identity for identity, probability in sorted(
        probabilities[min(3, int(index * window_ms // (duration_ms / 4.)))].items())
        if physical.random() > probability]
        for index in range(math.ceil(cutoff_ms / window_ms) + 1)]
    trace = dict(schema='stage6ad/frozen-future-trace/v1', seed=seed,
        scenario='baseline', case_digest=digest(base), offered_ms=duration_ms,
        cutoff_ms=cutoff_ms, horizon_ms=horizon_ms, records=records,
        availability=dict(window_ms=window_ms, unavailable_by_window=unavailable,
            assumption='Independent responsiveness, not Byzantine honesty; fixed leader waits for recovery.'),
        announced_process_generation=dict(schema=SCHEMA,
            public_case_digests=[digest(c) for c in cases], mean_case_digest=digest(mean_case),
            epoch_boundaries_ms=expected_epochs + [duration_ms],
            raw_mean_process_records_digest=raw_record_digest,
            issue_time_method='actual-duration complete mean-rate AD lifecycles; site-wise inverse announced-rate CDF',
            owner_rate='public mean record rate / 3 per second; no duration-based rate reduction',
            complete_lifecycle_admission='retain owner only if its revocation lies within offered interval',
            lifecycle_gaps_ms=[600., 1000.], mobility_position_onset_ms=6000.,
            availability_method='separate RNG seed xor 0xAFA11; absolute 500-ms windows; phase 3 persists',
            realized_trace_visible_to_selector=False))
    trace['trace_digest'] = digest(trace)
    simulation.validate_trace(base, trace)
    return trace


def make_inputs(seed, profile, site_count, duration_ms=12000.):
    """Return public base/snapshots, detached frozen futures, and epoch times.

    Futures is ``{'ordinary': trace, 'boundary_burst': trace}``. The same
    originals and physical windows appear in both. All original identifiers,
    pinned sites and lifecycle order survive the strictly monotone burst map.
    """
    duration_ms = _duration(duration_ms)
    _require(type(seed) is int, 'integer public seed')
    base, cases = public_scenarios.public_cases(seed, profile, site_count)
    epochs = tuple(duration_ms * i / 4. for i in range(4))
    for epoch, case in enumerate(cases):
        case['announced_request_ms'] = epochs[epoch]
    ordinary = duration_trace(base, cases, seed + FUTURE_SEED_OFFSET, duration_ms)
    # Keep the high-pressure windows short (75 ms) in both duration arms.
    # Compress the same first/last 12.5% mass, rather than broadening the burst
    # to 300 ms in the 12-second public phases of the longer arm.
    burst = epoch_service.burst_trace(base, ordinary,
        boundaries=epochs + (duration_ms,), burst_window_fraction=75. / (duration_ms / 4.))
    return base, cases, {'ordinary': ordinary, 'boundary_burst': burst}, epochs


def issue_epoch_summaries(result, epochs, offered_ms):
    """Duration-correct descriptive summaries from all original replay rows.

    The frozen replay's built-in issue-epoch diagnostic is fixed at 12 seconds.
    Use these rows for 48-second figures; the all-original replay endpoint and
    transition episodes are already duration-aware and need no service changes.
    """
    boundaries = list(epochs) + [offered_ms]
    _require(len(boundaries) == 5 and boundaries[0] == 0 and
        all(a < b for a, b in zip(boundaries, boundaries[1:])), 'four complete issue intervals')
    rows = result['records']
    _require(all(0 <= row['issued_ms'] <= offered_ms for row in rows), 'all originals inside offered interval')
    summaries = []
    for index, (start, end) in enumerate(zip(boundaries, boundaries[1:])):
        selected = [row for row in rows if start <= row['issued_ms'] < end or
            (index == 3 and row['issued_ms'] == end)]
        summaries.append(dict(epoch=index, start_ms=start, end_ms=end, offered=len(selected),
            tier_summaries={tier: simulation._cohort(selected, tier, 8000.)
                for tier in ('local', 'regional', 'global')},
            revocations=simulation._cohort([row for row in selected if row['kind'] == 'revoke'],
                'global', 8000.)))
    _require(sum(row['offered'] for row in summaries) == len(rows), 'complete issue-epoch partition')
    return summaries
