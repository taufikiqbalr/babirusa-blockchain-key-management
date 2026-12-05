"""All-offered-cohort service endpoints, including unfinished original records.

The input times are first successful observer polls, never signed commit times.
Missing global observations are retained as right-censored records. Admission
responses and successful completion are deliberately absent from denominators.
"""
from __future__ import annotations

import math
from statistics import mean

from abobft.common import ProtocolRejected, digest
from abobft.keys import verify_operation


TIERS = ("local", "regional", "global")


def _require(condition, message):
    if not condition:
        raise ProtocolRejected("stage-five service metrics: " + message)


def _number(value, message):
    _require(type(value) in (int, float) and math.isfinite(value) and value >= 0, message)
    return float(value)


def _survival(rows):
    """Kaplan-Meier calculation with event-before-censor treatment of ties."""
    if not rows:
        return {"count": 0, "observed": 0, "right_censored": 0,
                "median_ms": None, "p95_ms": None, "curve": []}
    grouped = {}
    for row in rows:
        counts = grouped.setdefault(row["follow_up_ms"], [0, 0])
        counts[0 if row["event_observed"] else 1] += 1
    risk, survival, median, p95, curve = len(rows), 1., None, None, []
    for elapsed in sorted(grouped):
        events, censored = grouped[elapsed]
        survival *= 1-events/risk
        curve.append({"elapsed_ms": elapsed, "at_risk": risk, "events": events,
                      "right_censored": censored, "survival": survival})
        if median is None and survival <= .5 + 1e-12:
            median = elapsed
        if p95 is None and survival <= .05 + 1e-12:
            p95 = elapsed
        risk -= events+censored
    return {"count": len(rows), "observed": sum(r["event_observed"] for r in rows),
            "right_censored": sum(not r["event_observed"] for r in rows),
            "median_ms": median, "p95_ms": p95, "curve": curve}


def evaluate_run(cohort, observations, *, offered_start_ms, observation_end_ms,
                 drain_end_ms, deadline_ms):
    """Evaluate exact signed originals and first polling visibility events.

    ``cohort`` contains every planned signed operation, including requests never
    admitted. ``issued_ms`` is its planned issue time. Each observation contains
    ``operation_id``, ``operation_digest``, ``chain``, ``observed_at_ms`` and
    optionally ``tier`` (otherwise inferred from a local-/regional-/global-
    chain name). The end of the observation and drain windows is inclusive.

    The timely fraction is a conservative observed endpoint: an absent or late
    poll never becomes an invented on-time finalization. Separate maturity
    counts expose deadlines not reached before the administrative cutoff.
    """
    start = _number(offered_start_ms, "offered start")
    end = _number(observation_end_ms, "observation end")
    cutoff = _number(drain_end_ms, "drain end")
    deadline = _number(deadline_ms, "visibility deadline")
    _require(start < end <= cutoff, "ordered nonempty observation window and drain")
    _require(isinstance(cohort, list) and bool(cohort), "nonempty fixed offered cohort required")
    _require(isinstance(observations, list), "observation container")
    originals = {}
    for operation in cohort:
        verify_operation(operation)
        identity = operation["operation_id"]
        _require(identity not in originals, "duplicate original identity, including duplicate identical payload")
        issued = _number(operation["issued_ms"], "planned original issue time")
        _require(start <= issued < end, "original issue outside half-open offered window")
        originals[identity] = operation
    visible = {}
    for event in observations:
        _require(isinstance(event, dict), "observation row")
        identity, chain = event.get("operation_id"), event.get("chain")
        _require(identity in originals and isinstance(chain, str) and bool(chain), "observation cohort/chain")
        operation = originals[identity]
        inferred = chain.split("-", 1)[0]
        tier = event.get("tier", inferred)
        _require(tier in TIERS, "observation tier")
        _require(inferred not in TIERS or inferred == tier, "observation tier disagrees with chain")
        if tier == "local":
            _require(chain == operation["source_chain"], "local observation outside authoritative source chain")
        _require(event.get("operation_digest") == digest(operation), "observed original payload digest")
        if "issued_ms" in event:
            _require(event["issued_ms"] == operation["issued_ms"], "observation changed planned issue time")
        observed = _number(event.get("observed_at_ms"), "poll observation time")
        _require(operation["issued_ms"] <= observed <= cutoff, "poll before issue or after declared cutoff")
        key = (tier, identity)
        _require(key not in visible, "duplicate first visibility at one tier")
        visible[key] = observed

    rows, tiers = [], {}
    for identity, operation in originals.items():
        issued = operation["issued_ms"]
        row = {"operation_id": identity, "kind": operation["kind"], "issued_ms": issued,
               "operation_digest": digest(operation), "deadline_at_ms": issued+deadline,
               "deadline_matured_by_cutoff": issued+deadline <= cutoff, "tiers": {}}
        for tier in TIERS:
            observed = visible.get((tier, identity))
            row["tiers"][tier] = {"event_observed": observed is not None,
                "first_poll_ms": observed, "follow_up_ms": (cutoff if observed is None else observed)-issued,
                "within_observation_window": observed is not None and observed <= end,
                "observed_within_deadline": observed is not None and observed-issued <= deadline}
        rows.append(row)
    for tier in TIERS:
        records = [row["tiers"][tier] for row in rows]
        survival = _survival(records)
        timely = sum(row["observed_within_deadline"] for row in records)
        main = sum(row["within_observation_window"] for row in records)
        total = survival["observed"]
        tiers[tier] = {**survival, "observed_timely": timely,
            "observed_timely_fraction_all_offered": timely/len(rows),
            "observed_during_window": main, "observed_during_drain": total-main,
            "window_goodput_originals_s": main*1000/(end-start),
            "inclusive_goodput_originals_s": total*1000/(cutoff-start),
            "drain_goodput_originals_s": (total-main)*1000/(cutoff-end) if cutoff > end else None,
            "mean_capped_follow_up_ms_all_offered": mean(row["follow_up_ms"] for row in records)}
    exposed = {}
    for kind in ("rotate", "revoke"):
        subset = [row for row in rows if row["kind"] == kind]
        records = [row["tiers"]["global"] for row in subset]
        exposed[kind] = {**_survival(records),
            "mean_capped_exposure_ms_all_offered": mean(row["follow_up_ms"] for row in records) if records else None,
            "sum_capped_exposure_ms_all_offered": math.fsum(row["follow_up_ms"] for row in records)}
    return {"schema": "stage5/all-offered-poll-visibility/v1", "offered_count": len(rows),
        "offered_start_ms": start, "observation_end_ms": end, "drain_end_ms": cutoff,
        "deadline_ms": deadline,
        "deadlines_matured_by_cutoff": sum(row["deadline_matured_by_cutoff"] for row in rows),
        "deadlines_not_matured_by_cutoff": sum(not row["deadline_matured_by_cutoff"] for row in rows),
        "tiers": tiers, "key_change_exposure": exposed, "originals": rows,
        "interpretation": "first successful polls are upper bounds, never exact signed commit times; absent polls are administratively right censored; denominator includes all offered originals",
        "safety_claim": False}


def paired_seed_summary(rows, *, reference, metric, confidence=.95):
    """Equal-weight case differences, then one independent value per seed.

    Rows contain ``seed``, ``case``, ``arm`` and scalar ``value``. Complete
    paired arm/case cells are required. ``metric`` labels the returned endpoint;
    it does not select data. Intervals are paired Student-t intervals across
    independent seeds, with no operation-level pseudoreplication.
    """
    _require(isinstance(metric, str) and bool(metric), "paired endpoint label")
    _require(type(confidence) in (int, float) and 0 < confidence < 1, "confidence level")
    groups, arms, cases, seeds = {}, set(), set(), set()
    for row in rows:
        _require(type(row.get("seed")) is int and isinstance(row.get("case"), str)
                 and isinstance(row.get("arm"), str), "paired row identifiers")
        value = row.get("value")
        _require(type(value) in (int, float) and math.isfinite(value), "finite paired endpoint")
        key = (row["seed"], row["case"], row["arm"])
        _require(key not in groups, "duplicate paired cell")
        groups[key] = float(value)
        seeds.add(row["seed"]); cases.add(row["case"]); arms.add(row["arm"])
    _require(bool(groups) and reference in arms, "paired reference arm")
    _require(len(groups) == len(seeds)*len(cases)*len(arms), "incomplete paired arm/seed/case design")
    result = {}
    for arm in sorted(arms-{reference}):
        differences = [mean(groups[(seed, case, arm)]-groups[(seed, case, reference)] for case in sorted(cases))
                       for seed in sorted(seeds)]
        estimate = mean(differences)
        lower = upper = None
        if len(differences) > 1:
            from scipy.stats import t
            variance = math.fsum((value-estimate)**2 for value in differences)/(len(differences)-1)
            radius = float(t.ppf((1+confidence)/2, len(differences)-1))*math.sqrt(variance/len(differences))
            lower, upper = estimate-radius, estimate+radius
        result[arm] = {"mean_difference": estimate, "confidence_interval": [lower, upper],
            "seed_differences": dict(zip(map(str, sorted(seeds)), differences)),
            "independent_seeds": len(seeds), "equal_weight_cases": len(cases)}
    return {"metric": metric, "reference": reference, "confidence": confidence,
            "contrasts": result, "interpretation": "arm minus reference; paired by independent seed and case; exploratory intervals, no multiplicity correction or confirmatory superiority claim"}
