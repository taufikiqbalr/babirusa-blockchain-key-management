"""Small, split-separated empirical model of *observed* switching contrasts.

This module cannot install a configuration and does not predict hidden faults.
The outcome is capped global visibility latency for every offered original.
Only handover stalls experienced by that cohort are included in this target;
idle transition time and resources require their separate measured reporting.
No candidate evaluation, observation or fitness is cached.
"""
from __future__ import annotations

from copy import deepcopy
import math
import statistics

from abobft.common import ProtocolRejected, canonical, digest


OBSERVATION_SCHEMA = "stage6/paired-switch-observation/v1"
PROFILE_SCHEMA = "stage6/paired-switch-profile/v1"
VALIDATION_SCHEMA = "stage6/paired-switch-validation/v1"
SCOPE_FIELDS = frozenset(("engine_id", "runtime_id", "target_tier",
    "committee_size", "candidate_size", "workload_id", "horizon_ms", "handover_kind"))
RTT_FIELDS = ("retain_quorum_rtt_ms", "retain_leader_rtt_ms",
    "candidate_quorum_rtt_ms", "candidate_leader_rtt_ms")
AVAILABILITY_FIELDS = ("retain_quorum_available", "candidate_quorum_available",
    "retain_leader_available", "candidate_leader_available")
FEATURE_FIELDS = frozenset((*RTT_FIELDS, *AVAILABILITY_FIELDS, "observation_age_ms"))
SPLITS = ("fit", "calibration", "validation")


def _require(condition, message):
    if not condition:
        raise ProtocolRejected("Stage 6 switching model: " + message)


def _number(value, label, *, minimum=0):
    _require(type(value) in (int, float) and math.isfinite(value)
        and (minimum is None or value >= minimum), "finite " + label)
    return float(value)


def _text(value, label):
    _require(isinstance(value, str) and bool(value), "nonempty " + label)
    return value


def _fields(value, fields, label):
    _require(isinstance(value, dict) and set(value) == set(fields), "exact " + label + " fields")


def _scope(scope):
    _fields(scope, SCOPE_FIELDS, "scope")
    for key in ("engine_id", "runtime_id", "workload_id", "handover_kind"):
        _text(scope[key], key)
    _require(scope["target_tier"] in ("local", "regional", "global"), "target tier")
    n = scope["committee_size"]
    _require(type(n) is int and n >= 4 and (n-1) % 3 == 0,
        "fixed-security 3f+1 committee size")
    _require(type(scope["candidate_size"]) is int and scope["candidate_size"] == n,
        "candidate preserves committee size")
    _number(scope["horizon_ms"], "positive per-original horizon", minimum=1)
    canonical(scope)
    return deepcopy(scope)


def _features(features):
    # Closed fields prevent outcome labels or future fault schedules becoming
    # accidental predictors. The harness supplies only a pre-decision snapshot.
    _fields(features, FEATURE_FIELDS, "public feature")
    result = {}
    result["observation_age_ms"] = _number(features["observation_age_ms"], "observation age")
    for key in AVAILABILITY_FIELDS:
        _require(type(features[key]) is bool, "boolean " + key)
        result[key] = features[key]
    for key, availability in zip(RTT_FIELDS, ("retain_quorum_available",
            "retain_leader_available", "candidate_quorum_available", "candidate_leader_available")):
        if features[key] is None:
            _require(not features[availability], "missing RTT requires explicit unavailability")
            result[key] = None
        else:
            result[key] = _number(features[key], key)
    result["delta_rtt_ms"] = ((3 * (result[RTT_FIELDS[0]] - result[RTT_FIELDS[2]])
        + .5 * (result[RTT_FIELDS[1]] - result[RTT_FIELDS[3]]))
        if all(result[key] is not None for key in RTT_FIELDS) else None)
    return result


def _transition(value, arm):
    _fields(value, ("attempted", "certified", "duration_ms", "event_observed"), "transition")
    for key in ("attempted", "certified", "event_observed"):
        _require(type(value[key]) is bool, "boolean transition " + key)
    if value["duration_ms"] is not None:
        _number(value["duration_ms"], "transition duration")
    if arm == "retain":
        _require(value == dict(attempted=False, certified=False, duration_ms=None,
            event_observed=False), "retention cannot claim a transition")
        return True
    _require(value["attempted"], "prescribed switch arm must attempt the intervention")
    _require(not value["certified"] or value["event_observed"] and value["duration_ms"] is not None,
        "certified switch needs an observed duration")
    return bool(value["certified"] and value["event_observed"]
        and value["duration_ms"] is not None)


def _arm(value, name, horizon):
    _fields(value, ("arm_id", "observed_until_ms", "operations", "transition"), "arm")
    _text(value["arm_id"], "arm identity")
    cutoff = _number(value["observed_until_ms"], "observation cutoff")
    _require(isinstance(value["operations"], list) and bool(value["operations"]),
        "nonempty all-offered original list")
    seen, costs, schedule = set(), [], []
    censored, late, incomplete = 0, 0, []
    for operation in value["operations"]:
        _fields(operation, ("operation_id", "offered_ms", "global_visible_ms"), "operation")
        identity = _text(operation["operation_id"], "offered original identity")
        _require(identity not in seen, "duplicate offered original identity")
        seen.add(identity)
        # A cohort can include a key record offered before the decision. Both
        # arms retain that record and its same schedule; negative offers are not
        # reset to the switch origin to erase already incurred service costs.
        offered = _number(operation["offered_ms"], "relative offered time", minimum=None)
        _require(offered <= cutoff, "offered original is after observation cutoff")
        visible = operation["global_visible_ms"]
        schedule.append((identity, offered))
        if visible is not None:
            visible = _number(visible, "relative visible time", minimum=None)
            _require(offered <= visible <= cutoff, "visibility must be observed within the arm window")
            latency = visible-offered
            costs.append(min(horizon, latency))
            late += latency > horizon
        else:
            censored += 1
            if cutoff-offered >= horizon:
                # Its latent finality time is censored. Its *restricted*
                # endpoint is nonetheless known exactly to equal the horizon.
                costs.append(horizon)
            else:
                incomplete.append(identity)
    transition_ok = _transition(value["transition"], name)
    return dict(arm_id=value["arm_id"], offered_count=len(seen),
        restricted_mean_ms=statistics.fmean(costs) if not incomplete else None,
        censored_count=censored, beyond_horizon_count=late,
        insufficient_followup_ids=sorted(incomplete),
        identified_restricted_endpoint=not incomplete,
        transition_supported=transition_ok, transition=deepcopy(value["transition"]),
        schedule=sorted(schedule))


def summarize_pair(row):
    """Validate a paired intervention and retain all-offered censoring counts.

    A missing global completion contributes H only after H of follow-up.
    This identifies a bounded latency endpoint, never its latent completion.
    Failed/unfinished switches remain in the evidence and close model support.
    Evidence attestation/cryptographic audit is the harness's responsibility.
    """
    _fields(row, ("schema", "pair_id", "block_id", "seed", "split", "scope",
        "features", "arms", "evidence"), "paired observation")
    _require(row["schema"] == OBSERVATION_SCHEMA, "observation schema")
    for name in ("pair_id", "block_id"):
        _text(row[name], name)
    _require(type(row["seed"]) is int and row["seed"] >= 0, "nonnegative integer seed")
    _require(row["split"] in SPLITS, "predeclared split")
    scope = _scope(row["scope"])
    features = _features(row["features"])
    _fields(row["arms"], ("retain", "switch"), "paired arms")
    arms = {name: _arm(value, name, float(scope["horizon_ms"]))
        for name, value in row["arms"].items()}
    _require(arms["retain"]["arm_id"] != arms["switch"]["arm_id"], "distinct actual arm runs")
    _require(arms["retain"]["schedule"] == arms["switch"]["schedule"],
        "paired arms must retain every original and the same schedule")
    canonical(row["evidence"])
    identified = all(arm["identified_restricted_endpoint"] for arm in arms.values())
    usable = identified and all(arm["transition_supported"] for arm in arms.values())
    return dict(pair_id=row["pair_id"], block_id=row["block_id"], seed=row["seed"],
        split=row["split"], scope=scope, features=features, arms=arms,
        endpoint_identified=identified, intervention_supported=usable,
        gain_ms=(arms["retain"]["restricted_mean_ms"]-arms["switch"]["restricted_mean_ms"]
            if identified else None), observation_digest=digest(row),
        censored_originals=sum(arm["censored_count"] for arm in arms.values()),
        construct="paired all-offered H-capped global latency contrast; cohort-experienced handover stalls included",
        failure_reasons=(["incomplete per-original horizon follow-up"] if not identified else [])
            + (["switch not observed certified"] if not arms["switch"]["transition_supported"] else []))


def _plan(value):
    _fields(value, SPLITS, "split plan")
    result, seen = {}, set()
    for split in SPLITS:
        blocks = value[split]
        _require(isinstance(blocks, list) and bool(blocks), "nonempty " + split + " block list")
        _require(all(isinstance(block, str) and block for block in blocks)
            and len(blocks) == len(set(blocks)), "unique " + split + " blocks")
        _require(not seen.intersection(blocks), "independent split block identities")
        seen.update(blocks)
        result[split] = sorted(blocks)
    return result


def _summaries(rows, plan, *, permitted, scope=None, previous_seeds=(), previous_pairs=()):
    _require(isinstance(rows, list), "observation list")
    summaries, blocks = [], set()
    seeds, pairs = set(previous_seeds), set(previous_pairs)
    for row in rows:
        summary = summarize_pair(row)
        split, block = summary["split"], summary["block_id"]
        _require(split in permitted, "validation outcomes must remain outside fitting/calibration")
        _require(block in plan[split], "observation block differs from declared split")
        _require(block not in blocks, "only one independent paired observation per block")
        _require(summary["seed"] not in seeds, "independent seeds across paired blocks and splits")
        _require(summary["pair_id"] not in pairs, "duplicate paired observation identity")
        blocks.add(block); seeds.add(summary["seed"]); pairs.add(summary["pair_id"])
        if scope is None:
            scope = summary["scope"]
        _require(summary["scope"] == scope, "different engine/runtime/tier/security/workload/horizon scopes cannot be pooled")
        summaries.append(summary)
    return summaries, scope


def _fresh(features, max_age):
    return (all(features[name] for name in AVAILABILITY_FIELDS)
        and features["observation_age_ms"] <= max_age)


def _estimate(parameters, features, horizon):
    if parameters is None or features["delta_rtt_ms"] is None:
        return None
    value = parameters["intercept_ms"] + parameters["slope"]*features["delta_rtt_ms"]
    return max(-horizon, min(horizon, value))


def _in_envelope(features, envelope):
    return bool(envelope) and all(features[name] is not None and bounds[0] <= features[name] <= bounds[1]
        for name, bounds in envelope.items())


def _row_status(row, profile):
    reasons = list(row["failure_reasons"])
    if not _fresh(row["features"], profile["max_observation_age_ms"]):
        reasons.append("public observations stale or committee/leader unavailable")
    if not _in_envelope(row["features"], profile["feature_envelope"]):
        reasons.append("public features outside fit-only envelope")
    return reasons


def fit_profile(rows, split_plan, *, min_fit=3, min_calibration=3,
        min_validation=3, max_observation_age_ms=5000):
    """Fit two OLS coefficients, then freeze a separate empirical error margin.

    Only fit and calibration rows may be supplied. Validation identities must
    already be declared, but their outcomes are rejected here. The maximum
    nonnegative calibration overprediction is a descriptive engineering margin;
    three calibration blocks cannot establish a 95% prediction guarantee.
    """
    plan = _plan(split_plan)
    for label, value in (("minimum fit", min_fit), ("minimum calibration", min_calibration),
            ("minimum validation", min_validation)):
        _require(type(value) is int and value >= 3, label + " is at least three independent blocks")
    max_age = _number(max_observation_age_ms, "maximum observation age", minimum=1)
    summaries, scope = _summaries(rows, plan, permitted=("fit", "calibration"))
    _require(scope is not None, "at least one observation establishes explicit model scope")
    fitting = [row for row in summaries if row["split"] == "fit"]
    calibration = [row for row in summaries if row["split"] == "calibration"]
    fit_usable = [row for row in fitting if row["intervention_supported"]
        and _fresh(row["features"], max_age)]
    envelope = ({name: [min(row["features"][name] for row in fit_usable),
        max(row["features"][name] for row in fit_usable)]
        for name in (*RTT_FIELDS, "delta_rtt_ms")} if fit_usable else {})
    parameters = None
    design = None
    reasons = []
    if len(fit_usable) >= min_fit:
        xs = [row["features"]["delta_rtt_ms"] for row in fit_usable]
        ys = [row["gain_ms"] for row in fit_usable]
        xbar, ybar = statistics.fmean(xs), statistics.fmean(ys)
        sxx = math.fsum((x-xbar)**2 for x in xs)
        design = dict(mean_delta_rtt_ms=xbar, delta_rtt_span_ms=max(xs)-min(xs),
            centered_sum_squares_ms2=sxx, distinct_contrasts=len(set(xs)),
            minimum_identifying_span_ms=1.)
        if sxx > 1e-12 and max(xs)-min(xs) >= 1.:
            slope = math.fsum((x-xbar)*(y-ybar) for x,y in zip(xs,ys))/sxx
            parameters = dict(intercept_ms=ybar-slope*xbar, slope=slope)
        else:
            reasons.append("fit lacks distinct observed RTT contrasts spanning at least 1 ms")
    else:
        reasons.append("insufficient supported fit blocks")
    # Do not silently discard failed intervention arms or missing planned runs
    # and present a completed-only successful fit as the campaign result.
    if len(fit_usable) != len(fitting):
        reasons.append("fit includes unsupported intervention observations")
    for split, actual in (("fit", fitting), ("calibration", calibration)):
        if {row["block_id"] for row in actual} != set(plan[split]):
            reasons.append("missing predeclared " + split + " blocks")
    profile = dict(schema=PROFILE_SCHEMA, scope=scope, split_plan=plan,
        minimum_blocks=dict(fit=min_fit, calibration=min_calibration, validation=min_validation),
        max_observation_age_ms=max_age, parameters=parameters, feature_envelope=envelope,
        fitting=dict(blocks=[row["block_id"] for row in fitting], usable_blocks=len(fit_usable), design=design,
            total_blocks=len(fitting), censored_originals=sum(row["censored_originals"] for row in fitting)),
        calibration=dict(blocks=[row["block_id"] for row in calibration], usable_blocks=0,
            total_blocks=len(calibration), censored_originals=sum(row["censored_originals"] for row in calibration)),
        uncertainty_margin_ms=None, supported=False, unsupported_reasons=reasons,
        input_seeds=sorted(row["seed"] for row in summaries),
        input_pair_ids=sorted(row["pair_id"] for row in summaries),
        observations=[dict(pair_id=row["pair_id"], block_id=row["block_id"],
            split=row["split"], observation_digest=row["observation_digest"],
            gain_ms=row["gain_ms"], intervention_supported=row["intervention_supported"],
            failure_reasons=row["failure_reasons"]) for row in summaries],
        method="OLS paired net contrast = intercept + slope*(3*quorum_RTT_delta + 0.5*leader_RTT_delta); bounded to [-H,H]",
        uncertainty="maximum nonnegative calibration overprediction; empirical small-sample engineering margin, not confidence, causal, or safety guarantee",
        target="all-offered H-capped global latency; only cohort-experienced handover stalls included; idle transition resource cost is separate",
        applicability="exact declared runtime, protocol, target tier, security, workload and measured feature envelope only",
        frozen_before_validation=True)
    profile["fitting"]["negative_slope"] = bool(parameters is not None and parameters["slope"] < 0)
    fit_errors = [_estimate(parameters,row["features"],float(scope["horizon_ms"]))-row["gain_ms"]
        for row in fit_usable] if parameters is not None else []
    profile["fitting"]["mae_ms"] = statistics.fmean(abs(value) for value in fit_errors) if fit_errors else None
    errors, calibration_records = [], []
    for row in calibration:
        row_reasons = _row_status(row, profile)
        estimate = _estimate(parameters, row["features"], float(scope["horizon_ms"]))
        usable = not row_reasons and estimate is not None
        error = estimate-row["gain_ms"] if usable else None
        if usable:
            errors.append(error)
        calibration_records.append(dict(block_id=row["block_id"], predicted_gain_ms=estimate,
            actual_gain_ms=row["gain_ms"], overprediction_ms=error,
            supported=usable, unsupported_reasons=row_reasons))
    profile["calibration"]["usable_blocks"] = len(errors)
    profile["calibration"]["records"] = calibration_records
    if len(errors) < min_calibration:
        reasons.append("insufficient supported calibration blocks")
    if len(errors) != len(calibration):
        reasons.append("calibration includes unsupported intervention observations")
    if errors:
        profile["uncertainty_margin_ms"] = max(0., max(errors))
    profile["supported"] = not reasons
    profile["profile_id"] = digest(profile)
    return profile


def _verify_profile(profile):
    _require(isinstance(profile, dict) and profile.get("schema") == PROFILE_SCHEMA, "frozen profile schema")
    _require(profile.get("profile_id") == digest({key:value for key,value in profile.items()
        if key != "profile_id"}), "frozen profile changed")
    return profile


def validate_profile(rows, profile):
    """Evaluate untouched validation blocks without modifying the fitted model.

    All requested validation rows, independent seed identities and exact scope
    are checked. Any observed lower-bound violation closes readiness; the
    original report remains available and is not fed back into coefficients.
    """
    _verify_profile(profile)
    summaries, _ = _summaries(rows, profile["split_plan"], permitted=("validation",),
        scope=profile["scope"], previous_seeds=profile["input_seeds"],
        previous_pairs=profile["input_pair_ids"])
    reasons = list(profile["unsupported_reasons"])
    if {row["block_id"] for row in summaries} != set(profile["split_plan"]["validation"]):
        reasons.append("missing predeclared validation blocks")
    records, errors, violations = [], [], []
    margin = profile["uncertainty_margin_ms"]
    for row in summaries:
        row_reasons = _row_status(row, profile)
        estimate = _estimate(profile["parameters"], row["features"], float(profile["scope"]["horizon_ms"]))
        supported = not row_reasons and estimate is not None and margin is not None
        lower = max(-float(profile["scope"]["horizon_ms"]), estimate-margin) if supported else None
        error = estimate-row["gain_ms"] if supported else None
        violation = supported and row["gain_ms"] < lower-1e-9
        if supported:
            errors.append(error)
        if violation:
            violations.append(row["block_id"])
        records.append(dict(block_id=row["block_id"], pair_id=row["pair_id"],
            observation_digest=row["observation_digest"], supported=supported,
            unsupported_reasons=row_reasons, actual_gain_ms=row["gain_ms"],
            predicted_gain_ms=estimate, lower_gain_ms=lower,
            overprediction_ms=error, lower_bound_violation=bool(violation),
            censored_originals=row["censored_originals"]))
    if len(errors) < profile["minimum_blocks"]["validation"]:
        reasons.append("insufficient supported validation blocks")
    if len(errors) != len(summaries):
        reasons.append("validation includes unsupported intervention observations")
    if violations:
        reasons.append("held-out validation lower-bound violations")
    report = dict(schema=VALIDATION_SCHEMA, profile_id=profile["profile_id"],
        records=records, validation_blocks=len(summaries), supported_blocks=len(errors),
        lower_bound_violation_blocks=violations,
        mae_ms=statistics.fmean(abs(value) for value in errors) if errors else None,
        bias_ms=statistics.fmean(errors) if errors else None,
        censored_originals=sum(row["censored_originals"] for row in summaries),
        supported=bool(profile["supported"]) and not reasons,
        unsupported_reasons=reasons,
        inference="descriptive held-out fixed-scenario validation; no claimed population coverage or fault prediction",
        profile_unchanged=True)
    report["validation_id"] = digest(report)
    return report


def _verify_validation(report, profile):
    _require(isinstance(report, dict) and report.get("schema") == VALIDATION_SCHEMA,
        "validation report schema")
    _require(report.get("validation_id") == digest({key:value for key,value in report.items()
        if key != "validation_id"}), "frozen validation report changed")
    _require(report.get("profile_id") == profile["profile_id"], "validation belongs to another fitted profile")


def predict(features, scope, profile, *, validation_report=None,
        prospective_cpu_ms=0, sunk_cpu_ms=0, min_gain_ms=1):
    """Fresh forecast and conservative gate for one pre-decision public input.

    The paired target includes only handover stalls actually experienced by the
    offered cohort, not all idle transition resources. Only nonoverlapping
    paid and prospective selector CPU is added here once. A
    model score cannot replace committee feasibility or certified reconfiguration.
    The gate stays unsupported until an independent validation seal is supplied.
    """
    _verify_profile(profile)
    values = _features(features)
    declared_scope = _scope(scope)
    prospective = _number(prospective_cpu_ms, "prospective optimizer CPU")
    sunk = _number(sunk_cpu_ms, "already paid optimizer CPU")
    threshold = _number(min_gain_ms, "minimum switching gain")
    reasons = list(profile["unsupported_reasons"])
    if declared_scope != profile["scope"]:
        reasons.append("input scope differs from declared calibration construct")
    if not _fresh(values, profile["max_observation_age_ms"]):
        reasons.append("public observations stale or committee/leader unavailable")
    if not _in_envelope(values, profile["feature_envelope"]):
        reasons.append("public features outside fit-only envelope")
    if validation_report is None:
        reasons.append("independent validation seal required before gate use")
    else:
        _verify_validation(validation_report, profile)
        if not validation_report["supported"]:
            reasons.append("independent validation did not establish model readiness")
    estimate = _estimate(profile["parameters"], values, float(profile["scope"]["horizon_ms"]))
    margin = profile["uncertainty_margin_ms"]
    lower = (max(-float(profile["scope"]["horizon_ms"]), estimate-margin)
        if estimate is not None and margin is not None else None)
    net = lower-prospective-sunk if lower is not None else None
    supported = bool(profile["supported"]) and not reasons
    return dict(profile_id=profile["profile_id"],
        validation_id=None if validation_report is None else validation_report["validation_id"],
        predicted_gain_ms=estimate, empirical_uncertainty_ms=margin,
        lower_gain_ms=lower, prospective_cpu_ms=prospective, sunk_cpu_ms=sunk,
        net_lower_gain_ms=net, minimum_gain_ms=threshold,
        score_ms=None if estimate is None else -estimate+prospective+sunk,
        supported=supported, accept=bool(supported and net is not None and net > threshold),
        unsupported_reasons=reasons,
        transition_cost="cohort-experienced stalls included; certified duration never added twice; idle resources reported separately",
        authorization="advisory only; fixed-security feasibility and certified epoch transition still required")
