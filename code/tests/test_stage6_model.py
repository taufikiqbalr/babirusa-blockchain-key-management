"""Split integrity, bounded all-offered costs and paid switching decisions."""
from copy import deepcopy

import pytest

from abobft.common import ProtocolRejected, digest
from abobft.stage6.model import (OBSERVATION_SCHEMA, fit_profile, predict,
    summarize_pair, validate_profile)


def scope():
    return dict(engine_id="frozen_pbft", runtime_id="compact-source-hash",
        target_tier="global", committee_size=4, candidate_size=4,
        workload_id="fixed_healthy_cohort_v1", horizon_ms=8000,
        handover_kind="disjoint")


def features(x):
    return dict(retain_quorum_rtt_ms=10+x/3.5,
        retain_leader_rtt_ms=10+x/3.5, candidate_quorum_rtt_ms=10,
        candidate_leader_rtt_ms=10, observation_age_ms=200,
        retain_quorum_available=True, candidate_quorum_available=True,
        retain_leader_available=True, candidate_leader_available=True)


def pair(index, split, x, *, gain=None):
    gain = 100+2*x if gain is None else gain
    arms = {}
    for arm, latency in (("retain", 1000), ("switch", 1000-gain)):
        operations = [dict(operation_id=f"op-{i}", offered_ms=offered,
            global_visible_ms=offered+latency)
            for i,offered in enumerate((-3000,9000,17000))]
        transition = (dict(attempted=False, certified=False, duration_ms=None,
            event_observed=False) if arm == "retain" else
            dict(attempted=True, certified=True, duration_ms=4000, event_observed=True))
        arms[arm] = dict(arm_id=f"{index}-{arm}", observed_until_ms=30000,
            operations=operations, transition=transition)
    return dict(schema=OBSERVATION_SCHEMA, pair_id=f"pair-{index}", block_id=f"b{index}",
        seed=100+index, split=split, scope=scope(), features=features(x), arms=arms,
        evidence=dict(snapshot_sha256=digest(features(x))))


def dataset():
    fit = [pair(i,"fit",x) for i,x in enumerate((0,10,20))]
    calibration = [pair(3+i,"calibration",x) for i,x in enumerate((5,10,15))]
    validation = [pair(6+i,"validation",x) for i,x in enumerate((6,12,14))]
    plan = {split:[row["block_id"] for row in rows] for split,rows in
        (("fit",fit),("calibration",calibration),("validation",validation))}
    return fit+calibration, validation, plan


def ready():
    fitting, heldout, plan = dataset()
    profile = fit_profile(fitting,plan)
    report = validate_profile(heldout,profile)
    assert profile["supported"], profile["unsupported_reasons"]
    assert report["supported"], report["unsupported_reasons"]
    return profile, report


def test_interpretable_fit_and_independent_validation_are_exact():
    profile, report = ready()
    assert profile["parameters"]["intercept_ms"] == pytest.approx(100)
    assert profile["parameters"]["slope"] == pytest.approx(2)
    assert profile["uncertainty_margin_ms"] == pytest.approx(0,abs=1e-10)
    assert report["mae_ms"] == pytest.approx(0,abs=1e-10)
    assert report["lower_bound_violation_blocks"] == []
    assert profile["fitting"]["design"]["delta_rtt_span_ms"] == pytest.approx(20)


def test_gate_charges_both_cpu_partitions_once_and_does_not_readd_handover():
    profile, report = ready()
    result = predict(features(10),scope(),profile,validation_report=report,
        prospective_cpu_ms=7,sunk_cpu_ms=13,min_gain_ms=1)
    assert result["supported"] and result["accept"]
    assert result["predicted_gain_ms"] == pytest.approx(120)
    assert result["net_lower_gain_ms"] == pytest.approx(100)
    assert result["score_ms"] == pytest.approx(-100)
    assert "never added twice" in result["transition_cost"]


def test_threshold_uses_strict_excess_not_greater_equal():
    profile, report = ready()
    first = predict(features(10),scope(),profile,validation_report=report)
    exact = predict(features(10),scope(),profile,validation_report=report,
        min_gain_ms=first["lower_gain_ms"])
    assert exact["supported"] and not exact["accept"]


def test_frozen_fit_without_validation_is_not_ready_for_online_switching():
    profile, _ = ready()
    result = predict(features(10),scope(),profile)
    assert not result["supported"] and not result["accept"]
    assert "independent validation seal required before gate use" in result["unsupported_reasons"]


def test_validation_does_not_mutate_the_frozen_coefficients_or_margin():
    fitting, heldout, plan = dataset()
    profile = fit_profile(fitting,plan)
    before = deepcopy(profile)
    report = validate_profile(heldout,profile)
    assert profile == before
    assert report["profile_id"] == before["profile_id"]
    assert before["profile_id"] == digest({k:v for k,v in before.items() if k != "profile_id"})


def test_independent_calibration_maximum_overprediction_changes_only_margin():
    fitting, heldout, plan = dataset()
    fitting[3] = pair(3,"calibration",5,gain=80)  # prediction110, error30.
    profile = fit_profile(fitting,plan)
    assert profile["parameters"]["slope"] == pytest.approx(2)
    assert profile["uncertainty_margin_ms"] == pytest.approx(30)
    assert validate_profile(heldout,profile)["supported"]


def test_observed_validation_bound_failure_closes_gate_without_refitting():
    fitting, heldout, plan = dataset()
    profile = fit_profile(fitting,plan)
    heldout[0] = pair(6,"validation",6,gain=40)
    report = validate_profile(heldout,profile)
    assert not report["supported"]
    assert report["lower_bound_violation_blocks"] == ["b6"]
    assert not predict(features(10),scope(),profile,validation_report=report)["accept"]


def test_censored_originals_with_complete_horizon_have_identified_bounded_cost():
    row = pair(0,"fit",10)
    for operation in row["arms"]["switch"]["operations"]:
        operation["global_visible_ms"] = None
    summary = summarize_pair(row)
    assert summary["gain_ms"] == -7000
    assert summary["censored_originals"] == 3
    assert summary["endpoint_identified"] and summary["intervention_supported"]
    assert summary["arms"]["switch"]["restricted_mean_ms"] == 8000


def test_incomplete_followup_is_preserved_and_closes_support():
    row = pair(0,"fit",10)
    row["arms"]["switch"]["operations"][-1]["global_visible_ms"] = None
    row["arms"]["switch"]["observed_until_ms"] = 20000
    summary = summarize_pair(row)
    assert not summary["endpoint_identified"] and summary["gain_ms"] is None
    assert summary["arms"]["switch"]["insufficient_followup_ids"] == ["op-2"]


def test_observed_late_completion_is_capped_but_not_hidden_as_missing():
    row = pair(0,"fit",10)
    row["arms"]["switch"]["operations"][-1]["global_visible_ms"] = 27000
    summary = summarize_pair(row)
    assert summary["arms"]["switch"]["beyond_horizon_count"] == 1
    assert summary["censored_originals"] == 0
    assert summary["endpoint_identified"]


def test_negative_offer_preserves_common_predecision_cohort_and_cost():
    summary = summarize_pair(pair(0,"fit",10))
    assert summary["arms"]["retain"]["schedule"][0] == ("op-0",-3000)
    assert summary["gain_ms"] == pytest.approx(120)


def test_switch_failure_stays_in_observation_and_never_becomes_free_transition():
    fitting, _, plan = dataset()
    fitting[0]["arms"]["switch"]["transition"] = dict(attempted=True,
        certified=False,duration_ms=5000,event_observed=False)
    summary = summarize_pair(fitting[0])
    assert summary["endpoint_identified"] and not summary["intervention_supported"]
    profile = fit_profile(fitting,plan)
    assert not profile["supported"]
    assert "fit includes unsupported intervention observations" in profile["unsupported_reasons"]


@pytest.mark.parametrize("key", ["scope", "features", "arms", "schema", "pair_id", "seed"])
def test_missing_top_level_contract_fields_rejected(key):
    row = pair(0,"fit",10)
    del row[key]
    with pytest.raises(ProtocolRejected):
        summarize_pair(row)


@pytest.mark.parametrize("key", ["future_fault", "algorithm", "actual_gain_ms", "finalized_ms"])
def test_outcomes_and_future_labels_cannot_enter_public_feature_contract(key):
    row = pair(0,"fit",10)
    row["features"][key] = 1
    with pytest.raises(ProtocolRejected,match="exact public feature"):
        summarize_pair(row)


@pytest.mark.parametrize("value", [True,-1,float("inf"),float("nan"),"1"])
def test_invalid_numeric_telemetry_rejected(value):
    row = pair(0,"fit",10)
    row["features"]["retain_quorum_rtt_ms"] = value
    with pytest.raises(ProtocolRejected):
        summarize_pair(row)


def test_missing_probe_is_preserved_only_with_explicit_unavailability():
    row = pair(0,"fit",10)
    row["features"]["retain_quorum_rtt_ms"] = None
    with pytest.raises(ProtocolRejected):
        summarize_pair(row)
    row["features"]["retain_quorum_available"] = False
    summary = summarize_pair(row)
    assert summary["features"]["delta_rtt_ms"] is None
    fitting, _, plan = dataset()
    fitting[0] = row
    assert not fit_profile(fitting,plan)["supported"]


@pytest.mark.parametrize("key", ["engine_id", "runtime_id", "target_tier", "workload_id", "horizon_ms", "handover_kind"])
def test_different_constructs_cannot_be_pooled_in_fitting(key):
    fitting, _, plan = dataset()
    fitting[-1]["scope"][key] = ("local" if key == "target_tier" else
        9000 if key == "horizon_ms" else "other")
    with pytest.raises(ProtocolRejected,match="cannot be pooled"):
        fit_profile(fitting,plan)


def test_validation_outcomes_cannot_be_supplied_to_fit_even_if_declared():
    fitting, heldout, plan = dataset()
    with pytest.raises(ProtocolRejected,match="validation outcomes"):
        fit_profile(fitting+heldout,plan)


@pytest.mark.parametrize("mutation", ["seed", "block", "pair"])
def test_duplicate_independent_units_rejected(mutation):
    fitting, _, plan = dataset()
    key = {"seed":"seed","block":"block_id","pair":"pair_id"}[mutation]
    fitting[1][key] = fitting[0][key]
    with pytest.raises(ProtocolRejected):
        fit_profile(fitting,plan)


def test_seed_reuse_across_validation_split_rejected():
    fitting, heldout, plan = dataset()
    profile = fit_profile(fitting,plan)
    heldout[0]["seed"] = fitting[0]["seed"]
    with pytest.raises(ProtocolRejected,match="independent seeds"):
        validate_profile(heldout,profile)


def test_overlapping_split_plan_rejected_before_any_fit():
    fitting, _, plan = dataset()
    plan["validation"].append(plan["fit"][0])
    with pytest.raises(ProtocolRejected,match="split block identities"):
        fit_profile(fitting,plan)


def test_missing_planned_run_closes_support_and_keeps_declared_denominator():
    fitting, _, plan = dataset()
    profile = fit_profile(fitting[:-1],plan)
    assert not profile["supported"]
    assert "missing predeclared calibration blocks" in profile["unsupported_reasons"]
    assert profile["split_plan"]["calibration"] == plan["calibration"]


def test_constant_feature_fit_remains_unsupported_instead_of_fabricating_slope():
    fitting, _, plan = dataset()
    for row in fitting:
        row["features"] = features(10)
    profile = fit_profile(fitting,plan)
    assert not profile["supported"] and profile["parameters"] is None


def test_signed_negative_slope_is_kept_and_reported_without_flipping_outcomes():
    fitting, heldout, plan = dataset()
    for row in fitting+heldout:
        x = summarize_pair(row)["features"]["delta_rtt_ms"]
        gain = 100-2*x
        for operation in row["arms"]["switch"]["operations"]:
            operation["global_visible_ms"] = operation["offered_ms"]+1000-gain
    profile = fit_profile(fitting,plan)
    assert profile["parameters"]["slope"] == pytest.approx(-2)
    assert profile["fitting"]["negative_slope"]
    assert validate_profile(heldout,profile)["supported"]


@pytest.mark.parametrize("case", ["outside_delta", "outside_absolute", "stale", "unavailable", "wrong_scope"])
def test_prediction_support_is_narrow_and_fail_closed(case):
    profile, report = ready()
    values, context = features(10), scope()
    if case == "outside_delta":
        values = features(30)
    elif case == "outside_absolute":
        for field in ("retain_quorum_rtt_ms","retain_leader_rtt_ms",
                "candidate_quorum_rtt_ms","candidate_leader_rtt_ms"):
            values[field] += 500
    elif case == "stale":
        values["observation_age_ms"] = 5001
    elif case == "unavailable":
        values["candidate_leader_available"] = False
        values["candidate_leader_rtt_ms"] = None
    else:
        context["runtime_id"] = "old-runtime"
    result = predict(values,context,profile,validation_report=report)
    assert not result["supported"] and not result["accept"]


@pytest.mark.parametrize("key,value", [("prospective_cpu_ms",True), ("sunk_cpu_ms",-1),
    ("min_gain_ms",float("nan"))])
def test_invalid_gate_costs_rejected(key,value):
    profile, report = ready()
    with pytest.raises(ProtocolRejected):
        predict(features(10),scope(),profile,validation_report=report,**{key:value})


@pytest.mark.parametrize("which", ["profile", "validation"])
def test_changed_frozen_artifacts_rejected(which):
    profile, report = ready()
    if which == "profile":
        profile["parameters"]["intercept_ms"] += 1
    else:
        report["supported"] = False
    with pytest.raises(ProtocolRejected,match="changed"):
        predict(features(10),scope(),profile,validation_report=report)


def test_validation_seal_cannot_be_reused_for_a_different_profile():
    profile, report = ready()
    fitting, _, plan = dataset()
    second = fit_profile(fitting,plan,max_observation_age_ms=4000)
    with pytest.raises(ProtocolRejected,match="another fitted profile"):
        predict(features(10),scope(),second,validation_report=report)


def test_repeated_predictions_are_fresh_and_return_independent_mutable_reports():
    profile, report = ready()
    first = predict(features(10),scope(),profile,validation_report=report)
    first["unsupported_reasons"].append("caller-mutation")
    second = predict(features(10),scope(),profile,validation_report=report)
    assert second["unsupported_reasons"] == []
    assert second["accept"]


@pytest.mark.parametrize("case", ["omit_original", "different_schedule", "duplicate_original", "future_visibility", "before_offer"])
def test_paired_endpoint_integrity_rejects_dropped_or_invalid_records(case):
    row = pair(0,"fit",10)
    operations = row["arms"]["switch"]["operations"]
    if case == "omit_original":
        operations.pop()
    elif case == "different_schedule":
        operations[0]["offered_ms"] += 1
    elif case == "duplicate_original":
        operations[1]["operation_id"] = operations[0]["operation_id"]
    elif case == "future_visibility":
        operations[-1]["global_visible_ms"] = 40000
    else:
        operations[-1]["global_visible_ms"] = operations[-1]["offered_ms"]-1
    with pytest.raises(ProtocolRejected):
        summarize_pair(row)


def test_minimum_split_sizes_cannot_be_reduced_to_one_successful_pair():
    fitting, _, plan = dataset()
    with pytest.raises(ProtocolRejected,match="at least three"):
        fit_profile(fitting,plan,min_calibration=1)
