from copy import deepcopy
import asyncio
import json
from pathlib import Path
import subprocess
import sqlite3
from hashlib import sha256
import importlib.util
from types import SimpleNamespace

import pytest

from abobft.common import Configuration, ProtocolRejected, canonical, digest, fixture_certificate, fixture_keys, public_registry
from abobft.stage6.calibration_service import CalibrationDeployment, ENGINE, KERNEL, calibration_plan, candidate_for, shutdown_errors, close_driver_and_deployment
from abobft.stage6.measurements import extract_case, paired_observation, _read_history_copy, _certified_transition, declared_scope


def _case(directory, arm, *, origin=100000, rtt=10):
    directory.mkdir()
    plan = calibration_plan()
    item = next(row for row in plan["runs"] if row["pair_id"] == plan["blocks"][0]["pair_id"] and row["arm"] == arm)
    genesis = Configuration("global-0", 0, tuple(f"global-0/v{i:02}" for i in range(4)), "global-0/v00")
    candidate = candidate_for(genesis)
    cohort = [dict(operation_id=f"original-{i}", issued_ms=origin+offset, kind=kind, source_chain="local-0")
              for i, (offset, kind) in enumerate(((0, "register"), (3000, "rotate"), (6000, "revoke")))]
    observed = []
    for tier in ("local", "regional", "global"):
        for operation in cohort:
            if tier == "global" and operation["kind"] == "revoke":
                continue
            observed.append(dict(tier=tier, chain=tier+"-0", operation_id=operation["operation_id"],
                issued_ms=operation["issued_ms"], observed_at_ms=operation["issued_ms"]+2000,
                observing_node=tier+"-0/v01"))
    snapshot = dict(chain="global-0", started_ms=origin+3000, observed_at_ms=origin+3050,
        active_configuration=genesis.to_dict(), candidate_configuration=candidate.to_dict(),
        nodes=[dict(node=f"global-0/v{i:02}", available=True, rtt_ms=rtt if i<4 else 1, status={}) for i in range(8)])
    case = dict(schema="stage6/paired-calibration-case/v1", pair_id=item["pair_id"], trace_id=item["trace_id"],
        arm=arm, seed=item["seed"], split=item["split"], completed=True, engine=ENGINE, kernel=KERNEL,
        cohort=cohort, service_observations=observed, offered_start_ms=origin,
        administratively_observed_until_ms=origin+24000, drain_end_ms=origin+24000,
        public_samples=[], decision_snapshots=[snapshot], decision_feature_at_ms=origin+3100,
        prescribed_transitions=[], recovery_boundaries=[], runtime_id=item["runtime_id"],
        prespecified_item=item)
    (directory/"case.json").write_bytes(canonical(case)+b"\n")
    event = dict(event_id=arm+"-event-1", trace_id=case["trace_id"], wall_ms=origin+1,
        monotonic_ns=1, engine=ENGINE, kind="unrelated_observation", chain="local-0", node="local-0/v01")
    (directory/"observations.jsonl").write_bytes(canonical(event)+b"\n")
    return case


def _save(directory, case):
    (directory/"case.json").write_bytes(canonical(case)+b"\n")


def test_fixed_plan_has_disjoint_splits_matched_interventions_and_no_future_fault():
    plan = calibration_plan()
    assert plan == calibration_plan()
    assert plan["split_pairs"] == dict(fit=6, calibration=3, validation=3)
    assert len(plan["runs"]) == 24
    assert len({row["seed"] for row in plan["blocks"]}) == 12
    assert {row["target_chain"] for row in plan["runs"]} == {"global-0"}
    for block in plan["blocks"]:
        rows = [row for row in plan["runs"] if row["pair_id"] == block["pair_id"]]
        assert {row["arm"] for row in rows} == {"retain", "switch"}
        for key in ("seed", "split", "old_delay_seconds", "candidate_delay_seconds", "issues", "offered_window_ms", "drain_ms"):
            assert rows[0][key] == rows[1][key]
        assert all(row["fault_start_ms"] is None and row["shutdown_grace_seconds"] == 30 for row in rows)


def test_disjoint_candidate_preserves_domain_coverage_and_parent_authority():
    active = Configuration("global-0", 0, tuple(f"global-0/v{i:02}" for i in range(4)), "global-0/v00")
    candidate = candidate_for(active)
    assert candidate.previous == active.digest
    assert candidate.epoch == 1
    assert not set(candidate.members) & set(active.members)
    assert {int(node[-2:]) % 4 for node in candidate.members} == {0, 1, 2, 3}


def test_every_original_retained_at_every_tier_including_censor(tmp_path):
    path = tmp_path/"retain"
    _case(path, "retain")
    result = extract_case(path)
    rows = result["original_tier_observations"]
    assert len(rows) == 9
    censored = [row for row in rows if not row["event_observed"]]
    assert len(censored) == 1
    assert censored[0]["kind"] == "revoke" and censored[0]["tier"] == "global"
    assert censored[0]["duration_ms"] == 18000
    assert any(not row["event_observed"] for row in result["stage_measurements"]["observations"])


def test_early_stop_before_planned_original_keeps_null_followup(tmp_path):
    path = tmp_path/"retain"
    case = _case(path, "retain")
    case["completed"] = False
    case["administratively_observed_until_ms"] = 102500
    case["service_observations"] = [row for row in case["service_observations"] if row["observed_at_ms"] <= 102500]
    _save(path, case)
    rows = extract_case(path)["original_tier_observations"]
    assert sum(row["planned_after_stop"] for row in rows) == 6
    assert all(row["duration_ms"] is None for row in rows if row["planned_after_stop"])


@pytest.mark.parametrize("change", ["late_poll", "duplicate_original", "mixed_engine"])
def test_malformed_timing_evidence_rejected(tmp_path, change):
    path = tmp_path/"retain"
    case = _case(path, "retain")
    if change == "late_poll":
        case["service_observations"][0]["observed_at_ms"] = 124001
    elif change == "duplicate_original":
        case["cohort"].append(deepcopy(case["cohort"][0]))
    else:
        case["engine"] = "different-engine"
    _save(path, case)
    with pytest.raises(ProtocolRejected):
        extract_case(path)


def test_paired_rows_use_first_executed_public_snapshot_not_favorable_arm(tmp_path):
    retain, switch = tmp_path/"retain", tmp_path/"switch"
    _case(retain, "retain", rtt=9)
    _case(switch, "switch", origin=200000, rtt=90)
    row = paired_observation(dict(retain=retain, switch=switch), first_arm="retain")
    assert row["features"]["retain_leader_rtt_ms"] == 9
    assert row["features"]["candidate_leader_rtt_ms"] == 1
    assert row["features"]["observation_age_ms"] == 100
    assert row["arms"]["retain"]["operations"][0]["offered_ms"] == -3000
    assert row["arms"]["switch"]["operations"][-1]["global_visible_ms"] is None
    assert row["scope"]["horizon_ms"] == 8000


def test_unavailable_probes_preserved_without_zero_rtt(tmp_path):
    retain, switch = tmp_path/"retain", tmp_path/"switch"
    case = _case(retain, "retain")
    _case(switch, "switch", origin=200000)
    case["decision_snapshots"][0]["nodes"][0]["available"] = False
    case["decision_snapshots"][0]["nodes"][1]["available"] = False
    _save(retain, case)
    row = paired_observation(dict(retain=retain, switch=switch), first_arm="retain")
    assert row["features"]["retain_quorum_available"] is False
    assert row["features"]["retain_quorum_rtt_ms"] is None
    assert row["features"]["retain_leader_rtt_ms"] is None


@pytest.mark.parametrize("change", ["different_split", "immature", "failed_run", "different_original", "post_treatment_features", "undeclared_first_arm"])
def test_pairing_rejects_leakage_and_incomparable_endpoints(tmp_path, change):
    retain, switch = tmp_path/"retain", tmp_path/"switch"
    r = _case(retain, "retain")
    s = _case(switch, "switch", origin=200000)
    plan = None
    first = "retain"
    if change == "different_split":
        s["split"] = "validation"
    elif change == "immature":
        s["administratively_observed_until_ms"] = 210000
    elif change == "failed_run":
        s["completed"] = False
    elif change == "different_original":
        s["cohort"][0]["operation_id"] = "selected-replacement"
    elif change == "post_treatment_features":
        first = "switch"
        s["prescribed_transitions"] = [dict(prepare_submitted_ms=203000)]
    else:
        plan = calibration_plan()
        first = "switch" if plan["runs"][0]["arm"] == "retain" else "retain"
    _save(retain, r)
    _save(switch, s)
    with pytest.raises(ProtocolRejected):
        paired_observation(dict(retain=retain, switch=switch), first_arm=first, plan=plan)


def test_no_claimed_activation_without_signed_history(tmp_path):
    retain, switch = tmp_path/"retain", tmp_path/"switch"
    _case(retain, "retain")
    s = _case(switch, "switch", origin=200000)
    s["prescribed_transitions"] = [dict(candidate=s["decision_snapshots"][0]["candidate_configuration"],
        active=s["decision_snapshots"][0]["active_configuration"],
        transition_id="fake", started_ms=203100, prepare_submitted_ms=203100, activate_observed_ms=204000)]
    _save(switch, s)
    with pytest.raises(ProtocolRejected, match="absent from signed ORDER history"):
        paired_observation(dict(retain=retain, switch=switch), first_arm="retain")


def test_transition_reads_only_copied_wal_and_leaves_originals_unchanged(tmp_path):
    path = tmp_path / "replica.sqlite"
    # Keep a WAL connection open to guarantee a real nonempty WAL/SHM input.
    with sqlite3.connect(path) as db:
        db.execute("PRAGMA journal_mode=WAL")
        db.execute("CREATE TABLE state(id INTEGER PRIMARY KEY,value TEXT)")
        db.execute("INSERT INTO state VALUES(1,?)", (json.dumps(dict(history=[])),))
        db.commit()
        before = {p.name: sha256(p.read_bytes()).hexdigest() for p in tmp_path.iterdir()}
        assert path.with_name(path.name + "-wal").exists()
        assert _read_history_copy(path) == []
        after = {p.name: sha256(p.read_bytes()).hexdigest() for p in tmp_path.iterdir()}
        assert after == before


def test_actual_prepare_gap_is_paid_in_public_feature_age(tmp_path):
    retain, switch = tmp_path / "retain", tmp_path / "switch"
    _case(retain, "retain")
    s = _case(switch, "switch", origin=200000)
    # A retained partial intervention has not completed; its public snapshot
    # age still includes the pre-submit refresh gap, independent of outcomes.
    s["decision_feature_at_ms"] = 204000
    s["intervention_attempts"] = [dict(started_ms=203100)]
    _save(switch, s)
    row = paired_observation(dict(retain=retain, switch=switch), first_arm="switch")
    assert row["features"]["observation_age_ms"] == 1000
    from abobft.stage6.model import summarize_pair
    summary = summarize_pair(row)
    assert summary["endpoint_identified"] is True
    assert summary["intervention_supported"] is False
    assert "switch not observed certified" in summary["failure_reasons"]


def test_shutdown_uses_common_thirty_second_grace_and_records_force(tmp_path):
    class Process:
        def __init__(self):
            self.returncode = None
            self.waits = []
            self.killed = False
        def poll(self): return self.returncode
        def terminate(self): pass
        def kill(self): self.killed = True
        def wait(self, seconds):
            self.waits.append(seconds)
            if not self.killed:
                raise subprocess.TimeoutExpired("fixture", seconds)
            self.returncode = -9
    d = CalibrationDeployment.__new__(CalibrationDeployment)
    process = Process()
    d.processes = {"node": process}
    d.logs = {}
    d.shutdown_receipts = []
    asyncio.run(d.stop_node("node"))
    assert process.waits == [30, 5]
    assert d.shutdown_receipts[0]["forced_kill"] is True
    assert d.shutdown_receipts[0]["service_cutoff_unchanged"] is True


@pytest.mark.parametrize("returncode,forced", [(1, False), (-9, True), (0, True), (None, False)])
def test_stopped_or_zero_exit_alone_cannot_hide_unclean_shutdown(returncode, forced):
    receipt = dict(node="replica", requested_crash=False, forced_kill=forced, returncode=returncode)
    assert shutdown_errors([receipt], dict(replica=returncode))


def test_prescribed_prior_crash_is_not_a_final_shutdown_failure():
    prior_crash = dict(node="replica", requested_crash=True, forced_kill=False, returncode=-9)
    restored_clean = dict(node="replica", requested_crash=False, forced_kill=False, returncode=0)
    assert shutdown_errors([prior_crash, restored_clean], dict(replica=0)) == []


def _signed_transition(directory, *, change=None):
    from abobft.epoch import EpochMachine
    case = _case(directory, "switch")
    active = Configuration.from_dict(case["decision_snapshots"][0]["active_configuration"])
    candidate = candidate_for(active)
    keys = fixture_keys(tuple(f"global-0/v{i:02}" for i in range(8)), 81)
    registry = public_registry(keys)
    machine = EpochMachine(active, registry, {})
    identity = "1" * 64
    prepare = fixture_certificate("ORDER", dict(sequence=1, previous=machine.log_head,
        command=dict(type="PREPARE", candidate=candidate.to_dict(), transition_id=identity)), active, keys)
    machine.apply_order(prepare)
    body = machine.ready_content()
    if change == "wrong_ready_transition":
        body["transition_id"] = "2" * 64
    ready = fixture_certificate("READY", body, candidate, keys)
    authority = candidate if change == "wrong_outer_authority" else active
    activate = fixture_certificate("ORDER", dict(sequence=2, previous=prepare.digest,
        command=dict(type="ACTIVATE", transition_id=identity, ready=ready.to_dict())), authority, keys)
    history = [prepare.to_dict(), activate.to_dict()]
    if change == "unsigned_prepare":
        history[0]["signatures"] = []
    elif change == "unsigned_activate":
        history[1]["signatures"] = []
    elif change == "missing_prepare":
        history = history[1:]
    record = dict(active=active.to_dict(), candidate=candidate.to_dict(), transition_id=identity,
        started_ms=103100, prepare_submitted_ms=103100, activate_observed_ms=104000)
    if change == "wrong_candidate_parent":
        record["candidate"]["previous"] = "0" * 64
    case["prescribed_transitions"] = [record]
    case["public_registry"] = registry
    node = directory / "global-0_v01"
    node.mkdir()
    with sqlite3.connect(node / "replica.sqlite") as db:
        db.execute("CREATE TABLE state(id INTEGER PRIMARY KEY,value TEXT)")
        db.execute("INSERT INTO state VALUES(1,?)", (json.dumps(dict(history=history)),))
    _save(directory, case)
    return case


def test_transition_extractor_authenticates_old_order_and_candidate_ready(tmp_path):
    path = tmp_path / "switch"
    case = _signed_transition(path)
    result = _certified_transition(path, case)
    assert result == dict(attempted=True, certified=True, duration_ms=900, event_observed=True)


@pytest.mark.parametrize("change", ["unsigned_prepare", "unsigned_activate", "wrong_outer_authority", "wrong_ready_transition", "missing_prepare", "wrong_candidate_parent"])
def test_transition_extractor_rejects_untrusted_outer_authority(tmp_path, change):
    path = tmp_path / "switch"
    case = _signed_transition(path, change=change)
    with pytest.raises(ProtocolRejected):
        _certified_transition(path, case)


def _runner():
    path = Path(__file__).resolve().parents[1] / "scripts/run_stage6_calibration.py"
    spec = importlib.util.spec_from_file_location("stage6_calibration_runner_test", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _profile_artifact(tmp_path):
    from abobft.stage6.model import fit_profile
    plan = calibration_plan()
    rows = []
    for index, block in enumerate(plan["blocks"][:9]):
        x = (10, 20, 30, 40, 50, 60, 20, 30, 40)[index]
        features = dict(retain_quorum_rtt_ms=10+x, retain_leader_rtt_ms=10+x,
            candidate_quorum_rtt_ms=10, candidate_leader_rtt_ms=10, observation_age_ms=100,
            retain_quorum_available=True, retain_leader_available=True,
            candidate_quorum_available=True, candidate_leader_available=True)
        arms = {}
        for arm, duration in (("retain", 1000), ("switch", 900-x)):
            arms[arm] = dict(arm_id=block["pair_id"]+arm, observed_until_ms=21000,
                operations=[dict(operation_id=f"op-{i}", offered_ms=t, global_visible_ms=t+duration)
                    for i,t in enumerate((-3000, 0, 3000))],
                transition=dict(attempted=False, certified=False, event_observed=False, duration_ms=None)
                    if arm == "retain" else dict(attempted=True, certified=True, event_observed=True, duration_ms=1000))
        rows.append(dict(schema="stage6/paired-switch-observation/v1", pair_id=block["pair_id"], block_id=block["pair_id"],
            seed=block["seed"], split=block["split"], scope=declared_scope(plan["runtime_id"]), features=features,
            arms=arms, evidence={}))
    split_plan = {split: sorted(b["pair_id"] for b in plan["blocks"] if b["split"] == split)
        for split in ("fit", "calibration", "validation")}
    profile = fit_profile(rows, split_plan)
    source = {"test-source": "hash"}
    receipt = dict(schema="stage6/model-fit-receipt/v1", profile_id=profile["profile_id"],
        plan_digest=digest(plan), source_manifest_digest=digest(source), fit_blocks=6, calibration_blocks=3,
        validation_blocks_declared=split_plan["validation"], validation_outcomes_read=False,
        frozen_before_validation_use=True, no_refit_or_outcome_dependent_tuning=True, supported=profile["supported"])
    path = tmp_path / "frozen_profile.json"
    _save_profile(path, profile, receipt)
    return path, profile, receipt, plan, source


def _save_profile(path, profile, receipt):
    raw = canonical(profile)+b"\n"
    path.write_bytes(raw)
    receipt["profile_id"] = profile["profile_id"]
    receipt["profile_sha256"] = sha256(raw).hexdigest()
    (path.parent / "fit_receipt.json").write_bytes(canonical(receipt)+b"\n")


def test_validation_preflight_accepts_frozen_unsupported_results_without_relaxing_gate(tmp_path):
    path, profile, receipt, plan, source = _profile_artifact(tmp_path)
    profile["supported"] = False
    profile["unsupported_reasons"] = ["preserved negative validation-readiness finding"]
    profile["profile_id"] = digest({k:v for k,v in profile.items() if k != "profile_id"})
    receipt["supported"] = False
    _save_profile(path, profile, receipt)
    assert _runner().preflight_profile(path, plan, source)[0]["supported"] is False


@pytest.mark.parametrize("change", ["empty", "digest", "runtime", "split", "future_outcomes", "source", "profile_bytes", "missing_receipt"])
def test_validation_preflight_rejects_placeholders_tampering_or_leakage(tmp_path, change):
    path, profile, receipt, plan, source = _profile_artifact(tmp_path)
    if change == "empty":
        path.write_text("{}")
    elif change in {"digest", "runtime", "split"}:
        if change == "runtime": profile["scope"]["runtime_id"] = "another-kernel"
        elif change == "split": profile["split_plan"]["validation"].pop()
        else: profile["parameters"]["slope"] += 1
        if change != "digest": profile["profile_id"] = digest({k:v for k,v in profile.items() if k != "profile_id"})
        _save_profile(path, profile, receipt)
    elif change == "missing_receipt":
        (tmp_path / "fit_receipt.json").unlink()
    else:
        if change == "future_outcomes": receipt["validation_outcomes_read"] = True
        elif change == "source": receipt["source_manifest_digest"] = "other"
        else: receipt["profile_sha256"] = "other"
        (tmp_path / "fit_receipt.json").write_bytes(canonical(receipt)+b"\n")
    with pytest.raises((ProtocolRejected, OSError)):
        _runner().preflight_profile(path, plan, source)


def test_invalid_validation_profile_rejected_before_output_or_live_processes(tmp_path, monkeypatch):
    runner = _runner()
    path = tmp_path / "placeholder.json"
    path.write_text("{}")
    async def must_not_launch(*args):
        pytest.fail("invalid profile reached live process launch")
    monkeypatch.setattr(runner, "run_calibration_case", must_not_launch)
    output = tmp_path / "new-validation"
    args = SimpleNamespace(smoke=False, phase="validation", frozen_profile=path, output=output,
        active=tmp_path/"active")
    with pytest.raises(ProtocolRejected):
        asyncio.run(runner.execute(args, calibration_plan()))
    assert not output.exists()


def test_smoke_requires_observed_signed_handover_but_formal_censoring_remains(tmp_path):
    path = tmp_path / "switch"
    case = _signed_transition(path)
    runner = _runner()
    assert runner.smoke_transition_receipt(case, path)["passed"] is True
    case["prescribed_transitions"][0].pop("activate_observed_ms")
    result = _certified_transition(path, case)
    assert result["attempted"] and not result["certified"] and not result["event_observed"]
    assert runner.smoke_transition_receipt(case, path)["passed"] is False


def test_driver_close_failure_still_closes_all_replica_processes():
    class Driver:
        def close(self): raise sqlite3.OperationalError("injected close failure")
    class Deployment:
        def __init__(self):
            self.closed = False
            self.shutdown_receipts = []
            self.processes = {}
        async def close(self): self.closed = True
    d, errors = Deployment(), []
    asyncio.run(close_driver_and_deployment(Driver(), d, errors))
    assert d.closed
    assert [row["type"] for row in errors] == ["DriverCloseError"]
