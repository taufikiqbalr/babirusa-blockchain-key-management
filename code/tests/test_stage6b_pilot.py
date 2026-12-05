from collections import defaultdict
from copy import deepcopy
import asyncio
import time
from types import SimpleNamespace

import pytest

from abobft.common import Configuration, ProtocolRejected
from abobft.keys import KeyOwner, apply_operations, verify_operation
from abobft.stage6 import pilot_v2
from abobft.stage6.telemetry_v2 import SCHEMA, summarize_snapshot


def test_primary_plan_is_nine_postdecision_originals_from_three_valid_owner_lifecycles():
    plan = pilot_v2.pilot_plan()
    assert plan == pilot_v2.pilot_plan()
    assert len(plan["runs"]) == 8 and len(plan["blocks"]) == 4
    for item in plan["runs"]:
        owners = {slot: KeyOwner(item["seed"], "local-0", slot) for slot in range(4)}
        primary, warmup, by_owner = [], [], defaultdict(list)
        state = {}
        for entry in item["issues"]:
            operation = owners[entry["owner_slot"]].operation(
                f"{item['seed']}-{entry['owner_slot']}-{entry['kind']}",
                entry["offset_ms"], entry["kind"])
            verify_operation(operation)
            state = apply_operations(state, [operation], "local-0")
            if entry["cohort"] == "postdecision":
                primary.append(operation)
                by_owner[operation["owner_id"]].append(operation)
                assert entry["offset_ms"] > item["decision_offset_ms"]
            else:
                warmup.append(operation)
                assert entry["offset_ms"] < item["decision_offset_ms"]
            assert (item["offered_window_ms"] + item["drain_ms"]
                - entry["offset_ms"]) >= item["deadline_ms"]
        assert len(primary) == 9 and len(warmup) == 3 and len(by_owner) == 3
        assert len({op["operation_id"] for op in primary + warmup}) == 12
        for operations in by_owner.values():
            assert [op["kind"] for op in operations] == ["register", "rotate", "revoke"]
            assert [op["previous_version"] for op in operations] == [0, 1, 2]
            assert [op["version"] for op in operations] == [1, 2, 3]
        assert all(record["kind"] == "revoke" for record in state["key_records"].values())


def test_paired_arms_have_identical_workload_topology_and_horizon_before_outcomes():
    plan = pilot_v2.pilot_plan()
    by_pair = defaultdict(list)
    for item in plan["runs"]:
        by_pair[item["pair_id"]].append(item)
    for rows in by_pair.values():
        assert {row["arm"] for row in rows} == {"retain", "switch"}
        for field in ("seed", "issues", "target_chain", "runtime_id", "old_delay_seconds",
                "candidate_delay_seconds", "other_tiers_delay_seconds", "snapshot_offset_ms",
                "decision_offset_ms", "offered_window_ms", "drain_ms", "deadline_ms",
                "probe_rounds", "probe_round_interval_ms", "maximum_snapshot_age_ms"):
            assert rows[0][field] == rows[1][field]
        assert all(row["split"] == "diagnostic" and row["fault_start_ms"] is None for row in rows)


@pytest.mark.parametrize("arm,fail_collection", [("retain", False), ("switch", False), ("switch", True)])
def test_both_arms_refresh_verified_current_authority_before_snapshot_and_preserve_unsupported(
        tmp_path, monkeypatch, arm, fail_collection):
    async def scenario():
        config = Configuration("global-0", 3,
            tuple(f"global-0/v{i:02}" for i in range(4)), "global-0/v02", "a" * 64)
        trace = []
        deployed = []

        class Deployment:
            def __init__(self, directory, **kwargs):
                self.directory = directory
                directory.mkdir()
                self.controller_directory = directory / "controller"
                self.controller_directory.mkdir()
                (self.controller_directory / "public.config.json").write_text("{}")
                self.chains = ["local-0", "regional-0", "global-0"]
                self.nodes = {chain: [f"{chain}/v{i:02}" for i in range(8)] for chain in self.chains}
                self.registry = {}
                self.shutdown_receipts = []
                self.stopped = False
                self.processes = {node: SimpleNamespace(poll=lambda: 0 if self.stopped else None)
                    for nodes in self.nodes.values() for node in nodes}
                deployed.append(self)

            async def start(self):
                pass

            async def policy(self, nodes, **kwargs):
                pass

            async def rpc(self, node, request, **kwargs):
                if request["op"] == "ledger":
                    return {"operations": {}}
                if request["op"] == "status":
                    return {"runtime": {}}
                return {"accepted": True}

        class Controller:
            def __init__(self, *args):
                # This authority deliberately differs from genesis and its leader.
                self.evidence = SimpleNamespace(histories={"global-0": SimpleNamespace(active=config, sequence=3)})

            async def refresh(self):
                trace.append("verified_refresh")

        async def collect(deployment, chain, active_configuration, **kwargs):
            assert trace == ["verified_refresh"]
            assert active_configuration is config
            trace.append("snapshot")
            if fail_collection:
                raise RuntimeError("fixture public collector failed")
            return {"raw": "retained unsupported public evidence", "active_configuration": config.to_dict()}

        def summarize(snapshot, **kwargs):
            assert snapshot["raw"]
            return dict(supported=False, unsupported_reasons=["fixture public quorum unavailable"])

        async def close(controller, deployment, errors):
            deployment.stopped = True

        async def unexpected_transition(*args, **kwargs):
            raise AssertionError("unsupported public snapshot must not start a transition")

        monkeypatch.setattr(pilot_v2, "CalibrationDeployment", Deployment)
        monkeypatch.setattr(pilot_v2, "Stage5Controller", Controller)
        monkeypatch.setattr(pilot_v2, "collect_snapshot", collect)
        monkeypatch.setattr(pilot_v2, "summarize_snapshot", summarize)
        monkeypatch.setattr(pilot_v2, "close_driver_and_deployment", close)
        monkeypatch.setattr(pilot_v2, "_transition_after_baseline", unexpected_transition)
        monkeypatch.setattr(pilot_v2.shutil, "disk_usage", lambda _: SimpleNamespace(free=2 * 1024**3))
        item = deepcopy(pilot_v2.pilot_plan()["runs"][0])
        item.update(arm=arm, snapshot_offset_ms=0, decision_offset_ms=1,
            offered_window_ms=20, drain_ms=20, deadline_ms=1,
            issues=[dict(owner_slot=0, offset_ms=0, kind="register", cohort="postdecision")])
        result = await pilot_v2.run_pilot_case(tmp_path / arm, item)
        assert trace == (["verified_refresh", "snapshot"] if fail_collection
            else ["verified_refresh", "snapshot", "verified_refresh"])
        assert result["all_processes_stopped"]
        if fail_collection:
            assert not result["completed"]
            assert result["metrics"] is None
            assert dict(type="RuntimeError", error="fixture public collector failed") in result["runtime_errors"]
            assert len(result["cohort"]) == 1 and deployed[0].stopped
            return
        assert result["completed"]
        assert result["baseline_summary"]["supported"] is False
        assert result["prescribed_transitions"] == []
        assert len(result["cohort"]) == 1  # Unobserved offered record remains in denominator.
        assert result["metrics"]["tiers"]["global"]["right_censored"] == 1
        assert len(result["intervention_attempts"]) == (arm == "switch")
        if arm == "switch":
            assert "unsupported" in result["intervention_attempts"][0]["censor_reason"]
        assert deployed[0].stopped

    asyncio.run(scenario())


@pytest.mark.parametrize("arm,rejection", [
    ("retain", None),
    ("switch", "no responsive member at the verified controller prefix"),
    ("switch", "invalid READY proof"),
    ("switch", "no responsive member at the verified controller prefix "),
])
def test_decision_refresh_tracks_advancing_prefix_and_only_temporary_control_failure_keeps_full_cohort(
        tmp_path, monkeypatch, arm, rejection):
    """Exercise the complete fixed schedule on an accelerated test clock.

    The public prefix advances while probes/wait run.  The real intervention
    helper must submit against the refreshed prefix.  Only its known temporary
    submission rejection may leave the measurement loop running to the common
    cutoff; a proof rejection remains an execution failure.
    """
    async def scenario():
        wall_anchor, mono_anchor = time.time(), time.monotonic()
        scale = 50
        elapsed = lambda: (time.monotonic() - mono_anchor) * scale
        clock = SimpleNamespace(time=lambda: wall_anchor + elapsed(),
            monotonic=lambda: mono_anchor + elapsed(),
            monotonic_ns=lambda: int((mono_anchor + elapsed()) * 1e9))

        async def accelerated_sleep(seconds):
            await asyncio.sleep(seconds / scale)

        accelerated_asyncio = SimpleNamespace(Event=asyncio.Event, create_task=asyncio.create_task,
            gather=asyncio.gather, CancelledError=asyncio.CancelledError, sleep=accelerated_sleep)
        config = Configuration("global-0", 2,
            tuple(f"global-0/v{i:02}" for i in range(4)), "global-0/v00", "a" * 64)
        state = dict(network_prefix=3, trace=[], offers=[], submissions=[], deployments=[])

        class Deployment:
            def __init__(self, directory, **kwargs):
                directory.mkdir()
                self.directory = directory
                self.controller_directory = directory / "controller"
                self.controller_directory.mkdir()
                (self.controller_directory / "public.config.json").write_text("{}")
                self.chains = ["local-0", "regional-0", "global-0"]
                self.nodes = {chain: [f"{chain}/v{i:02}" for i in range(8)] for chain in self.chains}
                self.registry = {}
                self.shutdown_receipts = []
                self.stopped = False
                self.processes = {node: SimpleNamespace(poll=lambda: 0 if self.stopped else None)
                    for nodes in self.nodes.values() for node in nodes}
                state["deployments"].append(self)

            async def start(self):
                pass

            async def policy(self, *args, **kwargs):
                pass

            async def rpc(self, node, request, **kwargs):
                if request["op"] == "ledger":
                    return {"operations": {}}
                if request["op"] == "status":
                    return dict(runtime={}, sequence=state["network_prefix"], log_head="0" * 64)
                if request["op"] == "key_update":
                    state["offers"].extend(request["operations"])
                return {"accepted": True}

        class Controller:
            def __init__(self, *args):
                self.evidence = SimpleNamespace(histories={"global-0": SimpleNamespace(active=config, sequence=0)})

            async def refresh(self):
                self.evidence.histories["global-0"].sequence = state["network_prefix"]
                state["trace"].append(("refresh", state["network_prefix"]))

            async def _submit_control(self, history, command):
                assert history.sequence == state["network_prefix"] == 4
                assert command["type"] == "PREPARE"
                state["submissions"].append((history.sequence, command))
                raise ProtocolRejected(rejection)

        async def collect(deployment, chain, active_configuration, **kwargs):
            assert state["trace"] == [("refresh", 3)]
            assert active_configuration is config
            snapshot = _fresh_snapshot(config, age_ms=100)
            shift = clock.time() * 1000 - time.time() * 1000
            snapshot["started_ms"] += shift
            snapshot["observed_at_ms"] += shift
            for round_ in snapshot["rounds"]:
                round_["started_ms"] += shift
                round_["observed_at_ms"] += shift
                for node in round_["nodes"]:
                    node["started_ms"] += shift
                    node["observed_at_ms"] += shift
            state["trace"].append(("snapshot", 3))
            # Another certified order reaches peers during probing/fixed wait.
            state["network_prefix"] = 4
            return snapshot

        async def close(controller, deployment, errors):
            deployment.stopped = True

        monkeypatch.setattr(pilot_v2, "time", clock)
        monkeypatch.setattr(pilot_v2, "asyncio", accelerated_asyncio)
        monkeypatch.setattr(pilot_v2, "CalibrationDeployment", Deployment)
        monkeypatch.setattr(pilot_v2, "Stage5Controller", Controller)
        monkeypatch.setattr(pilot_v2, "collect_snapshot", collect)
        monkeypatch.setattr(pilot_v2, "close_driver_and_deployment", close)
        monkeypatch.setattr(pilot_v2.shutil, "disk_usage", lambda _: SimpleNamespace(free=2 * 1024**3))
        item = deepcopy(pilot_v2.pilot_plan()["runs"][0])
        item["arm"] = arm  # Retain the actual full 25 s, H8, 12-record schedule.
        result = await pilot_v2.run_pilot_case(tmp_path / "case", item)
        assert state["trace"] == [("refresh", 3), ("snapshot", 3), ("refresh", 4)]
        assert result["baseline_summary"]["supported"]
        assert result["baseline_summary"]["decision_active_sequence"] == 4
        assert result["baseline_summary"]["snapshot_authority_matches_active"]
        assert result["all_processes_stopped"] and state["deployments"][0].stopped
        primary_ids = {op["operation_id"] for op in result["cohort"]
            if result["cohort_tags"][op["operation_id"]] == "postdecision"}
        dispatched = {op["operation_id"] for op in state["offers"]}
        temporary = rejection == "no responsive member at the verified controller prefix"
        if arm == "retain" or temporary:
            assert result["completed"] and not result["runtime_errors"]
            assert primary_ids <= dispatched and len(primary_ids) == 9
            assert len(dispatched) == 12
            assert all(op["issued_ms"] + 8000 <= result["administratively_observed_until_ms"]
                for op in result["cohort"])
            assert result["metrics"]["deadlines_matured_by_cutoff"] == 12
            assert result["metrics"]["deadlines_not_matured_by_cutoff"] == 0
            assert result["metrics"]["tiers"]["global"]["right_censored"] == 12
            if temporary:
                attempt = result["intervention_attempts"][0]
                assert attempt["control_error"] == rejection and attempt["completed"] is False
                assert "prepare_submitted_ms" in attempt
                assert result["prescribed_transitions"] == [attempt]
                assert any(event["kind"] == "transition_control_prefix_unavailable"
                    for event in result["events"])
        else:
            assert not result["completed"] and result["metrics"] is None
            assert any(error == dict(type="ProtocolRejected", error=rejection)
                for error in result["runtime_errors"])
            assert not (primary_ids & dispatched)
            assert "control_error" not in result["intervention_attempts"][0]
        assert len(state["submissions"]) == (arm == "switch")

    asyncio.run(scenario())


def _fresh_snapshot(config, *, age_ms=500):
    started = time.time() * 1000 - age_ms
    rounds = []
    for index in range(3):
        began = started + 20 * index
        nodes = [dict(node=node, started_ms=began + 1, observed_at_ms=began + 10,
            available=True, rtt_ms=1,
            status=dict(node=node, chain=config.chain, epoch=config.epoch,
                configuration=config.digest, view=0, leader=config.leader,
                sequence=3, active=True, pending=False)) for node in config.members]
        rounds.append(dict(index=index, started_ms=began, observed_at_ms=began + 15, nodes=nodes))
    return dict(schema=SCHEMA, chain=config.chain, active_configuration=config.to_dict(),
        started_ms=started, observed_at_ms=started + 60, rounds=rounds,
        ledger_metadata=None, ledger_error=None)


@pytest.mark.parametrize("reason", ["stale", "authority_changed"])
def test_initially_supported_snapshot_cannot_authorize_stale_or_wrong_authority_prepare(reason):
    async def scenario():
        config = Configuration("global-0", 2,
            tuple(f"global-0/v{i:02}" for i in range(4)), "global-0/v00", "a" * 64)
        snapshot = _fresh_snapshot(config)
        # This snapshot was suitable at the earlier fixed decision boundary.
        assert summarize_snapshot(snapshot, 100, snapshot["started_ms"] + 70)["supported"]
        current = config if reason == "stale" else Configuration(
            config.chain, 3, config.members, "global-0/v01", config.digest)
        calls = []

        async def submit(*args):
            calls.append(args)
            raise AssertionError("PREPARE must not be sent for stale or wrong-authority telemetry")

        controller = SimpleNamespace(evidence=SimpleNamespace(histories={
            "global-0": SimpleNamespace(active=current)}), _submit_control=submit)
        receipt = {}
        await pilot_v2._transition_after_baseline(controller, "boundary-test", receipt,
            timeout_ms=100, snapshot=snapshot, max_age_ms=100 if reason == "stale" else 2000)
        assert calls == []
        assert "prepare_submitted_ms" not in receipt
        assert receipt["censor_reason"]

    asyncio.run(scenario())
