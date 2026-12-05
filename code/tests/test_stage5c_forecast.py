"""Prepared model equivalence, ownership and coverage; no superiority assertions."""
from copy import deepcopy
from dataclasses import FrozenInstanceError
from itertools import product
import json
from pathlib import Path
import random
import sqlite3

import pytest

from abobft.common import Configuration, ProtocolRejected
from abobft.stage5b.calibration import COMPONENTS, fit, predict
from abobft.stage5c.forecast import prepare_forecast


def fixture():
    configs = {chain: Configuration(chain, 0, ("n00", "n04", "n08", "n12"), "n00")
        for chain in ("local-0", "regional-0", "global-0")}
    snapshots = {}
    for chain, active in configs.items():
        snapshots[chain] = dict(chain=chain, state_bytes=1000, queue_depth=2,
            pending_operation_ids=["a", "b"],
            observed_operation_ids=["a", "b"] if chain == "local-0" else [],
            pending_exports={}, nodes=[dict(node=f"n{i:02}", available=True,
                rtt_ms=7.25+i*.3, status=dict(configuration=active.digest,
                    active=f"n{i:02}" in active.members, view=3, leader="n04"))
                for i in range(16)])
    path = dict(leaf_chain="local-0", snapshots=snapshots,
        parents={"local-0":"regional-0", "regional-0":"global-0"},
        active_by_chain={chain:c.to_dict() for chain,c in configs.items()}, engine="pbft")
    observations = [dict(trace_id=f"train-{i}", chain="local-0", component=component,
        duration_ms=80+i*7 if component != "view_recovery" else 2400+i*20,
        state_bytes=100000, observed_at=100+i, engine="pbft", scope="monotonic_duration",
        observation_id=f"{component}-{i}", context=dict(queue_depth=i))
        for component in COMPONENTS for i in range(3)]
    profile = fit(observations, [f"train-{i}" for i in range(3)])
    return path, configs, profile


def candidates(active):
    for choices in product(range(4), repeat=4):
        members = tuple(f"n{4*domain+choice:02}" for domain,choice in enumerate(choices))
        for leader in members:
            yield (active if (members,leader)==(active.members,active.leader) else
                Configuration(active.chain, active.epoch+1, members, leader, active.digest))


@pytest.mark.parametrize("estimator", ["measured_constant", "queue"])
def test_all_1024_feasible_smallblock_states_equal_original_scalar_and_trace(estimator):
    path, configs, profile = fixture()
    active = configs["local-0"]
    prepared = prepare_forecast(path, active, profile, estimator=estimator,
        prospective_cpu_ms=3.25, sunk_cpu_ms=5.125, horizon_ms=8000, min_gain_ms=2)
    count = 0
    for candidate in candidates(active):
        reference = predict(path, active, candidate, profile, estimator=estimator,
            prospective_cpu_ms=3.25, sunk_cpu_ms=5.125, horizon_ms=8000, min_gain_ms=2)
        assert prepared.score(candidate.members,candidate.leader) == reference["score_ms"]
        # Every paid state reconstructs all original accounting and exact gate.
        assert prepared.predict(candidate.members,candidate.leader) == reference
        count += 1
    assert count == 1024


@pytest.mark.parametrize("target", ["local-0", "regional-0", "global-0"])
@pytest.mark.parametrize("case", ["missing_leader", "missing_quorum", "missing_id_coverage",
    "state_extrapolation", "no_work", "queued_export", "edge_down", "scope_missing"])
def test_unsupported_unavailable_recovery_and_ancestors_preserve_full_semantics(target,case):
    path, configs, profile = fixture()
    active = configs[target]
    if case in ("missing_leader", "missing_quorum"):
        # Two ancestors can need recovery too: preserve their path-order sums.
        for chain in path["snapshots"]:
            rows = path["snapshots"][chain]["nodes"]
            rows[0]["available"] = False
            for row in rows:
                row["status"]["leader"] = "n00"
            if case == "missing_quorum":
                rows[4]["available"] = False
    elif case == "missing_id_coverage":
        del path["snapshots"]["global-0"]["observed_operation_ids"]
    elif case == "state_extrapolation":
        path["snapshots"][target]["state_bytes"] = 100001
    elif case == "no_work":
        for snap in path["snapshots"].values():
            snap.update(pending_operation_ids=[], observed_operation_ids=["a", "b"])
    elif case == "queued_export":
        path["snapshots"]["local-0"]["pending_exports"] = {
            "cp":dict(destination_chain="regional-0",operation_ids=["a", "b"])}
    elif case == "edge_down":
        path["edges"] = {"local-0->regional-0":dict(available=False)}
    else:
        path["preferred_scopes"] = {"order":"poll_upper_bound", "view_recovery":"poll_upper_bound"}
    prepared = prepare_forecast(path, active, profile, horizon_ms=8000)
    for members, leader in [(active.members,active.leader),
        (("n01","n05","n09","n13"),"n01"),
        (("n00","n05","n09","n13"),"n00")]:
        changed = (members,leader)!=(active.members,active.leader)
        candidate = Configuration(target,1,members,leader,active.digest) if changed else active
        reference = predict(path,active,candidate,profile,estimator="measured_constant",horizon_ms=8000)
        assert prepared.score(members,leader) == reference["score_ms"]
        assert prepared.predict(members,leader) == reference


def test_inputs_and_returned_traces_cannot_mutate_model_or_other_predictions():
    path, configs, profile = fixture()
    active = configs["local-0"]
    model = prepare_forecast(path,active,profile)
    expected = model.predict(active.members,active.leader)
    profile["components"].clear()
    path["snapshots"]["local-0"]["nodes"].clear()
    returned = model.predict(active.members,active.leader)
    returned["components"][0]["measurement"]["estimate_ms"] = -100
    returned["retain"]["views"].clear()
    assert model.predict(active.members,active.leader) == expected
    assert model.score(active.members,active.leader) == expected["score_ms"]
    with pytest.raises(FrozenInstanceError):
        model.horizon_ms = 1
    with pytest.raises(TypeError):
        model._nodes["new"] = None


@pytest.mark.parametrize("name,value", [("horizon_ms",True), ("min_gain_ms",-1),
    ("prospective_cpu_ms",float("inf")), ("sunk_cpu_ms",False), ("estimator","invented")])
def test_invalid_model_context_rejected(name,value):
    path, configs, profile = fixture()
    with pytest.raises(ProtocolRejected):
        prepare_forecast(path,configs["local-0"],profile,**{name:value})


@pytest.mark.parametrize("method", ["score", "predict"])
def test_invalid_candidate_or_override_rejected(method):
    path,configs,profile = fixture()
    active = configs["local-0"]
    model = prepare_forecast(path,active,profile)
    function = getattr(model,method)
    for members,leader in [(active.members[:3],active.leader),
        (list(reversed(active.members)),active.leader),(active.members,"unknown")]:
        with pytest.raises(ProtocolRejected):
            function(members,leader)
    for field in ("prospective_cpu_ms","sunk_cpu_ms"):
        with pytest.raises(ProtocolRejected):
            function(active.members,active.leader,**{field:True})


def test_altered_profile_is_not_treated_as_prevalidated():
    path,configs,profile = fixture()
    profile["components"][0]["pooled"]["q50_ms"] += 1
    with pytest.raises(ProtocolRejected,match="frozen profile"):
        prepare_forecast(path,configs["local-0"],profile)


def test_predeclared_random_workloads_match_counts_caps_and_view_changes():
    rng = random.Random(2026111301)
    for index in range(120):
        path,configs,profile = fixture()
        target = ("local-0","regional-0","global-0")[index%3]
        active = configs[target]
        horizon = rng.choice([1,200,8000])
        path.update(block_operations=rng.choice([1,3,16]),
            checkpoint_batch=rng.choice([1,2,16]))
        originals = [f"op-{i}" for i in range(rng.randrange(1,8))]
        for chain,snapshot in path["snapshots"].items():
            snapshot["pending_operation_ids"] = list(originals)
            snapshot["observed_operation_ids"] = [v for v in originals if rng.random()<.4]
            snapshot["queue_depth"] = rng.randrange(5)
            snapshot["pending_exports"] = [dict(destination_chain=parent,
                operation_ids=[v for v in originals if rng.random()<.6])
                for parent in [path["parents"][chain]]*rng.randrange(3)] if chain in path["parents"] else []
            for row in snapshot["nodes"]:
                row["available"] = rng.random()<.8
                row["rtt_ms"] = rng.random()*300
                row["status"].update(leader="n04" if index%2 else "n00")
        members = tuple(f"n{4*i+rng.randrange(4):02}" for i in range(4))
        leader = rng.choice(members)
        candidate = Configuration(target,1,members,leader,active.digest)
        estimator = "queue" if index%2 else "measured_constant"
        prepared = prepare_forecast(path,active,profile,estimator=estimator,horizon_ms=horizon)
        reference = predict(path,active,candidate,profile,estimator=estimator,horizon_ms=horizon)
        assert prepared.score(members,leader)==reference["score_ms"]
        assert prepared.predict(members,leader)==reference


def test_actual_saved_stage5b_contexts_cover_each_tier_and_feasible_committee():
    # Saved public telemetry is regression evidence, never a fitted profile or
    # optimizer outcome used to tune this algebra-preserving implementation.
    base = Path(__file__).resolve().parents[1]/"results/stage5b_adaptive_service_001"
    if not base.exists():
        pytest.skip("optional immutable Stage 5b development artifacts unavailable")
    profile = json.loads((base/"frozen_profile.json").read_text())
    database = base/"00_2026110701_measured_babirusa/controller/calibrated-controller.sqlite"
    found = set()
    with sqlite3.connect(database.resolve().as_uri()+"?mode=ro",uri=True) as connection:
        for encoded, in connection.execute("SELECT snapshot FROM stage4_decisions ORDER BY id"):
            snapshot = json.loads(encoded)
            active = Configuration.from_dict(snapshot["active_configuration"])
            if active.chain in found:
                continue
            path = snapshot["complete_path"]
            model = prepare_forecast(path,active,profile,horizon_ms=8000)
            rows = snapshot["nodes"]
            groups = {}
            for row in rows:
                if row["available"]:
                    groups.setdefault(row["domain"],[]).append(row["node"])
            for choice in product(*(groups[d] for d in sorted(groups))):
                members = tuple(sorted(choice))
                if len(members) != len(active.members):
                    continue
                for leader in members:
                    changed = (members,leader)!=(active.members,active.leader)
                    candidate = Configuration(active.chain,active.epoch+1,members,leader,active.digest) if changed else active
                    reference = predict(path,active,candidate,profile,
                        estimator="measured_constant",horizon_ms=8000)
                    assert model.score(members,leader) == reference["score_ms"]
                    assert model.predict(members,leader) == reference
            found.add(active.chain)
            if len(found)==3:
                break
    assert found == {"local-0","regional-0","global-0"}
