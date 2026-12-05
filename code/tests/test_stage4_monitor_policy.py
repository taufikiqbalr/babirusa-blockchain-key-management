"""Measured public telemetry and common policy accounting contracts."""
import asyncio
from copy import deepcopy
import math
import time

import pytest

from abobft.common import Configuration, canonical
from abobft.continuity import ContinuityLedger
from abobft.keys import KeyOwner
from abobft.stage4.monitor import PublicMonitor
from abobft.stage4.policy import accept_switch, choose_budget


def config_fixture():
    chains = ("local", "regional", "global")
    nodes = {chain: {f"{chain}-{i}": ["127.0.0.1", 10000+i] for i in range(8)} for chain in chains}
    genesis = {chain: Configuration(chain, 0, tuple(list(nodes[chain])[:4]), f"{chain}-0") for chain in chains}
    return {"addresses_by_chain": nodes,
            "genesis_by_chain": {chain: value.to_dict() for chain, value in genesis.items()},
            "parents": {"local": "regional", "regional": "global"},
            "domains": {node: str(i % 4) for chain in chains for i, node in enumerate(nodes[chain])},
            "monitor_timeout_seconds": .1}


class ObservedPeers:
    def __init__(self, config):
        self.config = config
        self.down = set()
        self.delay = {}
        self.requests = []
        self.malformed = set()
        self.ledgers = {chain: ContinuityLedger(chain).snapshot() for chain in config["addresses_by_chain"]}

    async def __call__(self, node, request):
        self.requests.append((node, deepcopy(request)))
        if node in self.down:
            raise ConnectionError("observed connection failure")
        if node in self.delay:
            await asyncio.sleep(self.delay[node])
        chain, index = node.rsplit("-", 1)
        if request["op"] in {"probe", "status"}:
            if node in self.malformed:
                return {"chain": "wrong", "active": True, "sequence": 10, "epoch": 0}
            return {"chain": chain, "sequence": 1, "epoch": 0, "active": int(index) < 4,
                    "phase": "ACTIVE", "configuration": "public-observation-only", "leader": chain+"-0",
                    "runtime": {"research_network_policy": "secret_future_fault_schedule"}}
        if request["op"] == "ledger":
            return deepcopy(self.ledgers[chain])
        raise AssertionError("monitor requested nonpublic endpoint")


def test_monitor_counts_one_ledger_and_records_actual_rtt_without_fault_labels():
    async def scenario():
        config = config_fixture()
        peers = ObservedPeers(config)
        now = time.time()*1000
        owner = KeyOwner(2026103004, "local", 0)
        for identity in ("a", "b"):
            op = owner.operation(identity, now-100)
            peers.ledgers["local"]["operations"][identity] = op
        peers.delay["local-0"] = .008
        monitor = PublicMonitor(config, peers)
        snapshot = await monitor.collect("local")
        assert snapshot["offered_operations"] == 2
        assert snapshot["pending_originals"] == 2
        assert snapshot["state_bytes"] == len(canonical(peers.ledgers["local"]))
        assert snapshot["oldest_age_ms"] >= 100
        assert snapshot["nodes"][0]["rtt_ms"] >= 7
        assert snapshot["parent"]["available"]
        assert snapshot["parent"]["observed_active_responders"] == 4
        assert "secret_future_fault_schedule" not in str(snapshot)
        assert monitor.counters["rpc_requests"] == 18
        assert monitor.counters["response_json_bytes"] > 0
        assert all(request["op"] in {"probe", "ledger"} for _, request in peers.requests)
        assert "not offered load" in snapshot["telemetry_source"]["offered_operations"]
    asyncio.run(scenario())


def test_monitor_observation_window_recovers_without_erasing_previous_failed_probe():
    async def scenario():
        config = config_fixture()
        config["monitor_window"] = 2
        peers = ObservedPeers(config)
        monitor = PublicMonitor(config, peers)
        peers.down.add("local-0")
        first = await monitor.collect("local")
        assert not first["nodes"][0]["available"]
        assert first["nodes"][0]["failure_rate"] == 1
        peers.down.clear()
        second = await monitor.collect("local")
        assert second["nodes"][0]["available"]
        assert second["nodes"][0]["failure_rate"] == .5
        third = await monitor.collect("local")
        assert third["nodes"][0]["failure_rate"] == 0
        assert third["nodes"][0]["observations"] == 2
    asyncio.run(scenario())


def test_monitor_parent_availability_requires_observed_voting_quorum():
    async def scenario():
        config = config_fixture()
        peers = ObservedPeers(config)
        peers.down.update(("regional-0", "regional-1"))
        monitor = PublicMonitor(config, peers)
        snapshot = await monitor.collect("local")
        assert not snapshot["parent"]["available"]
        assert snapshot["parent"]["observed_active_responders"] == 2
        assert snapshot["parent"]["required_quorum"] == 3
        # The four observers are reachable but cannot substitute for voters.
        assert sum(item["available"] for item in snapshot["parent_nodes"]) == 6
    asyncio.run(scenario())


def test_monitor_ignores_malformed_probe_and_missing_ledger_and_clips_owner_future_age():
    async def scenario():
        config = config_fixture()
        peers = ObservedPeers(config)
        peers.malformed.add("local-0")
        owner = KeyOwner(2026103004, "local", 0)
        peers.ledgers["local"]["operations"]["future"] = owner.operation("future", time.time()*1000+100000)
        snapshot = await PublicMonitor(config, peers).collect("local")
        assert snapshot["nodes"][0]["error"] == "MalformedPublicStatus"
        assert snapshot["oldest_age_ms"] == 0
        assert snapshot["future_owner_timestamps"] == 1
        peers.ledgers["local"] = None
        snapshot = await PublicMonitor(config, peers).collect("local")
        assert not snapshot["ledger_available"]
        assert snapshot["state_bytes"] == 0
    asyncio.run(scenario())


@pytest.mark.parametrize("field,value", [("monitor_window", 0), ("monitor_window", True),
    ("monitor_timeout_seconds", float("nan")), ("monitor_timeout_seconds", -1),
    ("monitor_probe_op", "network_policy"), ("monitor_max_parallel", 0)])
def test_monitor_rejects_invalid_observation_configuration(field, value):
    config = config_fixture()
    config[field] = value
    with pytest.raises(ValueError):
        PublicMonitor(config, ObservedPeers(config))


def search_fixture():
    config = config_fixture()
    active = Configuration.from_dict(config["genesis_by_chain"]["local"])
    candidate = Configuration("local", 1, ("local-0", "local-1", "local-2", "local-7"), "local-0", active.digest)
    snapshot = {"chain": "local", "observed_at_ms": 1000, "nodes": [
        {"node": f"local-{i}", "domain": str(i % 4), "available": True,
         "failure_rate": 0.0, "rtt_ms": 10.0 if i != 3 else 100.0, "observations": 2}
        for i in range(8)], "parent": {"available": True, "rtt_ms": 10, "pending_originals": 0},
        "pending_originals": 4, "offered_operations": 4, "oldest_age_ms": 100,
        "state_bytes": 1000, "ledger_available": True}
    result = {"candidate": candidate.to_dict(), "cpu_ms": 4.25}
    policy = {"minimum_residence_ms": 100, "elapsed_since_activation_ms": 1000,
              "horizon_ms": 5000, "domain_cap": 1, "min_gain_ms": 1, "min_relative_gain": .01}
    return active, snapshot, result, policy


def test_budget_has_shared_parent_residence_and_fixed_budget_gates():
    _, snapshot, _, policy = search_fixture()
    assert choose_budget(snapshot, dict(policy, fixed_budget=40)) == 40
    assert choose_budget(snapshot, dict(policy, fixed_budget=120)) == 120
    assert choose_budget(snapshot, dict(policy, elapsed_since_activation_ms=0)) == 0
    snapshot["parent"]["available"] = False
    assert choose_budget(snapshot, dict(policy, fixed_budget=240)) == 0
    snapshot["parent"]["available"] = True
    assert choose_budget(snapshot, policy) in (40, 120, 240)
    for node in snapshot["nodes"]:
        node["rtt_ms"] = 10
    assert choose_budget(snapshot, policy) == 0


@pytest.mark.parametrize("key,value", [("fixed_budget", 41), ("fixed_budget", True),
    ("minimum_residence_ms", float("nan")), ("elapsed_since_activation_ms", -1),
    ("min_observations", 0), ("parent_availability_gate", "yes")])
def test_budget_rejects_invalid_policy(key, value):
    _, snapshot, _, policy = search_fixture()
    with pytest.raises(ValueError):
        choose_budget(snapshot, dict(policy, **{key: value}))


def test_switch_cost_calls_charge_cpu_once_per_alternative_and_handover_candidate_only(monkeypatch):
    active, snapshot, result, policy = search_fixture()
    calls = []
    def measured_forecast(snapshot_arg, active_arg, members, leader, policy_arg, switching=False, search_cpu_ms=0):
        calls.append({"switching": switching, "cpu": search_cpu_ms})
        return {"score_ms": 100.0 if not switching else 75.0,
                "search_cpu_ms": search_cpu_ms, "switching_ms": 10.0 if switching else 0.0}
    monkeypatch.setattr("abobft.stage4.selection.forecast", measured_forecast)
    decision = accept_switch(snapshot, active, result, policy)
    assert decision["accept"]
    assert calls == [{"switching": False, "cpu": 4.25}, {"switching": True, "cpu": 4.25}]
    assert decision["forecast_margin_ms"] == 25
    assert decision["required_margin_ms"] == 1


def test_switch_charges_complete_outer_invocation_when_available(monkeypatch):
    active, snapshot, result, policy = search_fixture()
    result["invocation_cpu_ms"] = 7.5
    calls = []
    def measured_forecast(*args, switching=False, search_cpu_ms=0):
        calls.append(search_cpu_ms)
        return {"score_ms": 100 if not switching else 75}
    monkeypatch.setattr("abobft.stage4.selection.forecast", measured_forecast)
    decision = accept_switch(snapshot, active, result, policy)
    assert decision["accept"]
    assert decision["observed_search_cpu_ms"] == 7.5
    assert calls == [7.5, 7.5]
    # An invalid outer measurement cannot be hidden by a valid inner timer.
    result["invocation_cpu_ms"] = float("nan")
    assert not accept_switch(snapshot, active, result, policy)["accept"]


def test_switch_abstains_on_nonfinite_forecast_and_stale_configuration(monkeypatch):
    active, snapshot, result, policy = search_fixture()
    monkeypatch.setattr("abobft.stage4.selection.forecast", lambda *args, **kwargs: {"score_ms": float("nan")})
    decision = accept_switch(snapshot, active, result, policy)
    assert not decision["accept"]
    assert "nonfinite" in decision["reason"]
    result["candidate"]["previous"] = "0"*64
    decision = accept_switch(snapshot, active, result, policy)
    assert not decision["accept"]
    assert "does not extend" in decision["reason"]


def test_real_forecast_switch_respects_strict_gain_and_residence():
    active, snapshot, result, policy = search_fixture()
    # The quorum can ignore one slow member; retain it as leader so replacing
    # that leader has a material, honestly modelled service effect.
    active = Configuration("local", 0, active.members, "local-3")
    result["candidate"] = Configuration("local", 1, ("local-0", "local-1", "local-2", "local-7"),
                                        "local-0", active.digest).to_dict()
    decision = accept_switch(snapshot, active, result, policy)
    assert decision["accept"]
    assert decision["candidate_cost"] < decision["retained_cost"]
    assert decision["retained_forecast"]["search_cpu_ms"] == 4.25
    assert decision["candidate_forecast"]["search_cpu_ms"] == 4.25
    assert decision["candidate_forecast"]["switching_ms"] > 0
    assert not accept_switch(snapshot, active, result, dict(policy, min_gain_ms=1e12))["accept"]
    assert not accept_switch(snapshot, active, result, dict(policy, elapsed_since_activation_ms=0))["accept"]


def test_switch_independently_rechecks_available_candidates_and_domain_cap():
    active, snapshot, result, policy = search_fixture()
    snapshot["nodes"][7]["available"] = False
    decision = accept_switch(snapshot, active, result, policy)
    assert not decision["accept"]
    assert "unavailable" in decision["reason"]
    snapshot["nodes"][7]["available"] = True
    snapshot["nodes"][7]["domain"] = "0"
    decision = accept_switch(snapshot, active, result, policy)
    assert not decision["accept"]
    assert "domain capacity" in decision["reason"]


def test_monitor_does_not_count_different_parent_epochs_as_one_reachable_quorum():
    async def scenario():
        config = config_fixture()
        peers = ObservedPeers(config)
        async def split_epoch_rpc(node, request):
            result = await peers(node, request)
            if request["op"] == "probe" and node in {"regional-0", "regional-1"}:
                result["epoch"] = 1
                result["configuration"] = "different-public-configuration"
            return result
        snapshot = await PublicMonitor(config, split_epoch_rpc).collect("local")
        assert not snapshot["parent"]["available"]
        assert snapshot["parent"]["observed_active_responders"] == 2
    asyncio.run(scenario())


def test_global_monitor_observes_actual_child_debt_and_deduplicates_child_ids():
    async def scenario():
        config = config_fixture()
        config["addresses_by_chain"]["regional2"] = {
            f"regional2-{i}": ["127.0.0.1", 11000+i] for i in range(8)}
        config["genesis_by_chain"]["regional2"] = Configuration("regional2", 0,
            tuple(f"regional2-{i}" for i in range(4)), "regional2-0").to_dict()
        config["parents"]["regional2"] = "global"
        peers = ObservedPeers(config)
        owner = KeyOwner(2026103004, "local", 0)
        now = time.time()*1000
        operations = {identity: owner.operation(identity, now-400)
                      for identity in ("shared", "first", "second", "already-global")}
        peers.ledgers["regional"]["operations"] = {
            identity: operations[identity] for identity in ("shared", "first", "already-global")}
        peers.ledgers["regional2"]["operations"] = {
            identity: operations[identity] for identity in ("shared", "second", "already-global")}
        peers.ledgers["global"]["operations"] = {"already-global": operations["already-global"]}
        snapshot = await PublicMonitor(config, peers).collect("global")
        assert snapshot["own_pending_originals"] == 0
        assert snapshot["incoming_pending_originals"] == 3
        assert snapshot["pending_originals"] == 3
        assert snapshot["pending_originals_known"]
        assert snapshot["incoming_pending_originals_known"]
        assert snapshot["oldest_age_ms"] >= 400
        assert snapshot["incoming_children"]["regional"]["observed_missing_originals"] == 2
        assert snapshot["incoming_children"]["regional2"]["observed_missing_originals"] == 2
        assert snapshot["offered_operations"] == 1  # own finalized count remains explicit
    asyncio.run(scenario())


def test_regional_monitor_unions_own_outgoing_and_new_child_incoming_debt():
    async def scenario():
        config = config_fixture()
        peers = ObservedPeers(config)
        owner = KeyOwner(2026103004, "local", 0)
        now = time.time()*1000
        operations = {identity: owner.operation(identity, now-300)
                      for identity in ("already-regional", "incoming-a", "incoming-b")}
        peers.ledgers["local"]["operations"] = operations
        peers.ledgers["regional"]["operations"] = {"already-regional": operations["already-regional"]}
        snapshot = await PublicMonitor(config, peers).collect("regional")
        assert snapshot["own_pending_originals"] == 1
        assert snapshot["incoming_pending_originals"] == 2
        assert snapshot["pending_originals"] == 3
        assert snapshot["pending_originals_known"]
        assert snapshot["oldest_age_ms"] >= 300
    asyncio.run(scenario())


def test_global_unavailable_child_is_unknown_demand_not_confirmed_zero():
    async def scenario():
        config = config_fixture()
        peers = ObservedPeers(config)
        peers.down.update(config["addresses_by_chain"]["regional"])
        snapshot = await PublicMonitor(config, peers).collect("global")
        assert snapshot["ledger_available"]
        assert snapshot["pending_originals"] == 0  # observed lower bound only
        assert not snapshot["pending_originals_known"]
        assert not snapshot["incoming_pending_originals_known"]
        assert not snapshot["incoming_children"]["regional"]["ledger_available"]
        assert "lower bound" in snapshot["telemetry_source"]["pending_originals"]
    asyncio.run(scenario())
