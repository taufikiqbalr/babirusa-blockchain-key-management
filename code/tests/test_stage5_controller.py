"""Shared fair scheduling must not manufacture an advantage for continuity."""
import asyncio
from copy import deepcopy
import json
import sqlite3
import time

import pytest

from abobft.common import Configuration, ProtocolRejected, canonical, fixture_certificate, fixture_keys, public_registry
from abobft.continuity import ContinuityLedger
from abobft.keys import KeyOwner
from abobft.stage5.controller import Stage5Controller


def configuration(*, method="retain", policy="drain_before_prepare", maximum=100):
    chains = ("local-0", "regional-0", "global-0")
    names = {chain: tuple(f"{chain}_v{i:02d}" for i in range(8)) for chain in chains}
    keys = fixture_keys(tuple(node for ns in names.values() for node in ns), 10)
    genesis = {chain: Configuration(chain, 0, ns[:4], ns[0]) for chain, ns in names.items()}
    addresses = {node: ["127.0.0.1", 17000+i] for i, node in enumerate(keys)}
    config = {"registry": public_registry(keys),
        "genesis_by_chain": {chain: value.to_dict() for chain, value in genesis.items()},
        "initial_states": {chain: ContinuityLedger(chain).snapshot() for chain in chains},
        "parents": {"local-0": "regional-0", "regional-0": "global-0"},
        "global_addresses": addresses,
        "addresses_by_chain": {chain: {node: addresses[node] for node in ns} for chain, ns in names.items()},
        "domains": {node: i % 4 for ns in names.values() for i, node in enumerate(ns)},
        "stage4": {"method": method, "seed": 10, "fixed_budget": 40, "max_decisions": maximum,
            "minimum_residence_ms": 0, "decision_interval_ms": 0, "initial_genesis_residence_waiver": True,
            "require_forecast_accounting": True},
        "stage5": {"reference_policy": policy}}
    return config, keys


class SnapshotMonitor:
    def __init__(self, controller, *, degraded=False):
        self.controller, self.degraded, self.calls = controller, degraded, []

    async def collect(self, chain):
        self.calls.append(chain)
        nodes = self.controller.chain_nodes[chain]
        return {"chain": chain, "observed_at_ms": time.time()*1000,
            "nodes": [{"node": node, "domain": i % 4, "available": True,
                "failure_rate": 0., "rtt_ms": 100. if self.degraded and i < 4 else 10.,
                "observations": 2} for i, node in enumerate(nodes)],
            "parent": {"chain": self.controller.config["parents"].get(chain), "available": True,
                       "rtt_ms": 10., "pending_originals": 0},
            "pending_originals": 4, "offered_operations": 4, "oldest_age_ms": 100.,
            "state_bytes": 1000, "ledger_available": True}


def controller_fixture(tmp_path, **settings):
    config, keys = configuration(**settings)
    holder, calls = {}, []
    async def rpc(peer, request):
        calls.append((peer, deepcopy(request)))
        controller = holder["controller"]
        chain = next(chain for chain, nodes in controller.chain_nodes.items() if peer in nodes)
        history = controller.evidence.histories[chain]
        if request["op"] == "status":
            return {"configuration": history.active.digest, "sequence": history.sequence}
        if request["op"] == "intent":
            return {"queued": True}
        if request["op"] == "evidence":
            return {"records": [], "cursor": 0, "total": 0}
        raise AssertionError("unexpected controller request")
    controller = Stage5Controller(config, tmp_path/"controller.sqlite", rpc=rpc)
    holder["controller"] = controller
    controller.monitor = SnapshotMonitor(controller)
    return controller, config, keys, calls


def pending(controller, chain="local-0", transition="pending-local"):
    history = controller.evidence.histories[chain]
    nodes = controller.chain_nodes[chain]
    candidate = Configuration(chain, 1, nodes[4:], nodes[4], history.active.digest)
    created = time.time()*1000
    with controller.connection:
        controller.connection.execute("INSERT INTO stage4_decisions(chain,active,snapshot,policy,search,acceptance,transition_id,status,created_ms,updated_ms,last_error) "
            "VALUES(?,?,?,?,?,?,?,?,?,?,?)", (chain, canonical(history.active.to_dict()).decode(), "{}", "{}",
                canonical({"candidate": candidate.to_dict()}).decode(), '{"accept":true}', transition,
                "planned", created, created, ""))


def add_actual_local_debt(controller, keys):
    history = controller.evidence.histories["local-0"]
    original = KeyOwner(10, "local-0", 0).operation("pending-original", 1000)
    state = ContinuityLedger("local-0").candidate_operations([original])
    certificate = fixture_certificate("ORDER", history.machine.order_content({"type": "APPLY", "state": state}),
                                      history.active, keys)
    controller.evidence.install([{"chain": "local-0", "certificate": certificate.to_dict()}])


def test_blocked_local_drain_does_not_block_other_tiers(tmp_path):
    controller, _, keys, calls = controller_fixture(tmp_path)
    try:
        add_actual_local_debt(controller, keys)
        pending(controller)
        asyncio.run(controller.tick())
        assert set(controller.monitor.calls) == {"regional-0", "global-0"}
        rows = controller.connection.execute("SELECT chain,status FROM stage4_decisions ORDER BY id").fetchall()
        assert rows[0] == ("local-0", "planned")
        assert set(rows[1:]) == {("regional-0", "retained"), ("global-0", "retained")}
        assert controller.connection.execute("SELECT allowed FROM stage5_admission_events WHERE chain='local-0'").fetchone() == (0,)
        assert not any(request["op"] == "intent" for _, request in calls)
    finally:
        controller.close()


@pytest.mark.parametrize("policy", ["continuity", "drain_before_prepare"])
def test_repeated_ticks_do_not_duplicate_outstanding_per_chain(tmp_path, policy):
    controller, _, keys, _ = controller_fixture(tmp_path, policy=policy)
    try:
        add_actual_local_debt(controller, keys)
        pending(controller)
        for _ in range(3):
            asyncio.run(controller.tick())
        assert controller.connection.execute("SELECT COUNT(*) FROM stage4_decisions WHERE chain='local-0'").fetchone() == (1,)
        duplicate = controller.connection.execute("SELECT chain,COUNT(*) FROM stage4_decisions WHERE status IN ('planned','preparing','activating','aborting') GROUP BY chain HAVING COUNT(*)>1").fetchall()
        assert not duplicate
    finally:
        controller.close()


def test_database_enforces_one_unresolved_decision_per_chain(tmp_path):
    controller, *_ = controller_fixture(tmp_path)
    try:
        pending(controller)
        with pytest.raises(sqlite3.IntegrityError):
            pending(controller, transition="different-still-pending")
    finally:
        controller.close()


def test_global_decision_ceiling_checked_before_every_insertion(tmp_path):
    controller, *_ = controller_fixture(tmp_path, maximum=2)
    try:
        asyncio.run(controller.tick())
        assert controller.connection.execute("SELECT COUNT(*) FROM stage4_decisions").fetchone() == (2,)
        asyncio.run(controller.tick())
        assert controller.connection.execute("SELECT COUNT(*) FROM stage4_decisions").fetchone() == (2,)
    finally:
        controller.close()


def test_reaching_ceiling_does_not_stop_existing_transition_retries(tmp_path):
    controller, _, keys, _ = controller_fixture(tmp_path, maximum=1)
    try:
        add_actual_local_debt(controller, keys)
        pending(controller)
        asyncio.run(controller.tick())
        asyncio.run(controller.tick())
        assert controller.connection.execute("SELECT COUNT(*) FROM stage5_admission_events").fetchone() == (2,)
        assert not controller.monitor.calls
    finally:
        controller.close()


def test_rotation_cursor_persists_over_controller_restart(tmp_path):
    controller, config, _, _ = controller_fixture(tmp_path)
    first_order = controller.chains
    try:
        asyncio.run(controller.tick())
        assert controller.monitor.calls == list(first_order)
    finally:
        controller.close()
    restarted = Stage5Controller(config, tmp_path/"controller.sqlite", rpc=lambda *args: None)
    async def no_refresh():
        pass
    restarted.refresh = no_refresh
    restarted.monitor = SnapshotMonitor(restarted)
    try:
        asyncio.run(restarted.tick())
        assert restarted.monitor.calls == list(first_order[1:]+first_order[:1])
    finally:
        restarted.close()


def test_accepted_decision_on_one_chain_does_not_end_cycle(tmp_path):
    controller, *_ = controller_fixture(tmp_path, method="greedy", policy="continuity")
    controller.monitor = SnapshotMonitor(controller, degraded=True)
    try:
        asyncio.run(controller.tick())
        rows = controller.connection.execute("SELECT chain,status,search FROM stage4_decisions ORDER BY id").fetchall()
        assert len(rows) == 3
        assert {status for _, status, _ in rows} == {"preparing"}
        assert all(0 < json.loads(encoded)["evaluations"] <= 40 for _, _, encoded in rows)
        assert controller.connection.execute("SELECT COUNT(*) FROM stage5_admission_events").fetchone() == (3,)
    finally:
        controller.close()
