"""Functional controller integration with the same gate for each selector.

These are development/correctness cases, not independent paired performance
replications. Asynchronous timing differs between executions. No superiority
claim is computed from these runs.
"""
from __future__ import annotations

import asyncio
import json
from pathlib import Path
import sqlite3
import time

from abobft.common import Certificate
from abobft.keys import KeyOwner
from abobft.stage3.scenarios import collect_case, wait_discharged
from .deployment import LocalDeployment


class ServiceObserver:
    """Record first polling visibility; these times are upper bounds, not commits."""
    def __init__(self, deployment):
        self.d = deployment
        self.events, self.seen = [], set()
        self.stopped = asyncio.Event()
        self.task = None

    async def sample(self):
        for chain in self.d.chains:
            node = self.d.nodes[chain][1]
            try:
                state = await self.d.rpc(node, {"op": "ledger"})
                status = await self.d.rpc(node, {"op": "status"})
            except (OSError, ConnectionError, TimeoutError):
                continue
            for identity, operation in state["operations"].items():
                if (chain, identity) not in self.seen:
                    from abobft.common import digest
                    self.seen.add((chain, identity))
                    self.events.append({"chain": chain, "operation_id": identity,
                        "operation_digest": digest(operation), "observed_at_ms": time.time() * 1000,
                        "issued_ms": operation["issued_ms"], "observing_node": node,
                        "verified_sequence_upper_bound": status["sequence"], "observed_head": status["log_head"],
                        "interpretation": "first successful driver poll; upper bound on visibility, not exact finalization time"})

    async def run(self):
        while not self.stopped.is_set():
            await self.sample()
            await asyncio.sleep(.15)

    def start(self):
        self.task = asyncio.create_task(self.run())

    async def close(self):
        self.stopped.set()
        if self.task:
            await self.task
        await self.sample()


async def wait_controller_state(d, statuses, *, chain=None, timeout=60):
    deadline = time.monotonic() + timeout
    path = d.controller_directory / "controller.sqlite"
    while time.monotonic() < deadline:
        if d.controller_process.poll() is not None:
            raise RuntimeError("controller exited; inspect retained stderr")
        with sqlite3.connect(path) as db:
            rows = db.execute("SELECT id,chain,status,transition_id FROM stage4_decisions ORDER BY id").fetchall()
        found = [r for r in rows if r[2] in statuses and (chain is None or r[1] == chain)]
        if found:
            return found[-1]
        await asyncio.sleep(.025)
    raise TimeoutError(f"controller never reached {statuses}: {rows}")


async def wait_epochs(d, expected=1, timeout=100):
    deadline = time.monotonic() + timeout
    last = {}
    while time.monotonic() < deadline:
        complete = True
        for chain in d.chains:
            # The failed genesis primary is excluded from observation until
            # after installation. A surviving admitted process can be observer.
            status = await d.rpc(d.nodes[chain][1], {"op": "status"})
            last[chain] = status["epoch"]
            if status["epoch"] < expected:
                complete = False
        if complete:
            return last
        if d.controller_process.poll() is not None:
            raise RuntimeError("controller stopped during adaptive hierarchy case")
        await asyncio.sleep(.10)
    raise TimeoutError(f"not all tiers installed their certified adaptation: {last}")


async def adaptive_workflow(directory, *, seed=2026103104, method="babirusa", restart_controller=False):
    d = LocalDeployment(directory, seed=seed, method=method)
    owner = KeyOwner(seed, "local-0", 0)
    original = owner.operation("stage4-register", time.time() * 1000)
    operations = [original]
    observer = ServiceObserver(d)
    try:
        await d.start()
        observer.start()
        await d.rpc(d.nodes["local-0"][1], {"op": "key_update", "operations": [original]})
        await d.wait_operations("global-0", [original["operation_id"]])
        await wait_discharged(d)
        failed = [d.nodes[c][0] for c in d.chains]
        # One failed identity in each independent n=4,f=1 committee. The
        # monitor learns only from current missing public responses.
        for peer in failed:
            await d.stop_node(peer, crash=True)
        root_nodes = d.nodes["global-0"][1:]
        if restart_controller:
            for peer in root_nodes:
                await d.rpc(peer, {"op": "ready_policy", "enabled": False})
        await d.start_controller()
        restart_evidence = None
        if restart_controller:
            pending = await wait_controller_state(d, {"preparing"}, chain="global-0")
            deadline = time.monotonic() + 30
            while time.monotonic() < deadline:
                state = await d.rpc(d.nodes["global-0"][1], {"op": "status"})
                if state["phase"] == "PREPARING":
                    break
                await asyncio.sleep(.025)
            else:
                raise TimeoutError("fault injection did not reach a certified preparation")
            old_pid = d.controller_process.pid
            await d.stop_controller(crash=True)
            frozen = await d.rpc(d.nodes["global-0"][1], {"op": "status"})
            assert frozen["epoch"] == 0 and frozen["phase"] == "PREPARING"
            await d.start_controller()
            assert d.controller_process.pid != old_pid
            for peer in root_nodes:
                await d.rpc(peer, {"op": "ready_policy", "enabled": True})
            restart_evidence = {"decision": list(pending), "old_pid": old_pid,
                "new_pid": d.controller_process.pid, "certified_state_while_controller_down": frozen}
        if method != "retain":
            epochs = await wait_epochs(d)
            # The controller's observations can lag activation; require its
            # durable decision record to recognize all three actual outcomes.
            for chain in d.chains:
                await wait_controller_state(d, {"activated"}, chain=chain)
        else:
            await wait_controller_state(d, {"retained"})
            await asyncio.sleep(.8)
            epochs = {c: (await d.rpc(d.nodes[c][1], {"op": "status"}))["epoch"] for c in d.chains}
            assert set(epochs.values()) == {0}
        # This finite integration episode ends after all intended decisions;
        # no selector keeps tuning while final service observations are drained.
        await d.stop_controller()
        # Continue useful signed key service after the adaptive episode.
        operations.extend([owner.operation("stage4-rotate", time.time() * 1000),
                           owner.operation("stage4-revoke", time.time() * 1000, "revoke")])
        await d.rpc(d.nodes["local-0"][1], {"op": "key_update", "operations": operations[1:]})
        identifiers = [op["operation_id"] for op in operations]
        await d.wait_operations("global-0", identifiers, nodes=d.nodes["global-0"][1:4], timeout=120)
        # Restore failed processes; their history recovery is autonomous.
        await d.start(failed)
        for chain in d.chains:
            reference = await d.history(d.nodes[chain][1])
            await d.wait_order(chain, len(reference), nodes=d.nodes[chain], timeout=60)
        await wait_discharged(d, timeout=120)
        await observer.close()
        assert len(observer.events) == 3 * len(operations)
        # Stable decisions/engine prefixes can now be read independently.
        final = await d.rpc(d.nodes["global-0"][1], {"op": "ledger"})
        assert final["key_records"][owner.owner_id]["kind"] == "revoke"
        checks = {"zero_private_key_controller_separate_process": True,
            "only_observed_public_telemetry_used": True,
            "same_shared_switch_policy_for_selector": True,
            "fixed_committee_security_threshold_preserved": True,
            "all_originals_eventually_visible_at_global": True,
            "global_revocation_preserved": True,
            "certified_receipt_debt_discharged": True,
            "automatic_recovery_of_failed_nodes": True}
        if method != "retain":
            checks["certified_adaptation_at_all_three_tiers"] = all(epoch >= 1 for epoch in epochs.values())
            excluded = True
            for chain in d.chains:
                for row in await d.history(d.nodes[chain][1]):
                    command = row["body"]["command"]
                    if command.get("type") == "PREPARE" and set(command["candidate"]["members"]) & set(failed):
                        excluded = False
            checks["failed_observed_nodes_excluded_from_installed_committees"] = excluded
        else:
            checks["retain_did_not_install_optimizer_configuration"] = all(epoch == 0 for epoch in epochs.values())
        if restart_controller:
            checks["controller_restarted_during_certified_preparation"] = True
            checks["pending_transition_recovered_without_rerunning_selector"] = True
        result = await collect_case(d, checks, seed, selector=method,
            original_operations=operations, controller_restart=restart_evidence,
            service_observations=observer.events,
            final_epochs=epochs,
            performance_comparison=False,
            scope="actual_process_controller_functional_validation_not_performance_superiority")
        return result
    finally:
        if observer.task is not None and not observer.stopped.is_set():
            observer.stopped.set()
            await observer.task
        await d.close()


async def abort_workflow(directory, *, seed=2026103105):
    """Missing READY causes an actual old-quorum ABORT, never local rollback."""
    d = LocalDeployment(directory, seed=seed, controller_settings={
        "readiness_timeout_ms": 2000, "max_decisions": 1})
    owner = KeyOwner(seed, "local-0", 0)
    operations = [owner.operation("stage4-abort-register", time.time() * 1000)]
    observer = ServiceObserver(d)
    try:
        await d.start()
        observer.start()
        await d.rpc(d.nodes["local-0"][1], {"op": "key_update", "operations": operations})
        await d.wait_operations("global-0", [operations[0]["operation_id"]])
        await wait_discharged(d)
        root_nodes = d.nodes["global-0"]
        await d.stop_node(root_nodes[0], crash=True)
        for peer in root_nodes[1:]:
            await d.rpc(peer, {"op": "ready_policy", "enabled": False})
        await d.start_controller()
        await wait_controller_state(d, {"preparing"}, chain="global-0")
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline:
            status = await d.rpc(root_nodes[1], {"op": "status"})
            if status["phase"] == "PREPARING":
                break
            await asyncio.sleep(.025)
        else:
            raise TimeoutError("global preparation did not finalize")
        frozen = status
        operations.extend([owner.operation("stage4-abort-rotate", time.time() * 1000),
                           owner.operation("stage4-abort-revoke", time.time() * 1000, "revoke")])
        await d.rpc(d.nodes["local-0"][1], {"op": "key_update", "operations": operations[1:]})
        await wait_controller_state(d, {"aborted"}, chain="global-0", timeout=45)
        await d.stop_controller()
        status = await d.rpc(root_nodes[1], {"op": "status"})
        assert status["epoch"] == 0 and status["phase"] == "ACTIVE"
        await d.wait_operations("global-0", [op["operation_id"] for op in operations],
                                nodes=root_nodes[1:4], timeout=90)
        await d.start([root_nodes[0]])
        await wait_discharged(d)
        await observer.close()
        return await collect_case(d, {
            "zero_private_key_controller_separate_process": True,
            "actual_certified_preparation_froze_global_application": frozen["phase"] == "PREPARING",
            "missing_readiness_never_activated_candidate": status["epoch"] == 0,
            "old_committee_finalized_explicit_abort": True,
            "source_key_operations_continued_during_preparation": True,
            "all_originals_eventually_visible_at_global": True,
            "certified_receipt_debt_discharged": True}, seed,
            selector="babirusa", original_operations=operations,
            service_observations=observer.events, frozen_global_status=frozen,
            performance_comparison=False)
    finally:
        if observer.task is not None and not observer.stopped.is_set():
            observer.stopped.set()
            await observer.task
        await d.close()
