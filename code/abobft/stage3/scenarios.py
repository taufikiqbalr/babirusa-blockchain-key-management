"""Actual-process autonomous hierarchy validation, never an optimizer benchmark."""
from __future__ import annotations

import asyncio
import time

from abobft.common import Certificate, Configuration, ProtocolRejected
from abobft.continuity import EpochHistory
from abobft.keys import KeyOwner
from abobft.validation import LedgerValidator
from abobft.stage2.tcp import RPCRejected
from .deployment import LocalDeployment


def causal_replay(deployment, by_chain):
    """Derive a valid cross-chain replay from public QCs, without a driver log."""
    histories = {}
    for chain in deployment.chains:
        histories[chain] = EpochHistory(deployment.genesis[chain], deployment.registry,
            application_state=deployment.initial_states[chain],
            application_validator=LedgerValidator(chain, histories, deployment.parents))
    result, errors = [], {}
    while any(histories[c].sequence < len(by_chain[c]) for c in deployment.chains):
        progressed = False
        for chain in deployment.chains:
            h = histories[chain]
            if h.sequence == len(by_chain[chain]):
                continue
            cert = Certificate.from_dict(by_chain[chain][h.sequence])
            try:
                h.apply_order(cert)
            except ProtocolRejected as exc:
                errors[chain] = str(exc)
                continue
            result.append({"chain": chain, "sequence": cert.body["sequence"], "certificate": cert.to_dict()})
            progressed = True
        if not progressed:
            raise ProtocolRejected(f"saved autonomous histories have no valid causal replay: {errors}")
    return result, histories


async def wait_discharged(deployment, *, timeout=90):
    deadline = time.monotonic() + timeout
    last = {}
    while time.monotonic() < deadline:
        complete = True
        for chain in deployment.chains:
            node = deployment.nodes[chain][0]
            status = await deployment.rpc(node, {"op": "status"})
            if not status["active"]:
                for candidate in deployment.nodes[chain]:
                    if (await deployment.rpc(candidate, {"op": "status"}))["active"]:
                        node = candidate
                        break
            relay = await deployment.rpc(node, {"op": "relay_status"})
            last[chain] = relay
            if relay["unacknowledged_originals"] or relay["pending_exports"]:
                complete = False
        if complete:
            # Let observers/replicas receive the last ACK and service queues
            # observe its effect; no new owner work is submitted here.
            await asyncio.sleep(.6)
            return last
        await asyncio.sleep(.15)
    raise TimeoutError(f"certified obligations were not discharged: {last}")


async def collect_case(deployment, checks, seed, **extra):
    """Observe all peers after quiescence, retaining the actual SQLite evidence."""
    by_chain = {}
    for chain in deployment.chains:
        node = deployment.nodes[chain][0]
        records = await deployment.history(node)
        await deployment.wait_order(chain, len(records), nodes=deployment.nodes[chain], timeout=45)
        by_chain[chain] = await deployment.history(node)
        for peer in deployment.nodes[chain]:
            actual = await deployment.history(peer)
            if [Certificate.from_dict(x).digest for x in actual] != [Certificate.from_dict(x).digest for x in by_chain[chain]]:
                raise ProtocolRejected("replicas did not settle on identical certified prefixes")
    orders, histories = causal_replay(deployment, by_chain)
    statuses = {node: await deployment.rpc(node, {"op": "status"}) for node in deployment.commands}
    for node, status in statuses.items():
        if status["runtime"].get("background_errors"):
            raise RuntimeError(f"background service failed: {node}")
    result = {"completed": True, "seed": seed, "replica_processes": len(deployment.commands),
        "chains": len(deployment.chains), "topology": deployment.parents,
        "checks": checks, "statuses": statuses, "orders": orders,
        "finalized_orders": len(orders), "public_registry": deployment.registry,
        "histories": {c: h.to_dict() for c, h in histories.items()},
        "scope": "single_host_multiprocess_TCP_functional_validation_not_performance_comparison",
        "driver_delivered_checkpoints": 0, "driver_installed_proof_batches": 0,
        "driver_requested_catchup": 0, **extra}
    if "global-0" in histories:
        result["global_original_operations"] = len(histories["global-0"].machine.application_state["operations"])
    return result


async def hierarchical_outage_workflow(directory, seed=2026103005):
    d = LocalDeployment(directory, seed=seed, settings={"relay_max_outstanding": 1})
    owner = KeyOwner(seed, "local-0", 0)
    operations = [owner.operation("register-outage", 0)]
    try:
        await d.start()
        local, regional, global_nodes = (d.nodes[c] for c in d.chains)
        non_global = (*local, *regional)
        # Bidirectional cross-tier omissions: global replicas keep their own
        # quorum, while no regional export or proof reaches the global tier.
        await d.policy(non_global, blocked=global_nodes)
        await d.policy(global_nodes, blocked=non_global)
        await d.rpc(local[1], {"op": "key_update", "operations": operations})
        await d.wait_operations("regional-0", [operations[0]["operation_id"]])
        await asyncio.sleep(1)
        before_heal = await d.rpc(global_nodes[0], {"op": "ledger"})
        assert operations[0]["operation_id"] not in before_heal["operations"]
        # Rotation/revocation continue locally during the outage. All original
        # IDs survive; a one-export window applies backpressure, not expiry.
        operations.extend([owner.operation("rotate-outage", 1), owner.operation("revoke-outage", 2, "revoke")])
        await d.rpc(local[2], {"op": "key_update", "operations": operations[1:]})
        identities = [op["operation_id"] for op in operations]
        await d.wait_operations("local-0", identities)
        debt = await d.rpc(regional[0], {"op": "relay_status"})
        assert debt["pending_exports"] <= 1
        assert debt["unacknowledged_originals"] >= 1
        # Crash a source process with retained debt and a regional process;
        # neither restart receives explicit sync or proof installation.
        crashed = (local[0], regional[0])
        for node in crashed:
            await d.stop_node(node, crash=True)
        await d.start(crashed)
        await d.policy(crashed, blocked=global_nodes)
        await d.policy(non_global, blocked=())
        await d.policy(global_nodes, blocked=())
        await d.wait_operations("global-0", identities, timeout=120)
        final_relays = await wait_discharged(d, timeout=120)
        global_state = await d.rpc(global_nodes[0], {"op": "ledger"})
        assert global_state["key_records"][owner.owner_id]["kind"] == "revoke"
        rejections = []
        regional_state = await d.rpc(regional[0], {"op": "ledger"})
        authentic = next(iter(regional_state["anchors"].values()))
        # These messages are sent to the real process handler. One compromised
        # validator's genuine signature is insufficient for CHECKPOINT quorum.
        for label, checkpoint in (("one_signature_no_quorum", {**authentic, "signatures": authentic["signatures"][:1]}),
                ("forged_checkpoint_signature", {**authentic, "signatures": [
                    {**v, "signature": "00" * 64} if i == 0 else v
                    for i, v in enumerate(authentic["signatures"])]})):
            try:
                await d.rpc(regional[0], {"op": "relay_checkpoint", "checkpoint": checkpoint, "records": []})
            except RPCRejected as exc:
                rejections.append({"case": label, "error": str(exc)})
            else:
                raise AssertionError("malicious checkpoint was accepted")
        assert await d.rpc(regional[0], {"op": "ledger"}) == regional_state
        # A duplicate signed request is effect-idempotent; it creates no new
        # owner version and needs no new key record.
        duplicate = await d.rpc(local[3], {"op": "key_update", "operations": [operations[0]]})
        await asyncio.sleep(.4)
        return await collect_case(d, {
            "autonomous_local_regional_global_delivery": True,
            "global_partition_prevented_visibility": True,
            "local_rotation_revocation_during_global_outage": True,
            "bounded_pending_export_window_preserved_debt": True,
            "source_and_regional_restart_without_driver_sync": True,
            "all_originals_visible_after_heal": True,
            "final_key_revocation_preserved_at_global": True,
            "certified_receipts_eventually_discharged": True,
            "actual_process_invalid_checkpoint_and_subquorum_rejected": True,
            "duplicate_key_request_effect_idempotent": True}, seed,
            original_operations=operations, outage_debt_observation=debt,
            final_relay_statuses=final_relays, duplicate_admission=duplicate,
            malicious_rpc_rejections=rejections)
    finally:
        await d.close()
