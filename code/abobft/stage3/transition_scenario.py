"""Separate-process transfer of unexported key debt to a disjoint committee.

The driver admits a signed owner operation and submits transition controls. It
requests each READY signature from its own process. Source and parent histories,
checkpoint construction, exports, delivery and receipt discharge are performed
by the running protocol services; no manual proof publication or sync is used.

Pausing relay scheduling is an explicit experimental control to make the narrow
post-finality/pre-export crash boundary reproducible. It is not an adaptive
controller decision or a source of authorization for the resulting transition.
"""
from __future__ import annotations

import asyncio
from collections import Counter
import inspect
import time

from abobft.common import Certificate, Configuration, ProtocolRejected, Vote, canonical, digest, verify_certificate
from abobft.continuity import ContinuityLedger
from abobft.keys import KeyOwner
from .deployment import LocalDeployment


async def _wait_command(deployment, chain, kind, transition, *, nodes, timeout=45):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        certificates = []
        for node in nodes:
            history = await deployment.history(node)
            found = next((Certificate.from_dict(row) for row in history
                          if row["body"]["command"].get("type") == kind
                          and row["body"]["command"].get("transition_id") == transition), None)
            if found is not None:
                certificates.append(found)
        if len(certificates) == len(nodes):
            if len({certificate.digest for certificate in certificates}) != 1:
                raise ProtocolRejected("conflicting finalized transition controls")
            return certificates[0]
        await asyncio.sleep(.1)
    raise TimeoutError(f"transition {kind} did not reach all required processes")


async def _wait_acknowledgments(deployment, chains, *, timeout=60):
    deadline = time.monotonic() + timeout
    last = {}
    while time.monotonic() < deadline:
        done = True
        for chain, nodes in chains.items():
            for node in nodes:
                status = await deployment.rpc(node, {"op": "relay_status"}, timeout=8)
                last[node] = status
                if status["unacknowledged_originals"] or status["pending_exports"]:
                    done = False
        if done:
            return last
        await asyncio.sleep(.1)
    raise TimeoutError(f"durable hierarchical receipts did not return: {last}")


async def exercise_transition(deployment, *, owner_seed=20261031031):
    """Exercise a prepared deployment and return independently inspectable checks."""
    required = {"local-0", "regional-0", "global-0"}
    if not required <= set(deployment.chains):
        raise ValueError("transition scenario requires the declared three-tier topology")
    local = deployment.nodes["local-0"]
    old_members, incoming = local[:4], local[4:8]
    calls = Counter()
    original_rpc = deployment.rpc

    async def observed_rpc(node, payload, *args, **kwargs):
        calls[payload.get("op", "unknown")] += 1
        return await original_rpc(node, payload, *args, **kwargs)

    deployment.rpc = observed_rpc
    try:
        await asyncio.gather(*(deployment.rpc(node, {"op": "relay_policy", "enabled": False}) for node in local))
        owner = KeyOwner(owner_seed, "local-0", 0)
        operation = owner.operation("disjoint-epoch-unexported-debt", 0)
        original_id = operation["operation_id"]
        admission = await deployment.rpc(old_members[0], {"op": "key_update", "operations": [operation]})
        await deployment.wait_operations("local-0", [original_id], nodes=old_members)
        before = await deployment.rpc(old_members[0], {"op": "ledger"})
        ledger_before = ContinuityLedger("local-0", before)
        if (ledger_before.unexported_operation_ids("regional-0") != [original_id]
                or before["pending_exports"] or before["receipts"]):
            raise ProtocolRejected("scenario failed to freeze the unexported-finality boundary")
        genesis = deployment.genesis["local-0"]
        candidate = Configuration("local-0", 1, incoming, incoming[0], genesis.digest)
        transition = digest(dict(scenario="stage3-unexported-disjoint", candidate=candidate.digest,
                                 operation=original_id))
        await deployment.rpc(old_members[0], {"op": "intent", "intent": {"kind": "control", "command": {
            "type": "PREPARE", "candidate": candidate.to_dict(), "transition_id": transition}}})
        preparation = await _wait_command(deployment, "local-0", "PREPARE", transition, nodes=local)
        # Incoming replicas can sign READY only after their autonomous catch-up
        # has durably reconstructed this exact frozen application snapshot.
        responses = await asyncio.gather(*(deployment.rpc(node, {"op": "ready"}, timeout=8) for node in incoming))
        body = responses[0]["body"]
        votes = []
        for node, response in zip(incoming, responses):
            if response.get("body") != body or response.get("vote", {}).get("node") != node:
                raise ProtocolRejected("incoming processes disagree on the prepared snapshot")
            votes.append(Vote(**response["vote"]))
        ready = Certificate("READY", canonical(body).decode(), tuple(votes))
        verify_certificate(ready, candidate, deployment.registry, "READY")
        await deployment.rpc(old_members[0], {"op": "intent", "intent": {"kind": "control", "command": {
            "type": "ACTIVATE", "transition_id": transition, "ready": ready.to_dict()}}})
        activation = await _wait_command(deployment, "local-0", "ACTIVATE", transition, nodes=local)
        after_activation = await deployment.rpc(incoming[0], {"op": "ledger"})
        if (original_id not in after_activation["operations"] or after_activation["pending_exports"]
                or after_activation["receipts"]):
            raise ProtocolRejected("unexported source obligation changed at disjoint activation")
        # No further owner operation is submitted. The incoming committee must
        # create its own current-epoch APPLY to attest the retained originals.
        await asyncio.gather(*(deployment.rpc(node, {"op": "relay_policy", "enabled": True}) for node in local))
        global_state = await deployment.wait_operations("global-0", [original_id], timeout=90)
        acknowledgments = await _wait_acknowledgments(deployment,
            {"local-0": incoming, "regional-0": deployment.nodes["regional-0"][:4]}, timeout=90)
        final = await deployment.rpc(incoming[0], {"op": "ledger"})
        matching = [row for row in final["receipts"].values()
                    if original_id in row["checkpoint"]["body"]["operation_ids"]]
        if not matching or any(row["checkpoint"]["body"]["epoch"] != 1 for row in matching):
            raise ProtocolRejected("incoming committee did not certify the retained original")
        local_history = await deployment.history(incoming[0])
        activation_index = next(i for i, row in enumerate(local_history)
                                if Certificate.from_dict(row).digest == activation.digest)
        following = local_history[activation_index + 1:]
        refresh = next((row for row in following
                        if row["body"]["epoch"] == 1 and row["body"]["command"].get("type") == "APPLY"), None)
        if refresh is None:
            raise ProtocolRejected("current-epoch checkpoint refresh did not finalize")
        refresh_state = refresh["body"]["command"]["state"]
        if refresh_state != after_activation:
            raise ProtocolRejected("checkpoint refresh unexpectedly altered transferred state")
        forbidden = {"sync", "dependency_proofs", "install_evidence", "checkpoint_vote"}
        if forbidden & set(calls):
            raise ProtocolRejected("driver used prohibited proof/checkpoint delivery")
        return dict(scenario="disjoint_activation_of_unexported_originals", original_operation_id=original_id,
            key_admission=admission, transition_id=transition, old_configuration=genesis.to_dict(),
            incoming_configuration=candidate.to_dict(), preparation_order=preparation.to_dict(),
            ready=ready.to_dict(), activation_order=activation.to_dict(),
            refresh_order=refresh, ledger_before=before, ledger_after_activation=after_activation,
            source_final_ledger=final, final_acknowledgment_statuses=acknowledgments,
            manual_management_calls=dict(calls), no_owner_write_after_activation=calls["key_update"] == 1,
            disjoint_memberships=not bool(set(old_members) & set(incoming)),
            checkpoint_epoch=matching[0]["checkpoint"]["body"]["epoch"],
            globally_visible_originals=len(global_state["operations"]),
            source_receipts=len(matching), manual_dependency_delivery=False,
            scope="functional_separate_process_validation_not_performance_or_complete_security_proof")
    finally:
        deployment.rpc = original_rpc


async def run_transition_scenario(directory, *, seed=2026103103, collect_case=None):
    """Start/stop actual processes; optional collector freezes a full audit case."""
    deployment = LocalDeployment(directory, seed=seed)
    try:
        await deployment.start()
        details = await exercise_transition(deployment)
        checks = transition_checks(details)
        if collect_case is not None:
            result = collect_case(deployment, checks, seed, transition_details=details)
            return await result if inspect.isawaitable(result) else result
        return dict(completed=True, seed=seed, directory=str(deployment.directory), checks=checks,
                    transition_details=details,
                    statuses={node: await deployment.rpc(node, {"op": "status"}, timeout=8)
                              for node in deployment.commands})
    finally:
        await deployment.close()


def transition_checks(details):
    """Separate boolean validation conclusions from the retained raw details."""
    original = details["original_operation_id"]
    before = details["ledger_before"]
    activation = details["ledger_after_activation"]
    final = details["source_final_ledger"]
    statuses = details["final_acknowledgment_statuses"].values()
    return {
        "owner_operation_finalized_before_transition": original in before["operations"],
        "unexported_original_preserved_at_activation": original in activation["operations"]
            and not activation["pending_exports"] and not activation["receipts"],
        "incoming_committee_disjoint": details["disjoint_memberships"],
        "new_epoch_checkpoint_refresh_without_owner_write": details["no_owner_write_after_activation"],
        "incoming_committee_certified_retained_original": details["checkpoint_epoch"] == 1,
        "original_visible_globally": details["globally_visible_originals"] >= 1,
        "source_obligation_durably_discharged": not final["pending_exports"] and details["source_receipts"] >= 1,
        "hierarchical_receipts_returned": all(not row["pending_exports"]
            and not row["unacknowledged_originals"] for row in statuses),
        "driver_did_not_deliver_proofs_or_catchup": not details["manual_dependency_delivery"],
    }
