"""Eight real processes: crash, quorum loss, catch-up and Byzantine equivocation.

This is a functional development workflow, not a throughput benchmark. The
driver submits application commands, controls declared process faults, and
injects two incompatible proposals using one declared Byzantine fixture key.
It never signs a quorum, imports a history, or invokes synchronization RPCs.
"""
from __future__ import annotations

import argparse
import asyncio
import json
from pathlib import Path
import time

from abobft.common import Certificate
from abobft.stage2.tcp import RPCRejected
from abobft.stage2.wire import sign_message
from .deployment import LocalDeployment


async def run_recovery_workflow(directory, *, seed=2026103007):
    deployment = LocalDeployment(directory, chains=("local-0",), seed=seed, ledger=False)
    chain = deployment.chains[0]
    nodes = deployment.nodes[chain]
    active, observers = nodes[:4], nodes[4:]
    result = {"workflow": "stage3_actual_process_recovery", "seed": seed,
        "interpretation": "functional development evidence; no performance comparison",
        "process_count": len(nodes), "active_voters": list(active),
        "observer_nodes": list(observers), "driver_history_or_proof_import_calls": 0,
        "byzantine_signing_identities": [active[0]], "cases": [], "events": []}
    started = time.monotonic()

    async def event(action, **details):
        result["events"].append({"action": action, **details,
                                 "elapsed_seconds": time.monotonic() - started})

    async def submit(counter, node, live):
        command = {"type": "APPLY", "state": {"recovery_probe": counter}}
        await event("client_submit", node=node, counter=counter)
        await deployment.rpc(node, {"op": "submit", "command": command})
        cert = await deployment.wait_order(chain, counter, nodes=live, timeout=35)
        assert cert.body["command"] == command
        return cert.to_dict()

    async def crash(node):
        await deployment.stop_node(node, crash=True)
        await event("process_crash", node=node)

    async def restart(node):
        await deployment.start([node])
        await event("process_restart", node=node)

    try:
        await deployment.start()
        initial = await submit(1, active[0], nodes)
        result["cases"].append({"case": "normal_order", "passed": True, "certificate": initial})

        await crash(active[0])
        live = (*active[1:], *observers)
        recovered = await submit(2, active[1], live)
        statuses = {node: await deployment.rpc(node, {"op": "status"}) for node in live}
        assert sum(status["runtime"]["timeouts"] for status in statuses.values()) >= 1
        result["cases"].append({"case": "one_crashed_primary_view_change", "passed": True,
            "certificate": recovered, "live_statuses": statuses})
        await restart(active[0])
        await deployment.wait_order(chain, 2, nodes=nodes, timeout=35)
        result["cases"].append({"case": "restarted_primary_autonomous_catchup", "passed": True,
            "status": await deployment.rpc(active[0], {"op": "status"})})

        await crash(active[0])
        await crash(active[1])
        live = (*active[2:], *observers)
        command = {"type": "APPLY", "state": {"recovery_probe": 3}}
        await deployment.rpc(active[2], {"op": "submit", "command": command})
        await event("client_submit_without_quorum", node=active[2], counter=3)
        observation_start = time.monotonic()
        await asyncio.sleep(1.4)
        no_quorum_histories = {node: await deployment.history(node) for node in live}
        assert all(len(rows) == 2 for rows in no_quorum_histories.values())
        result["cases"].append({"case": "two_missing_voters_no_false_finality", "passed": True,
            "observed_seconds": time.monotonic() - observation_start,
            "live_history_lengths": {node: len(rows) for node, rows in no_quorum_histories.items()}})
        await restart(active[1])
        live = (*active[1:], *observers)
        cert = await deployment.wait_order(chain, 3, nodes=live, timeout=35)
        assert cert.body["command"] == command
        result["cases"].append({"case": "restored_quorum_finishes_original_pending_request",
                                "passed": True, "certificate": cert.to_dict()})
        await restart(active[0])
        await deployment.wait_order(chain, 3, nodes=nodes, timeout=35)

        # With the primary process stopped, its one fixture key models an
        # independently controlled Byzantine identity. No other key signs here.
        await crash(active[0])
        status = await deployment.rpc(active[1], {"op": "status"})
        config = deployment.genesis[chain]
        context = {"chain": chain, "epoch": 0, "configuration": config.digest,
                   "sequence": 4}
        values = [{**context, "previous": status["log_head"],
                   "command": {"type": "APPLY", "state": {"recovery_probe": value}}}
                  for value in (4, 999)]
        proposals = [sign_message("PREPREPARE", {**context, "view": 0, "value": value},
                                 active[0], deployment.keys[active[0]]) for value in values]
        for node, proposal in ((active[1], proposals[0]), (active[2], proposals[1]),
                               (active[3], proposals[0])):
            await deployment.rpc(node, {"op": "message", "message": proposal})
        rejection = None
        try:
            await deployment.rpc(active[1], {"op": "message", "message": proposals[1]})
        except RPCRejected as exc:
            rejection = str(exc)
        assert rejection is not None and "equivocated" in rejection
        await event("one_key_byzantine_equivocation", signer=active[0])
        before_recovery = {node: len(await deployment.history(node)) for node in active[1:]}
        assert set(before_recovery.values()) == {3}
        live = (*active[1:], *observers)
        cert = await submit(4, active[1], live)
        result["cases"].append({"case": "actual_one_key_byzantine_proposal_equivocation",
            "passed": True, "injected_signed_proposals": proposals,
            "same_recipient_conflict_rejection": rejection,
            "history_lengths_before_recovery": before_recovery,
            "recovered_certificate": cert})
        await restart(active[0])
        await deployment.wait_order(chain, 4, nodes=nodes, timeout=35)

        histories = {node: await deployment.history(node) for node in nodes}
        for sequence in range(4):
            assert len({Certificate.from_dict(rows[sequence]).digest
                        for rows in histories.values()}) == 1
        statuses = {node: await deployment.rpc(node, {"op": "status"}) for node in nodes}
        assert all(not status["runtime"]["background_errors"] for status in statuses.values())
        result.update({"passed": True, "final_histories": histories,
            "final_statuses": statuses, "own_chain_finalized_orders": 4,
            "elapsed_seconds": time.monotonic() - started})
    except BaseException as exc:
        result.update({"passed": False, "error": f"{type(exc).__name__}: {exc}",
                       "elapsed_seconds": time.monotonic() - started})
        raise
    finally:
        await deployment.close()
        Path(directory, "RESULT.json").write_text(json.dumps(result, indent=2) + "\n")
    return result


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--seed", type=int, default=2026103007)
    args = parser.parse_args(argv)
    result = asyncio.run(run_recovery_workflow(args.output, seed=args.seed))
    print(json.dumps({"passed": result["passed"], "cases": len(result["cases"]),
                      "output": str(args.output)}))


if __name__ == "__main__":
    main()
