"""Retained actual-process Basic HotStuff functional validation, not performance.

Usage: python -m abobft.stage5b.hotstuff_validation --output NEW_DIRECTORY
The explicit plan and hashes are written before launching any process. Failures
remain in the receipt and execution returns nonzero. Prior results never change.
"""
from __future__ import annotations

import argparse
import asyncio
from hashlib import sha256
import json
from pathlib import Path
import time

from ..common import canonical, digest
from ..keys import KeyOwner
from ..stage2.tcp import RPCRejected
from .hotstuff import sign_message
from .hotstuff_audit import PublicHotStuffVerifier, audit_directory
from .hotstuff_deployment import HotStuffDeployment


def sources():
    root = Path(__file__).resolve().parents[3]
    files = sorted((root/"src/abobft/stage5b").glob("hotstuff*.py"))
    files += [root/p for p in ("src/abobft/common.py", "src/abobft/keys.py", "src/abobft/stage2/storage.py", "src/abobft/stage2/tcp.py")]
    return {str(p.relative_to(root)):sha256(p.read_bytes()).hexdigest() for p in files}


async def run_case(folder, name, seed):
    d = HotStuffDeployment(folder, seed=seed)
    events, observations, histories, error = [], {}, {}, None
    def event(kind, **fields): events.append(dict(kind=kind, observed_ms=time.time()*1000, **fields))
    try:
        await d.start()
        initial = [await d.rpc(n, dict(op="status")) for n in d.nodes]
        if len({r["pid"] for r in initial}) != 4: raise RuntimeError("replicas are not independent processes")
        event("four_independent_processes_ready", pids={r["node"]:r["pid"] for r in initial})
        if name == "owner_key_ordering":
            owner = KeyOwner(seed, "benchmark-0", 0)
            for i,kind in enumerate(("register", "rotate", "revoke")):
                operation = owner.operation(f"key-{i+1}", time.time()*1000, kind)
                await d.submit(dict(command_id=operation["operation_id"], operation=operation), node=d.nodes[2])
                await d.wait_committed(operation["operation_id"])
                event("owner_signed_command_committed", operation_id=operation["operation_id"], operation_kind=kind)
        elif name == "primary_crash_restart":
            await d.stop_node(d.nodes[0], crash=True); event("primary_crashed")
            await d.submit(dict(command_id="admitted-during-primary-crash"), node=d.nodes[2])
            await d.wait_committed("admitted-during-primary-crash", nodes=d.nodes[1:], timeout=20)
            event("three_live_replicas_committed_without_client_resubmit")
            await d.start([d.nodes[0]])
            await d.wait_committed("admitted-during-primary-crash", timeout=20)
            event("restarted_primary_caught_up_from_commit_qc")
            await d.submit(dict(command_id="after-primary-restart"), node=d.nodes[0])
            await d.wait_committed("after-primary-restart", timeout=20)
        elif name == "partition_heal_locked_restart":
            await d.submit(dict(command_id="before-partition")); await d.wait_committed("before-partition")
            before = await d.rpc(d.nodes[2], dict(op="status"))
            for i,n in enumerate(d.nodes):
                await d.rpc(n, dict(op="network_policy", blocked=list(d.nodes[2:] if i<2 else d.nodes[:2])))
            event("two_two_partition_started")
            await d.submit(dict(command_id="during-partition")); await asyncio.sleep(1.1)
            partition_histories = await asyncio.gather(*(d.history(n) for n in d.nodes))
            if any(len(h["commands"]) != 1 for h in partition_histories):
                raise RuntimeError("decision occurred without quorum across two-two partition")
            event("no_new_command_decision_in_partition")
            await d.stop_node(d.nodes[2], crash=True); await d.start([d.nodes[2]])
            restored = await d.rpc(d.nodes[2], dict(op="status"))
            if restored["locked_qc"]["view"] < before["locked_qc"]["view"]:
                raise RuntimeError("restart erased durable lockedQC")
            event("locked_replica_restarted", old_lock=before["locked_qc"], restarted_lock=restored["locked_qc"])
            for n in d.nodes: await d.rpc(n, dict(op="network_policy", blocked=[]))
            event("partition_healed")
            await d.wait_committed("during-partition", timeout=25)
            await d.submit(dict(command_id="after-heal")); await d.wait_committed("after-heal", timeout=25)
        elif name == "single_primary_equivocation":
            await d.stop_node(d.nodes[0], crash=True)
            verifier = PublicHotStuffVerifier(d.configuration, d.registry)
            def proposal(cid):
                block = dict(parent=verifier.genesis, command=dict(command_id=cid), view=1, proposer=d.nodes[0])
                return sign_message("PREPARE", verifier.context(1, block=block, justify=verifier.genesis_qc,
                    branch=[]), d.nodes[0], d.keys[d.nodes[0]])
            a,b = proposal("primary-A"), proposal("primary-B")
            for n in d.nodes[1:3]: await d.rpc(n, dict(op="message", message=a))
            await d.rpc(d.nodes[3], dict(op="message", message=b))
            try: await d.rpc(d.nodes[1], dict(op="message", message=b))
            except RPCRejected: event("same_view_conflicting_proposal_rejected")
            else: raise RuntimeError("replica accepted same-view conflicting proposal")
            event("one_faulty_primary_signed_two_proposals", injected_envelopes=[a,b],
                driver_issued_quorum_certificates=0)
            await d.submit(dict(command_id="honest-request"), node=d.nodes[1])
            await d.wait_committed("honest-request", nodes=d.nodes[1:], timeout=20)
            for n in d.nodes[1:]:
                if [c["command_id"] for c in (await d.history(n))["commands"]] != ["honest-request"]:
                    raise RuntimeError("equivocated unquorate proposal was executed")
        else: raise ValueError("unknown predeclared functional case")
        for n in d.nodes:
            if d.processes[n].poll() is None:
                observations[n] = await d.rpc(n, dict(op="status"))
                histories[n] = await d.history(n)
    except Exception as exc:
        error = dict(type=type(exc).__name__, message=str(exc))
    finally: await d.close()
    audit = None
    try: audit = audit_directory(folder)
    except Exception as exc:
        if error is None: error = dict(type=type(exc).__name__, message="public audit: "+str(exc))
    record = dict(case=name, seed=seed, passed=error is None, error=error, events=events,
        final_statuses=observations, final_histories=histories, audit=audit,
        experiment_type="finite_functional_correctness_not_performance", static_membership=True,
        hierarchical_application=False, driver_issued_quorum_certificates=0)
    (Path(folder)/"case.json").write_text(json.dumps(record, indent=2)+"\n")
    return record


async def run(output):
    output = Path(output); output.mkdir(parents=True, exist_ok=False)
    source_before = sources()
    cases = [dict(case=name, seed=2026110301+i) for i,name in enumerate(("owner_key_ordering",
        "primary_crash_restart", "partition_heal_locked_restart", "single_primary_equivocation"))]
    plan = dict(schema="abobft/stage5b/hotstuff-functional/v1", cases=cases, sources=source_before,
        purpose="predeclared functional evidence; no performance or superiority inference")
    (output/"plan.json").write_text(json.dumps(plan, indent=2)+"\n")
    records = []
    for item in cases:
        record = await run_case(output/item["case"], item["case"], item["seed"])
        records.append(record)
        print(json.dumps(dict(case=item["case"], passed=record["passed"], error=record["error"])), flush=True)
    source_after = sources()
    receipt = dict(schema=plan["schema"], plan_digest=digest(plan), all_cases_passed=all(r["passed"] for r in records),
        sources_unchanged=source_before == source_after, sources_before=source_before, sources_after=source_after,
        cases=[dict(case=r["case"], passed=r["passed"], error=r["error"], audit=r["audit"]) for r in records],
        files={str(p.relative_to(output)):sha256(p.read_bytes()).hexdigest() for p in output.rglob("*") if p.is_file()},
        interpretation="actual signatures/processes and finite proof audits; no formal protocol proof or speed comparison")
    (output/"receipt.json").write_text(json.dumps(receipt, indent=2)+"\n")
    return 0 if receipt["all_cases_passed"] and receipt["sources_unchanged"] else 1


def main():
    parser=argparse.ArgumentParser(); parser.add_argument("--output", required=True)
    raise SystemExit(asyncio.run(run(parser.parse_args().output)))


if __name__ == "__main__": main()
