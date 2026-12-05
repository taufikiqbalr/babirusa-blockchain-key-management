"""Fixed-window, all-offered-cohort actual-process development screen.

Fault and workload offsets are predeclared and shared between arms. Real-time
execution jitter is logged, not claimed identical. Each active case runs on the
same SSD; its closed immutable journals can be archived elsewhere afterwards.
"""
from __future__ import annotations

import asyncio
from hashlib import sha256
import json
from pathlib import Path
import shutil
import time

from abobft.common import ProtocolRejected, canonical, digest
from abobft.keys import KeyOwner
from abobft.stage2.tcp import RPCRejected
from abobft.stage4.deployment import LocalDeployment as Stage4Deployment
from .metrics import evaluate_run


def trace_plan(seed, case):
    if case not in {"stable", "hierarchical_disruption"}:
        raise ValueError("unknown predeclared service case")
    return {"seed": seed, "case": case, "owners": 1,
        "issues": [{"offset_ms": 0, "kind": "register"},
                   {"offset_ms": 1800, "kind": "rotate"},
                   {"offset_ms": 3600, "kind": "revoke"}],
        "faults": ([] if case == "stable" else [
            {"offset_ms": 700, "action": "partition_links"},
            {"offset_ms": 1000, "action": "crash_primaries"},
            {"offset_ms": 4700, "action": "heal_links"},
            {"offset_ms": 6000, "action": "restore_primaries"}]),
        "offered_window_ms": 6000, "drain_ms": 6000, "deadline_ms": 2500,
        "observation_period_ms": 120,
        "interpretation": "one three-tier branch, synthetic shared offsets; independent wall-clock scheduling is logged"}


class Deployment(Stage4Deployment):
    def __init__(self, directory, *, seed, method, reference_policy):
        super().__init__(directory, seed=seed, method=method, controller_settings={
            "minimum_residence_ms": 10000, "decision_interval_ms": 1000,
            "max_decisions": 8, "readiness_timeout_ms": 8000})
        path = self.controller_directory / "public.config.json"
        config = json.loads(path.read_text())
        config["stage5"] = {"reference_policy": reference_policy,
            "engine": "unchanged_stage4_pbft_inspired", "protocol_engine_contrast": False}
        path.write_text(json.dumps(config, indent=2) + "\n")
        self.policy_name = reference_policy

    async def start_controller(self):
        # Only the module name changes in the baseline deployment launcher.
        # Build the process here so no frozen source or global monkeypatch is used.
        import os
        import sqlite3
        import subprocess
        import sys
        if self.controller_process is not None and self.controller_process.poll() is None:
            raise RuntimeError("controller already running")
        streams = tuple((self.controller_directory / name).open("ab") for name in ("stdout.log", "stderr.log"))
        self.controller_streams = streams
        root = Path(__file__).resolve().parents[3]
        env = dict(os.environ, PYTHONDONTWRITEBYTECODE="1", OPENBLAS_NUM_THREADS="1", OMP_NUM_THREADS="1",
                   PYTHONPATH=str(root / "src") + os.pathsep + os.environ.get("PYTHONPATH", ""))
        self.controller_process = subprocess.Popen([sys.executable, "-m", "abobft.stage5.controller",
            "--config", str(self.controller_directory / "public.config.json"),
            "--db", str(self.controller_directory / "controller.sqlite")], cwd=root, env=env,
            stdout=streams[0], stderr=streams[1])
        for _ in range(150):
            if self.controller_process.poll() is not None:
                raise RuntimeError("Stage 5 controller exited during initialization")
            path = self.controller_directory / "controller.sqlite"
            if path.exists():
                try:
                    with sqlite3.connect(path) as db:
                        if db.execute("SELECT COUNT(*) FROM stage4_metadata").fetchone()[0]:
                            return
                except sqlite3.Error:
                    pass
            await asyncio.sleep(.02)
        raise TimeoutError("controller initialization deadline")


async def run_service_case(directory, *, seed, case, method, reference_policy):
    plan = trace_plan(seed, case)
    if shutil.disk_usage(Path(directory).parent).free < 1024**3:
        raise RuntimeError("less than 1 GiB free for the next same-SSD live case; no previous evidence removed")
    d = Deployment(directory, seed=seed, method=method, reference_policy=reference_policy)
    events, observations, errors, offered, seen = [], [], [], [], set()
    stop = asyncio.Event()
    poll_task = None
    tasks = []
    statuses = {}
    started, origin = time.monotonic(), None

    def record(kind, **fields):
        events.append({"kind": kind, "actual_ms": time.time() * 1000, **fields})

    async def wait_until(epoch_ms):
        await asyncio.sleep(max(0, (epoch_ms-time.time()*1000)/1000))

    async def poll():
        while not stop.is_set():
            for chain in d.chains:
                node = d.nodes[chain][1]
                try:
                    ledger = await d.rpc(node, {"op": "ledger"}, timeout=.8)
                    status = await d.rpc(node, {"op": "status"}, timeout=.8)
                    for identity, operation in ledger["operations"].items():
                        if (chain, identity) not in seen:
                            seen.add((chain, identity))
                            observations.append({"chain": chain, "tier": chain.split('-')[0],
                                "operation_id": identity, "operation_digest": digest(operation),
                                "issued_ms": operation["issued_ms"], "observed_at_ms": time.time()*1000,
                                "observing_node": node, "verified_sequence_upper_bound": status["sequence"],
                                "observed_head": status["log_head"],
                                "interpretation": "poll discovery is an upper bound on finalized visibility time"})
                except (OSError, ConnectionError, TimeoutError, RPCRejected) as exc:
                    record("observer_unavailable", node=node, error=str(exc)[:256])
            await asyncio.sleep(plan["observation_period_ms"]/1000)

    async def admit(operation):
        await wait_until(operation["issued_ms"])
        record("offered", operation_id=operation["operation_id"], planned_ms=operation["issued_ms"])
        try:
            reply = await d.rpc(d.nodes["local-0"][1], {"op": "key_update", "operations": [operation]}, timeout=2)
            record("admission_reply", operation_id=operation["operation_id"], reply=reply)
        except (OSError, ConnectionError, TimeoutError, RPCRejected) as exc:
            record("admission_failure", operation_id=operation["operation_id"], error=str(exc)[:512])

    async def faults():
        primaries = tuple(d.nodes[chain][0] for chain in d.chains)
        for fault in plan["faults"]:
            await wait_until(origin+fault["offset_ms"])
            action = fault["action"]
            record("fault_started", action=action, planned_ms=origin+fault["offset_ms"])
            if action == "crash_primaries":
                await asyncio.gather(*(d.stop_node(node, crash=True) for node in primaries))
            elif action == "restore_primaries":
                await d.start(primaries)
            elif action == "partition_links":
                # Omit cross-tier traffic, preserving every intra-chain quorum.
                for chain, nodes in d.nodes.items():
                    await d.policy(nodes, blocked=[n for other, ns in d.nodes.items() if other != chain for n in ns])
            elif action == "heal_links":
                for node in tuple(d.commands):
                    if d.processes[node].poll() is None:
                        await d.policy([node], blocked=())
            record("fault_finished", action=action)

    try:
        await d.start()
        # Cohort times are generated once before offered work starts. Private
        # owner keys remain with the fixture owner, never the controller.
        origin = time.time()*1000+400
        owner = KeyOwner(seed, "local-0", 0)
        offered = [owner.operation(f"stage5-{seed}-{entry['kind']}", origin+entry["offset_ms"], entry["kind"])
                   for entry in plan["issues"]]
        poll_task = asyncio.create_task(poll())
        await d.start_controller()
        tasks = [asyncio.create_task(admit(op)) for op in offered]
        tasks.append(asyncio.create_task(faults()))
        await wait_until(origin+plan["offered_window_ms"]+plan["drain_ms"])
    except (OSError, ConnectionError, TimeoutError, RuntimeError, ProtocolRejected) as exc:
        errors.append({"type": type(exc).__name__, "error": str(exc)[:1024]})
    finally:
        cutoff = time.time()*1000
        if origin is not None:
            if d.controller_process is not None and d.controller_process.poll() is not None:
                errors.append({"type": "ControllerExited", "error": f"exit before shutdown: {d.controller_process.returncode}"})
            # All deliberately crashed primaries are scheduled to be restored
            # six seconds before the cutoff. An already-dead process here is
            # not an intended treatment and must not masquerade as performance.
            for node, process in d.processes.items():
                if process.poll() is not None:
                    errors.append({"type": "ReplicaExited", "error": f"{node} exited before shutdown: {process.returncode}"})
        stop.set()
        for task in tasks:
            if not task.done():
                errors.append({"type": "ScheduledTaskIncomplete", "error": "planned admission or fault task unfinished at actual stop"})
                task.cancel()
        if tasks:
            outcomes = await asyncio.gather(*tasks, return_exceptions=True)
            errors.extend({"type": type(value).__name__, "error": str(value)[:512]}
                          for value in outcomes if isinstance(value, Exception))
        try:
            await d.stop_controller()
        except (OSError, RuntimeError, TimeoutError) as exc:
            errors.append({"type": type(exc).__name__, "error": "controller shutdown: "+str(exc)[:512]})
        if poll_task is not None:
            try:
                await poll_task
            except Exception as exc:
                errors.append({"type": type(exc).__name__, "error": "observer: "+str(exc)[:512]})
        for node in d.commands:
            if node in d.processes and d.processes[node].poll() is None:
                try:
                    statuses[node] = await d.rpc(node, {"op": "status"}, timeout=1)
                    runtime = statuses[node].get("runtime", {})
                    if runtime.get("fatal_error") or runtime.get("background_errors"):
                        errors.append({"type": "ReplicaRuntimeError", "error": node+": "+str(runtime)[:512]})
                except (OSError, ConnectionError, TimeoutError, RPCRejected) as exc:
                    statuses[node] = {"unavailable": True, "error": str(exc)[:256]}
        try:
            await d.close()
        except (OSError, RuntimeError, TimeoutError) as exc:
            errors.append({"type": type(exc).__name__, "error": "replica shutdown: "+str(exc)[:512]})
    target_cutoff = None if origin is None else origin+plan["offered_window_ms"]+plan["drain_ms"]
    # Administrative endpoint is fixed even if shutdown/poll RPCs finish later.
    observed_until = cutoff if target_cutoff is None else min(cutoff, target_cutoff)
    observations = [row for row in observations if row["observed_at_ms"] <= observed_until]
    complete = not errors and target_cutoff is not None and cutoff >= target_cutoff
    # An early aborted process run has no valid fixed-window survival estimate.
    # Keep the raw case and flag it for failed-run sensitivity, never pretend the
    # unobserved remainder of its planned window was actually monitored.
    metrics = None if not complete else evaluate_run(offered, observations, offered_start_ms=origin,
        observation_end_ms=origin+plan["offered_window_ms"], drain_end_ms=target_cutoff,
        deadline_ms=plan["deadline_ms"])
    result = {"schema": "stage5/actual-service-case/v1", "seed": seed, "case": case,
        "method": method, "reference_policy": reference_policy, "trace_id": digest(plan),
        "trace_plan": plan, "cohort": offered, "service_observations": observations,
        "offered_start_ms": origin, "observation_end_ms": None if origin is None else origin+plan["offered_window_ms"],
        "drain_end_ms": target_cutoff, "actual_stop_started_ms": cutoff,
        "administratively_observed_until_ms": observed_until,
        "deadline_ms": plan["deadline_ms"], "events": events, "statuses": statuses,
        "completed": complete, "runtime_errors": errors,
        "metrics": metrics, "engine": "unchanged_stage4_pbft_inspired",
        "protocol_engine_contrast": False, "replica_processes": len(d.commands),
        "all_processes_stopped": all(p.poll() is not None for p in d.processes.values())
            and (d.controller_process is None or d.controller_process.poll() is not None),
        "public_registry": d.registry, "elapsed_including_initialization_shutdown_s": time.monotonic()-started,
        "interpretation": "synthetic shared trace offsets; real execution jitter and unresolved originals retained; development only"}
    (Path(directory)/"case.json").write_text(json.dumps(result, indent=2, sort_keys=True)+"\n")
    return result


def archive_closed_case(source, destination):
    """Move only a newly generated stopped case, verifying all bytes afterwards."""
    source, destination = Path(source), Path(destination)
    if destination.exists():
        raise FileExistsError(destination)
    inventory = {str(p.relative_to(source)): sha256(p.read_bytes()).hexdigest()
                 for p in source.rglob('*') if p.is_file()}
    if source.stat().st_dev == destination.parent.stat().st_dev:
        shutil.move(str(source), str(destination))
    else:
        # The archive volume need not implement POSIX ownership/timestamp
        # metadata. Copy bytes explicitly and verify before removing this
        # newly generated, stopped active case. No old evidence is removed.
        destination.mkdir()
        for name in inventory:
            target = destination/name
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(source/name, target)
    if any(sha256((destination/name).read_bytes()).hexdigest() != value for name, value in inventory.items()):
        raise RuntimeError("closed case archive hash mismatch")
    (destination/"archive_manifest.json").write_text(json.dumps(inventory, indent=2, sort_keys=True)+"\n")
    if source.exists():
        shutil.rmtree(source)
    return {"files": len(inventory), "sha256": digest(inventory), "active_storage": "same SSD for every arm",
            "archival_storage": str(destination), "after_processes_stopped": True}
