"""Predeclared compact-runtime retain/switch interventions, without an optimizer.

Each process owns one signing key. The public driver assembles actual READY
votes and submits ordinary PREPARE/ACTIVATE commands. The timing observer is
unsigned; certified stopped-prefix validation is a separate mandatory step.
"""
from __future__ import annotations

import asyncio
from hashlib import sha256
import json
from pathlib import Path
import random
import shutil
import subprocess
import time

from abobft.common import Certificate, Configuration, ProtocolRejected, Vote, canonical, digest, verify_certificate
from abobft.keys import KeyOwner
from abobft.stage2.tcp import RPCRejected
from abobft.stage5.controller import Stage5Controller
from abobft.stage5.metrics import evaluate_run
from abobft.stage5b.calibration_service import InstrumentedDeployment


TARGET = "global-0"
ARMS = ("retain", "switch")
ENGINE = "unchanged_stage4_pbft_inspired_with_observational_hooks"
KERNEL = "stage5c_completed_slot_archival_v1"


def runtime_identity():
    """Conservative version pin: all earlier library source, not just a label."""
    root = Path(__file__).resolve().parents[1]
    source = {str(path.relative_to(root)): sha256(path.read_bytes()).hexdigest()
        for path in sorted(root.rglob("*.py")) if "stage6" not in path.relative_to(root).parts}
    return KERNEL + ":" + digest(source)


def calibration_plan():
    """Twelve paired blocks with all split/arm order choices fixed in advance."""
    blocks = []
    runtime_id = runtime_identity()
    # Interleaved severities give every split the same declared delay envelope.
    groups = (("fit", range(2026112101, 2026112107), (.006, .018, .030, .012, .024, .036)),
              ("calibration", range(2026112201, 2026112204), (.010, .020, .032)),
              ("validation", range(2026112301, 2026112304), (.008, .022, .034)))
    runs = []
    for split, seeds, delays in groups:
        for seed, slow in zip(seeds, delays):
            block = dict(pair_id=f"stage6-global-{seed}", seed=seed, split=split,
                target_chain=TARGET, runtime_id=runtime_id, old_delay_seconds=slow, candidate_delay_seconds=.001,
                other_tiers_delay_seconds=.001)
            blocks.append(block)
            arms = list(ARMS)
            random.Random(seed + 900).shuffle(arms)
            for arm in arms:
                runs.append(dict(**block, index=len(runs), arm=arm,
                    trace_id=f"{block['pair_id']}-{arm}", case="global_retain_switch",
                    decision_offset_ms=3000, fault_start_ms=None, fault_restore_ms=None,
                    issues=[dict(offset_ms=0, kind="register"), dict(offset_ms=3000, kind="rotate"),
                            dict(offset_ms=6000, kind="revoke")],
                    offered_window_ms=10000, drain_ms=14000, deadline_ms=8000,
                    transition_timeout_ms=20000, observation_period_ms=120,
                    shutdown_grace_seconds=30))
    return dict(schema="stage6/paired-calibration-plan/v1", blocks=blocks, runs=runs,
        run_count=len(runs), pair_count=len(blocks), split_pairs=dict(fit=6, calibration=3, validation=3),
        target_chain=TARGET, engine=ENGINE, kernel=KERNEL, runtime_id=runtime_id,
        selection="prescribed feasible disjoint global committee v04-v07, leader v04; no optimizer",
        endpoint="mean all-offered capped planned-issue to first global-poll visibility; includes transition delays experienced by these originals",
        fault="none; view-recovery engineering observations are outside this switching fit",
        public_features="fresh complete pre-intervention public probes for active and candidate membership; no fault/delay labels",
        arm_order="fixed seeded random order within each pair; pairs execute in fit/calibration/validation order",
        timing="one host wall clock across processes, monotonic local intervals; no authenticated timestamps",
        controller_shutdown_grace_seconds=30, split_frozen_before_outcomes=True,
        limits=["global-target interventions only; no extrapolation to local/regional committee changes",
            "six fit and three calibration blocks imply very uncertain out-of-sample coverage",
            "no future outage injected or used as a predictor feature",
            "shared host, synthetic per-source delay, three originals per arm, no optimizer ranking",
            "censored records and incomplete transition stages remain in raw measurements",
            "validation cannot tune a deployed profile; profile must be frozen before validation execution"])


def candidate_for(active):
    active = active if isinstance(active, Configuration) else Configuration.from_dict(active)
    members = tuple(f"{active.chain}/v{i:02}" for i in range(4, 8))
    return Configuration(active.chain, active.epoch + 1, members, members[0], active.digest)


class CalibrationDeployment(InstrumentedDeployment):
    """All treatment arms share exactly the same compact node and shutdown."""
    def __init__(self, directory, *, seed, trace_id):
        super().__init__(directory, seed=seed, trace_id=trace_id)
        self.shutdown_receipts = []
        for chain in self.chains:
            path = self.directory / (chain + ".config.json")
            config = json.loads(path.read_text())
            config["stage5c"] = dict(compact_runtime=True)
            path.write_text(json.dumps(config, indent=2) + "\n")
        for command in self.commands.values():
            command[2] = "abobft.stage5c.node"

    async def stop_node(self, node, *, crash=False):
        process = self.processes.get(node)
        if process is None or process.poll() is not None:
            return
        started = time.time() * 1000
        forced = False
        if crash:
            process.kill()
        else:
            # A signal reaches the same runtime stop event as the management
            # RPC, without adding an arm-dependent management timeout.
            process.terminate()
        try:
            await asyncio.to_thread(process.wait, 30)
        except subprocess.TimeoutExpired:
            forced = True
            process.kill()
            await asyncio.to_thread(process.wait, 5)
        for stream in self.logs.pop(node, ()):
            stream.close()
        self.shutdown_receipts.append(dict(node=node, requested_crash=crash, forced_kill=forced,
            started_ms=started, finished_ms=time.time() * 1000, grace_seconds=30, returncode=process.returncode,
            service_cutoff_unchanged=True))

    async def close(self):
        outcomes = await asyncio.gather(*(self.stop_node(node) for node in self.processes), return_exceptions=True)
        failures = [value for value in outcomes if isinstance(value, BaseException)]
        if failures:
            raise RuntimeError("replica shutdown failure: " + "; ".join(str(value) for value in failures))


def shutdown_errors(receipts, returncodes):
    """Stopped is insufficient: every final replica must exit cleanly."""
    errors = []
    for receipt in receipts:
        if not receipt["requested_crash"] and (receipt["forced_kill"] or receipt["returncode"] != 0):
            errors.append(dict(type="UncleanReplicaShutdown", error=receipt["node"], receipt=receipt))
    for node, returncode in returncodes.items():
        if returncode != 0:
            errors.append(dict(type="FinalReplicaReturncode", error=node, returncode=returncode))
    return errors


async def close_driver_and_deployment(controller, deployment, errors):
    """A failed public-driver SQLite close must never bypass replica cleanup."""
    if controller is not None:
        try:
            controller.close()
        except Exception as exc:
            errors.append(dict(type="DriverCloseError", error=str(exc)[:512]))
    try:
        await deployment.close()
    except Exception as exc:
        errors.append(dict(type="ReplicaCloseError", error=str(exc)[:512]))
    errors.extend(shutdown_errors(deployment.shutdown_receipts,
        {node: process.poll() for node, process in deployment.processes.items()}))


async def prescribed_transition(controller, chain, trace_id, result, *, timeout_ms):
    """Update the retained result in place, preserving partial phase boundaries."""
    await controller.refresh()
    history = controller.evidence.histories[chain]
    active = history.active
    candidate = candidate_for(active)
    transition = digest(dict(trace=trace_id, chain=chain, candidate=candidate.to_dict()))
    result.update(chain=chain, transition_id=transition, active=active.to_dict(), candidate=candidate.to_dict(),
        prepare_submitted_ms=time.time() * 1000, completed=False)
    deadline = time.monotonic() + timeout_ms / 1000
    await controller._submit_control(history, dict(type="PREPARE", candidate=candidate.to_dict(), transition_id=transition))
    while history.machine.phase == "ACTIVE":
        if time.monotonic() > deadline:
            result["censor_reason"] = "PREPARE not observed before prescribed transition timeout"
            return
        await asyncio.sleep(.05)
        await controller.refresh()
    if history.machine.pending_transition["transition_id"] != transition:
        raise ProtocolRejected("unexpected transition in prescribed global experiment")
    result["prepare_observed_ms"] = time.time() * 1000
    body = history.machine.ready_content()
    while True:
        votes = []
        for peer in candidate.members:
            try:
                response = await controller.call(peer, {"op": "ready"})
                if response.get("body") == body and response.get("vote", {}).get("node") == peer:
                    votes.append(Vote(**response["vote"]))
            except (OSError, ConnectionError, TimeoutError, RPCRejected):
                pass
        ready = Certificate("READY", canonical(body).decode(), tuple(votes))
        try:
            verify_certificate(ready, candidate, controller.config["registry"], "READY")
            break
        except ProtocolRejected:
            if time.monotonic() > deadline:
                result["censor_reason"] = "exact individually signed READY quorum not observed"
                return
            await asyncio.sleep(.05)
            await controller.refresh()
    result.update(ready_observed_ms=time.time() * 1000, ready=ready.to_dict())
    result["activate_submitted_ms"] = time.time() * 1000
    await controller._submit_control(history, dict(type="ACTIVATE", transition_id=transition, ready=ready.to_dict()))
    while history.active.digest != candidate.digest:
        if time.monotonic() > deadline:
            result["censor_reason"] = "ACTIVATE not observed before prescribed transition timeout"
            return
        await asyncio.sleep(.05)
        await controller.refresh()
    result.update(activate_observed_ms=time.time() * 1000, completed=True,
        scope="public driver observed boundaries; not authenticated commit timestamps")


async def run_calibration_case(directory, item):
    directory = Path(directory)
    if shutil.disk_usage(directory.parent).free < 1024 ** 3:
        raise RuntimeError("insufficient same-SSD capacity; previous evidence preserved")
    d = CalibrationDeployment(directory, seed=item["seed"], trace_id=item["trace_id"])
    events, observations, samples, statuses, transitions, errors = [], [], [], {}, [], []
    cohort, snapshots, recovery, attempts = [], [], [], []
    tasks = []
    stop = asyncio.Event()
    seen = set()
    origin = None
    decision_feature_at = None
    observer = None
    controller = None
    start = time.monotonic()

    def event(kind, **fields):
        row = dict(kind=kind, wall_ms=time.time() * 1000, monotonic_ns=time.monotonic_ns(), **fields)
        events.append(row)
        return row

    async def until(when):
        await asyncio.sleep(max(0, (when - time.time() * 1000) / 1000))

    async def snapshot(chain):
        started = time.time() * 1000
        async def probe(node):
            before = time.monotonic_ns()
            try:
                value = await d.rpc(node, {"op": "probe"}, timeout=.6)
                return dict(node=node, available=True, rtt_ms=(time.monotonic_ns() - before) / 1e6,
                    status={key: value.get(key) for key in ("chain", "epoch", "configuration", "view", "leader", "sequence", "active", "pending")})
            except (OSError, ConnectionError, TimeoutError, RPCRejected):
                return dict(node=node, available=False, rtt_ms=(time.monotonic_ns() - before) / 1e6, status=None)
        nodes = await asyncio.gather(*(probe(node) for node in d.nodes[chain]))
        ledger = await d.rpc(d.nodes[chain][1], {"op": "ledger"}, timeout=1)
        active = d.genesis[chain]
        candidate = candidate_for(active)
        return dict(chain=chain, observed_at_ms=time.time() * 1000, started_ms=started, nodes=nodes,
            state_bytes=len(canonical(ledger)), observed_operation_ids=sorted(ledger["operations"]),
            pending_exports=[dict(checkpoint_digest=key, destination_chain=value["destination_chain"],
                operation_ids=value["checkpoint"]["body"]["operation_ids"]) for key, value in ledger["pending_exports"].items()],
            receipt_ids=sorted(ledger["receipts"]), active_configuration=active.to_dict(),
            candidate_configuration=candidate.to_dict(), scope="fresh public management probes and ledger; no research fault labels")

    async def poll():
        initial = (time.time(), time.monotonic())
        while not stop.is_set():
            if abs((time.time() - initial[0]) - (time.monotonic() - initial[1])) > .1:
                raise RuntimeError("wall clock discontinuity exceeds100ms")
            if shutil.disk_usage(d.directory).free < 384 * 1024 ** 2:
                raise RuntimeError("active SSD storage safety cutoff")
            for chain in d.chains:
                node = d.nodes[chain][1]
                try:
                    ledger = await d.rpc(node, {"op": "ledger"}, timeout=.8)
                    status = await d.rpc(node, {"op": "status"}, timeout=.8)
                    now = time.time() * 1000
                    for identity, op in ledger["operations"].items():
                        if (chain, identity) not in seen:
                            seen.add((chain, identity))
                            observations.append(dict(chain=chain, tier=chain.split("-")[0], operation_id=identity,
                                operation_digest=digest(op), issued_ms=op["issued_ms"], observed_at_ms=now,
                                observing_node=node, verified_sequence_upper_bound=status["sequence"],
                                observed_head=status["log_head"], interpretation="first-poll upper bound on certified visibility"))
                    if chain == TARGET:
                        for boundary in recovery:
                            if "recovery_observed_ms" not in boundary and now >= boundary["fault_started_ms"]:
                                if status["sequence"] > boundary["before_sequence"] and status["view"] > boundary["before_view"]:
                                    boundary.update(recovery_observed_ms=now, after_sequence=status["sequence"], after_view=status["view"],
                                        observed_head=status["log_head"], observing_node=node)
                except (OSError, ConnectionError, TimeoutError, RPCRejected) as exc:
                    event("poll_unavailable", node=node, error=str(exc)[:256])
            await asyncio.sleep(item["observation_period_ms"] / 1000)

    async def offer(operation):
        await until(operation["issued_ms"])
        event("dispatch", operation_id=operation["operation_id"], planned_ms=operation["issued_ms"])
        try:
            response = await d.rpc(d.nodes["local-0"][1], {"op": "key_update", "operations": [operation]}, timeout=3)
            event("admission_response", operation_id=operation["operation_id"], reply=response)
        except (OSError, ConnectionError, TimeoutError, RPCRejected) as exc:
            event("admission_failure", operation_id=operation["operation_id"], error=str(exc)[:256])

    async def intervention():
        nonlocal decision_feature_at
        await until(origin + item["decision_offset_ms"])
        event("decision_snapshot_started", arm=item["arm"])
        value = await snapshot(TARGET)
        snapshots.append(value)
        samples.append(value)
        event("decision_snapshot_completed", snapshot_digest=digest(value))
        decision_feature_at = time.time() * 1000
        if item["arm"] == "switch":
            receipt = dict(trace_id=item["trace_id"], started_ms=time.time() * 1000)
            attempts.append(receipt)
            try:
                await prescribed_transition(controller, TARGET, item["trace_id"], receipt, timeout_ms=item["transition_timeout_ms"])
            except asyncio.CancelledError:
                receipt["censor_reason"] = "transition unfinished at administrative cutoff"
                raise
            finally:
                if "prepare_submitted_ms" in receipt:
                    decision_feature_at = receipt["prepare_submitted_ms"]
                    transitions.append(receipt)

    async def fault():
        await until(origin + item["fault_start_ms"])
        observer_node = d.nodes[TARGET][1]
        before = await d.rpc(observer_node, {"op": "status"}, timeout=1)
        physical = d.nodes[TARGET][0]
        active_members = before.get("active", {}).get("members", []) if isinstance(before.get("active"), dict) else []
        record = dict(chain=TARGET, fault_node=physical, fault_started_ms=time.time() * 1000,
            before_sequence=before["sequence"], before_view=before["view"], before_leader=before.get("leader"),
            scope="crash-start to first observer sequence and view advance; includes waiting for offered work",
            leader_fault_applies=before.get("leader") == physical, active_members=active_members)
        recovery.append(record)
        event("crash_started", nodes=[physical])
        await d.stop_node(physical, crash=True)
        record["fault_stopped_ms"] = time.time() * 1000
        event("crash_finished", nodes=[physical])
        await until(origin + item["fault_restore_ms"])
        await d.start([physical])
        # Fault controls are process-local, so restore the predeclared same
        # per-source policy before recording restoration completion.
        await d.policy([physical], delay_seconds=item["old_delay_seconds"])
        record["restored_ms"] = time.time() * 1000
        event("primaries_restored", nodes=[physical])

    try:
        await d.start()
        for chain, nodes in d.nodes.items():
            if chain == TARGET:
                await d.policy(nodes[:4], delay_seconds=item["old_delay_seconds"])
                await d.policy(nodes[4:], delay_seconds=item["candidate_delay_seconds"])
            else:
                await d.policy(nodes, delay_seconds=item["other_tiers_delay_seconds"])
        config = json.loads((d.controller_directory / "public.config.json").read_text())
        controller = Stage5Controller(config, d.controller_directory / "prescribed-driver.sqlite")
        origin = time.time() * 1000 + 400
        owner = KeyOwner(item["seed"], "local-0", 0)
        cohort = [owner.operation(f"stage6-{item['seed']}-{entry['kind']}", origin + entry["offset_ms"], entry["kind"])
                  for entry in item["issues"]]
        observer = asyncio.create_task(poll())
        tasks = [asyncio.create_task(offer(operation)) for operation in cohort]
        tasks += [asyncio.create_task(intervention())]
        if item["fault_start_ms"] is not None:
            tasks.append(asyncio.create_task(fault()))
        cutoff = origin + item["offered_window_ms"] + item["drain_ms"]
        while time.time() * 1000 < cutoff:
            if observer.done():
                await observer
            for task in tasks:
                if task.done() and not task.cancelled() and task.exception():
                    raise task.exception()
            await asyncio.sleep(.1)
    except Exception as exc:
        errors.append(dict(type=type(exc).__name__, error=str(exc)[:1024]))
    finally:
        actual_stop = time.time() * 1000
        stop.set()
        for task in tasks:
            if not task.done():
                task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        if observer is not None:
            try:
                await observer
            except Exception as exc:
                errors.append(dict(type=type(exc).__name__, error=str(exc)[:512]))
        for node, process in d.processes.items():
            if process.poll() is not None:
                errors.append(dict(type="UnexpectedReplicaExit", error=node))
                continue
            try:
                statuses[node] = await d.rpc(node, {"op": "status"}, timeout=1)
                runtime = statuses[node].get("runtime", {})
                if runtime.get("background_errors") or runtime.get("fatal_error"):
                    errors.append(dict(type="RuntimeBackgroundError", error=node + str(runtime)[:256]))
            except (OSError, ConnectionError, TimeoutError, RPCRejected) as exc:
                errors.append(dict(type="FinalStatusUnavailable", error=node + ":" + str(exc)[:256]))
        await close_driver_and_deployment(controller, d, errors)
    cutoff = None if origin is None else origin + item["offered_window_ms"] + item["drain_ms"]
    observed_until = min(actual_stop, cutoff or actual_stop)
    observations = [row for row in observations if row["observed_at_ms"] <= observed_until]
    complete = not errors and cutoff is not None and actual_stop >= cutoff
    metrics = None if not complete else evaluate_run(cohort, observations, offered_start_ms=origin,
        observation_end_ms=origin + item["offered_window_ms"], drain_end_ms=cutoff, deadline_ms=item["deadline_ms"])
    result = dict(schema="stage6/paired-calibration-case/v1", seed=item["seed"], pair_id=item["pair_id"],
        arm=item["arm"], split=item["split"], case=item["case"], trace_id=item["trace_id"],
        prespecified_item=item, cohort=cohort, service_observations=observations, offered_start_ms=origin,
        observation_end_ms=None if origin is None else origin + item["offered_window_ms"], drain_end_ms=cutoff,
        deadline_ms=item["deadline_ms"], actual_stop_started_ms=actual_stop, administratively_observed_until_ms=observed_until,
        completed=complete, runtime_errors=errors, events=events, prescribed_transitions=transitions,
        public_samples=samples, decision_snapshots=snapshots, decision_feature_at_ms=decision_feature_at, recovery_boundaries=recovery,
        intervention_attempts=attempts, statuses=statuses,
        public_registry=d.registry, metrics=metrics, engine=ENGINE, kernel=KERNEL,
        runtime_id=item["runtime_id"], target_chain=TARGET,
        shutdown_receipts=d.shutdown_receipts, all_processes_stopped=all(p.poll() is not None for p in d.processes.values()),
        elapsed_seconds=time.monotonic() - start,
        scope="controlled paired global-target intervention; no optimized selector, authenticated timestamps, or superiority claim")
    (directory / "case.json").write_bytes(canonical(result) + b"\n")
    return result
