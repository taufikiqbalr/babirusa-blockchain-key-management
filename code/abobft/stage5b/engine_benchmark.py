"""Matched static four-process command-ordering development comparison.

This is a closed-loop microbenchmark, not capacity, hierarchical key service,
canonical PBFT or libhotstuff performance. Each implementation keeps its actual
recovery and data-transfer behavior. All offered failures remain in the results.
"""
from __future__ import annotations

import asyncio
from collections import Counter, defaultdict
from copy import deepcopy
from hashlib import sha256
import json
import math
import os
from pathlib import Path
import random
import shutil
import sqlite3
import time

from cryptography.hazmat.primitives import serialization

from ..common import Certificate, Configuration, ProtocolRejected, canonical, digest, fixture_keys, public_registry
from ..stage2.application import Stage2Adapter
from ..stage2.evidence import audit_commit_proof, _single_vote
from ..stage2.tcp import rpc_call, RPCRejected
from ..stage2.wire import verify_message
from ..stage5.service import archive_closed_case
from .hotstuff_audit import audit_directory as audit_hotstuff
from .hotstuff_deployment import HotStuffDeployment

ENGINES = ("pbft_inspired", "basic_hotstuff")
CASES = ("stable", "current_primary_crash")
SEEDS = (2026110601, 2026110602, 2026110603)
CHAIN = "benchmark-0"
TIMING = dict(base_timeout_seconds=.6, timeout_cap_seconds=3., retry_seconds=.15)
TRANSPORT = dict(max_frame_bytes=8*1024*1024, queue_limit=128, request_timeout=.35,
                 retry_attempts=1, max_connections=64)


def benchmark_plan():
    rows = []
    for seed in SEEDS:
        for case in CASES:
            arms = list(ENGINES)
            random.Random(seed+3109*(CASES.index(case)+1)).shuffle(arms)
            for engine in arms:
                rows.append(dict(seed=seed, case=case, engine=engine,
                    run_id=f"{seed}-{case}-{engine}"))
    return dict(schema="abobft/stage5b/static-engine-comparison/v1", runs=rows,
        physical_seed_is_unit=True, development_only=True, members=4, observers=0,
        command_count=12, payload_bytes=256, minimum_interissue_ms=100.,
        maximum_follow_up_ms=8000., observer_poll_interval_ms=20., warmup_ms=150.,
        deadline_ms=2500., restart_delay_ms=1200., fault_before_command_index=1,
        command_application="opaque same payload; PBFT APPLY.last_command, HotStuff command_id/payload",
        timing=TIMING, transport=TRANSPORT, failure_policy="retain failures and planned-but-unissued commands",
        fault_match="current-primary role; identity may differ because HotStuff rotates leaders",
        completion_endpoint="first public history poll at designated nonfaulty observer; upper bound audited offline",
        throughput_interpretation="closed-loop observed completion rate under minimum spacing; not capacity",
        communication_interpretation="replica TCP JSON-frame counters, including observer/control RPCs, excluding TCP/IP headers/retransmissions",
        crypto="four independently keyed Ed25519 replicas, individual signature QCs, no threshold aggregation",
        scope="static command ordering only; no optimizer, lifecycle adapter or hierarchical checkpoints")


def workload(seed, plan):
    result = []
    for index in range(plan["command_count"]):
        material = canonical(["stage5b/static-command/v1", seed, index])
        block = sha256(material).hexdigest()
        payload = (block*((plan["payload_bytes"]+len(block)-1)//len(block)))[:plan["payload_bytes"]]
        result.append(dict(command_id=f"static-{seed}-{index:02}", payload=payload))
    return result


def source_manifest():
    root = Path(__file__).resolve().parents[3]
    paths = sorted(p for p in (root/"src/abobft").rglob("*.py")
        if "stage5b" not in p.parts or p.name.startswith("hotstuff") or p.name=="engine_benchmark.py")
    paths += [root/"pyproject.toml", root/"scripts/run_stage5b_engine_benchmark.py"]
    paths += sorted((root/"tests").glob("test_stage5b_engine_benchmark*.py"))
    return {str(p.relative_to(root)):sha256(p.read_bytes()).hexdigest() for p in paths if p.is_file()}


def cpu_ticks(pid):
    """Linux whole-process user+system CPU, with starttime identifying PID reuse."""
    try:
        fields = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()
        return dict(pid=pid, start_ticks=int(fields[19]), cpu_ticks=int(fields[11])+int(fields[12]))
    except (OSError, ValueError, IndexError): return None


class ProcessAccounting:
    def __init__(self):
        self.samples, self.first, self.last = [], {}, {}
        self.hz = os.sysconf("SC_CLK_TCK")

    def sample(self, processes, *, baseline=False):
        observed = time.time()*1000
        rows = []
        for node, process in processes.items():
            row = cpu_ticks(process.pid) if process.poll() is None else None
            if row is None: continue
            row = dict(node=node, observed_ms=observed, **row)
            identity = f"{row['pid']}:{row['start_ticks']}"
            if identity not in self.first:
                # Initial bootstrap is excluded; a replacement process's startup
                # is included from zero because it is caused by the measured fault.
                self.first[identity] = row["cpu_ticks"] if baseline else 0
            self.last[identity] = row["cpu_ticks"]
            rows.append(row)
        self.samples.append(dict(observed_ms=observed, baseline=baseline, processes=rows))

    def result(self):
        total = sum(self.last[key]-first for key,first in self.first.items())
        if total < 0: raise ProtocolRejected("whole-process CPU counter regressed")
        return dict(process_cpu_ms=1000*total/self.hz, ticks_per_second=self.hz,
            measured_process_instances=len(self.first), tick_quantization_ms=1000/self.hz,
            initial_bootstrap_excluded=True, replacement_startup_included=True,
            caveat="last process read before kill bounds a possible unsampled tail; no PID-reset subtraction",
            raw_samples=self.samples)


class PBFTDeployment(HotStuffDeployment):
    """Four active Stage 4 PBFT-inspired processes, without controller or relay."""
    def __init__(self, directory, *, seed):
        # Own the deployment construction; no frozen source/config is changed.
        self.directory = Path(directory); self.directory.mkdir(parents=True, exist_ok=False)
        self.nodes = tuple(f"{CHAIN}/v{i:02}" for i in range(4))
        self.configuration = Configuration(CHAIN, 0, self.nodes, self.nodes[0])
        self.keys = fixture_keys(self.nodes, seed); self.registry = public_registry(self.keys)
        self.addresses, self.commands, self.processes, self.logs = {}, {}, {}, {}
        import socket
        reserved = []
        for node in self.nodes:
            sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM); sock.bind(("127.0.0.1",0))
            self.addresses[node] = dict(host="127.0.0.1",port=sock.getsockname()[1]); reserved.append(sock)
        try:
            genesis = self.configuration.to_dict()
            config = dict(genesis=genesis, registry=self.registry, initial_state={}, ledger=False,
                parents={}, genesis_by_chain={CHAIN:genesis}, initial_states={CHAIN:{}},
                addresses=self.addresses, global_addresses=self.addresses, timeout_seconds=.6,
                transport=TRANSPORT, stage3=dict(max_timeout_seconds=3.,retry_interval_seconds=.15,
                    catchup_interval_seconds=.25,max_resends_per_cycle=8))
            path = self.directory/(CHAIN+".config.json"); path.write_text(json.dumps(config,indent=2)+"\n")
            import sys
            for node in self.nodes:
                folder=self.directory/node.replace("/","_"); folder.mkdir()
                keyfile=folder/"private_fixture_key.hex"
                keyfile.write_text(self.keys[node].private_bytes(serialization.Encoding.Raw,
                    serialization.PrivateFormat.Raw,serialization.NoEncryption()).hex()+"\n");keyfile.chmod(0o600)
                self.commands[node]=[sys.executable,"-m","abobft.stage4.node","--config",str(path),
                    "--node-id",node,"--private-key",str(keyfile),"--db",str(folder/"replica.sqlite")]
        finally:
            for sock in reserved: sock.close()

    async def submit(self, command, *, node=None):
        return await self.rpc(node or self.nodes[0],dict(op="submit",command=dict(type="APPLY",state=dict(last_command=command))))


class ManagementObserver:
    """Same framing counters for all driver-to-replica management traffic."""
    def __init__(self, deployment):
        self.deployment=deployment; self.counters=Counter(); self.calls=[]
    async def call(self,node,request,*,timeout=.5):
        start=time.monotonic_ns(); before=dict(self.counters);success=False
        try:
            result=await rpc_call(self.deployment.addresses[node],request,timeout=timeout,
                max_frame_bytes=TRANSPORT["max_frame_bytes"],counters=self.counters)
            success=True;return result
        finally:
            self.calls.append(dict(node=node,operation=request["op"],success=success,
                elapsed_ms=(time.monotonic_ns()-start)/1e6,
                frame_delta={k:self.counters[k]-before.get(k,0) for k in self.counters}))


def normalized_commands(engine, history):
    if engine == "basic_hotstuff": return history["commands"]
    result=[]
    for raw in history:
        cert=Certificate.from_dict(raw)
        command=cert.body["command"]
        if (set(command) != {"type","state"} or command["type"] != "APPLY"
                or set(command["state"]) != {"last_command"}):
            raise ProtocolRejected("static PBFT benchmark contains an unexpected command")
        result.append(command["state"]["last_command"])
    return result


def metrics(commands, *, start_ms, end_ms, planned_count, deadline_ms):
    offered=[row for row in commands if row["issued_ms"] is not None]
    completed=[row for row in offered if row["first_poll_ms"] is not None]
    follow=[(row["first_poll_ms"] if row["first_poll_ms"] is not None else end_ms)-row["issued_ms"] for row in offered]
    if any(x<0 for x in follow):raise ProtocolRejected("observation precedes command issue")
    latencies=sorted(row["first_poll_ms"]-row["issued_ms"] for row in completed)
    def percentile(q):
        if not latencies:return None
        position=(len(latencies)-1)*q;lower=math.floor(position);upper=math.ceil(position)
        return latencies[lower]+(latencies[upper]-latencies[lower])*(position-lower)
    from ..stage5.metrics import _survival
    survival=_survival([dict(follow_up_ms=follow[i],event_observed=row["first_poll_ms"] is not None)
        for i,row in enumerate(offered)])
    return dict(planned_commands=planned_count,offered_commands=len(offered),
        all_offered_survival=survival,
        planned_but_unissued=planned_count-len(offered),observed_completed=len(completed),
        offered_right_censored=len(offered)-len(completed),
        observed_completion_fraction_all_offered=None if not offered else len(completed)/len(offered),
        observed_timely_fraction_all_offered=None if not offered else sum(row["first_poll_ms"] is not None and
            row["first_poll_ms"]-row["issued_ms"]<=deadline_ms for row in offered)/len(offered),
        deadlines_not_matured=sum(end_ms-row["issued_ms"]<deadline_ms for row in offered),
        mean_capped_follow_up_ms_all_offered=sum(follow)/len(follow) if follow else None,
        completed_only_median_ms=percentile(.5),completed_only_p95_ms=percentile(.95),
        completed_only_latency_caveat="conditional on observed completion; never a substitute for censored endpoints",
        elapsed_ms=end_ms-start_ms,closed_loop_observed_operations_s=len(completed)*1000/(end_ms-start_ms),
        capacity_claim=False,one_host_poll_timestamps=True)


def audit_pbft(directory,registry):
    """Static partial-prefix variant of Stage 5's public proof checks.

    No IoT cohort or service endpoint is manufactured to reuse a service auditor.
    Own stable votes must exist in the individual signer journals for every QC.
    """
    directory=Path(directory);config=json.loads((directory/(CHAIN+".config.json")).read_text())
    genesis=Configuration.from_dict(config["genesis"])
    if config["registry"] != registry:raise ProtocolRejected("PBFT pinned registry changed")
    prefixes,states,stable,proofs={}, {},defaultdict(dict),{}
    outbound_rows=0
    for node in genesis.members:
        path=directory/node.replace("/","_")/"replica.sqlite"
        with sqlite3.connect(path.resolve().as_uri()+"?mode=ro",uri=True) as db:
            if db.execute("PRAGMA quick_check").fetchone() != ("ok",):raise ProtocolRejected("PBFT SQLite integrity")
            identity=json.loads(db.execute("SELECT value FROM metadata WHERE key='identity'").fetchone()[0])
            if (identity.get("node")!=node or identity.get("registry")!=registry
                    or identity.get("genesis")!=genesis.digest or identity.get("initial_state")!=digest({})
                    or identity.get("validity_policy")!={"ledger":False,"parents":{}}
                    or set(identity.get("participants",[]))!=set(genesis.members)):
                raise ProtocolRejected("PBFT journal identity mismatch")
            state=json.loads(db.execute("SELECT value FROM state WHERE id=1").fetchone()[0]);states[node]=state
            adapter=Stage2Adapter(genesis,registry,{},ledger=False,parents={},admitted_nodes=genesis.members)
            for raw in state["history"]:adapter.apply_order(Certificate.from_dict(raw))
            prefixes[node]=state["history"]
            for recipient,encoded in db.execute("SELECT recipient,message FROM outbound ORDER BY id"):
                envelope=json.loads(encoded);body=verify_message(envelope,registry);outbound_rows+=1
                if envelope["sender"]!=node or recipient not in genesis.members or recipient==node:
                    raise ProtocolRejected("PBFT outbound sender/recipient mismatch")
                if envelope["kind"]=="ORDER_VOTE":
                    if set(body)!={"order","vote","commit_qc"}:raise ProtocolRejected("PBFT stable-vote shape")
                    vote=_single_vote("ORDER",body["order"],body["vote"],registry)
                    if vote.node!=node:raise ProtocolRejected("PBFT own stable signer mismatch")
                    audit_commit_proof(body["commit_qc"],genesis,registry,body["order"])
                    identity=digest(dict(purpose="ORDER",body=body["order"]))
                    stable[identity][node]=vote.signature;proofs[identity]=body["commit_qc"]
    union={}
    for prefix in prefixes.values():
        for row in prefix:
            cert=Certificate.from_dict(row);position=cert.body["sequence"]
            if position in union and Certificate.from_dict(union[position]).digest!=cert.digest:
                raise ProtocolRejected("conflicting PBFT finalized prefixes")
            union.setdefault(position,row)
    orders=[]
    for position,row in sorted(union.items()):
        cert=Certificate.from_dict(row);votes=stable[cert.digest]
        if len(votes)<genesis.quorum or any(votes.get(v.node)!=v.signature for v in cert.signatures):
            raise ProtocolRejected("PBFT ORDER QC lacks actual own-journal votes")
        orders.append(dict(certificate=row,commit_qc=proofs[cert.digest]))
    logical=[normalized_commands("pbft_inspired",p) for p in prefixes.values()]
    for a in logical:
        for b in logical:
            n=min(len(a),len(b))
            if a[:n]!=b[:n]:raise ProtocolRejected("conflicting PBFT command histories")
    return dict(passed=True,public_key_only=True,replicas=4,outbound_rows=outbound_rows,
        actual_finalized_orders=len(union),same_complete_prefix=all(p==logical[0] for p in logical),
        public_orders=orders,scope="static independently signed PBFT-inspired prepare/commit/ORDER evidence; not protocol proof")


def transport_accounting(snapshots):
    first,last={},{}
    for snapshot in snapshots:
        for node,status in snapshot["statuses"].items():
            pid=snapshot["pids"][node]
            current=status["transport"]["counters"]
            if pid not in first:
                first[pid]=current if snapshot["label"]=="before_workload" else {}
            last[pid]=current
    keys=("tx_bytes","rx_bytes","tx_frames","rx_frames")
    totals={key:sum(last[pid].get(key,0)-first[pid].get(key,0) for pid in first) for key in keys}
    if any(value<0 for value in totals.values()):raise ProtocolRejected("transport counters regressed")
    return dict(**totals,process_instances=len(first),initial_bootstrap_excluded=True,
        replacement_startup_included=True,observer_and_control_rpc_included=True,
        status_boundary_caveat="before-workload through final-status responses; last response and crash tail may be outside snapshots",
        physical_tcp_ip_overhead_included=False,
        duplicate_endpoint_accounting="TX and RX reported separately; do not sum them as unique network bytes")


async def run_case(directory,item,plan):
    directory=Path(directory)
    if shutil.disk_usage(directory.parent).free<512*1024**2:
        raise OSError("insufficient SSD space before static benchmark; no earlier data removed")
    engine=item["engine"]
    d=PBFTDeployment(directory,seed=item["seed"]) if engine=="pbft_inspired" else HotStuffDeployment(
        directory,seed=item["seed"],chain=CHAIN,timing=TIMING)
    observer=ManagementObserver(d);accounting=ProcessAccounting()
    offered=[dict(index=i,command=command,issued_ms=None,admission=None,first_poll_ms=None,
        observer=None,observed_history=None) for i,command in enumerate(workload(item["seed"],plan))]
    events=[];errors=[];snapshots=[];initial_statuses={};final_statuses={};restart_task=None
    started=time.time()*1000;start=started;cutoff=started;completed_execution=False
    def event(kind,**fields):events.append(dict(kind=kind,observed_ms=time.time()*1000,**fields))
    async def statuses(label):
        result={}
        for node,process in d.processes.items():
            if process.poll() is not None:continue
            try:result[node]=await observer.call(node,dict(op="status"),timeout=.5)
            except (OSError,ConnectionError,TimeoutError,RPCRejected) as exc:
                event("status_unavailable",node=node,label=label,error=type(exc).__name__)
        snapshots.append(dict(label=label,observed_ms=time.time()*1000,
            statuses=result,pids={n:p.pid for n,p in d.processes.items()}))
        return result
    async def restart_after(node,at):
        await asyncio.sleep(max(0,(at-time.time()*1000)/1000));await d.start([node])
        accounting.sample(d.processes);event("primary_restarted",node=node,pid=d.processes[node].pid)
    try:
        await d.start();await asyncio.sleep(plan["warmup_ms"]/1000)
        initial_statuses=await statuses("before_workload")
        if len({d.processes[n].pid for n in d.nodes})!=4:raise ProtocolRejected("four independent processes required")
        start=time.time()*1000;cutoff=start+plan["maximum_follow_up_ms"]
        accounting.sample(d.processes,baseline=True)
        event("workload_started",administrative_cutoff_ms=cutoff)
        previous_issue=None
        for row in offered:
            if previous_issue is not None:
                await asyncio.sleep(max(0,(previous_issue+plan["minimum_interissue_ms"]-time.time()*1000)/1000))
            if time.time()*1000>=cutoff:break
            live=[n for n in d.nodes if d.processes[n].poll() is None]
            destination=d.nodes[2] if d.nodes[2] in live else live[0]
            if item["case"]=="current_primary_crash" and row["index"]==plan["fault_before_command_index"]:
                state=await observer.call(destination,dict(op="status"));target=state["leader"]
                await statuses("before_primary_crash");accounting.sample(d.processes)
                await d.stop_node(target,crash=True);event("current_primary_crashed",node=target)
                restart_task=asyncio.create_task(restart_after(target,time.time()*1000+plan["restart_delay_ms"]))
                live=[n for n in d.nodes if d.processes[n].poll() is None]
                destination=d.nodes[2] if d.nodes[2] in live else live[0]
            row["issued_ms"]=previous_issue=time.time()*1000
            row["observer"]=destination
            request_command=row["command"] if engine=="basic_hotstuff" else dict(type="APPLY",state=dict(last_command=row["command"]))
            try:
                result=await observer.call(destination,dict(op="submit",command=request_command),timeout=.5)
                row["admission"]=dict(success=True,result=result)
            except (OSError,ConnectionError,TimeoutError,RPCRejected) as exc:
                row["admission"]=dict(success=False,type=type(exc).__name__,message=str(exc))
            while time.time()*1000<cutoff:
                accounting.sample(d.processes)
                try:
                    history=await observer.call(destination,dict(op="history"),timeout=.35)
                    logical=normalized_commands(engine,history)
                    matched=next((c for c in logical if c["command_id"]==row["command"]["command_id"]),None)
                    if matched is not None:
                        if matched!=row["command"]:raise ProtocolRejected("observed command differs from offered exact payload")
                        observed_ms=time.time()*1000;row["observed_history"]=history
                        if observed_ms<=cutoff:row["first_poll_ms"]=observed_ms
                        else:row["late_poll_ms"]=observed_ms
                        break
                except (OSError,ConnectionError,TimeoutError,RPCRejected) as exc:
                    event("history_poll_failed",node=destination,error=type(exc).__name__)
                await asyncio.sleep(plan["observer_poll_interval_ms"]/1000)
            if row["first_poll_ms"] is None:break
        if restart_task is not None:
            remaining=(cutoff-time.time()*1000)/1000
            if remaining>0:
                try:await asyncio.wait_for(asyncio.shield(restart_task),timeout=remaining)
                except TimeoutError:pass
        accounting.sample(d.processes)
        completed_execution=True
    except Exception as exc:errors.append(dict(type=type(exc).__name__,message=str(exc)))
    finally:
        end=min(time.time()*1000,cutoff) if completed_execution else time.time()*1000
        accounting.sample(d.processes)
        final_statuses=await statuses("after_workload")
        if restart_task is not None and not restart_task.done():
            restart_task.cancel();await asyncio.gather(restart_task,return_exceptions=True)
        try:await d.close()
        except Exception as exc:
            errors.append(dict(type=type(exc).__name__,message="shutdown: "+str(exc)))
            for process in d.processes.values():
                if process.poll() is None:
                    process.kill()
                    try:await asyncio.to_thread(process.wait,5)
                    except Exception:pass
        all_processes_stopped=all(process.poll() is not None for process in d.processes.values())
        if not all_processes_stopped:
            errors.append(dict(type="RuntimeError",message="live process remains; archive forbidden"))
    audit=None
    try:audit=audit_pbft(directory,d.registry) if engine=="pbft_inspired" else audit_hotstuff(directory)
    except Exception as exc:errors.append(dict(type=type(exc).__name__,message="public evidence audit: "+str(exc)))
    # Audit every observed prefix independently of what the process reported.
    try:
        if engine=="basic_hotstuff":
            from .hotstuff_audit import PublicHotStuffVerifier
            for row in offered:
                if row["observed_history"] is not None:
                    verified=PublicHotStuffVerifier(d.configuration,d.registry).verify_decisions(row["observed_history"]["decisions"])
                    if verified["commands"]!=row["observed_history"]["commands"]:raise ProtocolRejected("HotStuff observed proof mismatch")
        else:
            for row in offered:
                if row["observed_history"] is not None:
                    adapter=Stage2Adapter(d.configuration,d.registry,{},ledger=False,parents={},admitted_nodes=d.nodes)
                    for cert in row["observed_history"]:adapter.apply_order(Certificate.from_dict(cert))
    except Exception as exc:errors.append(dict(type=type(exc).__name__,message="observed prefix audit: "+str(exc)))
    measurement=metrics(offered,start_ms=start,end_ms=max(end,start+.001),planned_count=len(offered),deadline_ms=plan["deadline_ms"])
    result=dict(schema=plan["schema"],item=item,engine=engine,trace_id=digest(dict(seed=item["seed"],case=item["case"],
        commands=workload(item["seed"],plan))),commands=offered,events=events,errors=errors,
        execution_completed=completed_execution and not errors,all_processes_stopped=all_processes_stopped,
        measurement=measurement,cpu=accounting.result(),
        status_snapshots=snapshots,initial_statuses=initial_statuses,final_statuses=final_statuses,
        management_rpc=dict(counters=dict(observer.counters),calls=observer.calls),
        replica_transport=transport_accounting(snapshots),audit=audit,
        public_registry=d.registry,replica_processes=4,active_members=4,observers=0,
        command_ordering_only=True,capacity_claim=False,bootstrap_inclusive_elapsed_ms=time.time()*1000-started,
        fairness=dict(same_ed25519=True,same_opaque_payloads=True,same_tcp_framing=True,
            same_host_ssd=True,same_membership=True,phase_counts_and_recovery_differ=True,
            pbft_extra_order_attestation=True,hotstuff_full_branch_transfer=True,
            pbft_self_delivery_local_hotstuff_self_delivery_tcp=True,
            protocol_vs_implementation_effects_not_separated=True),
        interpretation="paired development microbenchmark; closed-loop rate and first-poll bounds, not capacity or hierarchical service")
    (directory/"case.json").write_text(json.dumps(result,indent=2)+"\n")
    return result
