"""Measured/legacy policy contrast on one unchanged certified BFT engine.

Both modes use the same complete-path public monitor, persistent fair scheduler,
residence limits and genuine PREPARE/READY/ACTIVATE implementation. No private
key or direct epoch mutation is available to this controller.
"""
from __future__ import annotations

import argparse
import asyncio
from collections import Counter
from copy import deepcopy
import json
import math
from pathlib import Path
import signal
import sqlite3
import tempfile
import time
import shutil

from abobft.common import Certificate, Configuration, ProtocolRejected, canonical, digest
from abobft.stage2.tcp import RPCRejected
from abobft.stage4.controller import PublicEvidence
from abobft.stage4.monitor import PublicMonitor
from abobft.stage4.policy import choose_budget, accept_switch
from abobft.stage4 import selection as native
from abobft.stage5.controller import Stage5Controller
from .calibration import _verify_profile
from .measured_selection import measured_optimize, measured_acceptance, _prediction


def _audit_native_mechanisms(result,policy,observed_rows):
    """Check native genealogy, credited gains and live family centres.

    Pure mechanism rules are independent of whether paid scores use the
    original or measured forecast. No optimizer is invoked by this audit.
    """
    trace=result["evaluation_log"]
    credits=dict(scout=1.,family_donation=1.,tusk_refinement=1.,island_hop=1.)
    centres={}
    p=dict(native.DEFAULT_POLICY,**policy)
    def require(condition,message):
        if not condition:raise ProtocolRejected("native mechanism evidence: "+message)
    def equal(actual,expected,message):
        require(type(actual) in (int,float) and math.isfinite(actual) and actual>=0
            and math.isclose(actual,expected,rel_tol=1e-10,abs_tol=1e-8),message)
    for index,item in enumerate(trace):
        operator=item["operator"]
        parents=item["parent_call_ids"]
        members,leader=tuple(item["members"]),item["leader"]
        if operator=="family_donation":
            require(len(parents)==2 and parents[0]!=parents[1],"donation needs two distinct paid parents")
            recipient,donor=[trace[k] for k in parents]
            family,donor_family=item.get("family_id"),item.get("donor_family_id")
            require(type(family) is int and type(donor_family) is int and family>=0 and donor_family>=0
                and family!=donor_family,"donation family identities")
            require(recipient["family_id"]==family and donor["family_id"]==donor_family,
                "donation parents do not belong to declared families")
            require(item.get("donated_nodes")==sorted((set(members)&set(donor["members"]))-set(recipient["members"])),
                "donation does not match actual donor-exclusive genes")
        else:
            require(item.get("donated_nodes")==[],"non-donation recorded gene donation")
        if operator=="scout":require(parents==[],"independent scout references a parent")
        if operator in ("tusk_refinement","local_refinement"):
            require(len(parents)==1,"refinement needs one paid parent")
            parent=trace[parents[0]]
            expected=set(native._neighbors((tuple(parent["members"]),parent["leader"]),observed_rows,p["domain_cap"]))
            require((members,leader) in expected or not expected and (members,leader)==(tuple(parent["members"]),parent["leader"]),
                "refinement is outside the feasible one-change neighbourhood")
        if result["method"]!="babirusa":
            allowed={"retain":{"incumbent"},"greedy":{"incumbent","greedy_rank"},
                "local":{"incumbent","local_refinement"}}
            require(operator in allowed.get(result["method"],set()),"operator does not belong to declared native method")
            require("operator_credit_before" not in item,"non-Babirusa recorded family credit")
            continue
        family=item.get("family_id")
        if operator=="incumbent":
            require(index==0 and type(family) is int and family==0 and parents==[],"native incumbent family seed")
            centres[0]=0
            continue
        if operator=="family_seed":
            require(type(family) is int and family==len(centres) and family<min(p["family_count"],p["budget"])
                and parents==[] and index==family,"native initial family centre order")
            centres[family]=index
            continue
        require(operator in credits and type(family) is int and family in centres,
            "unrecognized family operator or family identity")
        centre=item.get("family_center_call_id")
        require(type(centre) is int and centre==centres[family] and trace[centre]["family_id"]==family,
            "operator does not use its current paid family centre")
        if operator=="family_donation":
            require(parents[0]==centre and parents[1]==centres.get(item["donor_family_id"]),
                "donation does not use current recipient/donor centres")
        elif operator!="scout":
            require(parents==[centre],"family refinement/relocation does not reference its current centre")
        improvement=max(0.,trace[centre]["score_ms"]-item["score_ms"])/max(1.,abs(trace[centre]["score_ms"]))
        equal(item.get("operator_credit_before"),credits[operator],"operator credit prior value")
        equal(item.get("normalized_parent_improvement"),improvement,"operator credit uses unpaid improvement")
        credits[operator]=.8*credits[operator]+improvement
        equal(item.get("operator_credit_after"),credits[operator],"operator credit update")
        require(item.get("adaptive_schedule") is p["adaptive_schedule"],"operator schedule setting differs")
        replaced=item["score_ms"]<trace[centre]["score_ms"] or operator=="island_hop"
        require(type(item.get("family_center_replaced")) is bool and item["family_center_replaced"] is replaced,
            "family-centre replacement flag differs from paid score/native relocation rule")
        if replaced:centres[family]=index
    if result["method"]=="babirusa" and trace:
        require(result.get("operator_credits")==credits,"final operator credits differ from paid improvements")


class PublicPathMonitor(PublicMonitor):
    """Fresh per-collection ledger views and selected ordinary status fields."""
    async def _probe(self,chain,node):
        result,elapsed,error=await self._request(node,{"op":self.probe_op})
        if isinstance(result,dict) and isinstance(result.get("status"),dict):
            result=result["status"]
        valid=(error is None and isinstance(result,dict) and result.get("chain")==chain
            and type(result.get("sequence")) is int and result["sequence"]>=0
            and type(result.get("epoch")) is int and result["epoch"]>=0
            and type(result.get("active")) is bool
            and isinstance(result.get("configuration"),str) and bool(result["configuration"])
            and isinstance(result.get("leader"),str) and bool(result["leader"]))
        if not valid and error is None:
            error="MalformedPublicStatus"
        self.outcomes[node].append(bool(valid))
        fields=("chain","epoch","sequence","configuration","leader","active","phase",
            "application_height","pending","prepared","view")
        status={key:result.get(key) for key in fields} if valid else None
        return dict(node=node,domain=str(self.domains.get(node,node)),available=bool(valid),
            rtt_ms=elapsed,failure_rate=1-sum(self.outcomes[node])/len(self.outcomes[node]),
            observations=len(self.outcomes[node]),error=error,status=status)

    async def _read_ledger(self,chain,observations):
        result=await super()._read_ledger(chain,observations)
        if result[0] is not None:
            self._collection_ledgers[chain]=deepcopy(result[0])
        return result

    async def collect(self,chain):
        # This is a temporary collection bag, never a retained ledger/fitness
        # cache. Each call uses a new reachable ledger response.
        self._collection_ledgers={}
        try:
            snapshot=await super().collect(chain)
            state=self._collection_ledgers.get(chain)
            snapshot["observed_operation_ids"]=None if state is None else sorted(state["operations"])
            snapshot["pending_exports"]={} if state is None else deepcopy(state["pending_exports"])
            snapshot["pending_export_count"]=len(snapshot["pending_exports"])
            snapshot["public_path_collection_scope"]="fresh single own-chain ledger; cross-tier reads are not atomic"
            snapshot["telemetry_source"]["current_view"]="ordinary probe status; advisory quorum-consistent observations only"
            snapshot["telemetry_source"]["observed_operation_ids"]="original IDs from the same own-chain ledger as pending_exports"
            return snapshot
        finally:
            self._collection_ledgers={}

    async def collect_path(self,histories,*,engine="pbft-inspired-ed25519",policy=None):
        policy=policy or {}
        snapshots={}
        certified={}
        for chain in sorted(histories):
            h=histories[chain]
            snapshot=await self.collect(chain)
            snapshot.update(active_configuration=h.active.to_dict(),active_members=list(h.active.members),
                verified_sequence=h.sequence,verified_head=h.log_head)
            snapshots[chain]=snapshot
            certified[chain]=dict(configuration=h.active.to_dict(),sequence=h.sequence,log_head=h.log_head)
        leaves=set(snapshots)-set(self.parents.values())
        if len(leaves)!=1:
            raise ProtocolRejected("measured controller requires one complete public branch")
        return dict(leaf_chain=next(iter(leaves)),snapshots=snapshots,parents=dict(self.parents),
            active_by_chain={c:h.active.to_dict() for c,h in histories.items()},
            certified_context_by_chain=certified,engine=engine,
            checkpoint_batch=policy.get("checkpoint_batch",16),block_operations=policy.get("block_operations",16),
            edges={f"{c}->{p}":dict(available=snapshots[c]["parent"]["available"])
                for c,p in self.parents.items()},
            observation_scope="public ordinary probe/ledger responses; certified roots supply configuration authority")


class MeasuredController(Stage5Controller):
    def __init__(self,config,db_path,*,rpc=None):
        effective=deepcopy(config)
        effective.setdefault("stage4",{}).update(max_decisions=128,
            minimum_residence_ms=10000,decision_interval_ms=2500)
        settings=effective.get("stage5b",{})
        self.policy_model=settings.get("policy_model")
        if self.policy_model not in ("legacy","measured"):
            raise ProtocolRejected("Stage 5b controller needs explicit legacy or measured policy")
        self.profile=deepcopy(settings.get("measured_profile"))
        _verify_profile(self.profile)
        if settings.get("profile_id",self.profile["profile_id"])!=self.profile["profile_id"]:
            raise ProtocolRejected("declared measured profile identity mismatch")
        self.engine=settings.get("engine","pbft-inspired-ed25519")
        if self.engine not in self.profile["engines"]:
            raise ProtocolRejected("measured controller profile lacks actual matching engine")
        duration=settings.get("max_runtime_seconds",120)
        if type(duration) not in (int,float) or not 0<duration<=3600:
            raise ProtocolRejected("invalid bounded controller duration")
        self.max_runtime_seconds=float(duration)
        self.started_monotonic=time.monotonic()
        super().__init__(effective,db_path,rpc=rpc)
        self.monitor=PublicPathMonitor(self.config,self.call)
        self.policy.setdefault("measured_estimator","measured_constant")
        with self.connection:
            self.connection.execute("CREATE TABLE IF NOT EXISTS stage5b_controller_metadata(key TEXT PRIMARY KEY,value TEXT)")
            meta=dict(effective_config=self.config,policy_model=self.policy_model,
                profile_id=self.profile["profile_id"],own_private_key_count=0,
                scope="same underlying Stage 4 engine; policy/objective contrast only")
            encoded=canonical(meta).decode()
            previous=self.connection.execute("SELECT value FROM stage5b_controller_metadata WHERE key='identity'").fetchone()
            if previous and previous[0]!=encoded:
                raise ProtocolRejected("measured controller restart identity differs")
            self.connection.execute("INSERT OR IGNORE INTO stage5b_controller_metadata VALUES('identity',?)",(encoded,))

    async def _decide_chain(self,chain,now):
        h=self.evidence.histories[chain]
        if h.machine.phase!="ACTIVE" or now-self.last_observation.get(chain,-1e30)<self.policy["decision_interval_ms"]:
            return
        last=self.connection.execute("SELECT MAX(updated_ms) FROM stage4_decisions WHERE chain=? AND status='activated'",(chain,)).fetchone()[0]
        with self.connection:
            self.connection.execute("INSERT OR IGNORE INTO stage4_residence VALUES(?,?)",(h.active.digest,now))
        observed=self.connection.execute("SELECT first_observed_ms FROM stage4_residence WHERE configuration=?",(h.active.digest,)).fetchone()[0]
        waiver=h.active.epoch==0 and self.policy.get("initial_genesis_residence_waiver",False) is True
        elapsed=1e12 if waiver else now-max(observed,last or observed)
        policy={**self.policy,"elapsed_since_activation_ms":elapsed,
            "residence_basis":"explicit initial genesis experiment waiver" if waiver else "persisted certified configuration"}
        path=await self.monitor.collect_path(self.evidence.histories,engine=self.engine,policy=policy)
        snapshot=path["snapshots"][chain]
        self.last_observation[chain]=now
        if elapsed<policy["minimum_residence_ms"]:
            return
        budget=choose_budget(snapshot,policy)
        policy.update(requested_search_budget=budget,budget=max(1,budget))
        method="retain" if budget==0 else self.method
        seed=int(self.policy.get("seed",2026110701))+1009*sum(h.sequence for h in self.evidence.histories.values())
        started,wall=time.process_time(),time.perf_counter()
        result=(measured_optimize(path,snapshot,h.active,policy,seed,method,self.profile)
            if self.policy_model=="measured" else native.optimize(snapshot,h.active,policy,seed,method))
        result["invocation_cpu_ms"]=1000*(time.process_time()-started)
        result["invocation_wall_ms"]=1000*(time.perf_counter()-wall)
        context=dict(chain=chain,configuration=h.active.digest,sequence=h.sequence,log_head=h.log_head,
            evidence_id=self.connection.execute("SELECT COALESCE(MAX(id),0) FROM stage4_evidence").fetchone()[0])
        result.update(certified_context=context,policy_model=self.policy_model,
            measured_profile_id=self.profile["profile_id"])
        acceptance=(measured_acceptance(path,snapshot,h.active,result,policy,self.profile)
            if self.policy_model=="measured" else accept_switch(snapshot,h.active,result,policy))
        self.phase_costs["search_cpu_ms"]+=result["invocation_cpu_ms"]
        created=time.time()*1000
        transition=digest(dict(controller=digest(self.config),chain=chain,active=h.active.digest,
            candidate=result["candidate"],decision_ms=created))
        status="planned" if acceptance["accept"] else "retained"
        policy.update(policy_model=self.policy_model,measured_profile_id=self.profile["profile_id"])
        # Full path and source identity are part of each immutable advisory
        # record, enabling public replay rather than trusting a summary flag.
        stored_snapshot={**snapshot,"complete_path":path}
        with self.connection:
            cursor=self.connection.execute("INSERT INTO stage4_decisions(chain,active,snapshot,policy,search,acceptance,transition_id,status,created_ms,updated_ms,last_error) VALUES(?,?,?,?,?,?,?,?,?,?,?)",
                (chain,canonical(h.active.to_dict()).decode(),canonical(stored_snapshot).decode(),canonical(policy).decode(),
                    canonical(result).decode(),canonical(acceptance).decode(),transition,status,created,created,""))
        identity=cursor.lastrowid
        self._event(identity,"selection_paid",dict(evaluations=result["evaluations"],
            cpu_ms=result["cpu_ms"],invocation_cpu_ms=result["invocation_cpu_ms"],
            model=self.policy_model,profile_id=self.profile["profile_id"],requested_budget=budget,
            model_calls=result.get("measured_forecast_accounting",result.get("native_forecast_accounting"))))
        if acceptance["accept"]:
            await self.resume_transition((identity,chain,canonical(h.active.to_dict()).decode(),
                canonical(result).decode(),transition,"planned",created))

    async def run(self):
        while not self.stop_event.is_set() and time.monotonic()-self.started_monotonic<self.max_runtime_seconds:
            try:
                await self.tick()
            except (OSError,ConnectionError,TimeoutError,RPCRejected,ProtocolRejected) as exc:
                self.errors.append(str(exc)[:512])
                self.errors=self.errors[-32:]
            await asyncio.sleep(self.policy.get("poll_seconds",.10))
        self.stop_event.set()


def audit_controller(directory,config=None):
    """Verify both model modes using only saved public histories and telemetry.

    Work on copied SQLite files, preserving stopped originals byte-for-byte.
    This validates recorded decisions; it is not a consensus or safety proof.
    """
    directory=Path(directory)
    if config is None:
        config=json.loads((directory/"public.config.json").read_text())
    dbpath=directory/"calibrated-controller.sqlite"
    if not dbpath.exists():
        raise ProtocolRejected("new controller audit requires calibrated-controller.sqlite")
    with tempfile.TemporaryDirectory(prefix="abobft-measured-audit-") as temporary:
        local=Path(temporary)/dbpath.name
        for suffix in ("","-wal","-shm"):
            source=Path(str(dbpath)+suffix)
            if source.exists():shutil.copyfile(source,Path(str(local)+suffix))
        connection=sqlite3.connect(local)
        metadata=json.loads(connection.execute("SELECT value FROM stage5b_controller_metadata WHERE key='identity'").fetchone()[0])
        effective=metadata["effective_config"]
        expected=deepcopy(config)
        expected.setdefault("stage4",{}).update(max_decisions=128,minimum_residence_ms=10000,decision_interval_ms=2500)
        if effective!=expected or metadata["own_private_key_count"]!=0:
            raise ProtocolRejected("controller effective configuration identity changed")
        identity=connection.execute("SELECT value FROM stage4_metadata WHERE key='configuration'").fetchone()
        if identity is None or identity[0]!=digest(effective):
            raise ProtocolRejected("controller public configuration hash mismatch")
        profile=effective["stage5b"]["measured_profile"]
        _verify_profile(profile)
        memory=sqlite3.connect(":memory:")
        evidence=PublicEvidence(effective,memory)
        records=connection.execute("SELECT id,chain,certificate FROM stage4_evidence ORDER BY id").fetchall()
        position=0
        decisions=paid=accepted=0
        for row in connection.execute("SELECT id,chain,active,snapshot,policy,search,acceptance,transition_id,status,created_ms FROM stage4_decisions ORDER BY id"):
            identity,chain,encoded_active,encoded_snapshot,encoded_policy,encoded_search,encoded_gate,transition,status,created=row
            active=Configuration.from_dict(json.loads(encoded_active))
            snapshot,policy,result,gate=map(json.loads,(encoded_snapshot,encoded_policy,encoded_search,encoded_gate))
            path=snapshot.pop("complete_path")
            if path["snapshots"].get(chain)!=snapshot:
                raise ProtocolRejected("target snapshot differs from saved complete path")
            context=result["certified_context"]
            while position<len(records) and records[position][0]<=context["evidence_id"]:
                _,proof_chain,encoded=records[position]
                evidence.install([dict(chain=proof_chain,certificate=json.loads(encoded))])
                position+=1
            for target,value in path["certified_context_by_chain"].items():
                h=evidence.histories[target]
                if (h.active.to_dict()!=value["configuration"] or h.sequence!=value["sequence"] or h.log_head!=value["log_head"]
                        or path["active_by_chain"][target]!=h.active.to_dict()):
                    raise ProtocolRejected("saved path is not bound to its certified public prefix")
            h=evidence.histories[chain]
            if active.digest!=h.active.digest or context["configuration"]!=active.digest or context["sequence"]!=h.sequence or context["log_head"]!=h.log_head:
                raise ProtocolRejected("selection context does not match verified active prefix")
            if result["measured_profile_id"]!=profile["profile_id"]:
                raise ProtocolRejected("decision changed measured profile")
            expected_budget=choose_budget(snapshot,policy)
            expected_method="retain" if expected_budget==0 else effective["stage4"].get("method","babirusa")
            expected_seed=int(policy.get("seed",2026110701))+1009*sum(h.sequence for h in evidence.histories.values())
            if (policy["requested_search_budget"]!=expected_budget or policy["budget"]!=max(1,expected_budget)
                    or result["method"]!=expected_method or result["seed"]!=expected_seed):
                raise ProtocolRejected("saved invocation budget, method or seed differs from common policy")
            rows,_=native._inputs(snapshot,active,policy)
            trace=result["evaluation_log"]
            if result["evaluations"]!=len(trace) or len(trace)>policy["budget"]:
                raise ProtocolRejected("paid count or budget mismatch")
            mode=policy["policy_model"]
            if mode!=metadata["policy_model"] or mode not in ("legacy","measured"):
                raise ProtocolRejected("decision changed declared policy model")
            if result["operator_counts"]!=dict(Counter(item["operator"] for item in trace)):
                raise ProtocolRejected("paid operator counts disagree with saved trace")
            accounting=result["native_forecast_accounting"]
            if (accounting["paid_candidate_calls"]!=len(trace)
                    or accounting["total_calls"]!=len(trace)+accounting["retention_assessments"]+accounting["report_assessments"]):
                raise ProtocolRejected("native objective call accounting mismatch")
            if mode=="measured":
                measured=result["measured_forecast_accounting"]
                if (measured["preflight_calls"]!=1 or measured["paid_candidate_calls"]!=len(trace)
                        or measured["native_objective_calls"]!=accounting["total_calls"]
                        or measured["total_predict_calls"]!=accounting["total_calls"]+1):
                    raise ProtocolRejected("measured objective call accounting mismatch")
            for index,item in enumerate(trace):
                members,leader=tuple(item["members"]),item["leader"]
                if item["call_id"]!=index or any(type(parent) is not int or not 0<=parent<index for parent in item["parent_call_ids"]):
                    raise ProtocolRejected("invalid paid ancestry")
                if not native._feasible(members,leader,rows,len(active.members),policy.get("domain_cap",1)):
                    raise ProtocolRejected("infeasible paid committee")
                value=(_prediction(path,snapshot,active,members,leader,policy,profile) if mode=="measured"
                    else native.forecast(snapshot,active,members,leader,policy,
                        switching=(members,leader)!=(active.members,active.leader)))
                if value!=item["forecast"] or value["score_ms"]!=item["score_ms"]:
                    raise ProtocolRejected("paid objective differs from pinned common model")
                if item["operator"]=="family_donation":
                    if len(item["parent_call_ids"])!=2 or item["parent_call_ids"][0]==item["parent_call_ids"][1]:
                        raise ProtocolRejected("family donation requires two distinct paid parents")
                    first,second=[trace[k] for k in item["parent_call_ids"]]
                    actual=sorted((set(members)&set(second["members"]))-set(first["members"]))
                    if item["donated_nodes"]!=actual or item["family_id"]==item["donor_family_id"]:
                        raise ProtocolRejected("family donation provenance mismatch")
                paid+=1
            if trace:
                selected_id=result.get("selected_call_id")
                if type(selected_id) is not int or not 0<=selected_id<len(trace):
                    raise ProtocolRejected("selected candidate lacks a valid paid call identity")
                selected=trace[selected_id]
                if (selected["score_ms"]!=min(item["score_ms"] for item in trace)
                        or result["selected_score"]!=selected["score_ms"]
                        or result["candidate"]["members"]!=selected["members"]
                        or result["candidate"]["leader"]!=selected["leader"]):
                    raise ProtocolRejected("selected result is not best paid choice")
            _audit_native_mechanisms(result,policy,rows)
            recomputed=(measured_acceptance(path,snapshot,active,result,policy,profile) if mode=="measured"
                else accept_switch(snapshot,active,result,policy))
            if gate!=recomputed:
                raise ProtocolRejected("saved switch decision differs from common gain rule")
            expected_transition=digest(dict(controller=digest(effective),chain=chain,active=active.digest,
                candidate=result["candidate"],decision_ms=created))
            if transition!=expected_transition or (not gate["accept"] and status!="retained"):
                raise ProtocolRejected("advisory transition identity/status differs from its recorded decision")
            if gate["accept"]:
                accepted+=1
                # Any later activation is checked against public resolution,
                # below, after installing the remaining genuine evidence.
            decisions+=1
        while position<len(records):
            _,chain,encoded=records[position]
            evidence.install([dict(chain=chain,certificate=json.loads(encoded))])
            position+=1
        resolved=0
        for chain,search,transition,status in connection.execute("SELECT chain,search,transition_id,status FROM stage4_decisions WHERE status IN ('activated','aborted')"):
            decision=evidence.histories[chain].machine.transition_history.get(transition)
            if decision is None or decision["candidate"]!=json.loads(search)["candidate"]:
                raise ProtocolRejected("controller resolution lacks actual certified transition")
            if (decision["status"]=="ACTIVATED")!=(status=="activated"):
                raise ProtocolRejected("controller activation disagrees with public certificate")
            resolved+=1
        connection.close();memory.close()
    return dict(completed=True,scope="public certified-prefix, paid-search and gain-rule audit; not consensus proof",
        policy_model=metadata["policy_model"],profile_id=profile["profile_id"],
        decisions=decisions,paid_objectives_recomputed=paid,accepted_decisions=accepted,
        certified_resolutions_checked=resolved,own_private_key_count=0)


def audit_measured_controller(directory):
    """Public root-harness entry point for a stopped whole service case."""
    directory=Path(directory)
    controller=directory/"controller" if (directory/"controller").is_dir() else directory
    return audit_controller(controller)


async def run_controller(config_path,db_path):
    controller=MeasuredController(json.loads(Path(config_path).read_text()),db_path)
    loop=asyncio.get_running_loop()
    for sig in (signal.SIGINT,signal.SIGTERM):
        loop.add_signal_handler(sig,controller.stop_event.set)
    try:
        print(json.dumps(dict(ready=True,role="stage5b_measured_policy_controller",
            policy_model=controller.policy_model,profile_id=controller.profile["profile_id"],private_key_count=0)),flush=True)
        await controller.run()
    finally:
        controller.close()


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config",required=True)
    parser.add_argument("--db",required=True)
    args=parser.parse_args()
    asyncio.run(run_controller(args.config,args.db))


if __name__=="__main__":main()
