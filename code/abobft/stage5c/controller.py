"""Zero-key cooperative search controller over unchanged certified handovers.

The new controller reduces avoidable observation/search work. It is not a new
agreement engine: old-committee PREPARE, incoming READY and certified
ACTIVATE/ABORT remain the inherited Stage 5 transition implementation.
"""
from __future__ import annotations

import argparse
import asyncio
from copy import deepcopy
import json
import math
from pathlib import Path
import shutil
import signal
import sqlite3
import tempfile
import time

from abobft.common import Configuration, ProtocolRejected, canonical, digest
from abobft.stage2.tcp import RPCRejected
from abobft.stage4.controller import PublicEvidence
from abobft.stage4.policy import choose_budget
from abobft.stage5.controller import Stage5Controller
from abobft.stage5b.adaptive_controller import PublicPathMonitor
from abobft.stage5b.calibration import _verify_profile
from .forecast import prepare_forecast
from .lifecycle import FROZEN_MEASURED_OBJECTIVE, invocation_guard
from .search import METHODS, audit_trace, feasible, optimize


def _require(condition, message):
    if not condition:
        raise ProtocolRejected("cooperative controller: " + message)


def _finite(value, name, minimum=0):
    _require(type(value) in (int,float) and math.isfinite(value) and value>=minimum,
        "invalid finite " + name)
    return float(value)


def _effective(config):
    value = json.loads(canonical(config))
    policy = value.setdefault("stage4", {})
    for key,default in dict(max_decisions=128, minimum_residence_ms=10000,
            decision_interval_ms=2500).items():
        policy.setdefault(key,default)
    return value


def _contexts(histories):
    return {chain:dict(configuration=h.active.to_dict(),sequence=h.sequence,log_head=h.log_head)
        for chain,h in sorted(histories.items())}


def _certified_work(histories, parents):
    """Current certified application debt; no RPC, future load or mutable cache."""
    leaves = set(histories)-set(parents.values())
    _require(len(leaves)==1, "one complete hierarchy branch required")
    path, cursor = [], next(iter(leaves))
    while cursor is not None:
        _require(cursor in histories and cursor not in path, "acyclic complete certified branch")
        path.append(cursor)
        cursor = parents.get(cursor)
    _require(set(path)==set(histories), "single complete certified branch")
    originals, exports = {}, {}
    for chain in path:
        state = histories[chain].machine.application_state
        operations, pending = state.get("operations"), state.get("pending_exports")
        _require(isinstance(operations,dict) and isinstance(pending,dict),
            "certified continuity application maps required")
        originals[chain] = sorted(operations)
        exports[chain] = len(pending)
    outstanding = sorted(set(originals[path[0]])-set(originals[path[-1]]))
    return dict(work_present=bool(outstanding or any(exports.values())),
        path=path,global_outstanding_ids=outstanding,
        original_ids_by_chain=originals,pending_export_count_by_chain=exports,
        pending_export_count=sum(exports.values()),
        scope="currently installed certified prefixes; absence is not a future-arrival prediction")


def _stamp_cpu(prediction, cpu_ms):
    """Stamp one already constructed zero-CPU report; no new objective call."""
    prediction["score_ms"] += cpu_ms
    prediction["sunk_cpu_ms"] = cpu_ms
    prediction["retain"]["score_ms"] += cpu_ms
    return prediction


def _acceptance(snapshot,active,result,policy,prediction,cpu_ms,profile_id):
    """Same measured gain rule and relative hysteresis as Stage 5b.

    The expensive prediction has already been made and timed. Terminal scalar
    CPU stamps and this small decision calculation do not request new forecasts.
    """
    base = dict(accept=False,reason="retained configuration selected",forecast_evaluations=0,
        observed_search_cpu_ms=cpu_ms,profile_id=profile_id,
        scope="advisory; certified epoch transition remains required")
    candidate = result.get("candidate")
    if candidate is None:
        return base
    candidate = Configuration.from_dict(candidate)
    if (candidate.chain!=active.chain or candidate.previous!=active.digest
            or candidate.epoch!=active.epoch+1 or len(candidate.members)!=len(active.members)):
        return dict(base,reason="candidate does not extend current fixed-security configuration")
    rows = {row["node"]:row for row in snapshot["nodes"]}
    if not feasible(candidate.members,candidate.leader,rows,len(active.members),policy.get("domain_cap",1)):
        return dict(base,reason="candidate violates admitted availability or domain capacity")
    if policy["elapsed_since_activation_ms"] < policy["minimum_residence_ms"]:
        return dict(base,reason="minimum residence not reached")
    _require(prediction is not None, "candidate acceptance lacks measured prediction")
    gate = dict(prediction["gain_gate"])
    required = max(policy.get("min_gain_ms",1),
        policy.get("min_relative_gain",.01)*prediction["retain"]["score_ms"])
    extra = max(0,required-policy.get("min_gain_ms",1))
    gate["required_transition_and_cpu_margin_ms"] += extra
    gate["accept"] = (gate["accept"] and gate["conservative_service_benefit_ms"]>
        gate["required_transition_and_cpu_margin_ms"])
    if not gate["accept"] and prediction["gain_gate"]["accept"]:
        gate["reason"] = "gain does not repay common relative hysteresis"
    return dict(base,accept=gate["accept"],reason=gate["reason"],forecast_evaluations=1,
        retained_cost=prediction["retain"]["score_ms"],candidate_cost=prediction["score_ms"],
        forecast_margin_ms=prediction["retain"]["score_ms"]-prediction["score_ms"],
        required_margin_ms=gate["required_transition_and_cpu_margin_ms"],
        measured_gain_gate=gate,measured_prediction=prediction)


class CooperativeController(Stage5Controller):
    def __init__(self,config,db_path,*,rpc=None):
        effective = _effective(config)
        settings = effective.get("stage5c",{})
        method = settings.get("method",effective["stage4"].get("method","babirusa"))
        _require(method in METHODS, "unknown cooperative selector")
        self.guard_mode = settings.get("guard_mode","structural")
        _require(self.guard_mode in ("structural","prepared_only"), "unknown invocation guard mode")
        self.profile = deepcopy(settings.get("measured_profile"))
        _verify_profile(self.profile)
        _require(settings.get("profile_id",self.profile["profile_id"])==self.profile["profile_id"],
            "profile identity differs from frozen contents")
        self.engine = settings.get("engine","pbft-inspired-ed25519")
        _require(self.engine in self.profile["engines"], "profile lacks matching actual engine")
        self.max_runtime_seconds = _finite(settings.get("max_runtime_seconds",120),"duration",.001)
        _require(self.max_runtime_seconds<=3600, "bounded controller duration exceeds one hour")
        self.started_monotonic = time.monotonic()
        super().__init__(effective,db_path,rpc=rpc)
        self.method = method
        self.monitor = PublicPathMonitor(self.config,self.call)
        self.policy.setdefault("measured_estimator","measured_constant")
        _require(self.policy["measured_estimator"] in ("measured_constant","queue"),"unknown measured estimator")
        for key,default in (("minimum_residence_ms",10000),("decision_interval_ms",2500),
                ("min_gain_ms",1),("min_relative_gain",.01)):
            value = _finite(self.policy.get(key,default),key)
            if key=="min_relative_gain":
                _require(value<=1,"relative hysteresis exceeds one")
        _finite(self.policy.get("horizon_ms",5000),"horizon",1)
        _require(type(self.policy.get("domain_cap",1)) is int and self.policy.get("domain_cap",1)>=1,
            "positive integer domain capacity required")
        self._cycle_path = None
        self._cycle_signature = None
        self._cycle_identity = None
        with self.connection:
            self.connection.execute("CREATE TABLE IF NOT EXISTS stage5c_metadata(key TEXT PRIMARY KEY,value TEXT)")
            self.connection.execute("CREATE TABLE IF NOT EXISTS stage5c_paths "
                "(id INTEGER PRIMARY KEY,cycle_id INTEGER,evidence_id INTEGER,contexts TEXT,path TEXT,created_ms REAL)")
            self.connection.execute("CREATE TABLE IF NOT EXISTS stage5c_observations "
                "(id INTEGER PRIMARY KEY,cycle_id INTEGER,chain TEXT,kind TEXT,evidence_id INTEGER,contexts TEXT,payload TEXT,created_ms REAL)")
            self.connection.execute("CREATE TABLE IF NOT EXISTS stage5c_cycles "
                "(id INTEGER PRIMARY KEY,started_ms REAL,finished_ms REAL)")
            metadata = dict(effective_config=self.config,method=self.method,guard_mode=self.guard_mode,
                profile_id=self.profile["profile_id"],own_private_key_count=0,
                objective_model=FROZEN_MEASURED_OBJECTIVE,
                scope="new cooperative selector/controller; inherited certified BFT handovers")
            encoded = canonical(metadata).decode()
            previous = self.connection.execute("SELECT value FROM stage5c_metadata WHERE key='identity'").fetchone()
            _require(previous is None or previous[0]==encoded, "restart identity differs")
            self.connection.execute("INSERT OR IGNORE INTO stage5c_metadata VALUES('identity',?)",(encoded,))

    def _evidence_id(self):
        return self.connection.execute("SELECT COALESCE(MAX(id),0) FROM stage4_evidence").fetchone()[0]

    def _observe(self,chain,kind,payload):
        with self.connection:
            cursor = self.connection.execute("INSERT INTO stage5c_observations "
                "(cycle_id,chain,kind,evidence_id,contexts,payload,created_ms) VALUES(?,?,?,?,?,?,?)",
                (self._cycle_identity,chain,kind,self._evidence_id(),canonical(_contexts(self.evidence.histories)).decode(),
                    canonical(payload).decode(),time.time()*1000))
        return cursor.lastrowid

    async def _fresh_path(self,policy):
        signature = canonical(_contexts(self.evidence.histories))
        if self._cycle_identity is None or self._cycle_path is None or self._cycle_signature!=signature:
            cpu_started = time.process_time()
            path = await self.monitor.collect_path(self.evidence.histories,engine=self.engine,policy=policy)
            self.phase_costs["monitor_cpu_ms"] += 1000*(time.process_time()-cpu_started)
            # An inline refresh/configuration change invalidates the temporary
            # collection. Never combine observations with a different prefix.
            _require(canonical(_contexts(self.evidence.histories))==signature,
                "certified context changed during public path collection")
            with self.connection:
                cursor = self.connection.execute("INSERT INTO stage5c_paths "
                    "(cycle_id,evidence_id,contexts,path,created_ms) VALUES(?,?,?,?,?)",
                    (self._cycle_identity,self._evidence_id(),signature.decode(),canonical(path).decode(),time.time()*1000))
            if self._cycle_identity is not None:
                self._cycle_path = (path,cursor.lastrowid)
                self._cycle_signature = signature
            return path,cursor.lastrowid
        return self._cycle_path

    async def _tick(self):
        _require(self._cycle_identity is None, "nested decision cycle")
        with self.connection:
            cursor = self.connection.execute("INSERT INTO stage5c_cycles(started_ms,finished_ms) VALUES(?,NULL)",
                (time.time()*1000,))
        self._cycle_identity = cursor.lastrowid
        try:
            return await super()._tick()
        finally:
            with self.connection:
                self.connection.execute("UPDATE stage5c_cycles SET finished_ms=? WHERE id=?",
                    (time.time()*1000,self._cycle_identity))
            # This is a shared observation from this cycle, never a cross-cycle
            # cache of an application ledger, candidate, or objective value.
            self._cycle_identity = self._cycle_path = self._cycle_signature = None

    async def _decide_chain(self,chain,now):
        h = self.evidence.histories[chain]
        if (h.machine.phase!="ACTIVE" or
                now-self.last_observation.get(chain,-1e30)<self.policy["decision_interval_ms"]):
            return
        last = self.connection.execute("SELECT MAX(updated_ms) FROM stage4_decisions "
            "WHERE chain=? AND status='activated'",(chain,)).fetchone()[0]
        with self.connection:
            self.connection.execute("INSERT OR IGNORE INTO stage4_residence VALUES(?,?)",(h.active.digest,now))
        observed = self.connection.execute("SELECT first_observed_ms FROM stage4_residence WHERE configuration=?",
            (h.active.digest,)).fetchone()[0]
        waiver = h.active.epoch==0 and self.policy.get("initial_genesis_residence_waiver",False) is True
        elapsed = 1e12 if waiver else now-max(observed,last or observed)
        policy = dict(self.policy,elapsed_since_activation_ms=elapsed,
            residence_basis="explicit initial genesis experiment waiver" if waiver else "persisted certified configuration")
        self.last_observation[chain] = now
        common = dict(now_ms=now,policy=policy,guard_mode=self.guard_mode)
        if elapsed<policy["minimum_residence_ms"]:
            self._observe(chain,"residence_wait",common)
            return
        work = _certified_work(self.evidence.histories,self.config["parents"])
        common["certified_work"] = work
        if not work["work_present"]:
            self._observe(chain,"certified_no_work",common)
            return
        path,path_id = await self._fresh_path(policy)
        snapshot = path["snapshots"][chain]
        model_name = FROZEN_MEASURED_OBJECTIVE if self.guard_mode=="structural" else "prepared_only_assessment"
        guard = invocation_guard(path,h.active,objective_model=model_name)
        common.update(path_id=path_id,guard=guard)
        if not guard["invoke"]:
            self._observe(chain,"guard_declined",common)
            return
        budget = choose_budget(snapshot,policy)
        policy.update(requested_search_budget=budget,budget=budget)
        if budget==0:
            self._observe(chain,"budget_zero",common)
            return
        seed = int(self.policy.get("seed",2026110701))+1009*sum(x.sequence for x in self.evidence.histories.values())
        started,wall = time.process_time(),time.perf_counter()
        prepare_started = time.process_time()
        model = prepare_forecast(path,h.active,self.profile,estimator=policy["measured_estimator"],
            horizon_ms=policy.get("horizon_ms",5000),min_gain_ms=policy.get("min_gain_ms",1))
        preparation_cpu_ms = 1000*(time.process_time()-prepare_started)
        preflight = model.predict(h.active.members,h.active.leader)
        if not preflight["available"] or not preflight["supported"] or (
                preflight["workload"]["unique_global_outstanding_count"]==0 and
                preflight["receipt_operational_cost_ms"]==0):
            cpu = 1000*(time.process_time()-started)
            self.phase_costs["search_cpu_ms"] += cpu
            common.update(preflight=preflight,preparation_cpu_ms=preparation_cpu_ms,
                invocation_cpu_ms=cpu,invocation_wall_ms=1000*(time.perf_counter()-wall),paid_calls=0)
            self._observe(chain,"preflight_declined",common)
            return
        result = optimize(model.score,snapshot["nodes"],h.active,budget=budget,seed=seed,
            method=self.method,domain_cap=policy.get("domain_cap",1),
            family_count=policy.get("family_count",3),cpu_limit_ms=policy.get("search_cpu_limit_ms"))
        selected = (None if result["selected"] is None else
            model.predict(tuple(result["members"]),result["leader"]))
        acceptance_prediction = (None if result["candidate"] is None else
            model.predict(tuple(result["candidate"]["members"]),result["candidate"]["leader"]))
        cpu = 1000*(time.process_time()-started)
        context = dict(chain=chain,configuration=h.active.digest,sequence=h.sequence,log_head=h.log_head,
            evidence_id=self._evidence_id())
        result.update(native_search_cpu_ms=result["cpu_ms"],cpu_ms=cpu,invocation_cpu_ms=cpu,
            invocation_wall_ms=1000*(time.perf_counter()-wall),preparation_cpu_ms=preparation_cpu_ms,
            forecast=None if selected is None else _stamp_cpu(selected,cpu),baseline_score=preflight["score_ms"],
            certified_context=context,profile_id=self.profile["profile_id"],model=FROZEN_MEASURED_OBJECTIVE,
            forecast_accounting=dict(preparations=1,preflight_full_calls=1,
                paid_scalar_calls=result["evaluations"],selected_full_calls=int(selected is not None),
                acceptance_full_calls=int(acceptance_prediction is not None)),
            final_accounting="inclusive preparation/search/full-reconstruction CPU once; terminal scalar stamps/JSON persistence excluded")
        if acceptance_prediction is not None:
            _stamp_cpu(acceptance_prediction,cpu)
        acceptance = _acceptance(snapshot,h.active,result,policy,acceptance_prediction,cpu,self.profile["profile_id"])
        self.phase_costs["search_cpu_ms"] += cpu
        common.update(preparation_cpu_ms=preparation_cpu_ms,invocation_cpu_ms=cpu,paid_calls=result["evaluations"])
        observation_id = self._observe(chain,"search_completed",common)
        result["observation_id"] = observation_id
        created = time.time()*1000
        transition = digest(dict(controller=digest(self.config),chain=chain,active=h.active.digest,
            candidate=result["candidate"],decision_ms=created))
        status = "planned" if acceptance["accept"] else "retained"
        with self.connection:
            cursor = self.connection.execute("INSERT INTO stage4_decisions "
                "(chain,active,snapshot,policy,search,acceptance,transition_id,status,created_ms,updated_ms,last_error) "
                "VALUES(?,?,?,?,?,?,?,?,?,?,?)",(chain,canonical(h.active.to_dict()).decode(),
                    canonical(dict(snapshot,complete_path=path)).decode(),canonical(policy).decode(),
                    canonical(result).decode(),canonical(acceptance).decode(),transition,status,created,created,""))
        identity = cursor.lastrowid
        self._event(identity,"selection_paid",dict(evaluations=result["evaluations"],cpu_ms=cpu,
            requested_budget=budget,model=FROZEN_MEASURED_OBJECTIVE,method=self.method,
            profile_id=self.profile["profile_id"],observation_id=observation_id))
        if acceptance["accept"]:
            await self.resume_transition((identity,chain,canonical(h.active.to_dict()).decode(),
                canonical(result).decode(),transition,"planned",created))

    async def run(self):
        while not self.stop_event.is_set() and time.monotonic()-self.started_monotonic<self.max_runtime_seconds:
            try:
                await self.tick()
            except (OSError,ConnectionError,TimeoutError,RPCRejected,ProtocolRejected) as exc:
                self.errors.append(str(exc)[:512])
                self.errors = self.errors[-32:]
            await asyncio.sleep(self.policy.get("poll_seconds",.10))
        self.stop_event.set()


def audit_controller(case_root):
    """Public-prefix, paid-family-trace and unchanged-gate replay on a DB copy."""
    root = Path(case_root)
    directory = root/"controller" if (root/"controller").is_dir() else root
    config = json.loads((directory/"public.config.json").read_text())
    db_path = directory/"cooperative-controller.sqlite"
    _require(db_path.exists(), "cooperative-controller.sqlite missing")
    with tempfile.TemporaryDirectory(prefix="abobft-cooperative-audit-") as temporary:
        local = Path(temporary)/db_path.name
        for suffix in ("","-wal","-shm"):
            source = Path(str(db_path)+suffix)
            if source.exists():
                shutil.copyfile(source,Path(str(local)+suffix))
        db = sqlite3.connect(local)
        metadata = json.loads(db.execute("SELECT value FROM stage5c_metadata WHERE key='identity'").fetchone()[0])
        effective = _effective(config)
        _require(metadata["effective_config"]==effective and metadata["own_private_key_count"]==0,
            "effective configuration identity/private-key assertion differs")
        _require(db.execute("SELECT value FROM stage4_metadata WHERE key='configuration'").fetchone()[0]==digest(effective),
            "base controller configuration digest differs")
        settings = effective["stage5c"]
        profile = settings["measured_profile"]
        _verify_profile(profile)
        _require(metadata["profile_id"]==profile["profile_id"] and metadata["method"]==settings.get("method",effective["stage4"].get("method","babirusa"))
            and metadata["guard_mode"]==settings.get("guard_mode","structural")
            and metadata["objective_model"]==FROZEN_MEASURED_OBJECTIVE, "declared method/model differs")
        memory = sqlite3.connect(":memory:")
        evidence = PublicEvidence(effective,memory)
        records = db.execute("SELECT id,chain,certificate FROM stage4_evidence ORDER BY id").fetchall()
        position = 0
        def replay_to(evidence_id):
            nonlocal position
            _require(type(evidence_id) is int and 0<=evidence_id<=(records[-1][0] if records else 0),
                "observation evidence cursor invalid")
            while position<len(records) and records[position][0]<=evidence_id:
                _,chain,encoded = records[position]
                evidence.install([dict(chain=chain,certificate=json.loads(encoded))])
                position += 1
            _require(position==0 or records[position-1][0]<=evidence_id,"observation evidence cursor moved backwards")
        cycles = {}
        for cycle_id,started,finished in db.execute("SELECT id,started_ms,finished_ms FROM stage5c_cycles"):
            started = _finite(started,"cycle start")
            finished = _finite(finished,"completed cycle finish")
            _require(finished>=started,"cycle finished before it started")
            cycles[cycle_id] = (started,finished)
        def cycle_time(cycle_id,created,label):
            stamp = _finite(created,label+" creation")
            if cycle_id is not None:
                _require(cycle_id in cycles,"unknown "+label+" cycle")
                started,finished = cycles[cycle_id]
                _require(started<=stamp<=finished,label+" lies outside its completed decision cycle")
            return stamp
        paths = {}
        for path_id,cycle_id,cursor,context,encoded,created in db.execute(
                "SELECT id,cycle_id,evidence_id,contexts,path,created_ms FROM stage5c_paths"):
            stamp = cycle_time(cycle_id,created,"public path")
            paths[path_id] = (cycle_id,cursor,context,encoded,stamp)
        null_cycle_path_references = set()
        decisions = {}
        for row in db.execute("SELECT id,chain,active,snapshot,policy,search,acceptance,transition_id,status,created_ms FROM stage4_decisions ORDER BY id"):
            result = json.loads(row[5])
            _require(result["observation_id"] not in decisions,"two decisions share one observed invocation")
            decisions[result["observation_id"]] = row
        observations = paid = accepted = skipped = 0
        seen_decisions = set()
        for obs_id,cycle_id,chain,kind,evidence_id,encoded_context,encoded_payload,created_ms in db.execute(
                "SELECT id,cycle_id,chain,kind,evidence_id,contexts,payload,created_ms FROM stage5c_observations ORDER BY id"):
            observation_created = cycle_time(cycle_id,created_ms,"observation")
            replay_to(evidence_id)
            payload = json.loads(encoded_payload)
            _require(json.loads(encoded_context)==_contexts(evidence.histories),"observation not bound to certified prefixes")
            h = evidence.histories[chain]
            policy = payload["policy"]
            waiver = h.active.epoch==0 and effective["stage4"].get("initial_genesis_residence_waiver",False) is True
            first = db.execute("SELECT first_observed_ms FROM stage4_residence WHERE configuration=?",(h.active.digest,)).fetchone()
            _require(first is not None,"observed configuration lacks persisted residence")
            last = db.execute("SELECT MAX(updated_ms) FROM stage4_decisions WHERE chain=? AND status='activated' AND updated_ms<=?",
                (chain,payload["now_ms"])).fetchone()[0]
            elapsed = 1e12 if waiver else payload["now_ms"]-max(first[0],last or first[0])
            expected_policy = dict(effective["stage4"],measured_estimator=effective["stage4"].get("measured_estimator","measured_constant"),
                elapsed_since_activation_ms=elapsed,residence_basis="explicit initial genesis experiment waiver" if waiver else "persisted certified configuration")
            if "requested_search_budget" in policy:
                expected_policy.update(requested_search_budget=policy["requested_search_budget"],budget=policy["budget"])
            _require(policy==expected_policy,"observed common policy/residence differs")
            _require(payload["guard_mode"]==metadata["guard_mode"],"observed guard mode differs")
            observations += 1
            if kind=="residence_wait":
                _require(elapsed<policy["minimum_residence_ms"] and obs_id not in decisions,"invalid pre-network residence skip")
                skipped += 1
                continue
            work = _certified_work(evidence.histories,effective["parents"])
            _require(payload["certified_work"]==work,"certified cheap work context changed")
            if kind=="certified_no_work":
                _require(not work["work_present"] and obs_id not in decisions,"invalid certified no-work skip")
                skipped += 1
                continue
            _require(work["work_present"],"network assessment lacks currently certified work")
            path_cycle,path_evidence,path_context,encoded_path,path_created = paths[payload["path_id"]]
            _require(path_cycle==cycle_id and path_created<=observation_created,
                "public path was borrowed across cycles or created after its observation")
            if cycle_id is None:
                # Direct unit/integration calls to _decide_chain do not enter
                # the scheduler. Each such call nevertheless collects its own
                # path; unlike a real cycle it may not share a NULL-cycle row.
                _require(payload["path_id"] not in null_cycle_path_references,
                    "direct assessment reused another NULL-cycle public path")
                null_cycle_path_references.add(payload["path_id"])
            path = json.loads(encoded_path)
            _require(path_evidence==evidence_id and json.loads(path_context)==_contexts(evidence.histories)
                and path["certified_context_by_chain"]==_contexts(evidence.histories),"fresh path certified context differs")
            _require(path["engine"]==settings.get("engine","pbft-inspired-ed25519")
                and path["parents"]==effective["parents"],"path protocol engine/hierarchy differs")
            _require(path["active_by_chain"]=={c:x.active.to_dict() for c,x in evidence.histories.items()},
                "path active configurations differ from certified roots")
            guard_model = FROZEN_MEASURED_OBJECTIVE if metadata["guard_mode"]=="structural" else "prepared_only_assessment"
            guard = invocation_guard(path,h.active,objective_model=guard_model)
            _require(payload["guard"]==guard,"saved invocation guard changed")
            if kind=="guard_declined":
                _require(not guard["invoke"] and obs_id not in decisions,"invalid structural/coverage skip")
                skipped += 1
                continue
            _require(guard["invoke"],"declined guard was bypassed")
            snapshot = path["snapshots"][chain]
            budget = choose_budget(snapshot,policy)
            _require(policy["budget"]==budget and policy["requested_search_budget"]==budget,"shared chosen budget differs")
            if kind=="budget_zero":
                _require(budget==0 and obs_id not in decisions,"invalid zero-budget skip")
                skipped += 1
                continue
            _require(budget>0,"paid assessment has zero budget")
            model = prepare_forecast(path,h.active,profile,estimator=policy["measured_estimator"],
                horizon_ms=policy.get("horizon_ms",5000),min_gain_ms=policy.get("min_gain_ms",1))
            preflight = model.predict(h.active.members,h.active.leader)
            preflight_supported = preflight["supported"] and preflight["available"] and (
                preflight["workload"]["unique_global_outstanding_count"]>0 or preflight["receipt_operational_cost_ms"]>0)
            if kind=="preflight_declined":
                _require(not preflight_supported and payload["preflight"]==preflight and payload["paid_calls"]==0
                    and obs_id not in decisions,"invalid measured-coverage skip")
                _finite(payload["invocation_cpu_ms"],"preflight CPU")
                skipped += 1
                continue
            _require(kind=="search_completed" and preflight_supported and obs_id in decisions,"unrecognized/missing paid invocation")
            row = decisions[obs_id]
            identity,decision_chain,active_json,snapshot_json,policy_json,search_json,gate_json,transition,status,created = row
            active = Configuration.from_dict(json.loads(active_json))
            result,gate = json.loads(search_json),json.loads(gate_json)
            _require(decision_chain==chain and active==h.active and json.loads(snapshot_json)==dict(snapshot,complete_path=path)
                and json.loads(policy_json)==policy,"saved decision context differs")
            expected_context = dict(chain=chain,configuration=active.digest,sequence=h.sequence,log_head=h.log_head,evidence_id=evidence_id)
            seed = int(policy.get("seed",2026110701))+1009*sum(x.sequence for x in evidence.histories.values())
            _require(result["certified_context"]==expected_context and result["seed"]==seed
                and result["method"]==metadata["method"] and result["budget"]==budget
                and result["profile_id"]==profile["profile_id"] and result["model"]==FROZEN_MEASURED_OBJECTIVE,
                "paid search method/budget/seed/model differs")
            audit_trace(result,snapshot["nodes"],active,domain_cap=policy.get("domain_cap",1))
            for item in result["evaluation_log"]:
                value = model.score(tuple(item["members"]),item["leader"])
                _require(item["objective_ok"] and item["score"]==value,"paid scalar differs from prepared model")
                paid += 1
            cpu = _finite(result["invocation_cpu_ms"],"inclusive selection CPU")
            _require(result["cpu_ms"]==cpu and payload["invocation_cpu_ms"]==cpu
                and payload["paid_calls"]==result["evaluations"],"CPU/paid-call accounting differs")
            preparation = _finite(result["preparation_cpu_ms"],"model preparation CPU")
            native_cpu = _finite(result["native_search_cpu_ms"],"native search CPU")
            objective_cpu = _finite(result["objective_cpu_ms"],"paid objective CPU")
            _require(payload["preparation_cpu_ms"]==preparation and cpu>=preparation+native_cpu
                and native_cpu>=objective_cpu and math.isclose(objective_cpu,
                    sum(_finite(item["objective_cpu_ms"],"individual objective CPU")
                        for item in result["evaluation_log"]),rel_tol=1e-9,abs_tol=1e-7),
                "component CPU exceeds inclusive scope or paid timing sum differs")
            selected = (None if result["selected"] is None else
                _stamp_cpu(model.predict(tuple(result["members"]),result["leader"]),cpu))
            candidate_prediction = (None if result["candidate"] is None else
                _stamp_cpu(model.predict(tuple(result["candidate"]["members"]),result["candidate"]["leader"]),cpu))
            _require(result["forecast"]==selected and result["baseline_score"]==preflight["score_ms"],
                "selected full reconstruction differs")
            _require(result["forecast_accounting"]==dict(preparations=1,preflight_full_calls=1,
                paid_scalar_calls=result["evaluations"],selected_full_calls=int(selected is not None),
                acceptance_full_calls=int(candidate_prediction is not None)),"forecast call accounting differs")
            recomputed = _acceptance(snapshot,active,result,policy,candidate_prediction,cpu,profile["profile_id"])
            _require(gate==recomputed,"saved acceptance differs from unchanged measured gain rule")
            valid_status = (status in {"planned","preparing","activating","aborting","activated","aborted","superseded"}
                if gate["accept"] else status=="retained")
            _require(transition==digest(dict(controller=digest(effective),chain=chain,active=active.digest,
                candidate=result["candidate"],decision_ms=created)) and valid_status,
                "advisory identity/status changed")
            accepted += int(gate["accept"])
            seen_decisions.add(obs_id)
        _require(seen_decisions==set(decisions),"decision lacks its observed paid invocation")
        while position<len(records):
            _,chain,encoded = records[position]
            evidence.install([dict(chain=chain,certificate=json.loads(encoded))])
            position += 1
        resolved = 0
        for chain,encoded_search,transition,status in db.execute("SELECT chain,search,transition_id,status "
                "FROM stage4_decisions WHERE status IN ('activated','aborted')"):
            resolution = evidence.histories[chain].machine.transition_history.get(transition)
            _require(resolution is not None and resolution["candidate"]==json.loads(encoded_search)["candidate"]
                and (resolution["status"]=="ACTIVATED")== (status=="activated"),
                "resolution lacks matching old-PREPARE/incoming-READY/certified authorization")
            resolved += 1
        db.close()
        memory.close()
    return dict(completed=True,scope="public prefix, invocation guard, fresh paid objective/family ancestry and certified-resolution audit; not consensus proof",
        method=metadata["method"],guard_mode=metadata["guard_mode"],profile_id=profile["profile_id"],
        observations=observations,skipped_assessments=skipped,decisions=len(decisions),
        paid_objectives_recomputed=paid,accepted_decisions=accepted,certified_resolutions_checked=resolved,
        own_private_key_count=0)


async def run_controller(config_path,db_path):
    controller = CooperativeController(json.loads(Path(config_path).read_text()),db_path)
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT,signal.SIGTERM):
        loop.add_signal_handler(sig,controller.stop_event.set)
    try:
        print(json.dumps(dict(ready=True,role="stage5c_cooperative_controller",method=controller.method,
            guard_mode=controller.guard_mode,profile_id=controller.profile["profile_id"],private_key_count=0)),flush=True)
        await controller.run()
    finally:
        controller.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config",required=True)
    parser.add_argument("--db",required=True)
    args = parser.parse_args()
    asyncio.run(run_controller(args.config,args.db))


if __name__=="__main__":
    main()
