"""Controller lifecycle and public replay; fixture signatures assume agreement."""
import asyncio
from copy import deepcopy
import json
from pathlib import Path
import sqlite3
import time

import pytest

from abobft.common import ProtocolRejected
from abobft.harness import FixtureHierarchy
from abobft.keys import KeyOwner
from abobft.stage5.controller import Stage5Controller
from abobft.stage5b.calibration import COMPONENTS,fit
from abobft.stage5c.controller import CooperativeController,audit_controller
from abobft.stage5c.search import METHODS
from abobft.stage5c.lifecycle import invocation_guard


def profile():
    rows = [dict(trace_id=f"unit-{i}",chain="local-0",component=component,
        duration_ms=4000+i if component=="view_recovery" else
            5 if component in ("prepare_order","ready_phase","activate_order") else 100+i,
        state_bytes=1000000,observed_at=1000+i,engine="pbft-inspired-ed25519",
        scope="monotonic_duration",observation_id=f"{component}-{i}",context={})
        for component in COMPONENTS for i in range(3)]
    return fit(rows,[f"unit-{i}" for i in range(3)])


def controller_fixture(tmp_path,*,method="babirusa",guard_mode="structural",work=True,
        waiver=True,settings=None):
    fixture = FixtureHierarchy(seed=2026111401)
    directory = tmp_path/"controller"
    directory.mkdir(parents=True)
    config = dict(registry=fixture.registry,
        genesis_by_chain={c:g.to_dict() for c,g in fixture.genesis.items()},
        initial_states={c:h.machine.application_state for c,h in fixture.histories.items()},
        parents=fixture.parents,
        addresses_by_chain={c:{n:["127.0.0.1",0] for n in nodes} for c,nodes in fixture.nodes.items()},
        global_addresses={n:["127.0.0.1",0] for nodes in fixture.nodes.values() for n in nodes},
        domains={n:i%4 for nodes in fixture.nodes.values() for i,n in enumerate(nodes)},
        stage4=dict(method=method if method in ("babirusa","greedy","local","retain") else "babirusa",
            seed=2026111401,fixed_budget=40,decision_interval_ms=0,minimum_residence_ms=10000,
            initial_genesis_residence_waiver=waiver,horizon_ms=20000,min_gain_ms=1,
            min_relative_gain=.01,**(settings or {})),
        stage5c=dict(method=method,guard_mode=guard_mode,measured_profile=profile(),
            engine="pbft-inspired-ed25519",max_runtime_seconds=60))
    async def rpc(node,request):
        chain = node.split("/")[0]
        h = fixture.histories[chain]
        if request["op"]=="ledger":
            return fixture.ledger(chain).snapshot()
        if request["op"]=="evidence":
            after = request.get("after",0)
            records = [dict(chain=chain,certificate=row["certificate"])
                for row in fixture.orders if row["chain"]==chain][after:after+16]
            total = sum(row["chain"]==chain for row in fixture.orders)
            return dict(records=records,cursor=after+len(records),total=total)
        if request["op"] in ("probe","status"):
            return dict(node=node,chain=chain,sequence=h.sequence,epoch=h.active.epoch,
                configuration=h.active.digest,active=node in h.active.members,
                leader=h.active.leader,view=3,phase=h.machine.phase,
                application_height=h.application_height,pending=False,prepared=False)
        raise AssertionError("fixture controller cannot directly order a transition")
    (directory/"public.config.json").write_text(json.dumps(config))
    controller = CooperativeController(config,directory/"cooperative-controller.sqlite",rpc=rpc)
    if work:
        owner = KeyOwner(100,"local-0",0)
        certificate = fixture.append_operations("local-0",[owner.operation("unit-register",1000,"register")])
        controller.evidence.install([dict(chain="local-0",certificate=certificate.to_dict())])
    return fixture,config,controller


def test_certified_no_work_avoids_network_and_preparation(tmp_path):
    _,_,controller = controller_fixture(tmp_path,work=False)
    async def forbidden(*args,**kwargs):
        raise AssertionError("no-work must be checked before path collection")
    controller.monitor.collect_path = forbidden
    asyncio.run(controller._decide_chain("local-0",time.time()*1000))
    assert controller.connection.execute("SELECT kind FROM stage5c_observations").fetchone()[0]=="certified_no_work"
    assert controller.connection.execute("SELECT COUNT(*) FROM stage4_decisions").fetchone()[0]==0
    controller.close()
    report = audit_controller(tmp_path)
    assert report["completed"] and report["paid_objectives_recomputed"]==0


def test_residence_wait_happens_before_network_and_persists_context(tmp_path):
    _,_,controller = controller_fixture(tmp_path,waiver=False)
    async def forbidden(*args,**kwargs):
        raise AssertionError("residence must precede all public path RPCs")
    controller.monitor.collect_path = forbidden
    asyncio.run(controller._decide_chain("local-0",time.time()*1000))
    assert controller.connection.execute("SELECT kind FROM stage5c_observations").fetchone()[0]=="residence_wait"
    controller.close()
    assert audit_controller(tmp_path)["skipped_assessments"]==1


def test_one_fresh_shared_path_per_cycle_and_no_cross_cycle_reuse(tmp_path):
    _,_,controller = controller_fixture(tmp_path)
    original = controller.monitor.collect_path
    calls = []
    async def counted(*args,**kwargs):
        calls.append(1)
        return await original(*args,**kwargs)
    controller.monitor.collect_path = counted
    async def scenario():
        await controller.tick()
        assert len(calls)==1
        assert controller._cycle_path is None and controller._cycle_signature is None
        await controller.tick()
        assert len(calls)==2
    asyncio.run(scenario())
    rows = controller.connection.execute("SELECT kind FROM stage5c_observations").fetchall()
    assert rows and {r[0] for r in rows}=={"guard_declined"}
    assert controller.connection.execute("SELECT COUNT(*) FROM stage4_decisions").fetchone()[0]==0
    controller.close()
    report = audit_controller(tmp_path)
    assert report["observations"]==6 and report["paid_objectives_recomputed"]==0


def test_certified_prefix_advance_invalidates_temporary_path(tmp_path):
    fixture,_,controller = controller_fixture(tmp_path)
    async def scenario():
        controller._cycle_identity = 1
        first,first_id = await controller._fresh_path(controller.policy)
        cert = fixture.apply("local-0",fixture.ledger("local-0").snapshot())
        controller.evidence.install([dict(chain="local-0",certificate=cert.to_dict())])
        second,second_id = await controller._fresh_path(controller.policy)
        assert second_id!=first_id
        assert second["certified_context_by_chain"]["local-0"]["sequence"]==first["certified_context_by_chain"]["local-0"]["sequence"]+1
        controller._cycle_identity = controller._cycle_path = controller._cycle_signature = None
    asyncio.run(scenario())
    controller.close()


def test_auditor_rejects_selfconsistent_previous_cycle_path_borrowing(tmp_path):
    _,_,controller = controller_fixture(tmp_path)
    async def scenario():
        await controller.tick()
        await controller.tick()
    asyncio.run(scenario())
    first_id,first_path_json = controller.connection.execute(
        "SELECT id,path FROM stage5c_paths ORDER BY id LIMIT 1").fetchone()
    first_path = json.loads(first_path_json)
    observation_id,chain,payload_json = controller.connection.execute(
        "SELECT id,chain,payload FROM stage5c_observations WHERE cycle_id=2 ORDER BY id LIMIT 1").fetchone()
    payload = json.loads(payload_json)
    from abobft.common import Configuration
    active = Configuration.from_dict(first_path["active_by_chain"][chain])
    payload.update(path_id=first_id,guard=invocation_guard(first_path,active))
    with controller.connection:
        controller.connection.execute("UPDATE stage5c_observations SET payload=? WHERE id=?",
            (json.dumps(payload),observation_id))
    controller.close()
    with pytest.raises(ProtocolRejected,match="borrowed across cycles"):
        audit_controller(tmp_path)


def test_direct_null_cycle_assessments_cannot_share_an_earlier_path(tmp_path):
    _,_,controller = controller_fixture(tmp_path)
    async def scenario():
        await controller._decide_chain("local-0",time.time()*1000)
        await controller._decide_chain("local-0",time.time()*1000)
    asyncio.run(scenario())
    first_payload = json.loads(controller.connection.execute(
        "SELECT payload FROM stage5c_observations ORDER BY id LIMIT 1").fetchone()[0])
    second_id,second_payload_json = controller.connection.execute(
        "SELECT id,payload FROM stage5c_observations ORDER BY id DESC LIMIT 1").fetchone()
    second = json.loads(second_payload_json)
    second.update(path_id=first_payload["path_id"],guard=first_payload["guard"])
    with controller.connection:
        controller.connection.execute("UPDATE stage5c_observations SET payload=? WHERE id=?",
            (json.dumps(second),second_id))
    controller.close()
    with pytest.raises(ProtocolRejected,match="NULL-cycle"):
        audit_controller(tmp_path)


@pytest.mark.parametrize("tamper",["path_before_start","path_after_finish", "observation_before_start",
    "observation_after_finish","unfinished_cycle","unknown_path_cycle","unknown_observation_cycle"])
def test_auditor_rejects_invalid_cycle_identity_and_timestamp_bounds(tmp_path,tamper):
    _,_,controller = controller_fixture(tmp_path)
    asyncio.run(controller.tick())
    started,finished = controller.connection.execute(
        "SELECT started_ms,finished_ms FROM stage5c_cycles WHERE id=1").fetchone()
    with controller.connection:
        if tamper.startswith("path_"):
            stamp = started-1 if tamper=="path_before_start" else finished+1
            controller.connection.execute("UPDATE stage5c_paths SET created_ms=?",(stamp,))
        elif tamper.startswith("observation_"):
            stamp = started-1 if tamper=="observation_before_start" else finished+1
            controller.connection.execute("UPDATE stage5c_observations SET created_ms=?",(stamp,))
        elif tamper=="unfinished_cycle":
            controller.connection.execute("UPDATE stage5c_cycles SET finished_ms=NULL")
        elif tamper=="unknown_path_cycle":
            controller.connection.execute("UPDATE stage5c_paths SET cycle_id=100")
        else:
            controller.connection.execute("UPDATE stage5c_observations SET cycle_id=100")
    controller.close()
    with pytest.raises(ProtocolRejected):
        audit_controller(tmp_path)


@pytest.mark.parametrize("method",METHODS)
def test_all_selectors_use_paid_scalar_scores_and_selected_full_reconstruction(tmp_path,method):
    _,_,controller = controller_fixture(tmp_path,method=method,guard_mode="prepared_only")
    asyncio.run(controller._decide_chain("local-0",time.time()*1000))
    encoded, = controller.connection.execute("SELECT search FROM stage4_decisions").fetchone()
    result = json.loads(encoded)
    assert result["method"]==method and result["evaluations"]>=1
    assert result["forecast_accounting"]["paid_scalar_calls"]==result["evaluations"]
    assert result["forecast_accounting"]["selected_full_calls"]==1
    assert all("forecast" not in row for row in result["evaluation_log"])
    assert result["invocation_cpu_ms"]>=result["preparation_cpu_ms"]+result["objective_cpu_ms"]
    controller.close()
    report = audit_controller(tmp_path)
    assert report["completed"] and report["paid_objectives_recomputed"]==result["evaluations"]


@pytest.mark.parametrize("tamper",["score","ancestry","guard","cheap_work","profile","context","gate","method","cpu","status"])
def test_public_audit_rejects_tampered_choice_lineage_guard_work_profile_or_gate(tmp_path,tamper):
    _,_,controller = controller_fixture(tmp_path,guard_mode="prepared_only")
    asyncio.run(controller._decide_chain("local-0",time.time()*1000))
    identity,search_json,gate_json = controller.connection.execute("SELECT id,search,acceptance FROM stage4_decisions").fetchone()
    search,gate = json.loads(search_json),json.loads(gate_json)
    if tamper=="score":
        search["evaluation_log"][0]["score"] += 1
    elif tamper=="ancestry":
        search["evaluation_log"][0]["parent_call_ids"] = [0]
    elif tamper=="profile":
        search["profile_id"] = "changed"
    elif tamper=="context":
        search["certified_context"]["sequence"] += 1
    elif tamper=="gate":
        gate["accept"] = not gate["accept"]
    elif tamper=="method":
        search["method"] = "greedy"
    elif tamper=="cpu":
        search["preparation_cpu_ms"] = search["invocation_cpu_ms"]+1
    elif tamper=="status":
        with controller.connection:
            controller.connection.execute("UPDATE stage4_decisions SET status='unknown' WHERE id=?",(identity,))
    else:
        obs_id,payload_json = controller.connection.execute("SELECT id,payload FROM stage5c_observations").fetchone()
        payload = json.loads(payload_json)
        if tamper=="guard":
            payload["guard"]["invoke"] = False
        else:
            payload["certified_work"]["global_outstanding_ids"] = []
        with controller.connection:
            controller.connection.execute("UPDATE stage5c_observations SET payload=? WHERE id=?",(json.dumps(payload),obs_id))
    with controller.connection:
        controller.connection.execute("UPDATE stage4_decisions SET search=?,acceptance=? WHERE id=?",
            (json.dumps(search),json.dumps(gate),identity))
    controller.close()
    with pytest.raises(ProtocolRejected):
        audit_controller(tmp_path)


def test_frozen_profile_extrapolation_skips_search_without_invented_paid_calls(tmp_path):
    _,_,controller = controller_fixture(tmp_path,guard_mode="prepared_only")
    original = controller.monitor.collect_path
    async def extrapolated(*args,**kwargs):
        value = await original(*args,**kwargs)
        value["snapshots"]["local-0"]["state_bytes"] = 1000001
        return value
    controller.monitor.collect_path = extrapolated
    asyncio.run(controller._decide_chain("local-0",time.time()*1000))
    kind,payload = controller.connection.execute("SELECT kind,payload FROM stage5c_observations").fetchone()
    assert kind=="preflight_declined" and json.loads(payload)["paid_calls"]==0
    controller.close()
    assert audit_controller(tmp_path)["paid_objectives_recomputed"]==0


def test_restart_identity_and_certified_transition_implementation_preserved(tmp_path):
    _,config,controller = controller_fixture(tmp_path)
    assert CooperativeController.resume_transition is Stage5Controller.resume_transition
    controller.close()
    reopened = CooperativeController(config,tmp_path/"controller/cooperative-controller.sqlite")
    reopened.close()
    altered = deepcopy(config)
    altered["stage5c"]["method"] = "ga"
    with pytest.raises(ProtocolRejected):
        CooperativeController(altered,tmp_path/"controller/cooperative-controller.sqlite")


def test_accepted_recovery_proposal_needs_matching_certified_epoch_resolution(tmp_path):
    fixture,_,controller = controller_fixture(tmp_path,guard_mode="structural")
    original = controller.rpc_override
    async def missing_primary(node,request):
        if node==fixture.genesis["local-0"].leader and request["op"] in ("probe","status"):
            raise ConnectionError("unit primary unavailable")
        return await original(node,request)
    controller.rpc_override = missing_primary
    submitted = []
    async def record_only(row):
        submitted.append(row)
    controller.resume_transition = record_only
    asyncio.run(controller._decide_chain("local-0",time.time()*1000))
    identity,encoded,transition,gate_json = controller.connection.execute(
        "SELECT id,search,transition_id,acceptance FROM stage4_decisions").fetchone()
    result,gate = json.loads(encoded),json.loads(gate_json)
    assert gate["accept"] and submitted
    from abobft.common import Configuration
    candidate = Configuration.from_dict(result["candidate"])
    preparation = fixture.prepare("local-0",candidate,transition)
    activation = fixture.activate("local-0",fixture.ready("local-0"))
    controller.evidence.install([dict(chain="local-0",certificate=c.to_dict())
        for c in (preparation,activation)])
    controller._update(identity,"activated")
    controller.close()
    report = audit_controller(tmp_path)
    assert report["accepted_decisions"]==1 and report["certified_resolutions_checked"]==1
