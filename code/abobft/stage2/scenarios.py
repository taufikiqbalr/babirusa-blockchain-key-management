"""Actual-process functional workflows. No performance superiority inference."""
from __future__ import annotations

import asyncio
from pathlib import Path

from ..common import Certificate,Configuration,Vote,canonical,verify_certificate
from ..continuity import ContinuityLedger,EpochHistory,checkpoint_content
from ..keys import KeyOwner
from ..validation import LedgerValidator
from .deployment import LocalDeployment
from .tcp import RPCRejected


async def fault_workflow(directory,seed=2026103003):
    deployment=LocalDeployment(directory,seed=seed)
    chain="local-0"
    nodes=deployment.nodes[chain]
    try:
        await deployment.start()
        await deployment.submit(chain,dict(type="APPLY",state={"value":1}),nodes=nodes)
        first_pid=deployment.processes[nodes[0]].pid
        await deployment.stop_node(nodes[0],crash=True)
        await deployment.submit(chain,dict(type="APPLY",state={"value":2}),
            node=nodes[1],sequence=2,nodes=nodes[1:4],timeout=25)
        recovered_view_statuses={n:await deployment.rpc(n,{"op":"status"}) for n in nodes[1:4]}
        await deployment.start([nodes[0]])
        await deployment.rpc(nodes[0],dict(op="sync",source=nodes[1]))
        await deployment.wait_order(chain,2,nodes=nodes)
        assert deployment.processes[nodes[0]].pid != first_pid
        await deployment.stop_node(nodes[0],crash=True)
        await deployment.stop_node(nodes[1],crash=True)
        # Two active nodes cannot construct the required quorum of three.
        await deployment.rpc(nodes[2],dict(op="submit",command=dict(type="APPLY",state={"value":3})))
        await asyncio.sleep(1.4)
        no_quorum_histories={n:await deployment.history(n) for n in nodes[2:4]}
        assert all(len(history)==2 for history in no_quorum_histories.values())
        await deployment.start([nodes[0]])
        third=await deployment.wait_order(chain,3,nodes=(nodes[0],nodes[2],nodes[3]),timeout=25)
        deployment.events.append(dict(chain=chain,sequence=3,certificate=third.to_dict()))
        await deployment.start([nodes[1]])
        await deployment.rpc(nodes[1],dict(op="sync",source=nodes[2]))
        await deployment.wait_order(chain,3,nodes=nodes)
        statuses={n:await deployment.rpc(n,{"op":"status"}) for n in nodes}
        return dict(completed=True,seed=seed,replica_processes=8,finalized_orders=3,
            checks=dict(primary_crash_view_change_recovered=True,crashed_replica_replayed=True,
                verified_peer_catchup=True,missing_quorum_did_not_finalize=True,
                progress_resumed_after_quorum_restored=True,all_observers_agree=True),
            statuses=statuses,recovered_view_statuses=recovered_view_statuses,
            orders=deployment.events,public_registry=deployment.registry,
            no_quorum_observation_seconds=1.4,
            scope="single_host_multiprocess_TCP_functional_validation_not_benchmark")
    finally:
        await deployment.close()


async def optimizer_workflow(directory,seed=2026103004):
    from dataclasses import replace
    import numpy as np
    from li_bft.selection import Settings,PublicMetrics
    from li_bft.deadline_forecast import DeadlineRiskContext
    from li_bft.participation_forecast import make_context
    from ..selection_bridge import propose_from_existing_search,prepare_command
    deployment=LocalDeployment(directory,seed=seed)
    chain="local-0"
    nodes=deployment.nodes[chain]
    try:
        await deployment.start()
        first=await deployment.submit(chain,dict(type="APPLY",state={"value":1}),nodes=nodes)
        rng=np.random.default_rng(seed)
        settings=Settings(validators=8,size=4,domain_cap=1,population=4,budget=24,eval_ms=0.)
        public=PublicMetrics(np.arange(8)%4,rng.uniform(5,70,8),rng.uniform(.55,.99,8))
        public=replace(public,service_context=make_context(public,(0,1,2,4)))
        risk=DeadlineRiskContext(proposal_bytes=4256,batch_requests=16,operation_count=16,application_verify_ms=.05)
        proposal=propose_from_existing_search(deployment.genesis[chain],nodes,public,settings,risk,seed+1000)
        candidate=Configuration.from_dict(proposal["candidate"])
        command=prepare_command(proposal,2)
        await deployment.submit(chain,command,sequence=2,nodes=nodes)
        replies=[await deployment.rpc(node,{"op":"ready"}) for node in candidate.members]
        assert all(reply["body"]==replies[0]["body"] for reply in replies)
        ready=Certificate("READY",canonical(replies[0]["body"]).decode(),tuple(Vote(**r["vote"]) for r in replies))
        verify_certificate(ready,candidate,deployment.registry,purpose="READY")
        await deployment.submit(chain,dict(type="ACTIVATE",transition_id=command["transition_id"],ready=ready.to_dict()),
            sequence=3,nodes=nodes)
        last=await deployment.submit(chain,dict(type="APPLY",state={"value":2}),
            node=candidate.members[0],sequence=4,nodes=nodes)
        assert set(v.node for v in last.signatures)<=set(candidate.members)
        statuses={n:await deployment.rpc(n,{"op":"status"}) for n in nodes}
        return dict(completed=True,seed=seed,replica_processes=8,finalized_orders=4,
            checks=dict(existing_paid_babirusa_proposal=True,independent_incoming_ready=True,
                actual_old_committee_activation=True,new_committee_finalized_application=True,
                no_optimizer_signing_authority=True),proposal=proposal,
            statuses=statuses,orders=deployment.events,public_registry=deployment.registry,
            scope="single_host_multiprocess_TCP_optimizer_integration_not_superiority")
    finally:
        await deployment.close()


async def hierarchical_workflow(directory,seed=2026103002):
    deployment=LocalDeployment(directory,chains=("local-0","regional-0","global-0"),seed=seed,ledger=True)
    histories={}
    for chain,genesis in deployment.genesis.items():
        histories[chain]=EpochHistory(genesis,deployment.registry,
            application_state=deployment.initial_states[chain],
            application_validator=LedgerValidator(chain,histories,deployment.parents))
    def ledger(chain): return ContinuityLedger(chain,histories[chain].machine.application_state)
    def active_nodes(chain): return histories[chain].active.members
    async def commit(chain,command):
        cert=await deployment.submit(chain,command,node=active_nodes(chain)[0],
            sequence=histories[chain].sequence+1,nodes=deployment.nodes[chain],timeout=25)
        histories[chain].apply_order(cert)
        await deployment.publish_proofs()
        return cert
    async def apply(chain,state): return await commit(chain,dict(type="APPLY",state=state))
    async def checkpoint(chain,source_order):
        parent=deployment.parents[chain]
        content=checkpoint_content(histories[chain],source_order,parent,ledger(chain).export_head(parent))
        replies=[await deployment.rpc(node,dict(op="checkpoint_vote",body=content)) for node in active_nodes(chain)]
        if not all(reply["body"]==content for reply in replies):
            raise RuntimeError("independent checkpoint attestors disagreed on content")
        cert=Certificate("CHECKPOINT",canonical(content).decode(),tuple(Vote(**r["vote"]) for r in replies))
        verify_certificate(cert,histories[chain].active,deployment.registry,purpose="CHECKPOINT")
        return cert
    async def queue(cert):
        source=cert.body["chain"]
        return await apply(source,ledger(source).candidate_queue_export(cert,histories[source]))
    async def deliver(cert):
        source,parent=cert.body["chain"],cert.body["destination_chain"]
        return await apply(parent,ledger(parent).candidate_accept_checkpoint(cert,histories[source]))
    async def acknowledge(cert,parent_order):
        source,parent=cert.body["chain"],cert.body["destination_chain"]
        return await apply(source,ledger(source).candidate_parent_receipt(parent_order,histories[parent],cert.digest))
    async def prepare(chain,transition,*,reverse=False):
        old=histories[chain].active
        members=deployment.nodes[chain][:4] if reverse else deployment.nodes[chain][4:8]
        new=Configuration(chain,old.epoch+1,members,members[0],old.digest)
        await commit(chain,dict(type="PREPARE",candidate=new.to_dict(),transition_id=transition))
        replies=[await deployment.rpc(node,{"op":"ready"}) for node in members]
        if not all(r["body"]==histories[chain].machine.ready_content() for r in replies):
            raise RuntimeError("incoming nodes did not reconstruct the exact prepared state")
        ready=Certificate("READY",canonical(replies[0]["body"]).decode(),tuple(Vote(**r["vote"]) for r in replies))
        verify_certificate(ready,new,deployment.registry,purpose="READY")
        return ready
    async def change(chain):
        transition=chain+"-to-epoch-1"
        ready=await prepare(chain,transition)
        return await commit(chain,dict(type="ACTIVATE",transition_id=transition,ready=ready.to_dict()))
    try:
        await deployment.start()
        owner=KeyOwner(seed,"local-0",0)
        registration=owner.operation("registration",0)
        local_order1=await apply("local-0",ledger("local-0").candidate_operations([registration]))
        local1=await checkpoint("local-0",local_order1)
        await queue(local1)
        await change("local-0")
        assert histories["regional-0"].sequence==0
        regional_order1=await deliver(local1)
        regional1=await checkpoint("regional-0",regional_order1)
        await queue(regional1)
        await change("regional-0")
        assert histories["global-0"].sequence==0
        global_order1=await deliver(regional1)
        await change("global-0")
        await acknowledge(local1,regional_order1)
        await acknowledge(regional1,global_order1)
        # Crash a parent after it has both source dependencies and own receipt
        # transitions. Startup must interleave durable dependency and own logs.
        restart_node=active_nodes("regional-0")[0]
        before_restart=await deployment.history(restart_node)
        old_pid=deployment.processes[restart_node].pid
        await deployment.stop_node(restart_node,crash=True)
        await deployment.start([restart_node])
        after_restart=await deployment.history(restart_node)
        assert before_restart==after_restart
        assert deployment.processes[restart_node].pid != old_pid
        rotation=owner.operation("rotation",1)
        revocation=owner.operation("revocation",2,"revoke")
        local_order2=await apply("local-0",ledger("local-0").candidate_operations([rotation,revocation]))
        assert ledger("global-0").snapshot()["key_records"][owner.owner_id]["version"]==1
        local2=await checkpoint("local-0",local_order2)
        await queue(local2)
        regional_order2=await deliver(local2)
        await acknowledge(local2,regional_order2)
        regional2=await checkpoint("regional-0",regional_order2)
        await queue(regional2)
        global_order2=await deliver(regional2)
        await acknowledge(regional2,global_order2)
        final=ledger("global-0").snapshot()
        assert sorted(final["operations"])==["registration","revocation","rotation"]
        assert final["key_records"][owner.owner_id]["kind"]=="revoke"
        # An actually signed READY has no residual authority after ordered abort.
        abandoned=await prepare("local-0","aborted-network-transition",reverse=True)
        await commit("local-0",dict(type="ABORT",transition_id="aborted-network-transition"))
        rejected=False
        try:
            await deployment.rpc(active_nodes("local-0")[0],dict(op="submit",command=dict(
                type="ACTIVATE",transition_id="aborted-network-transition",ready=abandoned.to_dict())))
        except RPCRejected:
            rejected=True
        assert rejected
        statuses={node:await deployment.rpc(node,{"op":"status"}) for node in deployment.commands}
        assert all(status["runtime"]["own_private_key_count"]==1 for status in statuses.values())
        for chain,parent in deployment.parents.items():
            assert not ledger(chain).unacknowledged_operation_ids(parent)
        return dict(completed=True,seed=seed,replica_processes=24,chains=3,
            finalized_orders=len(deployment.events),global_original_operations=3,
            checks=dict(actual_prepare_commit_order_votes=True,disjoint_all_tier_activation=True,
                delayed_old_epoch_checkpoints=True,local_progress_without_parent_response=True,
                independent_ready_and_checkpoint_votes=True,verified_dependency_restart=True,
                global_revocation=True,no_premature_remote_freshness=True,
                actual_aborted_ready_rejected=True,one_private_key_per_process=True),
            statuses=statuses,orders=deployment.events,
            histories={c:h.to_dict() for c,h in histories.items()},
            public_registry=deployment.registry,topology=deployment.parents,
            scope="single_host_multiprocess_TCP_functional_validation_not_benchmark")
    finally:
        await deployment.close()
