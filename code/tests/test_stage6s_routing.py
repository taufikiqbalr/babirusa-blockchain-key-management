"""Fresh real-signature routing, failure, epoch and persistence checks."""
from copy import deepcopy

import pytest

from abobft.common import Certificate, Configuration, ProtocolRejected, Vote, canonical
from abobft.stage2.application import Stage2Adapter
from abobft.stage2.wire import sign_message, verify_message
from abobft.stage6o.voting import DIGEST_SCHEMA, DigestVoteReplica
from abobft.stage6s.voting import DigestRoutingReplica
from test_stage6f_routing import Cluster as LegacyCluster


class Cluster(LegacyCluster):
    def __init__(self, path, *, enabled=True, fixed=True, digest_votes=True):
        self.fixed, self.digest_votes = fixed, digest_votes
        super().__init__(path, enabled=enabled)

    def open(self, node):
        return DigestRoutingReplica(node, self.keys[node], self.registry,
            Stage2Adapter(self.genesis, self.registry), self.path / f"{node}.sqlite",
            participants=self.names, active_voting_only=self.enabled,
            digest_votes=self.digest_votes, digest_phase_routing=self.fixed)


@pytest.mark.parametrize("value", [None, 0, 1, "false", [], {}])
def test_exact_boolean_rejects_before_durable_access(tmp_path, value):
    with pytest.raises(ProtocolRejected, match="boolean"):
        DigestRoutingReplica(digest_phase_routing=value)
    assert not list(tmp_path.iterdir())


@pytest.mark.parametrize("active,digest", [(False,False),(False,True),(True,False)])
def test_required_modes_reject_before_durable_access(active, digest):
    with pytest.raises(ProtocolRejected, match="requires"):
        DigestRoutingReplica(digest_phase_routing=True, active_voting_only=active,
                             digest_votes=digest)


@pytest.mark.parametrize("active", [False,True])
@pytest.mark.parametrize("digest", [False,True])
def test_disabled_fix_preserves_legacy_output_and_persistence(tmp_path, active, digest):
    cluster = Cluster(tmp_path, enabled=active, fixed=False, digest_votes=digest)
    ordinary = DigestVoteReplica("n0", cluster.keys["n0"], cluster.registry,
        Stage2Adapter(cluster.genesis, cluster.registry), tmp_path/"ordinary.sqlite",
        participants=cluster.names, active_voting_only=active, digest_votes=digest)
    try:
        replica = cluster.replicas["n0"]
        command = {"type":"APPLY", "state":{"test":"parity"}}
        assert replica.propose(command) == ordinary.propose(command)
        assert replica.store.load() == ordinary.store.load()
        assert replica.store.outbound() == ordinary.store.outbound()
    finally:
        ordinary.close(); cluster.close()


@pytest.mark.parametrize("fixed", [False,True])
def test_actual_digest_phase_recipients_and_observer_finality(tmp_path, fixed):
    cluster = Cluster(tmp_path, fixed=fixed)
    try:
        output = cluster.replicas["n0"].propose({"type":"APPLY","state":{"counter":1}})
        prepare = [(node,m) for node,m in output if m["kind"]=="PREPARE"]
        assert len(prepare) == (3 if fixed else 7)
        assert all(m["body"]["schema"]==DIGEST_SCHEMA for _,m in prepare)
        assert output == cluster.replicas["n0"].store.outbound()
        cluster.pump(output)
        assert {r.adapter.sequence for r in cluster.replicas.values()} == {1}
        assert len({r.adapter.log_head for r in cluster.replicas.values()}) == 1
        for kind in ("PREPARE","COMMIT"):
            deliveries = [(node,m) for node,m in cluster.delivered if m["kind"]==kind]
            assert deliveries
            if fixed:assert all(node in cluster.genesis.members for node,_ in deliveries)
            else:assert any(node not in cluster.genesis.members for node,_ in deliveries)
            for _,message in deliveries:verify_message(message,cluster.registry)
        for node in cluster.names[4:]:
            assert any(dest==node and m["kind"]=="ORDER_CERT" for dest,m in cluster.delivered)
        assert all(r.participants==cluster.names for r in cluster.replicas.values())
    finally:cluster.close()


def test_one_missing_primary_recovers_via_fresh_quorum_and_observers(tmp_path):
    cluster=Cluster(tmp_path)
    drop=lambda dest,m:dest=="n0" or m["sender"]=="n0"
    try:
        cluster.pump(cluster.replicas["n1"].propose({"type":"APPLY","state":{"recovered":1}}),drop=drop)
        output=[]
        for node in ("n1","n2","n3"):output.extend(cluster.replicas[node].timeout())
        cluster.pump(output,drop=drop)
        assert {cluster.replicas[n].adapter.sequence for n in cluster.names[1:]}=={1}
        for n in cluster.names[1:]:
            certificate=Certificate.from_dict(cluster.replicas[n].history()[-1])
            assert len(certificate.signatures)>=cluster.genesis.quorum
            assert {v.node for v in certificate.signatures}<=set(cluster.genesis.members)
        assert cluster.replicas["n0"].adapter.sequence==0
    finally:cluster.close()


def test_prepared_lock_outbox_and_mode_survive_cold_restart(tmp_path):
    cluster=Cluster(tmp_path)
    try:
        command={"type":"APPLY","state":{"prepared":"retained"}}
        cluster.pump(cluster.replicas["n0"].propose(command),drop=lambda dest,m:
                     m["kind"] in {"COMMIT","ORDER_VOTE","ORDER_CERT"})
        assert all(cluster.replicas[n].status()["prepared"] for n in cluster.genesis.members)
        old=cluster.replicas["n2"];saved=old.store.load();outbox=old.store.outbound();old.close()
        cluster.replicas["n2"]=cluster.open("n2")
        assert cluster.replicas["n2"].store.load()==saved
        assert cluster.replicas["n2"].store.outbound()==outbox
        assert cluster.replicas["n2"].phase_vote_schema==DIGEST_SCHEMA
        output=[]
        for node in ("n1","n2","n3"):output.extend(cluster.replicas[node].timeout())
        cluster.pump(output,drop=lambda dest,m:dest=="n0" or m["sender"]=="n0")
        assert {cluster.replicas[n].adapter.sequence for n in cluster.names[1:]}=={1}
        assert all(cluster.replicas[n].adapter.machine.application_state==command["state"]
                   for n in cluster.names[1:])
    finally:cluster.close()


def test_disjoint_new_committee_receives_stable_epoch_changes_and_routes_its_votes(tmp_path):
    cluster=Cluster(tmp_path)
    try:
        candidate=Configuration("local",1,cluster.names[4:],"n4",cluster.genesis.digest)
        cluster.pump(cluster.replicas["n0"].propose({"type":"PREPARE",
            "candidate":candidate.to_dict(),"transition_id":"s-disjoint"}))
        votes=[]
        content=cluster.replicas["n4"].adapter.machine.ready_content()
        for n in candidate.members[:candidate.quorum]:
            r=cluster.replicas[n];r.persist_observer_state()
            votes.append(Vote(**r.adapter.ready_vote(n,cluster.keys[n])))
        ready=Certificate("READY",canonical(content).decode(),tuple(votes))
        cluster.pump(cluster.replicas["n0"].propose({"type":"ACTIVATE",
            "transition_id":"s-disjoint","ready":ready.to_dict()}))
        assert {r.adapter.active.digest for r in cluster.replicas.values()}=={candidate.digest}
        before=len(cluster.delivered)
        cluster.pump(cluster.replicas["n7"].propose({"type":"APPLY","state":{"epoch":1}}))
        assert {r.adapter.sequence for r in cluster.replicas.values()}=={3}
        phases=[(n,m) for n,m in cluster.delivered[before:] if m["kind"] in {"PREPARE","COMMIT"}]
        assert phases and all(n in candidate.members for n,_ in phases)
        with pytest.raises(ProtocolRejected,match="inactive"):
            cluster.replicas["n0"].propose({"type":"APPLY","state":{}})
    finally:cluster.close()


@pytest.mark.parametrize("kind", ["PREPARE","COMMIT"])
@pytest.mark.parametrize("mutation", ["foreign_sender","unknown_schema","extra_field",
    "missing_context","foreign_chain","wrong_epoch","wrong_configuration","future_sequence",
    "boolean_sequence","future_view","boolean_view","bad_digest","wrong_digest",
    "missing_sent","missing_slot","inactive_sender"])
def test_uncertain_digest_envelopes_keep_full_fanout(tmp_path, kind, mutation):
    cluster=Cluster(tmp_path)
    try:
        replica=cluster.replicas["n0"]
        output=replica.propose({"type":"APPLY","state":{"value":1}})
        message=deepcopy(next(m for _,m in output if m["kind"]=="PREPARE"))
        message["kind"]=kind
        slot=replica.state["slots"][replica._slot_key()]
        sent="prepare_sent" if kind=="PREPARE" else "commit_sent"
        slot[sent]["0"]=message["body"]["value_digest"]
        assert replica._routing_members(message)==frozenset(cluster.genesis.members)
        body=message["body"]
        if mutation=="foreign_sender":message["sender"]="n1"
        elif mutation=="unknown_schema":body["schema"]="unknown"
        elif mutation=="extra_field":body["extra"]=1
        elif mutation=="missing_context":del body["configuration"]
        elif mutation=="foreign_chain":body["chain"]="other"
        elif mutation=="wrong_epoch":body["epoch"]=1
        elif mutation=="wrong_configuration":body["configuration"]="f"*64
        elif mutation=="future_sequence":body["sequence"]=2
        elif mutation=="boolean_sequence":body["sequence"]=True
        elif mutation=="future_view":body["view"]=1
        elif mutation=="boolean_view":body["view"]=False
        elif mutation=="bad_digest":body["value_digest"]="A"*64
        elif mutation=="wrong_digest":body["value_digest"]="f"*64
        elif mutation=="missing_sent":slot[sent].clear()
        elif mutation=="missing_slot":replica.state["slots"].clear()
        elif mutation=="inactive_sender":replica=cluster.replicas["n4"];message["sender"]="n4"
        assert replica._routing_members(message) is None
        ordinary=[(n,message) for n in cluster.names if n!=replica.node_id]
        replica._out=list(ordinary);replica._route_pending_output()
        assert replica._out==ordinary
    finally:cluster.close()


def test_no_acceptance_shortcut_for_forged_or_nonmember_votes(tmp_path):
    cluster=Cluster(tmp_path)
    try:
        replica=cluster.replicas["n1"]
        cluster.pump(cluster.replicas["n0"].propose({"type":"APPLY","state":{"n":1}}),
                     drop=lambda dest,m:m["kind"] in {"PREPARE","COMMIT","ORDER_VOTE","ORDER_CERT"})
        body={**replica._ctx(0),"schema":DIGEST_SCHEMA,"value_digest":"f"*64}
        for sender in ("n2","n4"):
            message=sign_message("PREPARE",body,sender,cluster.keys[sender])
            if sender=="n2":message["signature"]="0"*128
            before=deepcopy(replica.state)
            with pytest.raises(ProtocolRejected):replica.receive(message)
            assert replica.state==before
        assert replica.adapter.sequence==0
    finally:cluster.close()
