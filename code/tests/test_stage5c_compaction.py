"""Durability, proof retention and exact signed-trace equivalence."""
from copy import deepcopy
from hashlib import sha256
import json
import sqlite3

import pytest

from abobft.common import Certificate, Configuration, ProtocolRejected, Vote, canonical, fixture_keys, public_registry
from abobft.stage2.application import Stage2Adapter
from abobft.stage2.voting import Replica
from abobft.stage2.wire import sign_message
from abobft.stage5c.compaction import (CompactedReplica, SealedSlotStore, install_compaction,
    materialize_audit_state, materialize_audit_database)
from test_stage2_voting import pump


def cluster(directory,cls=CompactedReplica,*,n=4,observers=0):
    names=tuple(f"n{i}" for i in range(n+observers))
    keys=fixture_keys(names);registry=public_registry(keys)
    configuration=Configuration("local",0,names[:n],names[0])
    replicas={node:cls(node,keys[node],registry,Stage2Adapter(configuration,registry),
        directory/f"{node}.sqlite") for node in names}
    return replicas,keys,registry,configuration


def close_all(replicas):
    for r in replicas.values():r.close()


@pytest.mark.parametrize("n,observers",[(4,0),(7,0),(4,4)])
def test_compaction_preserves_all_individually_signed_output_and_materialized_proofs(tmp_path,n,observers):
    baseline,_,_,configuration=cluster(tmp_path/"base",Replica,n=n,observers=observers)
    compact,_,_,_=cluster(tmp_path/"compact",n=n,observers=observers)
    try:
        for index in range(1,4):
            command=dict(type="APPLY",state=dict(counter=index))
            before=baseline["n0"].propose(command)
            after=compact["n0"].propose(command)
            assert before==after
            assert pump(baseline,before)==pump(compact,after)
            for node in baseline:
                a,b=baseline[node],compact[node]
                assert a.history()==b.history()
                assert a.status()==b.status()
                assert a.store.outbound()==b.store.outbound()
                # status() creates an empty next slot in memory without
                # persisting it. Compare durable snapshots on both sides.
                assert materialize_audit_state(b.store.connection)==a.store.load()
                assert b.store.connection.execute("SELECT count(*) FROM sealed_slots").fetchone()[0]==index
                assert all(int(key.rsplit(':',1)[-1])>index for key in b.state["slots"])
    finally:close_all(baseline);close_all(compact)


def test_new_cert_is_not_sealed_before_application_has_verified_it(tmp_path):
    replicas,_,_,_=cluster(tmp_path)
    replica=replicas["n0"]
    original=replica.store.persist
    calls=[]
    def observe(state,outbound=()):
        result=original(state,outbound)
        calls.append((len(state["history"]),replica.adapter.sequence,
            replica.store.connection.execute("SELECT count(*) FROM sealed_slots").fetchone()[0]))
        return result
    replica.store.persist=observe
    try:
        pump(replicas,replica.propose(dict(type="APPLY",state=dict(x=1))))
        assert (1,0,0) in calls  # Native finalize durably records the cert before applying it.
        assert (1,1,1) in calls
    finally:close_all(replicas)


def test_archive_state_and_new_output_roll_back_together_then_commit_before_pruning(tmp_path):
    replicas,_,_,_=cluster(tmp_path,Replica)
    try:
        delivered=pump(replicas,replicas["n0"].propose(dict(type="APPLY",state=dict(x=1))))
        replica=replicas["n0"];store=SealedSlotStore(replica.store,replica.adapter);db=store.connection
        before=deepcopy(replica.state)
        durable_before=db.execute("SELECT value FROM state").fetchone()[0]
        count=db.execute("SELECT count(*) FROM outbound").fetchone()[0]
        message=next(m for _,m in delivered if m["sender"]=="n0")
        db.execute("CREATE TRIGGER fail_new_output BEFORE INSERT ON outbound "
            "BEGIN SELECT RAISE(ABORT,'injected outbound failure'); END")
        with pytest.raises(sqlite3.IntegrityError,match="injected"):
            store.persist(replica.state,[("n1",message)])
        assert replica.state==before
        assert db.execute("SELECT value FROM state").fetchone()[0]==durable_before
        assert db.execute("SELECT count(*) FROM sealed_slots").fetchone()[0]==0
        assert db.execute("SELECT count(*) FROM outbound").fetchone()[0]==count
        db.execute("DROP TRIGGER fail_new_output")
        store.persist(replica.state,[("n1",message)])
        assert db.execute("SELECT count(*) FROM outbound").fetchone()[0]==count+1
        assert db.execute("SELECT count(*) FROM sealed_slots").fetchone()[0]==1
        assert materialize_audit_state(db)==before
    finally:close_all(replicas)


def test_unchanged_persist_does_not_rewrite_state_but_all_new_output_is_durable(tmp_path):
    replicas,_,_,_=cluster(tmp_path)
    try:
        r=replicas["n0"];db=r.store.connection
        changes=db.total_changes
        r.store.persist(r.state)
        assert db.total_changes==changes
        outgoing=r.propose(dict(type="APPLY",state=dict(x=1)))
        assert outgoing==r.store.outbound()
        assert any(message['kind']=='PREPARE' for _,message in outgoing)
        assert r.store.load()['slots']==r.state['slots']  # Unfinished voting locks remain live.
    finally:close_all(replicas)


def test_prepared_lock_survives_crash_and_timeout_with_no_early_sealing(tmp_path):
    replicas,keys,registry,configuration=cluster(tmp_path)
    command=dict(type="APPLY",state=dict(durable=1))
    try:
        pump(replicas,replicas['n0'].propose(command),
            drop=lambda recipient,message:message['kind'] in {'COMMIT','ORDER_VOTE','ORDER_CERT'})
        assert all(r.status()['prepared'] for r in replicas.values())
        assert all(r.store.connection.execute('SELECT count(*) FROM sealed_slots').fetchone()[0]==0
            for r in replicas.values())
        replicas['n2'].close()
        replicas['n2']=CompactedReplica('n2',keys['n2'],registry,Stage2Adapter(configuration,registry),tmp_path/'n2.sqlite')
        assert replicas['n2'].status()['prepared']
        messages=[]
        for node in ('n1','n2','n3'):messages.extend(replicas[node].timeout())
        delivered=pump(replicas,messages,drop=lambda recipient,message:recipient=='n0' or message['sender']=='n0')
        assert all(replicas[n].status()['sequence']==1 for n in ('n1','n2','n3'))
        assert all(m['body']['selected']['command']==command for _,m in delivered if m['kind']=='NEW_VIEW')
    finally:close_all(replicas)


def test_historical_output_and_future_traffic_survive_restart_without_reopening_a_final_slot(tmp_path):
    replicas,keys,registry,configuration=cluster(tmp_path)
    try:
        # A delayed n3 learns independently certified history through the normal sync path.
        first=pump(replicas,replicas['n0'].propose(dict(type='APPLY',state=dict(x=1))),
            drop=lambda recipient,message:recipient=='n3' or message['sender']=='n3')
        first_history=replicas['n0'].history()
        second=replicas['n0'].propose(dict(type='APPLY',state=dict(x=2)))
        future=next(m for recipient,m in second if recipient=='n3')
        target=replicas['n3'];target.receive(future)
        assert target.state['future']==[future]
        target.close()
        replicas['n3']=CompactedReplica('n3',keys['n3'],registry,Stage2Adapter(configuration,registry),tmp_path/'n3.sqlite')
        target=replicas['n3'];assert target.state['future']==[future]
        target.sync_certificates(first_history)
        assert target.status()['sequence']==1
        assert not any(int(k.rsplit(':',1)[-1])<=1 for k in target.state['slots'])
        old=next(m for _,m in first if m['kind']=='ORDER_CERT')
        before=target.history();out=target.receive(old)
        assert target.history()==before and out==[]
        assert not any(int(k.rsplit(':',1)[-1])<=1 for k in target.state['slots'])
    finally:close_all(replicas)


def test_finalized_recovery_archive_is_immutable_and_conflicting_decision_is_rejected(tmp_path):
    replicas,keys,registry,configuration=cluster(tmp_path)
    try:
        pump(replicas,replicas['n0'].propose(dict(type='APPLY',state=dict(x=1))))
        r=replicas['n0'];before=materialize_audit_state(r.store.connection);r.close()
        replicas['n0']=CompactedReplica('n0',keys['n0'],registry,Stage2Adapter(configuration,registry),tmp_path/'n0.sqlite')
        r=replicas['n0'];assert r.status()['sequence']==1
        assert materialize_audit_state(r.store.connection)==before
        with pytest.raises(sqlite3.IntegrityError,match='immutable'):
            with r.store.connection:r.store.connection.execute("UPDATE sealed_slots SET payload='{}'")
        with pytest.raises(sqlite3.IntegrityError,match='immutable'):
            with r.store.connection:r.store.connection.execute('DELETE FROM sealed_slots')
        # A live-slot alias for another configuration cannot discharge historical evidence.
        bad=deepcopy(r.state);oldkey=next(k for k in before['slots'] if k.endswith(':1'))
        bad['slots']['0'*64+':1']=deepcopy(before['slots'][oldkey])
        with pytest.raises(ProtocolRejected,match='verified ORDER'):
            r.store.persist(bad)
        # Reusing a sealed identity for modified phase evidence is rejected too.
        bad=deepcopy(r.state);bad['slots'][oldkey]=dict(before['slots'][oldkey],view=999)
        with pytest.raises(ProtocolRejected,match='immutable archive'):r.store.persist(bad)
    finally:close_all(replicas)


def test_materialization_writes_only_a_new_copy_and_checks_hash_binding(tmp_path):
    replicas,_,_,_=cluster(tmp_path/'original')
    try:
        pump(replicas,replicas['n0'].propose(dict(type='APPLY',state=dict(x=1))))
        r=replicas['n0'];expected=materialize_audit_state(r.store.connection)
    finally:close_all(replicas)
    source=tmp_path/'original/n0.sqlite';before=sha256(source.read_bytes()).hexdigest()
    destination=tmp_path/'audit/n0.sqlite'
    receipt=materialize_audit_database(source,destination)
    assert receipt['materialized_slots']==len(expected['slots'])
    assert sha256(source.read_bytes()).hexdigest()==before
    with sqlite3.connect(destination) as db:
        assert json.loads(db.execute('SELECT value FROM state').fetchone()[0])==expected
    with pytest.raises(ProtocolRejected,match='new path'):materialize_audit_database(source,source)
    # Tampering is performed only in another test copy, never in the original.
    corrupted=tmp_path/'corrupt.sqlite'
    import shutil
    shutil.copyfile(source,corrupted)
    with sqlite3.connect(corrupted) as db:
        db.execute('DROP TRIGGER sealed_slots_no_update')
        db.execute("UPDATE sealed_slots SET payload_sha256=?",('0'*64,))
        with pytest.raises(ProtocolRejected,match='archived voting-slot'):materialize_audit_state(db)


def test_installer_owns_no_new_key_or_connection_and_is_idempotent(tmp_path):
    replicas,_,_,_=cluster(tmp_path,Replica)
    try:
        r=replicas['n0'];connection=r.store.connection;key=r.key
        store=install_compaction(r)
        assert r.store is store and store.connection is connection and r.key is key
        assert install_compaction(r) is store
    finally:close_all(replicas)


def test_same_view_primary_equivocation_does_not_replace_a_durable_prepare_vote(tmp_path):
    replicas,keys,_,_=cluster(tmp_path)
    try:
        primary,target=replicas['n0'],replicas['n1']
        output=primary.propose(dict(type='APPLY',state=dict(value='first')))
        proposal=next(m for recipient,m in output if recipient=='n1' and m['kind']=='PREPREPARE')
        target.receive(proposal)
        before=deepcopy(target.state);out_before=target.store.outbound()
        body=deepcopy(proposal['body']);body['value']['command']['state']['value']='conflict'
        conflicting=sign_message('PREPREPARE',body,'n0',keys['n0'])
        with pytest.raises(ProtocolRejected,match='equivocated'):target.receive(conflicting)
        assert target.state==before and target.store.outbound()==out_before
        assert target.store.connection.execute('SELECT count(*) FROM sealed_slots').fetchone()[0]==0
    finally:close_all(replicas)


def test_two_missing_voters_cannot_create_a_decision_or_sealed_archive(tmp_path):
    replicas,_,_,_=cluster(tmp_path)
    try:
        drop=lambda recipient,message:recipient in {'n2','n3'} or message['sender'] in {'n2','n3'}
        pump(replicas,replicas['n0'].propose(dict(type='APPLY',state=dict(x=1))),drop=drop)
        pump(replicas,replicas['n0'].timeout()+replicas['n1'].timeout(),drop=drop)
        assert all(r.status()['sequence']==0 for r in replicas.values())
        assert all(r.store.connection.execute('SELECT count(*) FROM sealed_slots').fetchone()[0]==0
            for r in replicas.values())
    finally:close_all(replicas)


def test_disjoint_epoch_activation_seals_only_each_actual_decision_configuration(tmp_path):
    replicas,keys,_,configuration=cluster(tmp_path,observers=4)
    candidate=Configuration('local',1,('n4','n5','n6','n7'),'n4',configuration.digest)
    try:
        pump(replicas,replicas['n0'].propose(dict(type='PREPARE',candidate=candidate.to_dict(),transition_id='move')))
        body=replicas['n4'].adapter.machine.ready_content()
        votes=[]
        for node in candidate.members[:candidate.quorum]:
            replicas[node].persist_observer_state()
            votes.append(Vote(**replicas[node].adapter.ready_vote(node,keys[node])))
        ready=Certificate('READY',canonical(body).decode(),tuple(votes))
        pump(replicas,replicas['n0'].propose(dict(type='ACTIVATE',transition_id='move',ready=ready.to_dict())))
        pump(replicas,replicas['n7'].propose(dict(type='APPLY',state=dict(new_epoch=True))))
        for r in replicas.values():
            assert r.status()['sequence']==3 and r.status()['epoch']==1
            rows=list(r.store.connection.execute('SELECT sequence,configuration FROM sealed_slots ORDER BY sequence'))
            assert rows==[(1,configuration.digest),(2,configuration.digest),(3,candidate.digest)]
            materialize_audit_state(r.store.connection)
        with pytest.raises(ProtocolRejected,match='inactive'):
            replicas['n0'].propose(dict(type='APPLY',state={}))
    finally:close_all(replicas)
