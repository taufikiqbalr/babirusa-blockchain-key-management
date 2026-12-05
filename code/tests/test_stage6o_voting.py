"""Fresh signed phase commitments, unchanged ORDERs and pinned cold journals."""
from copy import deepcopy
import json

import pytest

from abobft.common import (Certificate, Configuration, ProtocolRejected, Vote, canonical,
    digest, fixture_keys, public_registry)
from abobft.stage2.application import Stage2Adapter
from abobft.stage2.wire import sign_message, verify_message
from abobft.stage5c.compaction import install_compaction
from abobft.stage6n.voting import EvidenceFloorReplica
from abobft.stage6o.voting import DIGEST_SCHEMA, FULL_SCHEMA, DigestVoteReplica
from test_stage6n_voting import Network as PreviousNetwork


class Network(PreviousNetwork):
    def __init__(self,path,*,digest_votes=True,scoped=False,command=None):
        self.digest_mode=digest_votes
        super().__init__(path,cls=DigestVoteReplica,scoped=scoped,command=command)

    def open(self,node):
        result=self.cls(node,self.keys[node],self.registry,
            Stage2Adapter(self.config,self.registry),self.path/(node+'.sqlite'),
            participants=self.names,scoped_receive=self.scoped,digest_votes=self.digest_mode)
        install_compaction(result)
        return result


def saved_message(network,kind,sender):
    return deepcopy(next(message for _,message in network.saved
        if message['kind']==kind and message['sender']==sender))


def phase(network,node,kind,commitment,**changes):
    replica=network.replicas['n3']
    body={**replica._ctx(0),'schema':DIGEST_SCHEMA,'value_digest':commitment,**changes}
    return sign_message(kind,body,node,network.keys[node])


@pytest.mark.parametrize('value',[None,0,1,'true',[],{}])
def test_digest_flag_is_exact_bool_before_keys_or_storage(tmp_path,value):
    with pytest.raises(ProtocolRejected,match='boolean'):
        DigestVoteReplica(digest_votes=value)
    assert not list(tmp_path.iterdir())


@pytest.mark.parametrize('mode',[False,True])
@pytest.mark.parametrize('scoped',[False,True])
def test_genuine_quorums_keep_full_proposal_and_stable_orders(tmp_path,mode,scoped):
    network=Network(tmp_path,digest_votes=mode,scoped=scoped)
    try:
        network.pump(network.replicas['n0'].propose(deepcopy(network.command)))
        assert {r.adapter.sequence for r in network.replicas.values()}=={1}
        assert all(r.adapter.machine.application_state==network.command['state'] for r in network.replicas.values())
        messages={kind:next(m for _,m in network.saved if m['kind']==kind)
            for kind in ('PREPREPARE','PREPARE','COMMIT','ORDER_VOTE','ORDER_CERT')}
        value=messages['PREPREPARE']['body']['value']
        for kind in ('PREPARE','COMMIT'):
            body=verify_message(messages[kind],network.registry)
            if mode:
                assert body['schema']==DIGEST_SCHEMA and body['value_digest']==digest(value)
                assert 'value' not in body
            else:
                assert body['value']==value and 'schema' not in body
        assert messages['ORDER_VOTE']['body']['order']==value
        assert messages['ORDER_CERT']['body']['certificate']['body']==value
        for replica in network.replicas.values():
            assert replica.phase_vote_schema==(DIGEST_SCHEMA if mode else FULL_SCHEMA)
            identity=json.loads(replica.store.connection.execute("SELECT value FROM metadata WHERE key='identity'").fetchone()[0])
            assert identity['phase_vote_schema']==replica.phase_vote_schema
            assert not replica._supported_context()
        if scoped:
            assert sum(r.receive_counters['fallback_contexts'] for r in network.replicas.values())>0
            assert not any(r.receive_counters['scoped_snapshots'] for r in network.replicas.values())
    finally:
        network.close()


def test_disabled_phase_wire_is_byte_equal_to_n(tmp_path):
    old=PreviousNetwork(tmp_path/'n',cls=EvidenceFloorReplica,scoped=False)
    new=Network(tmp_path/'o',digest_votes=False)
    try:
        for network in (old,new):
            network.pump(network.replicas['n0'].propose(deepcopy(network.command)))
        assert canonical(old.saved)==canonical(new.saved)
        for node in old.names:
            assert canonical(old.replicas[node].state)==canonical(new.replicas[node].state)
            assert canonical(old.replicas[node].store.outbound())==canonical(new.replicas[node].store.outbound())
            assert not new.replicas[node].digest_vote_counters
    finally:
        old.close();new.close()


@pytest.mark.parametrize('mode',[False,True])
def test_mode_pin_rejects_switch_before_state_or_outbox_rewrite(tmp_path,mode):
    network=Network(tmp_path,digest_votes=mode)
    try:
        replica,_=network.higher_commit(via='assistance')
        state,outbound=canonical(replica.store.load()),canonical(replica.store.outbound())
        identity=replica.store.connection.execute("SELECT value FROM metadata WHERE key='identity'").fetchone()[0]
        replica.close();network.digest_mode=not mode
        with pytest.raises(ProtocolRejected,match='another replica or trust root'):
            network.open('n3')
        network.digest_mode=mode;network.replicas['n3']=replica=network.open('n3')
        assert canonical(replica.store.load())==state
        assert canonical(replica.store.outbound())==outbound
        assert replica.store.connection.execute("SELECT value FROM metadata WHERE key='identity'").fetchone()[0]==identity
    finally:
        network.close()


@pytest.mark.parametrize('mode',[False,True])
def test_old_n_and_new_o_journals_cannot_be_silently_interchanged(tmp_path,mode):
    old=PreviousNetwork(tmp_path/'old',cls=EvidenceFloorReplica,scoped=False)
    new=Network(tmp_path/'new',digest_votes=mode)
    try:
        for network in (old,new):
            network.pump(network.replicas['n0'].propose(deepcopy(network.command)))
        old.replicas['n3'].close();new.replicas['n3'].close()
        with pytest.raises(ProtocolRejected,match='another replica or trust root'):
            DigestVoteReplica('n3',old.keys['n3'],old.registry,Stage2Adapter(old.config,old.registry),
                old.path/'n3.sqlite',participants=old.names,digest_votes=mode)
        with pytest.raises(ProtocolRejected,match='another replica or trust root'):
            EvidenceFloorReplica('n3',new.keys['n3'],new.registry,Stage2Adapter(new.config,new.registry),
                new.path/'n3.sqlite',participants=new.names)
        old.replicas['n3']=old.open('n3');new.replicas['n3']=new.open('n3')
        assert old.replicas['n3'].adapter.sequence==new.replicas['n3'].adapter.sequence==1
    finally:
        old.close();new.close()


def test_reordered_signed_phase_quorums_wait_for_full_proposal_and_survive_restart(tmp_path):
    network=Network(tmp_path)
    try:
        output=network.replicas['n0'].propose(deepcopy(network.command))
        network.pump(output,drop=lambda node,m:node=='n3' or m['kind'] in {'ORDER_VOTE','ORDER_CERT'})
        replica=network.replicas['n3']
        for kind in ('PREPARE','COMMIT'):
            for node in network.names[:3]:
                assert not replica.receive(saved_message(network,kind,node))
        slot=replica._slot()
        assert not slot['proposals'] and slot['prepared'] is None and slot['commit_qc'] is None
        assert not slot['commit_sent'] and not slot['order_sent'] and slot['order_lock'] is None
        assert replica.adapter.sequence==0
        durable=canonical(replica.store.load());replica.close()
        network.replicas['n3']=replica=network.open('n3')
        assert canonical(replica.store.load())==durable
        output=replica.receive(saved_message(network,'PREPREPARE','n0'))
        assert {'PREPARE','COMMIT','ORDER_VOTE'} <= {m['kind'] for _,m in output}
        assert replica._slot()['prepared'] is not None and replica._slot()['commit_qc'] is not None
        assert replica.adapter.sequence==0
        for node in ('n0','n1'):
            replica.receive(saved_message(network,'ORDER_VOTE',node))
        assert replica.adapter.sequence==1
        assert replica.adapter.machine.application_state==network.command['state']
    finally:
        network.close()


def test_signed_digests_cannot_authorize_an_invalid_full_proposal(tmp_path):
    network=Network(tmp_path)
    try:
        replica=network.replicas['n3']
        value={**replica._ctx(),'previous':replica.adapter.log_head,'command':{'type':'UNSUPPORTED'}}
        for kind in ('PREPARE','COMMIT'):
            for node in network.names[:3]:
                replica.receive(phase(network,node,kind,digest(value)))
        before=canonical(replica.state)
        proposal=sign_message('PREPREPARE',{**replica._ctx(0),'value':value},'n0',network.keys['n0'])
        with pytest.raises(ProtocolRejected,match='unsupported application command'):
            replica.receive(proposal)
        assert canonical(replica.state)==before
        assert replica.adapter.sequence==0 and not replica._slot()['order_sent']
    finally:
        network.close()


@pytest.mark.parametrize('kind',['PREPARE','COMMIT'])
@pytest.mark.parametrize('change',[{'schema':'other'},{'value_digest':True},{'value_digest':'F'*64},
    {'value_digest':'0'*63},{'view':0.0},{'epoch':False},{'sequence':True},{'chain':'foreign'},
    {'extra':'unrecognized'},{'value':{'unexpected':'full'}}])
def test_authenticated_malformed_phase_bindings_reject_without_mutation(tmp_path,kind,change):
    network=Network(tmp_path)
    try:
        replica=network.replicas['n3'];before=canonical(replica.state)
        with pytest.raises(ProtocolRejected):
            replica.receive(phase(network,'n0',kind,'0'*64,**change))
        assert canonical(replica.state)==before
        assert not replica._out
    finally:
        network.close()


@pytest.mark.parametrize('kind',['PREPARE','COMMIT'])
def test_duplicates_are_idempotent_and_equivocating_commitments_reject(tmp_path,kind):
    network=Network(tmp_path)
    try:
        replica=network.replicas['n3'];message=phase(network,'n0',kind,'0'*64)
        replica.receive(message);before=canonical(replica.state)
        replica.receive(deepcopy(message));assert canonical(replica.state)==before
        with pytest.raises(ProtocolRejected,match='equivocated'):
            replica.receive(phase(network,'n0',kind,'1'*64))
        assert canonical(replica.state)==before
        forged=deepcopy(message);forged['body']['value_digest']='2'*64
        with pytest.raises(ProtocolRejected,match='authenticated'):
            replica.receive(forged)
        assert canonical(replica.state)==before
    finally:
        network.close()


@pytest.mark.parametrize('attack',['duplicate_prepare','subquorum_prepare','duplicate_commit',
    'subquorum_commit','wrong_digest','signature','wrong_leader','mixed_legacy'])
def test_each_quorum_verification_rechecks_all_actual_signatures_and_bindings(tmp_path,attack):
    network=Network(tmp_path)
    try:
        replica,qc=network.higher_commit(via='assistance')
        assert replica._verify_commit(qc)['view']==1
        forged=deepcopy(qc)
        if attack=='duplicate_prepare':
            forged['prepared']['prepares'][-1]=deepcopy(forged['prepared']['prepares'][0])
        elif attack=='subquorum_prepare':forged['prepared']['prepares']=forged['prepared']['prepares'][:1]
        elif attack=='duplicate_commit':forged['commits'][-1]=deepcopy(forged['commits'][0])
        elif attack=='subquorum_commit':forged['commits']=forged['commits'][:1]
        elif attack=='signature':forged['commits'][0]['signature']='00'*64
        elif attack=='wrong_leader':
            m=forged['prepared']['proposal']
            forged['prepared']['proposal']=sign_message('PREPREPARE',m['body'],'n2',network.keys['n2'])
        elif attack=='mixed_legacy':
            m=forged['prepared']['prepares'][0]
            body=deepcopy(forged['prepared']['proposal']['body'])
            forged['prepared']['prepares'][0]=sign_message('PREPARE',body,m['sender'],network.keys[m['sender']])
        else:
            m=forged['commits'][0];body={**m['body'],'value_digest':'0'*64}
            forged['commits'][0]=sign_message('COMMIT',body,m['sender'],network.keys[m['sender']])
        before=canonical(replica.state)
        with pytest.raises(ProtocolRejected):replica._verify_commit(forged)
        assert canonical(replica.state)==before
        assert replica._verify_commit(qc)['view']==1
    finally:
        network.close()


@pytest.mark.parametrize('mode',[False,True])
@pytest.mark.parametrize('via',['order_vote','assistance'])
def test_new_engine_keeps_n_evidence_floor_and_cold_pending_recovery(tmp_path,mode,via):
    network=Network(tmp_path,digest_votes=mode)
    try:
        replica,_=network.higher_commit(via=via)
        lock=canonical(replica._slot()['order_lock'])
        output=replica.timeout()
        reports=[m for _,m in output if m['kind']=='VIEW_CHANGE']
        assert reports and {replica._verify_view_change(m)['view'] for m in reports}=={2}
        assert canonical(replica._slot()['order_lock'])==lock
        state,outbound=canonical(replica.store.load()),canonical(replica.store.outbound())
        replica.close();network.replicas['n3']=replica=network.open('n3')
        assert canonical(replica.store.load())==state and canonical(replica.store.outbound())==outbound
        for node in ('n0','n1','n2'):
            if replica.adapter.sequence==0:replica.receive(saved_message(network,'ORDER_VOTE',node))
        assert replica.adapter.sequence==1
    finally:
        network.close()


def test_digest_prepared_new_view_retains_highest_prepared_value(tmp_path):
    network=Network(tmp_path)
    try:
        network.pump(network.replicas['n0'].propose(deepcopy(network.command)),
            drop=lambda node,m:m['kind'] in {'COMMIT','ORDER_VOTE','ORDER_CERT'})
        assert all(r._slot()['prepared'] is not None for r in network.replicas.values())
        output=[]
        for node in network.names[:3]:output.extend(network.replicas[node].timeout())
        network.pump(output)
        assert all(r.adapter.sequence==1 for r in network.replicas.values())
        assert all(r.adapter.machine.application_state==network.command['state'] for r in network.replicas.values())
        assert any(m['kind']=='NEW_VIEW' for _,m in network.saved)
    finally:
        network.close()


def test_new_view_cannot_discard_genuine_committed_order_lock(tmp_path):
    network=Network(tmp_path)
    try:
        replica,_=network.higher_commit(via='assistance')
        reports=[]
        for node in ('n0','n1','n3'):
            output=network.replicas[node].timeout()
            reports.append(next(m for _,m in output if m['kind']=='VIEW_CHANGE'))
        message=sign_message('NEW_VIEW',{**replica._ctx(2),'view_changes':reports,'selected':None},
            'n2',network.keys['n2'])
        before=canonical(replica.state)
        with pytest.raises(ProtocolRejected,match='highest prepared'):
            replica.receive(message)
        assert canonical(replica.state)==before and replica._slot()['order_lock'] is not None
    finally:
        network.close()


def test_real_digest_phase_and_commit_certificate_reduce_encoded_repetition(tmp_path):
    command={'type':'APPLY','state':{'payload':'x'*20000}}
    old=Network(tmp_path/'full',digest_votes=False,command=command)
    new=Network(tmp_path/'digest',digest_votes=True,command=command)
    try:
        _,full=old.higher_commit(via='assistance');replica,compact=new.higher_commit(via='assistance')
        assert replica._verify_commit(compact)['value']==old.replicas['n3']._verify_commit(full)['value']
        assert len(canonical(compact))<len(canonical(full))/3
        assert len(canonical(saved_message(new,'PREPARE','n0')))<len(canonical(saved_message(old,'PREPARE','n0')))/10
        assert compact['prepared']['proposal']['body']['value']==full['prepared']['proposal']['body']['value']
    finally:
        old.close();new.close()


@pytest.mark.parametrize('mode',[False,True])
def test_disjoint_epoch_and_delayed_historical_order_keep_full_state_contract(tmp_path,mode):
    network=Network.__new__(Network)
    network.path,network.cls,network.scoped=tmp_path,DigestVoteReplica,False
    network.names=tuple('n'+str(i) for i in range(8))
    network.keys=fixture_keys(network.names,seed=2026137001)
    network.registry=public_registry(network.keys)
    network.config=Configuration('local',0,network.names[:4],'n0')
    network.digest_mode=mode;network.saved=[]
    network.replicas={node:network.open(node) for node in network.names}
    try:
        candidate=Configuration('local',1,network.names[4:],'n4',network.config.digest)
        network.pump(network.replicas['n0'].propose({'type':'PREPARE','candidate':candidate.to_dict(),'transition_id':'disjoint'}))
        old_order=saved_message(network,'ORDER_CERT','n0')
        votes=[]
        for node in candidate.members[:candidate.quorum]:
            replica=network.replicas[node];replica.persist_observer_state()
            votes.append(Vote(**replica.adapter.ready_vote(node,network.keys[node])))
        ready=Certificate('READY',canonical(network.replicas['n4'].adapter.machine.ready_content()).decode(),tuple(votes))
        network.pump(network.replicas['n0'].propose({'type':'ACTIVATE','transition_id':'disjoint','ready':ready.to_dict()}))
        command={'type':'APPLY','state':{'new_epoch_payload':True}}
        network.pump(network.replicas['n7'].propose(command))
        assert all(r.adapter.active.epoch==1 and r.adapter.sequence==3 for r in network.replicas.values())
        for replica in network.replicas.values():
            before=canonical(replica.state)
            replica.receive(deepcopy(old_order))
            assert canonical(replica.state)==before
            assert replica.adapter.machine.application_state==command['state']
        network.replicas['n5'].close();network.replicas['n5']=network.open('n5')
        assert network.replicas['n5'].adapter.active==candidate
        assert network.replicas['n5'].adapter.machine.application_state==command['state']
    finally:
        network.close()


def test_authenticated_future_view_commitments_do_not_install_a_view_or_value(tmp_path):
    network=Network(tmp_path)
    try:
        replica=network.replicas['n3']
        for kind in ('PREPARE','COMMIT'):
            for node in network.names[:3]:replica.receive(phase(network,node,kind,'0'*64,view=7))
        assert replica._slot()['view']==0
        assert replica._slot()['prepared'] is None and replica._slot()['commit_qc'] is None
        assert not replica._slot()['order_sent'] and replica.adapter.sequence==0
        replica._begin_view(1);replica._finish()
        before=canonical(replica.state)
        replica.receive(phase(network,'n0','PREPARE','1'*64,view=0))
        assert canonical(replica.state)==before
        with pytest.raises(ProtocolRejected,match='bounded receive window'):
            replica.receive(phase(network,'n0','COMMIT','0'*64,sequence=33))
        assert canonical(replica.state)==before
    finally:
        network.close()
