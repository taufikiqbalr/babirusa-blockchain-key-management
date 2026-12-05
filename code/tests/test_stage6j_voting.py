"""Real signed-message differential tests for scoped receive rollback ownership."""
from collections import Counter, deque
from copy import deepcopy
from types import MethodType

import pytest

from abobft.common import Certificate, Configuration, ProtocolRejected, Vote, canonical, fixture_keys, public_registry
from abobft.continuity import ContinuityLedger
from abobft.keys import KeyOwner
from abobft.stage2.application import Stage2Adapter
from abobft.stage2.storage import DurableStore
from abobft.stage2.voting import Replica
from abobft.stage2.wire import sign_message
from abobft.stage5c.compaction import SealedSlotStore, install_compaction
from abobft.stage6f.routing import RoutingReplica
from abobft.stage6j.voting import ScopedReceiveReplica


class Pair:
    def __init__(self, path, *, enabled=True, routing=False, compact=True, observers=0, ledger=False):
        self.path, self.enabled, self.routing, self.compact = path, enabled, routing, compact
        self.names = tuple(f"n{i}" for i in range(4+observers))
        self.keys = fixture_keys(self.names, seed=2026131701)
        self.registry = public_registry(self.keys)
        self.config = Configuration("local", 0, self.names[:4], self.names[0])
        self.ledger = ledger
        self.left, self.right = {}, {}
        for node in self.names:
            self.left[node] = self.open(node, proposed=False)
            self.right[node] = self.open(node, proposed=True)
        self.kinds = Counter()

    def open(self, node, *, proposed):
        cls = ScopedReceiveReplica if proposed else RoutingReplica
        kwargs = {"active_voting_only": self.routing}
        if proposed:
            kwargs["scoped_receive"] = self.enabled
        initial = ContinuityLedger('local').snapshot() if self.ledger else None
        adapter = Stage2Adapter(self.config, self.registry, initial, ledger=self.ledger)
        replica = cls(node, self.keys[node], self.registry, adapter,
            self.path/('right' if proposed else 'left')/(node+'.sqlite'),
            participants=self.names, **kwargs)
        if self.compact:
            install_compaction(replica)
        return replica

    def assert_equal(self):
        for node in self.names:
            a, b = self.left[node], self.right[node]
            assert canonical(a.state) == canonical(b.state)
            assert canonical(a.adapter.export_state()) == canonical(b.adapter.export_state())
            assert canonical(a.store.load()) == canonical(b.store.load())
            assert canonical(a.store.outbound()) == canonical(b.store.outbound())

    def deliver(self, node, message):
        left = self.left[node].receive(deepcopy(message))
        right = self.right[node].receive(deepcopy(message))
        assert canonical(left) == canonical(right)
        assert canonical(self.left[node].state) == canonical(self.right[node].state)
        self.kinds[message['kind']] += 1
        return left

    def pump(self, output, *, drop=lambda node, message: False):
        queue, seen = deque(output), []
        while queue:
            node, message = queue.popleft()
            if drop(node, message):
                continue
            seen.append((node, deepcopy(message)))
            queue.extend(self.deliver(node, message))
            assert len(seen) < 20000
        self.assert_equal()
        return seen

    def propose(self, command, *, node='n0', **kwargs):
        a = self.left[node].propose(deepcopy(command))
        b = self.right[node].propose(deepcopy(command))
        assert canonical(a) == canonical(b)
        return self.pump(a, **kwargs)

    def close(self):
        for replica in [*self.left.values(), *self.right.values()]:
            replica.close()


@pytest.mark.parametrize('value', [None, 0, 1, 'true', [], {}])
def test_flag_is_exact_boolean_before_storage(tmp_path, value):
    with pytest.raises(ProtocolRejected, match='boolean'):
        ScopedReceiveReplica(scoped_receive=value)
    assert not list(tmp_path.iterdir())


@pytest.mark.parametrize('enabled,routing,compact', [(False, False, False), (True, False, False),
    (True, False, True), (True, True, True)])
def test_real_quorum_messages_storage_and_repeated_envelopes_match_baseline(tmp_path, enabled, routing, compact):
    pair = Pair(tmp_path, enabled=enabled, routing=routing, compact=compact, observers=1)
    try:
        seen = []
        for counter in range(3):
            seen += pair.propose({'type':'APPLY','state':{'counter':counter,'payload':[counter]*8}})
        # Freshly authenticated historical envelopes retain ordinary handling.
        pair.pump(seen[:24])
        assert set(pair.kinds) >= {'REQUEST','PREPREPARE','PREPARE','COMMIT','ORDER_VOTE','ORDER_CERT'}
        assert {r.adapter.sequence for r in pair.right.values()} == {3}
        count = sum(r.receive_counters['scoped_snapshots'] for r in pair.right.values())
        assert (count > 0) is enabled
        assert not any(r.receive_counters['fallback_contexts'] or r.receive_counters['fallback_snapshots']
            for r in pair.right.values())
        if compact:
            assert all(type(r.store) is SealedSlotStore for r in pair.right.values())
            assert all(len(r.state['slots']) <= 1 for r in pair.right.values())
        for r in pair.right.values():
            assert r._scoped_receiver.__func__.__code__ is Replica.receive.__code__
    finally:
        pair.close()


def test_prepared_restart_and_quorum_view_changes_preserve_exact_output(tmp_path):
    pair = Pair(tmp_path, observers=1)
    try:
        command = {'type':'APPLY','state':{'committed_after_restart':True}}
        pair.propose(command, drop=lambda node,m:m['kind'] in {'COMMIT','ORDER_VOTE','ORDER_CERT'})
        assert all(r.status()['prepared'] for r in pair.right.values())
        for proposed, replicas in [(False,pair.left),(True,pair.right)]:
            replicas['n2'].close()
            replicas['n2'] = pair.open('n2', proposed=proposed)
        a,b=[],[]
        for node in ('n1','n2','n3'):
            a += pair.left[node].timeout()
            b += pair.right[node].timeout()
        assert canonical(a)==canonical(b)
        pair.pump(a,drop=lambda node,m:node=='n0' or m['sender']=='n0')
        assert {'VIEW_CHANGE','NEW_VIEW'} <= set(pair.kinds)
        assert all(pair.right[n].adapter.machine.application_state==command['state'] for n in ('n1','n2','n3'))
        assert all(pair.right[n].receive_counters['scoped_snapshots']>0 for n in ('n1','n2','n3'))
    finally:
        pair.close()


def test_quorum_signed_disjoint_epochs_and_observer_application_snapshots(tmp_path):
    pair=Pair(tmp_path,observers=4)
    try:
        candidate=Configuration('local',1,pair.names[4:8],'n4',pair.config.digest)
        pair.propose({'type':'PREPARE','candidate':candidate.to_dict(),'transition_id':'move'})
        votes=[]
        for node in candidate.members[:candidate.quorum]:
            pair.left[node].persist_observer_state();pair.right[node].persist_observer_state()
            a=pair.left[node].adapter.ready_vote(node,pair.keys[node])
            b=pair.right[node].adapter.ready_vote(node,pair.keys[node])
            assert a==b;votes.append(Vote(**a))
        ready=Certificate('READY',canonical(pair.left['n4'].adapter.machine.ready_content()).decode(),tuple(votes))
        pair.propose({'type':'ACTIVATE','transition_id':'move','ready':ready.to_dict()})
        pair.propose({'type':'APPLY','state':{'new_epoch':1}},node='n7')
        assert {r.adapter.active.epoch for r in pair.right.values()}=={1}
        assert {r.adapter.sequence for r in pair.right.values()}=={3}
        assert any(r.receive_counters['scoped_snapshots'] for r in pair.right.values())
    finally:
        pair.close()


def test_partial_prepared_mutation_exception_uses_scoped_snapshot_and_restores_values(tmp_path,monkeypatch):
    import abobft.stage2.voting as voting
    pair=Pair(tmp_path)
    try:
        a=pair.left['n0'].propose({'type':'APPLY','state':{'x':1}})
        b=pair.right['n0'].propose({'type':'APPLY','state':{'x':1}})
        assert canonical(a)==canonical(b)
        queue=deque(a)
        while queue:
            node,message=queue.popleft()
            slot=pair.left[node]._slot()
            if message['kind']=='PREPARE' and len(slot['prepares'].get('0',{}))==2 and slot['prepared'] is None:
                break
            queue.extend(pair.deliver(node,message))
        else:
            raise AssertionError('did not reach real prepared-quorum boundary')
        before=[canonical(pair.left[node].state),canonical(pair.right[node].state)]
        count=pair.right[node].receive_counters['scoped_snapshots']
        original=voting.sign_message
        def failed(kind,body,signer,key):
            if kind=='COMMIT' and signer==node:
                raise ProtocolRejected('injected signing failure after prepared mutation')
            return original(kind,body,signer,key)
        monkeypatch.setattr(voting,'sign_message',failed)
        for replica,expected in zip([pair.left[node],pair.right[node]],before):
            with pytest.raises(ProtocolRejected,match='injected'):
                replica.receive(deepcopy(message))
            assert canonical(replica.state)==expected
            assert not replica._out
        assert pair.right[node].receive_counters['scoped_snapshots']==count+1
        pair.assert_equal()
    finally:
        pair.close()


@pytest.mark.parametrize('attack',['signature','invalid_command','wrong_epoch','malformed_commit_proof'])
def test_invalid_current_messages_are_rejected_identically(tmp_path,attack):
    pair=Pair(tmp_path)
    try:
        replica=pair.left['n1']
        value=replica.adapter.machine.order_content({'type':'APPLY','state':{'x':1}})
        kind='PREPARE';body=dict(replica._ctx(0),value=value)
        if attack=='invalid_command':
            body['value']['command']={'type':'UNAUTHORIZED'}
        elif attack=='wrong_epoch':
            body['epoch']=1
        elif attack=='malformed_commit_proof':
            kind='ORDER_VOTE';body={'order':value,'vote':{'node':'n0','signature':'00'*64},'commit_qc':{}}
        message=sign_message(kind,body,'n0',pair.keys['n0'])
        if attack=='signature':message['signature']='00'*64
        for replicas in [pair.left,pair.right]:
            before=canonical(replicas['n1'].state)
            with pytest.raises(ProtocolRejected):replicas['n1'].receive(deepcopy(message))
            assert canonical(replicas['n1'].state)==before
        pair.assert_equal()
    finally:
        pair.close()


def test_future_message_ownership_and_multiple_successor_draining_match_baseline(tmp_path):
    pair=Pair(tmp_path,observers=1)
    try:
        certs=[]
        for i in range(3):
            seen=pair.propose({'type':'APPLY','state':{'i':i}},drop=lambda n,m:n=='n4')
            certs.append(next(deepcopy(m) for _,m in seen if m['kind']=='ORDER_CERT'))
        for index in [2,1]:
            message=deepcopy(certs[index]);pair.deliver('n4',message)
            expected=canonical(pair.right['n4'].state['future'])
            message['body'].clear()
            assert canonical(pair.right['n4'].state['future'])==expected
        assert len(pair.right['n4'].state['future'])==2
        pair.deliver('n4',certs[0])
        pair.assert_equal()
        assert pair.right['n4'].adapter.sequence==3
        assert not pair.right['n4'].state['future']
        assert pair.right['n4'].receive_counters['scoped_snapshots']>0
    finally:
        pair.close()


@pytest.mark.parametrize('extension',['successor_slot','history_alias','future_alias','out_alias','top_alias'])
def test_unsafe_aliases_and_preexisting_successor_slots_use_complete_snapshot(tmp_path,extension):
    pair=Pair(tmp_path,compact=False)
    try:
        r=pair.right['n1'];current=r._slot()
        if extension=='successor_slot':
            r.state['slots'][f'{r.adapter.active.digest}:2']=deepcopy(current)
        elif extension=='history_alias':
            r.state['history'].append(current['order_votes'])
            # Keep a structurally consistent length so ownership catches it.
            r.adapter.history.machine._sequence=1
            r.state['slots']={r._slot_key():current}
        elif extension=='future_alias':
            r.state['future'].append({'shared':current['order_votes']})
        elif extension=='out_alias':
            r.state['future'].append({'shared':r._out})
        else:
            r.state['future']=r.state['history']
        assert r._rollback_plan(r.state) is None
        before=canonical(r.state)
        snapshot=r._receive_copy(r.state)
        assert canonical(snapshot)==before
        assert snapshot is not r.state
        assert snapshot['history'] is not r.state['history']
        assert r.receive_counters['fallback_snapshots']==1
        assert r.receive_counters['scoped_snapshots']==0
    finally:
        pair.close()


@pytest.mark.parametrize('extension',['instance_handler','replica_subclass','store_subclass','store_hook','adapter_callback'])
def test_unknown_extension_contracts_retain_ordinary_receive(tmp_path,extension):
    pair=Pair(tmp_path,compact=False)
    try:
        r=pair.right['n1']
        if extension=='instance_handler':
            r._handle=MethodType(lambda self,message:Replica._handle(self,message),r)
        elif extension=='replica_subclass':
            class Extension(ScopedReceiveReplica):pass
            r.__class__=Extension
        elif extension=='store_subclass':
            class ExtensionStore(DurableStore):pass
            r.store.__class__=ExtensionStore
        elif extension=='store_hook':
            r.store.persist=MethodType(lambda self,state,outbound=():DurableStore.persist(self,state,outbound),r.store)
        else:
            r.adapter.machine._application_validator=lambda old,new:True
        request=sign_message('REQUEST',dict(r._ctx(),command={'type':'APPLY','state':{}}),'n0',pair.keys['n0'])
        r.receive(request)
        assert r.receive_counters['fallback_contexts']==1
        assert not r.receive_counters['scoped_snapshots']
    finally:
        pair.close()


def test_scoped_snapshot_is_value_equal_and_shares_only_immutable_payloads(tmp_path):
    pair=Pair(tmp_path,compact=False)
    try:
        pair.propose({'type':'APPLY','state':{'old_payload':[1,2,3]}})
        r=pair.right['n1'];r.status()
        snapshot=r._receive_copy(r.state)
        assert canonical(snapshot)==canonical(deepcopy(r.state))
        assert snapshot['history'] is not r.state['history']
        assert snapshot['history'][0] is r.state['history'][0]
        assert snapshot['slots'][r._slot_key()] is not r.state['slots'][r._slot_key()]
        current=snapshot['slots'][r._slot_key()]
        current['view']=99
        assert r._slot()['view']==0
        assert r.receive_counters['scoped_snapshots']>0
    finally:
        pair.close()


def test_real_ledger_signatures_and_external_validity_remain_authoritative(tmp_path):
    pair=Pair(tmp_path,ledger=True)
    try:
        owner=KeyOwner(2026131701,'local',0)
        operation=owner.operation('register',0)
        state=ContinuityLedger('local').candidate_operations([operation])
        pair.propose({'type':'APPLY','state':state})
        right=pair.right['n1']
        assert right._supported_context()
        forged=deepcopy(state);forged['operations'].clear()
        value=right.adapter.machine.order_content({'type':'APPLY','state':forged})
        message=sign_message('PREPARE',dict(right._ctx(0),value=value),'n0',pair.keys['n0'])
        count=right.receive_counters['scoped_snapshots']
        for replicas in [pair.left,pair.right]:
            before=canonical(replicas['n1'].state)
            with pytest.raises(ProtocolRejected):replicas['n1'].receive(deepcopy(message))
            assert canonical(replicas['n1'].state)==before
            assert operation['operation_id'] in replicas['n1'].adapter.machine.application_state['operations']
        assert right.receive_counters['scoped_snapshots']==count+1
        pair.assert_equal()
    finally:
        pair.close()


def test_changed_class_handler_retains_ordinary_extension_contract(tmp_path,monkeypatch):
    pair=Pair(tmp_path)
    try:
        right=pair.right['n1'];original=RoutingReplica._finish;called=[]
        def hooked(self):
            called.append(self.node_id)
            return original(self)
        monkeypatch.setattr(RoutingReplica,'_finish',hooked)
        request=sign_message('REQUEST',dict(right._ctx(),command={'type':'APPLY','state':{}}),'n0',pair.keys['n0'])
        pair.deliver('n1',request)
        assert called==['n1','n1']
        assert right.receive_counters['fallback_contexts']==1
        assert right.receive_counters['scoped_snapshots']==0
    finally:
        pair.close()


def test_storage_failure_retains_original_durable_prefix_and_restart(tmp_path,monkeypatch):
    import abobft.stage5c.compaction as compaction
    pair=Pair(tmp_path)
    try:
        pair.propose({'type':'APPLY','state':{'stable':1}})
        left,right=pair.left['n1'],pair.right['n1']
        before=canonical(right.store.load())
        request=sign_message('REQUEST',dict(right._ctx(),command={'type':'APPLY','state':{'next':2}}),'n0',pair.keys['n0'])
        original=compaction.canonical
        def failed(value):
            if isinstance(value,dict) and set(value)>={'slots','history','future','requests'}:
                raise OSError('injected persistence failure')
            return original(value)
        monkeypatch.setattr(compaction,'canonical',failed)
        for replica in [left,right]:
            with pytest.raises(OSError,match='injected'):replica.receive(deepcopy(request))
            assert canonical(replica.store.load())==before
        assert right.receive_counters['scoped_snapshots']>0
        monkeypatch.setattr(compaction,'canonical',original)
        for proposed,replicas in [(False,pair.left),(True,pair.right)]:
            replicas['n1'].close();replicas['n1']=pair.open('n1',proposed=proposed)
        pair.assert_equal()
        assert pair.right['n1'].adapter.machine.application_state=={'stable':1}
    finally:
        pair.close()
