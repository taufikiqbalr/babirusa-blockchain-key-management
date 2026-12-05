"""Authenticated higher-view catch-up, local view changes and durable replay."""
from collections import deque
from copy import deepcopy
from types import MethodType, SimpleNamespace

import pytest

from abobft.common import Configuration, ProtocolRejected, canonical, fixture_keys, public_registry
from abobft.stage2.application import Stage2Adapter
from abobft.stage2.wire import sign_message
from abobft.stage4.assistance import CommitAssistance
from abobft.stage5c.compaction import install_compaction
from abobft.stage6j.voting import ScopedReceiveReplica
from abobft.stage6n.voting import EvidenceFloorReplica


class Network:
    """One actual signature per independent replica; deterministic delivery."""
    names = ('n0', 'n1', 'n2', 'n3')

    def __init__(self, path, *, cls=EvidenceFloorReplica, scoped=True, command=None):
        self.path, self.cls, self.scoped = path, cls, scoped
        self.keys = fixture_keys(self.names, seed=2026136001)
        self.registry = public_registry(self.keys)
        self.config = Configuration('local', 0, self.names, 'n0')
        self.replicas = {name:self.open(name) for name in self.names}
        self.command = command or {'type':'APPLY', 'state':{'value':'signed higher-view decision'}}
        self.saved = []

    def open(self, node):
        result = self.cls(node, self.keys[node], self.registry,
            Stage2Adapter(self.config, self.registry), self.path/(node+'.sqlite'),
            participants=self.names, scoped_receive=self.scoped)
        install_compaction(result)
        return result

    def pump(self, output, *, drop=lambda node,message:False):
        pending = deque(output)
        count = 0
        while pending:
            node, message = pending.popleft()
            self.saved.append((node,deepcopy(message)))
            if not drop(node,message):
                pending.extend(self.replicas[node].receive(deepcopy(message)))
            count += 1
            assert count < 20000

    def higher_commit(self, *, via='order_vote'):
        # All four learn the ordinary request, but n3 misses the higher-view
        # election/prepare/commit traffic.  Three independent voters obtain a
        # real view-1 commit proof without assembling a stable ORDER quorum.
        output = self.replicas['n0'].propose(deepcopy(self.command))
        self.pump(output,drop=lambda node,m:m['kind']!='REQUEST')
        output = []
        for node in self.names[:3]:
            output.extend(self.replicas[node].timeout())
        self.pump(output,drop=lambda node,m:node=='n3' or m['kind'] in {'ORDER_VOTE','ORDER_CERT'})
        qc = deepcopy(self.replicas['n0']._slot()['commit_qc'])
        assert qc['prepared']['proposal']['body']['view']==1
        target = self.replicas['n3']
        if via=='order_vote':
            message = next(m for _,m in self.saved
                if m['kind']=='ORDER_VOTE' and m['sender']=='n0')
            target.receive(deepcopy(message))
        elif via=='assistance':
            CommitAssistance(SimpleNamespace(replica=target)).install(qc)
        else:
            raise AssertionError(via)
        assert target.adapter.sequence==0
        assert target._slot()['view']==0
        assert target._verify_prepared(target._slot()['prepared'])['view']==1
        assert target._verify_commit(target._slot()['commit_qc'])['view']==1
        assert target._slot()['order_lock'] is not None
        return target, qc

    def old_view_changes(self):
        return {m['sender']:deepcopy(m) for _,m in self.saved
                if m['kind']=='VIEW_CHANGE' and m['body']['view']==1}

    def close(self):
        for replica in self.replicas.values():
            replica.close()


@pytest.mark.parametrize('scoped',[False,True])
@pytest.mark.parametrize('via',['order_vote','assistance'])
def test_authentic_higher_view_commit_reproduces_legacy_timer_rejection(tmp_path,scoped,via):
    network=Network(tmp_path,cls=ScopedReceiveReplica,scoped=scoped)
    try:
        replica,_=network.higher_commit(via=via)
        durable=canonical(replica.store.load())
        with pytest.raises(ProtocolRejected,match='prepared evidence is not older than target view'):
            replica.timeout()
        # Existing failure supervision stops the node; invalid self-output was
        # volatile, never committed or returned for transport delivery.
        assert canonical(replica.store.load())==durable
        assert replica._slot()['view']==1
    finally:
        network.close()


@pytest.mark.parametrize('scoped',[False,True])
@pytest.mark.parametrize('via',['order_vote','assistance'])
def test_timeout_targets_later_than_real_higher_evidence_and_cold_restarts(tmp_path,scoped,via):
    network=Network(tmp_path,scoped=scoped)
    try:
        replica,_=network.higher_commit(via=via)
        old_lock=canonical(replica._slot()['order_lock'])
        old_prepared=canonical(replica._slot()['prepared'])
        output=replica.timeout()
        reports=[m for _,m in output if m['kind']=='VIEW_CHANGE']
        assert reports and {m['body']['view'] for m in reports}=={2}
        for message in reports:
            assert replica._verify_view_change(message)['view']==2
        assert canonical(replica._slot()['order_lock'])==old_lock
        assert canonical(replica._slot()['prepared'])==old_prepared
        assert replica.receive_counters['view_floor_adjustments']==1
        durable=canonical(replica.store.load())
        outbound=canonical(replica.store.outbound())
        replica.close()
        network.replicas['n3']=replica=network.open('n3')
        assert canonical(replica.store.load())==durable
        assert canonical(replica.store.outbound())==outbound
        assert replica._slot()['view']==2
        # A stable quorum for the already committed value still finalizes the
        # same ORDER; raising a VC target has not installed another decision.
        message=next(m for _,m in network.saved
            if m['kind']=='ORDER_VOTE' and m['sender']=='n1')
        replica.receive(deepcopy(message))
        if replica.adapter.sequence==0:
            message=next(m for _,m in network.saved
                if m['kind']=='ORDER_VOTE' and m['sender']=='n2')
            replica.receive(deepcopy(message))
        assert replica.adapter.sequence==1
        assert replica.adapter.machine.application_state==network.command['state']
    finally:
        network.close()


@pytest.mark.parametrize('cls',[ScopedReceiveReplica,EvidenceFloorReplica])
@pytest.mark.parametrize('scoped',[False,True])
def test_f_plus_one_signed_catchup_uses_same_central_floor(tmp_path,cls,scoped):
    network=Network(tmp_path,cls=cls,scoped=scoped)
    try:
        replica,_=network.higher_commit(via='assistance')
        reports=network.old_view_changes()
        replica.receive(reports['n0'])
        before=canonical(replica.store.load())
        if cls is ScopedReceiveReplica:
            with pytest.raises(ProtocolRejected,match='prepared evidence is not older than target view'):
                replica.receive(reports['n1'])
            assert canonical(replica.store.load())==before
        else:
            output=replica.receive(reports['n1'])
            own=[m for _,m in output if m['kind']=='VIEW_CHANGE' and m['sender']=='n3']
            assert own and {m['body']['view'] for m in own}=={2}
            assert replica._slot()['view']==2
            assert replica.receive_counters['view_floor_adjustments']==1
            assert replica.adapter.sequence==0
    finally:
        network.close()


@pytest.mark.parametrize('attack',['prepared_signature','commit_signature','unsigned_high_view',
    'missing_prepared','subquorum','order_lock'])
def test_invalid_stored_reports_reject_before_any_view_or_output_mutation(tmp_path,attack):
    network=Network(tmp_path)
    try:
        replica,_=network.higher_commit(via='assistance')
        slot=replica._slot()
        if attack=='prepared_signature':
            slot['prepared']['prepares'][0]['signature']='00'*64
        elif attack=='commit_signature':
            slot['commit_qc']['commits'][0]['signature']='00'*64
        elif attack=='unsigned_high_view':
            slot['prepared']['proposal']['body']['view']=10**9
        elif attack=='missing_prepared':
            slot['prepared']=None
        elif attack=='subquorum':
            slot['commit_qc']['commits']=slot['commit_qc']['commits'][:1]
        else:
            slot['order_lock']['command']['state']={'different':True}
        before=canonical(replica.state)
        durable=canonical(replica.store.load())
        with pytest.raises(ProtocolRejected):
            replica.timeout()
        assert canonical(replica.state)==before
        assert canonical(replica.store.load())==durable
        assert not replica._out
    finally:
        network.close()


def test_two_fresh_valid_but_conflicting_reports_cannot_choose_a_floor(tmp_path):
    first=Network(tmp_path/'one')
    second=Network(tmp_path/'two',command={'type':'APPLY','state':{'different':True}})
    try:
        replica,_=first.higher_commit(via='assistance')
        _,other=second.higher_commit(via='assistance')
        replica._verify_commit(other)
        replica._slot()['commit_qc']=deepcopy(other)
        before=canonical(replica.state)
        with pytest.raises(ProtocolRejected,match='reports conflict'):
            replica.timeout()
        assert canonical(replica.state)==before
        assert not replica._out
    finally:
        first.close();second.close()


@pytest.mark.parametrize('target',[1,True,1.0])
def test_original_incoming_view_change_verifier_remains_strict(tmp_path,target):
    network=Network(tmp_path)
    try:
        replica,_=network.higher_commit(via='assistance')
        slot=replica._slot()
        body=dict(replica._ctx(target),prepared=deepcopy(slot['prepared']),
            commit_qc=deepcopy(slot['commit_qc']))
        message=sign_message('VIEW_CHANGE',body,'n3',network.keys['n3'])
        before=canonical(replica.state)
        with pytest.raises(ProtocolRejected):
            replica._verify_view_change(message)
        assert canonical(replica.state)==before
    finally:
        network.close()


def test_stale_request_remains_noop_and_larger_requested_target_is_preserved(tmp_path):
    network=Network(tmp_path)
    try:
        replica,_=network.higher_commit(via='assistance')
        replica._begin_view(7)
        assert replica._slot()['view']==7
        assert not replica.receive_counters['view_floor_adjustments']
        replica._finish()
        replica._slot()['prepared']={'invalid':'must not be inspected for stale input'}
        before=canonical(replica.state)
        replica._begin_view(6)
        assert canonical(replica.state)==before
        assert not replica._out
    finally:
        network.close()


@pytest.mark.parametrize('scoped',[False,True])
def test_ordinary_no_evidence_target_and_output_are_identical_to_previous_engine(tmp_path,scoped):
    old=Network(tmp_path/'old',cls=ScopedReceiveReplica,scoped=scoped)
    new=Network(tmp_path/'new',scoped=scoped)
    try:
        for network in (old,new):
            output=network.replicas['n0'].propose(deepcopy(network.command))
            network.pump(output,drop=lambda node,m:m['kind']!='REQUEST')
        a=old.replicas['n3'];b=new.replicas['n3']
        assert canonical(a.timeout())==canonical(b.timeout())
        assert canonical(a.state)==canonical(b.state)
        assert canonical(a.store.load())==canonical(b.store.load())
        assert canonical(a.store.outbound())==canonical(b.store.outbound())
        assert not b.receive_counters['view_floor_adjustments']
    finally:
        old.close();new.close()


def test_known_floor_extension_preserves_scoped_copy_eligibility(tmp_path):
    network=Network(tmp_path)
    try:
        assert all(r._supported_context() for r in network.replicas.values())
        output=network.replicas['n0'].propose(deepcopy(network.command))
        network.pump(output)
        assert all(r.adapter.sequence==1 for r in network.replicas.values())
        assert sum(r.receive_counters['scoped_snapshots'] for r in network.replicas.values())>0
        assert not any(r.receive_counters['fallback_contexts'] for r in network.replicas.values())
    finally:
        network.close()


@pytest.mark.parametrize('extension',['subclass','instance_hook','class_hook'])
def test_unknown_extensions_keep_original_full_copy_fallback(tmp_path,monkeypatch,extension):
    class UnknownReplica(EvidenceFloorReplica):
        pass
    network=Network(tmp_path,cls=UnknownReplica if extension=='subclass' else EvidenceFloorReplica)
    try:
        replica=network.replicas['n3']
        if extension=='instance_hook':
            original=replica._handle
            replica._handle=MethodType(lambda self,message:original(message),replica)
        elif extension=='class_hook':
            original=EvidenceFloorReplica._begin_view
            monkeypatch.setattr(EvidenceFloorReplica,'_begin_view',lambda self,view:original(self,view))
        assert not replica._supported_context()
        output=network.replicas['n0'].propose(deepcopy(network.command))
        message=next(m for node,m in output if node=='n3' and m['kind']=='REQUEST')
        replica.receive(message)
        assert replica.receive_counters['fallback_contexts']>0
        assert not replica.receive_counters['scoped_snapshots']
    finally:
        network.close()
