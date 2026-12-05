"""Batch witnesses compose real authenticated primitives, never synthesize QCs."""
from collections import deque
from copy import deepcopy

import pytest

from abobft.common import Certificate, ProtocolRejected, canonical, digest
from abobft.continuity import ContinuityLedger
from abobft.harness import FixtureHierarchy
from abobft.keys import KeyOwner
from abobft.stage2.application import Stage2Adapter
from abobft.stage2.voting import Replica
from abobft.stage6g.receipts import candidate_compact_parent_receipt
from abobft.stage6k.batches import (BATCH_FIELD, BATCH_SCHEMA, MAX_BATCH_STEPS,
    MAX_BATCH_OPERATIONS, MAX_BATCH_WITNESS_BYTES, candidate_batch,
    source_export_reference, validate_batch_transition)
from abobft.validation import LedgerValidator
from test_stage3_evidence import close_book, make_book
from test_stage6g_replay import assumed_cycle


def intent(kind, certificate):
    return {"kind": kind, "checkpoint": certificate.to_dict()}


def two_exports(seed=2026132701):
    fixture=FixtureHierarchy(seed=seed)
    owner=KeyOwner(seed,'local-0',0)
    first=fixture.append_operations('local-0',[owner.operation('register',0)])
    cp1=fixture.checkpoint('local-0',first);fixture.queue(cp1)
    second=fixture.append_operations('local-0',[owner.operation('rotate',1)])
    cp2=fixture.checkpoint('local-0',second);fixture.queue(cp2)
    return fixture,owner,cp1,cp2


def regional_candidate():
    fixture,owner,cp1,cp2=two_exports()
    before=fixture.ledger('regional-0').snapshot()
    state=candidate_batch(fixture.ledger('regional-0'),
        [intent('accept_checkpoint',cp1),intent('accept_checkpoint',cp2)],
        fixture.histories,fixture.parents)
    return fixture,owner,cp1,cp2,before,state


def validate(fixture,chain,before,state):
    validator=LedgerValidator(chain,fixture.histories,fixture.parents)
    assert set(vars(validator))=={'chain','histories','parent_by_chain'}
    return validator(before,state)


def test_two_ancestral_acceptances_and_two_source_receipts_need_only_two_apply_positions():
    fixture,_,cp1,cp2,before,state=regional_candidate()
    assert validate(fixture,'regional-0',before,state)
    assert set(state['anchors'])=={cp1.digest,cp2.digest}
    assert state['source_heads']['local-0']==cp2.digest
    parent=fixture.apply('regional-0',state)
    previous=fixture.ledger('local-0').snapshot()
    receipts=candidate_batch(fixture.ledger('local-0'),[
        {'kind':'parent_receipt','checkpoint_digest':cp.digest,'parent_order':parent.to_dict()}
        for cp in (cp1,cp2)],fixture.histories,fixture.parents)
    assert validate(fixture,'local-0',previous,receipts)
    assert not receipts['pending_exports'] and len(receipts['receipts'])==2
    assert all('parent_certificate' not in row for row in receipts['receipts'].values())
    fixture.apply('local-0',receipts)
    assert fixture.histories['regional-0'].sequence==1
    assert fixture.histories['local-0'].sequence==5
    witness=receipts[BATCH_FIELD]
    assert set(witness)=={'schema','previous_state','steps'}
    assert 'parent_certificate' not in canonical(witness).decode()
    assert len(canonical(witness))<MAX_BATCH_WITNESS_BYTES


def test_key_update_with_export_covers_only_the_previously_finalized_source_apply():
    fixture=FixtureHierarchy(seed=2026132702);owner=KeyOwner(2026132702,'local-0',0)
    first=fixture.append_operations('local-0',[owner.operation('register',0)])
    checkpoint=fixture.checkpoint('local-0',first)
    rotation=owner.operation('rotate',1)
    state=candidate_batch(fixture.ledger('local-0'),[
        {'kind':'key_update','operations':[rotation]},intent('queue_export',checkpoint)],
        fixture.histories,fixture.parents)
    before=fixture.ledger('local-0').snapshot()
    assert validate(fixture,'local-0',before,state)
    fixture.apply('local-0',state)
    ledger=fixture.ledger('local-0')
    assert ledger.unexported_operation_ids('regional-0')==[rotation['operation_id']]
    assert checkpoint.body['operation_ids']==['register']
    reference=source_export_reference(checkpoint,fixture.histories['local-0'])
    assert reference['sequence']==2


def test_historical_exports_and_receipts_remain_valid_across_disjoint_certified_epochs():
    fixture,_,cp1,cp2=two_exports(seed=2026132710)
    for chain in ('local-0','regional-0'):
        old=fixture.histories[chain].active
        incoming=fixture.candidate(chain)
        assert not set(old.members)&set(incoming.members)
        fixture.prepare(chain,incoming);fixture.activate(chain,fixture.ready(chain))
    before=fixture.ledger('regional-0').snapshot()
    state=candidate_batch(fixture.ledger('regional-0'),
        [intent('accept_checkpoint',cp1),intent('accept_checkpoint',cp2)],fixture.histories,fixture.parents)
    assert validate_batch_transition(before,state,'regional-0',fixture.histories,fixture.parents)
    parent=fixture.apply('regional-0',state)
    assert parent.body['epoch']==1 and cp1.body['epoch']==cp2.body['epoch']==0
    received=candidate_batch(fixture.ledger('local-0'),[
        {'kind':'parent_receipt','checkpoint_digest':cp.digest,'parent_order':parent.to_dict()}
        for cp in (cp1,cp2)],fixture.histories,fixture.parents)
    fixture.apply('local-0',received)
    assert not fixture.ledger('local-0').snapshot()['pending_exports']
    assert all(row['parent_epoch']==1 for row in received['receipts'].values())


def test_second_batch_replaces_only_bounded_witness_and_ordinary_primitives_preserve_it():
    fixture=FixtureHierarchy(seed=2026132703)
    for number in range(2):
        previous=fixture.ledger('local-0').snapshot()
        operations=[KeyOwner(2026132703,'local-0',number*8+i).operation(f'op-{number}-{i}',i)
            for i in range(MAX_BATCH_STEPS)]
        state=candidate_batch(fixture.ledger('local-0'),
            [{'kind':'key_update','operations':[op]} for op in operations],fixture.histories,fixture.parents)
        assert state[BATCH_FIELD]['previous_state']==digest(previous)
        assert len(state[BATCH_FIELD]['steps'])==8
        assert set(state[BATCH_FIELD])=={'schema','previous_state','steps'}
        assert not isinstance(state[BATCH_FIELD]['previous_state'],dict)
        fixture.apply('local-0',state)
    owner=KeyOwner(2026132703,'local-0',20)
    previous=fixture.ledger('local-0').snapshot()
    ordinary=fixture.ledger('local-0').candidate_operations([owner.operation('ordinary',5)])
    assert ordinary[BATCH_FIELD]==previous[BATCH_FIELD]
    assert validate(fixture,'local-0',previous,ordinary)
    fixture.apply('local-0',ordinary)
    assert fixture.ledger('local-0').snapshot()[BATCH_FIELD]==state[BATCH_FIELD]


@pytest.mark.parametrize('attack',['version','base_digest','previous_witness','omitted_step','too_many_steps',
    'unknown_kind','duplicate_step','reordered_ancestry','hidden_operation_removal','hidden_anchor',
    'boolean_sequence','float_sequence','wrong_export_digest','source_before_export','forged_checkpoint_quorum',
    'oversized_witness'])
def test_malicious_batch_witness_or_final_state_is_rejected_without_mutation(attack):
    fixture,_,cp1,cp2,before,state=regional_candidate()
    bad=deepcopy(state);witness=bad[BATCH_FIELD]
    if attack=='version':witness['schema']='abobft-ledger-batch/v2'
    elif attack=='base_digest':witness['previous_state']='0'*64
    elif attack=='previous_witness':witness['previous_witness']={}
    elif attack=='omitted_step':witness['steps']=witness['steps'][:1]
    elif attack=='too_many_steps':witness['steps']*=5
    elif attack=='unknown_kind':witness['steps'][0]['kind']='control'
    elif attack=='duplicate_step':witness['steps'][1]=deepcopy(witness['steps'][0])
    elif attack=='reordered_ancestry':witness['steps'].reverse()
    elif attack=='hidden_operation_removal':bad['operations'].pop('register')
    elif attack=='hidden_anchor':bad['anchors']['0'*64]=cp1.to_dict()
    elif attack=='boolean_sequence':witness['steps'][0]['source_export']['sequence']=True
    elif attack=='float_sequence':witness['steps'][0]['source_export']['sequence']=2.0
    elif attack=='wrong_export_digest':witness['steps'][0]['source_export']['order']='f'*64
    elif attack=='source_before_export':
        record=fixture.histories['local-0'].order_record(1)
        witness['steps'][0]['source_export']={'sequence':1,'order':Certificate.from_dict(record).digest}
    elif attack=='oversized_witness':witness['steps'][0]['unexpected_payload']='x'*MAX_BATCH_WITNESS_BYTES
    else:bad['anchors'][cp1.digest]['signatures']=bad['anchors'][cp1.digest]['signatures'][:1]
    snapshot=fixture.histories['regional-0'].to_dict()
    with pytest.raises(ProtocolRejected):validate(fixture,'regional-0',before,bad)
    assert fixture.histories['regional-0'].to_dict()==snapshot
    assert fixture.ledger('regional-0').snapshot()==before


def test_each_referenced_source_order_quorum_is_freshly_verified():
    fixture,_,_,_,before,state=regional_candidate()
    reference=state[BATCH_FIELD]['steps'][0]['source_export']
    fixture.histories['local-0']._orders[reference['sequence']-1]['signatures'][0]['signature']='00'*64
    with pytest.raises(ProtocolRejected):validate(fixture,'regional-0',before,state)
    assert fixture.ledger('regional-0').snapshot()==before


@pytest.mark.parametrize('field,value',[('parent_order','0'*64),('parent_sequence',True),
    ('parent_sequence',1.0),('parent_chain','global-0'),('application_height',False)])
def test_batch_receipt_metadata_cannot_weaken_exact_parent_proof(field,value):
    fixture,_,cp1,cp2,_,state=regional_candidate()
    parent=fixture.apply('regional-0',state)
    before=fixture.ledger('local-0').snapshot()
    received=candidate_batch(fixture.ledger('local-0'),[
        {'kind':'parent_receipt','checkpoint_digest':cp.digest,'parent_order':parent.to_dict()}
        for cp in (cp1,cp2)],fixture.histories,fixture.parents)
    bad=deepcopy(received);bad['receipts'][cp1.digest][field]=value
    with pytest.raises(ProtocolRejected):validate(fixture,'local-0',before,bad)
    assert fixture.ledger('local-0').snapshot()==before


def test_valid_checkpoint_quorum_without_durable_source_export_cannot_enter_batch():
    fixture=FixtureHierarchy(seed=2026132704);owner=KeyOwner(2026132704,'local-0',0)
    source=fixture.append_operations('local-0',[owner.operation('register',0)])
    checkpoint=fixture.checkpoint('local-0',source)
    regional_owner=KeyOwner(2026132704,'regional-0',1)
    intents=[intent('accept_checkpoint',checkpoint),
        {'kind':'key_update','operations':[regional_owner.operation('parent-key',2)]}]
    before=fixture.ledger('regional-0').snapshot()
    with pytest.raises(ProtocolRejected,match='queued export'):
        candidate_batch(fixture.ledger('regional-0'),intents,fixture.histories,fixture.parents)
    assert fixture.ledger('regional-0').snapshot()==before


def test_queue_and_receipt_cannot_create_then_discharge_never_durable_debt_in_one_batch():
    fixture=FixtureHierarchy(seed=2026132705);owner=KeyOwner(2026132705,'local-0',0)
    source=fixture.append_operations('local-0',[owner.operation('register',0)])
    checkpoint=fixture.checkpoint('local-0',source)
    # Legacy single-accept validity is intentionally unchanged; the fixture's
    # direct parent candidate can exist without the relay's transport premise.
    parent=fixture.apply('regional-0',fixture.ledger('regional-0').candidate_accept_checkpoint(
        checkpoint,fixture.histories['local-0']))
    with pytest.raises(ProtocolRejected,match='pending before'):
        candidate_batch(fixture.ledger('local-0'),[
            intent('queue_export',checkpoint),{'kind':'parent_receipt',
                'checkpoint_digest':checkpoint.digest,'parent_order':parent.to_dict()}],
            fixture.histories,fixture.parents)
    assert not fixture.ledger('local-0').snapshot()['pending_exports']
    assert not fixture.ledger('local-0').snapshot()['receipts']


@pytest.mark.parametrize('count,accepted',[(31,True),(32,False)])
def test_new_operation_bound_includes_operations_in_accepted_checkpoints(count,accepted):
    fixture=FixtureHierarchy(seed=2026132706)
    originals=[KeyOwner(2026132706,'local-0',i).operation(f'original-{i}',i) for i in range(count)]
    source=fixture.append_operations('local-0',originals)
    checkpoint=fixture.checkpoint('local-0',source);fixture.queue(checkpoint)
    extra=KeyOwner(2026132706,'regional-0',0).operation('regional-key',33)
    intents=[intent('accept_checkpoint',checkpoint),{'kind':'key_update','operations':[extra]}]
    if accepted:
        state=candidate_batch(fixture.ledger('regional-0'),intents,fixture.histories,fixture.parents)
        assert len(state['operations'])==MAX_BATCH_OPERATIONS
    else:
        with pytest.raises(ProtocolRejected,match='new original operations'):
            candidate_batch(fixture.ledger('regional-0'),intents,fixture.histories,fixture.parents)


@pytest.mark.parametrize('attack',['one_step','nine_steps','empty_ops','repeated_operation','unknown_intent',
    'receipt_without_debt','no_effect','too_many_operation_refs','witness_byte_bound'])
def test_compiler_rejects_invalid_or_ineffective_prefix_without_changing_input(attack):
    fixture=FixtureHierarchy(seed=2026132707);owner=KeyOwner(2026132707,'local-0',0)
    register=owner.operation('register',0);rotate=owner.operation('rotate',1)
    first={'kind':'key_update','operations':[register]};second={'kind':'key_update','operations':[rotate]}
    intents=[first,second]
    if attack=='one_step':intents=[first]
    elif attack=='nine_steps':intents=[first]*9
    elif attack=='empty_ops':intents[1]={'kind':'key_update','operations':[]}
    elif attack=='repeated_operation':intents[1]=first
    elif attack=='unknown_intent':intents[1]={'kind':[]}
    elif attack=='receipt_without_debt':intents[1]={'kind':'parent_receipt','checkpoint_digest':'0'*64,'parent_order':{}}
    elif attack=='no_effect':
        fixture.append_operations('local-0',[register])
    elif attack=='too_many_operation_refs':
        intents=[{'kind':'key_update','operations':[KeyOwner(2026132707,'local-0',i).operation(f'id-{i}',i)
            for i in range(32)]},second]
    else:
        # Genuine owner signatures still cannot turn the bounded witness into
        # an unbounded carrier. The ordinary single-intent API remains intact.
        long_owner=KeyOwner(2026132707,'local-0',2)
        intents=[{'kind':'key_update','operations':[long_owner.operation('x'*20000,0)]},first]
    before=fixture.ledger('local-0').snapshot();owned=deepcopy(intents)
    with pytest.raises(ProtocolRejected):candidate_batch(fixture.ledger('local-0'),intents,fixture.histories,fixture.parents)
    assert intents==owned and fixture.ledger('local-0').snapshot()==before


@pytest.mark.parametrize('own',['local-0','regional-0','global-0'])
def test_mixed_legacy_and_batch_lifecycles_replay_through_ordinary_adapter_and_cold_journal(tmp_path,own):
    fixture=FixtureHierarchy(seed=2026132708);owner=KeyOwner(2026132708,'local-0',0)
    assumed_cycle(fixture,owner.operation('register',0),compact=False)
    rotation=fixture.append_operations('local-0',[owner.operation('rotate',1)])
    checkpoint=fixture.checkpoint('local-0',rotation);fixture.queue(checkpoint)
    parent=fixture.deliver(checkpoint)
    revocation=owner.operation('revoke',2,'revoke')
    state=candidate_batch(fixture.ledger('local-0'),[
        {'kind':'parent_receipt','checkpoint_digest':checkpoint.digest,'parent_order':parent.to_dict()},
        {'kind':'key_update','operations':[revocation]}],fixture.histories,fixture.parents)
    source=fixture.apply('local-0',state)
    final_checkpoint=fixture.checkpoint('local-0',source);fixture.queue(final_checkpoint)
    final_parent=fixture.deliver(final_checkpoint)
    fixture.apply('local-0',candidate_compact_parent_receipt(fixture.ledger('local-0'),final_parent,
        fixture.histories['regional-0'],final_checkpoint.digest))
    upper=fixture.checkpoint('regional-0',final_parent);fixture.queue(upper)
    global_order=fixture.deliver(upper)
    fixture.apply('regional-0',candidate_compact_parent_receipt(fixture.ledger('regional-0'),global_order,
        fixture.histories['global-0'],upper.digest))
    path=tmp_path/'journal.sqlite';book=make_book(path,fixture,chain=own)
    try:
        for record in fixture.orders:book.install([{k:record[k] for k in ('chain','certificate')}])
        expected=canonical({c:h.to_dict() for c,h in book.adapter.proofs.items()});exported=book.export()
    finally:close_book(book)
    restored=make_book(path,fixture,chain=own)
    try:
        assert canonical({c:h.to_dict() for c,h in restored.adapter.proofs.items()})==expected
        assert restored.export()==exported
        assert restored.adapter.machine.application_state['key_records'][owner.owner_id]==revocation
    finally:close_book(restored)


def test_four_real_voters_finalize_batch_and_restart_without_new_epoch_or_wire_format(tmp_path):
    fixture=FixtureHierarchy(seed=2026132709);chain='local-0';members=fixture.genesis[chain].members
    replicas={}
    initial=ContinuityLedger(chain).snapshot()
    def open_replica(node):
        adapter=Stage2Adapter(fixture.genesis[chain],fixture.registry,initial,ledger=True,parents=fixture.parents)
        return Replica(node,fixture.keys[node],fixture.registry,adapter,tmp_path/(node.replace('/','_')+'.sqlite'),
            participants=members)
    try:
        for node in members:replicas[node]=open_replica(node)
        operations=[KeyOwner(2026132709,chain,i).operation(f'op-{i}',i) for i in range(2)]
        adapter=replicas[members[0]].adapter
        state=candidate_batch(ContinuityLedger(chain,adapter.machine.application_state),
            [{'kind':'key_update','operations':[op]} for op in operations],adapter.proofs,adapter.parents)
        queue=deque(replicas[members[0]].propose({'type':'APPLY','state':state}))
        while queue:
            recipient,message=queue.popleft();queue.extend(replicas[recipient].receive(message))
        assert {r.adapter.sequence for r in replicas.values()}=={1}
        assert all(r.adapter.machine.application_state==state for r in replicas.values())
        assert all(len(Certificate.from_dict(r.history()[0]).signatures)>=3 for r in replicas.values())
        for node in members:
            replicas[node].close();replicas[node]=open_replica(node)
            assert replicas[node].adapter.machine.application_state==state
        invalid=deepcopy(state);invalid[BATCH_FIELD]['previous_state']='0'*64
        before=replicas[members[0]].history()
        with pytest.raises(ProtocolRejected):replicas[members[0]].propose({'type':'APPLY','state':invalid})
        assert replicas[members[0]].history()==before
    finally:
        for replica in replicas.values():replica.close()
