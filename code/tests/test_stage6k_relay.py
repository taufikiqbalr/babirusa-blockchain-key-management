"""Causal retry scheduling over signed assumed logs; no speed/BFT claims."""
import asyncio
from copy import deepcopy
import json

import pytest

from abobft.common import Certificate, ProtocolRejected, canonical
from abobft.continuity import ContinuityLedger, EpochHistory
from abobft.stage6k.relay import AncestryRelayService
from test_stage3_relay import AssumedLogCluster


def create(cluster, enabled=True):
    config=deepcopy(cluster.config)
    config['stage6k']={'ancestry_first_debt':enabled}
    return AncestryRelayService(cluster.relay('local-0').runtime,config,clock=cluster.clock)


def exports(cluster,count=3):
    result=[]
    for number in range(count):
        cluster.append(f'key-{number}',owner_seed=7300+number)
        source=Certificate.from_dict(cluster.fixture.orders[-1]['certificate'])
        checkpoint=cluster.fixture.checkpoint('local-0',source)
        cluster.fixture.queue(checkpoint)
        result.append(checkpoint)
    return result


def ready(relay):
    state=relay._ledger().snapshot()
    relay._record_retries(state['pending_exports'])
    return relay._due_debt_rows(state)


@pytest.mark.parametrize('value',[None,0,1,'true',[],{'ancestry_first_debt':None},
                                 {'ancestry_first_debt':0},{'ancestry_first_debt':1},
                                 {'ancestry_first_debt':'true'}])
def test_flag_is_strict_boolean_before_any_runtime_access(value):
    with pytest.raises(ValueError,match='explicitly boolean'):
        AncestryRelayService(None,{'stage6k':value})


@pytest.mark.parametrize('configured',[False,True])
def test_disabled_and_default_delegate_to_exact_legacy_delivery(configured):
    first,second=AssumedLogCluster(),AssumedLogCluster()
    try:
        exports(first,2);exports(second,2)
        legacy=first.relay('local-0')
        config=deepcopy(second.config)
        if configured:config['stage6k']={'ancestry_first_debt':False}
        candidate=AncestryRelayService(second.relay('local-0').runtime,config,clock=second.clock)
        assert not candidate.ancestry_first_debt
        asyncio.run(legacy._deliver_one());asyncio.run(candidate._deliver_one())
        assert canonical(first.fixture.export())==canonical(second.fixture.export())
        assert canonical(first.requests)==canonical(second.requests)
        assert legacy.snapshot()['retry_schedule']==candidate.snapshot()['retry_schedule']
        assert not [key for key in candidate.counters if key.startswith('ancestry_')]
    finally:first.close();second.close()


def test_new_descendant_cannot_preempt_unaccepted_owed_ancestor():
    cluster=AssumedLogCluster()
    try:
        one,two,three=exports(cluster)
        relay=create(cluster);ready(relay)
        # Reproduce the legacy admission bias explicitly: every fresh child
        # sorts before an older attempted ancestor, despite causal dependency.
        with relay.connection:
            relay.connection.execute('UPDATE stage3_relay_retry SET turn=20 WHERE checkpoint=?',(one.digest,))
            relay.connection.execute('UPDATE stage3_relay_retry SET turn=0 WHERE checkpoint!=?',(one.digest,))
        before=canonical(cluster.fixture.export())
        assert ready(relay)==[(one.digest,0)]
        assert canonical(cluster.fixture.export())==before
        assert len(relay.snapshot()['retry_schedule'])==3
        assert relay.counters['ancestry_parent_predecessor_unaccepted']>=2
    finally:cluster.close()


def test_unavailable_ancestor_rotates_peers_while_children_keep_all_debt_and_no_extra_backoff():
    cluster=AssumedLogCluster()
    try:
        one,two=exports(cluster,2);relay=create(cluster)
        cluster.blocked.update(cluster.fixture.nodes['regional-0'][:8])
        before=canonical(relay._ledger().snapshot())
        asyncio.run(relay._deliver_one())
        assert cluster.requests[-1][1]['checkpoint']['body']==one.body
        first_peer=cluster.requests[-1][0]
        rows={row['checkpoint']:row for row in relay.snapshot()['retry_schedule']}
        assert rows[one.digest]['attempts']==1 and rows[two.digest]['attempts']==0
        # No ready ancestor until its ordinary retry deadline: do not send a
        # descendant simply because that descendant's next_retry is zero.
        calls=len(cluster.requests);asyncio.run(relay._deliver_one())
        assert len(cluster.requests)==calls
        cluster.clock.advance();asyncio.run(relay._deliver_one())
        assert cluster.requests[-1][0]!=first_peer
        assert cluster.requests[-1][1]['checkpoint']['body']==one.body
        assert canonical(relay._ledger().snapshot())==before
        assert two.digest in relay._ledger().snapshot()['pending_exports']
    finally:cluster.close()


def test_parent_anchor_unblocks_child_before_ordinary_source_receipt_but_keeps_ancestor_debt():
    cluster=AssumedLogCluster()
    try:
        one,two,three=exports(cluster);relay=create(cluster);ready(relay)
        cluster.fixture.deliver(one)
        with relay.connection:
            relay.connection.execute('UPDATE stage3_relay_retry SET turn=20 WHERE checkpoint=?',(one.digest,))
        values=ready(relay)
        assert values[0]==(two.digest,0) and (one.digest,0) in values
        assert three.digest not in {row[0] for row in values}
        asyncio.run(relay._deliver_one())
        state=relay._ledger().snapshot()
        assert one.digest in state['pending_exports']
        assert two.digest in state['receipts'] and two.digest not in state['pending_exports']
        assert three.digest in state['pending_exports']
        assert three.digest in {row[0] for row in ready(relay)}
    finally:cluster.close()


def test_finalized_source_receipt_unblocks_child_when_this_parent_proof_is_behind():
    cluster=AssumedLogCluster()
    try:
        one,two=exports(cluster,2);relay=create(cluster)
        parent=cluster.fixture.deliver(one);cluster.fixture.acknowledge(one,parent)
        # The source's finalized receipt remains authority even if a currently
        # available separate parent-prefix object is behind its accepted head.
        stale=EpochHistory(cluster.fixture.genesis['regional-0'],cluster.fixture.registry,
            application_state=ContinuityLedger('regional-0').snapshot())
        relay.runtime.adapter.proofs=dict(relay.runtime.adapter.proofs,**{'regional-0':stale})
        assert ready(relay)==[(two.digest,0)]
        assert relay.counters['ancestry_source_receipt']==1
    finally:cluster.close()


@pytest.mark.parametrize('response',[{'received':True},{'pending':True},{},{'pending':False}])
def test_rpc_acknowledgement_or_queued_receipt_never_unblocks_descendant(response):
    cluster=AssumedLogCluster()
    try:
        one,two=exports(cluster,2);relay=create(cluster)
        cluster.replies[cluster.fixture.nodes['regional-0'][0]]=response
        relay.runtime.intents.append({'kind':'parent_receipt','checkpoint_digest':one.digest})
        asyncio.run(relay._deliver_one())
        assert two.digest not in {row[0] for row in ready(relay)}
        assert set(relay._ledger().snapshot()['pending_exports'])=={one.digest,two.digest}
        assert not relay._ledger().snapshot()['receipts']
    finally:cluster.close()


def test_new_retry_rows_join_behind_old_receipt_work_instead_of_turn_zero_starvation():
    cluster=AssumedLogCluster()
    try:
        one=exports(cluster,1)[0];relay=create(cluster);ready(relay)
        cluster.fixture.deliver(one)
        relay._retry_result(one.digest,'source receipt APPLY still pending')
        cluster.clock.advance()
        # Keep adding genuine cumulative exports whose predecessor is already
        # parent-accepted. Every fresh due row must queue behind the old debt.
        previous=one
        for number in range(4):
            cluster.append(f'fresh-{number}',owner_seed=7400+number)
            source=Certificate.from_dict(cluster.fixture.orders[-1]['certificate'])
            new=cluster.fixture.checkpoint('local-0',source);cluster.fixture.queue(new)
            cluster.fixture.deliver(new)
            assert ready(relay)[0]==(one.digest,1)
            previous=new
        asyncio.run(relay._deliver_one())
        assert one.digest in relay._ledger().snapshot()['receipts']
        assert one.digest not in relay._ledger().snapshot()['pending_exports']
        assert previous.digest in relay._ledger().snapshot()['pending_exports']
    finally:cluster.close()


def test_retry_table_restart_and_deletion_reconstruct_without_losing_authoritative_ancestry():
    cluster=AssumedLogCluster()
    try:
        one,two,three=exports(cluster);relay=create(cluster);ready(relay)
        before=canonical(relay._ledger().snapshot())
        relay._retry_result(one.digest,'temporarily unavailable')
        cluster.clock.advance()
        restarted=create(cluster)
        assert ready(restarted)==[(one.digest,1)]
        with relay.connection:relay.connection.execute('DELETE FROM stage3_relay_retry')
        assert ready(restarted)==[(one.digest,0)]
        assert len(restarted.snapshot()['retry_schedule'])==3
        assert canonical(relay._ledger().snapshot())==before
    finally:cluster.close()


def test_epoch_activation_keeps_old_certified_checkpoint_debt_deliverable():
    cluster=AssumedLogCluster()
    try:
        one,two=exports(cluster,2);relay=create(cluster)
        cluster.fixture.prepare('local-0')
        cluster.fixture.activate('local-0',cluster.fixture.ready('local-0'))
        relay.runtime.node_id=relay.runtime.adapter.active.members[0]
        assert ready(relay)==[(one.digest,0)]
        asyncio.run(relay._deliver_one())
        state=relay._ledger().snapshot()
        assert one.digest in state['receipts'] and two.digest in state['pending_exports']
        assert ready(relay)==[(two.digest,0)]
        assert one.body['epoch']==0 and relay.runtime.adapter.active.epoch==1
    finally:cluster.close()


@pytest.mark.parametrize('damage',['missing_parent','wrong_anchor','missing_predecessor'])
def test_unknown_parent_or_inconsistent_ancestry_is_not_treated_as_readiness(damage):
    cluster=AssumedLogCluster()
    try:
        one,two=exports(cluster,2);relay=create(cluster)
        state=relay._ledger().snapshot();parent_state=ContinuityLedger('regional-0').snapshot()
        if damage=='missing_parent':parent_state=None
        elif damage=='wrong_anchor':
            changed=one.to_dict();changed['body']['payload_root']='0'*64
            parent_state['anchors'][one.digest]=changed
        else:del state['pending_exports'][one.digest]
        before=canonical(relay._ledger().snapshot())
        usable,_=relay._predecessor_ready(state,two.digest,parent_state)
        assert not usable and canonical(relay._ledger().snapshot())==before
    finally:cluster.close()
