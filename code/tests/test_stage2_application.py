from copy import deepcopy

import pytest

from abobft.common import Configuration, ProtocolRejected, fixture_keys, public_registry, fixture_certificate
from abobft.continuity import ContinuityLedger
from abobft.harness import FixtureHierarchy
from abobft.keys import KeyOwner
from abobft.stage2.application import Stage2Adapter
from abobft.stage2.wire import sign_message,verify_message


def fixture():
    nodes=tuple(f"n{i}" for i in range(8))
    keys=fixture_keys(nodes)
    config=Configuration("local",0,nodes[:4],nodes[0])
    return keys,public_registry(keys),config


def body(adapter,command):
    return adapter.machine.order_content(command)


def test_preview_needs_no_quorum_keys_and_does_not_apply_until_verified_order():
    keys,registry,config=fixture()
    adapter=Stage2Adapter(config,registry)
    value=body(adapter,dict(type="APPLY",state={"a":1}))
    adapter.validate_order(value)
    assert adapter.sequence==0
    cert=fixture_certificate("ORDER",value,config,keys)
    adapter.apply_order(cert)
    assert adapter.sequence==1 and adapter.machine.application_state=={"a":1}
    adapter.apply_order(cert)
    assert adapter.sequence==1


def test_ready_requires_exact_verified_incoming_preparation():
    keys,registry,config=fixture()
    adapter=Stage2Adapter(config,registry)
    with pytest.raises(ProtocolRejected): adapter.ready_vote("n4",keys["n4"])
    candidate=Configuration("local",1,tuple(f"n{i}" for i in range(4,8)),"n4",config.digest)
    command=dict(type="PREPARE",candidate=candidate.to_dict(),transition_id="one")
    adapter.validate_order(body(adapter,command))
    adapter.apply_order(fixture_certificate("ORDER",body(adapter,command),config,keys))
    with pytest.raises(ProtocolRejected): adapter.validate_order(body(adapter,dict(type="APPLY",state={})))
    assert adapter.ready_vote("n4",keys["n4"])["node"]=="n4"
    with pytest.raises(ProtocolRejected): adapter.ready_vote("n0",keys["n0"])


def test_dependency_batch_rejects_bad_suffix_atomically():
    source=FixtureHierarchy()
    owner=KeyOwner(11,"local-0",0)
    order=source.append_operations("local-0",[owner.operation("first",0)])
    config=source.genesis["regional-0"]
    initial={c:ContinuityLedger(c).snapshot() for c in source.chains}
    adapter=Stage2Adapter(config,source.registry,initial["regional-0"],ledger=True,parents=source.parents)
    before=adapter.export_state()
    roots={c:g.to_dict() for c,g in source.genesis.items()}
    with pytest.raises(ProtocolRejected):
        adapter.install_proof_orders([dict(chain="local-0",certificate=order.to_dict()),{"malformed":True}],roots,initial)
    assert set(adapter.proofs)=={"regional-0"} and adapter.export_state()==before
    adapter.install_proof_orders([dict(chain="local-0",certificate=order.to_dict())],roots,initial)
    assert adapter.proofs["local-0"].sequence==1


def test_own_history_proof_requires_valid_signatures_even_when_content_matches():
    keys,registry,config=fixture()
    adapter=Stage2Adapter(config,registry)
    cert=fixture_certificate("ORDER",body(adapter,dict(type="APPLY",state={"a":1})),config,keys)
    adapter.apply_order(cert)
    bad=cert.to_dict()
    bad["signatures"][0]["signature"]="00"*64
    with pytest.raises(ProtocolRejected):
        adapter.install_proof_orders([dict(chain="local",certificate=bad)],
            {"local":config.to_dict()},{"local":{}})
    assert adapter.sequence==1


@pytest.mark.parametrize("attack",["sender","body","signature","kind","field","non_object"])
def test_authenticated_wire_rejects_substitution_and_malformed_messages(attack):
    keys,registry,_=fixture()
    message=sign_message("PREPARE",{"view":0},"n0",keys["n0"])
    assert verify_message(message,registry)=={"view":0}
    if attack=="sender": message["sender"]="n1"
    elif attack=="body": message["body"]["view"]=1
    elif attack=="signature": message["signature"]="00"*64
    elif attack=="kind": message["kind"]="COMMIT"
    elif attack=="field": message["surprise"]=True
    else: message=None
    with pytest.raises(ProtocolRejected): verify_message(message,registry)
