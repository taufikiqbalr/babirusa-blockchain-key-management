from copy import deepcopy

import pytest

from abobft.common import ProtocolRejected
from abobft.keys import KeyOwner, apply_operations, verify_operation


def test_signing_and_communication_keys_are_distinct_and_revocation_monotonic():
    owner = KeyOwner(11,"local-0",0)
    ops = [owner.operation("register",0),owner.operation("rotate",1),owner.operation("revoke",2,"revoke")]
    assert ops[0]["owner_public"] != ops[0]["communication_public"]
    state = apply_operations({},ops,source_chain="local-0")
    assert state["key_records"][owner.owner_id]["kind"] == "revoke"
    assert len(state["operations"]) == 3
    assert apply_operations(state,ops) == state
    with pytest.raises(ProtocolRejected): owner.operation("resurrect",3)


def test_delayed_cumulative_originals_do_not_roll_back_latest_key():
    owner = KeyOwner(11,"local-0",0)
    first,second = owner.operation("first",0),owner.operation("second",1)
    state = apply_operations({},[second])
    state = apply_operations(state,[first,second])
    assert state["key_records"][owner.owner_id] == second
    assert set(state["operations"]) == {"first","second"}


def test_tampered_operation_and_wrong_chain_rejected_atomically():
    owner = KeyOwner(11,"local-0",0)
    first = owner.operation("first",0)
    state = apply_operations({},[first])
    before = deepcopy(state)
    second = owner.operation("second",1)
    second["version"] = 8
    with pytest.raises(ProtocolRejected): apply_operations(state,[second])
    assert state == before
    with pytest.raises(ProtocolRejected): apply_operations({},[first],source_chain="local-1")


def test_owner_equivocation_cannot_overwrite_an_existing_version():
    alice,bob = KeyOwner(11,"local-0",0),KeyOwner(11,"local-0",0)
    first,conflict = alice.operation("first",0),bob.operation("alternate",0)
    state = apply_operations({},[first])
    with pytest.raises(ProtocolRejected): apply_operations(state,[conflict])


def test_owner_signature_is_not_an_admission_or_honesty_proof():
    op = KeyOwner(12,"local-0",0).operation("first",0)
    verify_operation(op)
    with pytest.raises(ProtocolRejected): verify_operation(dict(op,owner_id="another-owner"))


def test_authoritative_chain_requires_enrollment_and_contiguous_versions():
    owner=KeyOwner(11,"local-0",0)
    first,second,third=[owner.operation(str(i),i) for i in range(3)]
    with pytest.raises(ProtocolRejected): apply_operations({},[second],source_chain="local-0")
    state=apply_operations({},[first],source_chain="local-0")
    with pytest.raises(ProtocolRejected): apply_operations(state,[third],source_chain="local-0")
    assert apply_operations(state,[second,third],source_chain="local-0")["key_records"][owner.owner_id]["version"] == 3
