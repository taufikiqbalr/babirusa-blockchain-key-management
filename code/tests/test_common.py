from dataclasses import replace

import pytest

from abobft.common import (Certificate, Configuration, ProtocolRejected, Vote, canonical,
    fixture_certificate, fixture_keys, public_registry, verify_certificate, validate_registry)


def fixture():
    keys = fixture_keys(tuple("abcdefgh"))
    config = Configuration("local-0", 0, tuple("abcd"), "a")
    return keys, public_registry(keys), config


def test_signed_body_is_immutable_and_round_trips():
    keys, registry, config = fixture()
    cert = fixture_certificate("ORDER", {"sequence":1,"state":{"a":1}}, config, keys)
    cert.body["state"]["a"] = 100
    assert verify_certificate(cert, config, registry)["state"]["a"] == 1
    assert Certificate.from_dict(cert.to_dict()) == cert
    assert Configuration.from_dict(config.to_dict()) == config


@pytest.mark.parametrize("attack", ["missing", "duplicate", "outsider", "wrong_signature",
    "wrong_body", "wrong_purpose", "wrong_registry", "wrong_config", "wrong_chain"])
def test_quorum_and_signature_attacks_rejected(attack):
    keys, registry, config = fixture()
    cert = fixture_certificate("ORDER", {"sequence":1}, config, keys)
    if attack == "missing": cert = replace(cert, signatures=cert.signatures[:2])
    if attack == "duplicate": cert = replace(cert, signatures=(cert.signatures[0],)*3)
    if attack == "outsider": cert = fixture_certificate("ORDER", {"sequence":1},config,keys,"abe")
    if attack == "wrong_signature": cert = replace(cert, signatures=(Vote("a","00"*64),)+cert.signatures[1:])
    if attack == "wrong_body": cert = replace(cert,payload=canonical(dict(cert.body,sequence=2)).decode())
    if attack == "wrong_purpose": cert = replace(cert,purpose="READY")
    if attack == "wrong_registry": registry = public_registry(fixture_keys(tuple("abcdefgh"),seed=4))
    if attack == "wrong_config": config = Configuration("local-0",0,tuple("abce"),"a")
    if attack == "wrong_chain": config = Configuration("local-1",0,tuple("abcd"),"a")
    with pytest.raises(ProtocolRejected): verify_certificate(cert, config, registry,purpose="ORDER")


@pytest.mark.parametrize("members", [("a","b","c"),("a","b","c","d","e"),("a","b","b","d"),("d","c","b","a")])
def test_configuration_rejects_invalid_sizes_and_member_lists(members):
    with pytest.raises(ProtocolRejected): Configuration("local-0",0,members,"a")


def test_signature_subsets_have_same_content_digest_but_all_are_verified():
    keys, registry, config = fixture()
    left = fixture_certificate("ORDER", {"sequence":1},config,keys,"abc")
    right = fixture_certificate("ORDER", {"sequence":1},config,keys,"bcd")
    assert left.digest == right.digest
    assert left.signatures != right.signatures
    verify_certificate(left,config,registry)
    verify_certificate(right,config,registry)


def test_one_signing_key_cannot_count_as_multiple_admitted_voters():
    keys,registry,config=fixture()
    aliased={node:keys["a"] for node in keys}
    registry=public_registry(aliased)
    cert=fixture_certificate("ORDER",{"sequence":1},config,aliased)
    with pytest.raises(ProtocolRejected): verify_certificate(cert,config,registry)
    with pytest.raises(ProtocolRejected): validate_registry(registry)


@pytest.mark.parametrize("payload", ['{"x": NaN}', '{"x":1,"x":2}', '[]', '{ "x": 1 }'])
def test_noncanonical_signed_json_rejected(payload):
    with pytest.raises(ProtocolRejected): Certificate("ORDER",payload,())
