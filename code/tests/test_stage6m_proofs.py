"""Bounded negotiation containers; no transport hint grants APPLY authority."""
from copy import deepcopy
import asyncio
from types import SimpleNamespace

import pytest

from abobft.common import Certificate, ProtocolRejected, canonical
from abobft.stage6m.proofs import (REQUEST_SUFFIX_SCHEMA, allows_suffix, checkpoint_shape,
    decode_challenge, select_receipt_suffix, challenge_prefixes, durable_prefixes, build_known_prefixes)
from test_stage3_evidence import make_book, close_book
from test_stage6l_proofs import setup_cycle, records, roots


def challenge(fixture, checkpoint, known):
    return {'schema': REQUEST_SUFFIX_SCHEMA, 'proof_required': True,
        'checkpoint_digest': checkpoint.digest, 'known_prefixes': known}


def test_version_marker_is_explicit_not_truthiness():
    assert allows_suffix({'schema': REQUEST_SUFFIX_SCHEMA})
    for value in (True, False, None, 1, REQUEST_SUFFIX_SCHEMA, {}, {'schema': REQUEST_SUFFIX_SCHEMA, 'trust': True}):
        assert not allows_suffix(value)


def test_valid_bound_challenge_is_copied_and_does_not_authenticate_itself(tmp_path):
    fixture, checkpoint, _, _ = setup_cycle()
    book = make_book(tmp_path / 'receiver.sqlite', fixture)
    book.install(records(fixture)[:-2])
    from abobft.stage6m.proofs import build_known_prefixes
    known = build_known_prefixes(book.adapter.proofs, book.genesis, book.adapter.registry)
    response = challenge(fixture, checkpoint, known)
    try:
        decoded = decode_challenge(response, checkpoint.digest, roots(fixture))
        assert decoded == known and 'parent_order' not in response and 'pending' not in response
        decoded['chains']['local-0']['sequence'] += 100
        assert response['known_prefixes'] == known
        assert checkpoint.digest in fixture.ledger('local-0').snapshot()['pending_exports']
    finally: close_book(book)


@pytest.mark.parametrize('attack', ['schema', 'extra', 'missing', 'false', 'numeric_true', 'wrong_checkpoint',
    'checkpoint_type', 'vector_schema', 'unknown_chain', 'boolean_sequence', 'float_sequence', 'negative',
    'oversized_sequence', 'head', 'point_extra', 'too_many', 'oversized', 'not_dict'])
def test_invalid_challenge_requires_full_proof(attack):
    fixture, checkpoint, _, _ = setup_cycle()
    from abobft.stage6m.proofs import build_known_prefixes
    known = build_known_prefixes(fixture.histories, roots(fixture), fixture.registry)
    response = challenge(fixture, checkpoint, known)
    if attack == 'schema': response['schema'] += '-bad'
    elif attack == 'extra': response['parent_order'] = {}
    elif attack == 'missing': response.pop('known_prefixes')
    elif attack == 'false': response['proof_required'] = False
    elif attack == 'numeric_true': response['proof_required'] = 1
    elif attack == 'wrong_checkpoint': response['checkpoint_digest'] = '0' * 64
    elif attack == 'checkpoint_type': response['checkpoint_digest'] = True
    elif attack == 'vector_schema': response['known_prefixes']['schema'] += '-bad'
    elif attack == 'unknown_chain': response['known_prefixes']['chains']['unknown'] = {'sequence': 0, 'head': '0' * 64}
    elif attack == 'boolean_sequence': known['chains']['local-0']['sequence'] = True
    elif attack == 'float_sequence': known['chains']['local-0']['sequence'] = 2.0
    elif attack == 'negative': known['chains']['local-0']['sequence'] = -1
    elif attack == 'oversized_sequence': known['chains']['local-0']['sequence'] = 2**63
    elif attack == 'head': known['chains']['local-0']['head'] = '1' * 65
    elif attack == 'point_extra': known['chains']['local-0']['acknowledged'] = True
    elif attack == 'too_many': known['chains'] = {str(i): {'sequence': 0, 'head': 'a' * 64} for i in range(65)}
    elif attack == 'oversized': known['chains']['local-0']['head'] = 'a' * 17000
    else: response = []
    assert decode_challenge(response, checkpoint.digest, roots(fixture)) is None


@pytest.mark.parametrize('attack', ['signature', 'content', 'row_chain', 'conflict'])
def test_request_suffix_cannot_hide_bad_exported_history(attack):
    fixture, checkpoint, _, _ = setup_cycle()
    from abobft.stage6m.proofs import build_known_prefixes
    stream = records(fixture)
    known = build_known_prefixes(fixture.histories, roots(fixture), fixture.registry)
    if attack == 'signature': stream[0]['certificate']['signatures'][0]['signature'] = '0' * 128
    elif attack == 'content': stream[0]['certificate']['body']['command']['state']['operations'].clear()
    elif attack == 'row_chain': stream[0]['chain'] = 'regional-0'
    else:
        bad = deepcopy(stream[0]); bad['certificate']['body']['previous'] = '0' * 64; stream.append(bad)
    before = canonical(stream)
    selected = select_receipt_suffix(stream, known, fixture.histories, roots(fixture), fixture.registry)
    assert selected['records'] is stream and selected['fallback_reason'] is not None
    assert canonical(stream) == before


@pytest.mark.parametrize('attack', ['purpose', 'epoch', 'height', 'chain', 'destination', 'source_order',
    'predecessor', 'ids', 'extra'])
def test_malformed_checkpoint_cannot_solicit_a_challenge(attack):
    fixture, checkpoint, _, _ = setup_cycle()
    raw = checkpoint.to_dict()
    if attack == 'purpose': raw['purpose'] = 'ORDER'
    elif attack == 'epoch': raw['body']['epoch'] = False
    elif attack == 'height': raw['body']['application_height'] = 1.0
    elif attack == 'chain': raw['body']['chain'] = ''
    elif attack == 'destination': raw['body']['destination_chain'] = raw['body']['chain']
    elif attack == 'source_order': raw['body']['source_order'] = 'x'
    elif attack == 'predecessor': raw['body']['previous_checkpoint'] = 1
    elif attack == 'ids': raw['body']['operation_ids'] = ['repeat', 'repeat']
    else: raw['body']['trust'] = True
    with pytest.raises(ProtocolRejected): checkpoint_shape(Certificate.from_dict(raw))


def context(book):
    return SimpleNamespace(adapter=book.adapter, replica=book.replica, proof_journal=book.journal,
        evidence_book=book, fatal_error=None, stop_event=asyncio.Event())


def test_fresh_overlap_uses_matched_sender_foreign_head_and_parent_source_tip(tmp_path):
    from abobft.keys import KeyOwner
    fixture, _, _, _ = setup_cycle(); stream = records(fixture)
    parent = make_book(tmp_path / 'parent.sqlite', fixture); parent.install(stream)
    source = make_book(tmp_path / 'source.sqlite', fixture, chain='local-0'); source.install(stream[:-1])
    later = fixture.append_operations('local-0', [KeyOwner(831, 'local-0', 3).operation('after-parent-proof', 5)])
    source.install([{'chain': 'local-0', 'certificate': later.to_dict()}])
    try:
        hint = build_known_prefixes(source.adapter.proofs, source.genesis, source.adapter.registry)
        original = canonical(hint); before = canonical(parent.adapter.history.to_dict())
        tip = durable_prefixes(context(parent))
        overlap = challenge_prefixes(context(parent), hint)
        assert overlap['chains']['local-0'] == tip['chains']['local-0']
        assert hint['chains']['local-0']['sequence'] > overlap['chains']['local-0']['sequence']
        assert overlap['chains']['regional-0'] == hint['chains']['regional-0']
        assert overlap['chains']['regional-0']['sequence'] < tip['chains']['regional-0']['sequence']
        chosen = select_receipt_suffix(source.export(), overlap, source.adapter.proofs, source.genesis, source.adapter.registry)
        assert len(chosen['records']) == 1 and chosen['records'][0]['certificate'] == later.to_dict()
        assert chosen['stats']['verification_calls'] == len(source.export()) - 1
        assert canonical(hint) == original and canonical(parent.adapter.history.to_dict()) == before
    finally: close_book(parent); close_book(source)


@pytest.mark.parametrize('attack', ['ahead', 'wrong_head', 'boolean', 'float', 'unknown', 'malformed'])
def test_untrusted_sender_overlap_never_lowers_parent_tip(attack, tmp_path):
    fixture, _, _, _ = setup_cycle(); book = make_book(tmp_path / 'parent.sqlite', fixture); book.install(records(fixture))
    rt = context(book); tip = durable_prefixes(rt); sender = deepcopy(tip)
    sender['chains']['regional-0']['sequence'] = 1
    sender['chains']['regional-0']['head'] = Certificate.from_dict(book.adapter.history.order_record(1)).digest
    if attack == 'ahead': sender['chains']['regional-0']['sequence'] = 500
    elif attack == 'wrong_head': sender['chains']['regional-0']['head'] = '0' * 64
    elif attack == 'boolean': sender['chains']['regional-0']['sequence'] = True
    elif attack == 'float': sender['chains']['regional-0']['sequence'] = 1.0
    elif attack == 'unknown': sender['chains']['other'] = sender['chains'].pop('regional-0')
    else: sender['schema'] += '-bad'
    try: assert challenge_prefixes(rt, sender) == tip
    finally: close_book(book)


def test_genesis_and_historic_disjoint_epoch_overlap_are_pinned(tmp_path):
    from abobft.common import digest
    fixture, _, _, _ = setup_cycle(); stream = records(fixture)
    old = build_known_prefixes(fixture.histories, roots(fixture), fixture.registry)
    old['chains']['regional-0'] = {'sequence': 1,
        'head': Certificate.from_dict(fixture.histories['regional-0'].order_record(1)).digest}
    fixture.prepare('regional-0'); fixture.activate('regional-0', fixture.ready('regional-0'))
    book = make_book(tmp_path / 'parent.sqlite', fixture); book.install(records(fixture))
    try:
        result = challenge_prefixes(context(book), old)
        assert result['chains']['regional-0'] == old['chains']['regional-0']
        old['chains']['regional-0'] = {'sequence': 0, 'head': digest({'genesis': fixture.genesis['regional-0'].digest})}
        assert challenge_prefixes(context(book), old)['chains']['regional-0'] == old['chains']['regional-0']
        old['chains']['regional-0']['head'] = '0' * 64
        assert challenge_prefixes(context(book), old)['chains']['regional-0']['sequence'] == book.adapter.history.sequence
    finally: close_book(book)
