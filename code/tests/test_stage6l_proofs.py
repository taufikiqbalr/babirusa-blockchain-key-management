"""Real signatures and durable proof replay; fixture ORDERs assume agreement."""
from copy import deepcopy

import pytest

from abobft.common import Certificate, ProtocolRejected, canonical, fixture_certificate
from abobft.harness import FixtureHierarchy
from abobft.keys import KeyOwner
from abobft.stage6k.batches import candidate_batch
from abobft.stage6l.proofs import PREFIX_SCHEMA, build_known_prefixes, select_receipt_suffix
from test_stage3_evidence import make_book, close_book


def records(fixture):
    return [dict(chain=row['chain'], certificate=deepcopy(row['certificate'])) for row in fixture.orders]


def roots(fixture):
    return {chain: config.to_dict() for chain, config in fixture.genesis.items()}


def setup_cycle(seed=2026132901):
    fixture = FixtureHierarchy(seed=seed)
    owner = KeyOwner(seed, 'local-0', 0)
    first = fixture.append_operations('local-0', [owner.operation('register', 0)])
    old = fixture.checkpoint('local-0', first); fixture.queue(old)
    parent = fixture.deliver(old); fixture.acknowledge(old, parent)
    prefix = len(fixture.orders)
    updated = fixture.append_operations('local-0', [owner.operation('rotate', 1)])
    checkpoint = fixture.checkpoint('local-0', updated); fixture.queue(checkpoint)
    missing_parent = fixture.deliver(checkpoint)
    return fixture, checkpoint, missing_parent, prefix


def hints(fixture):
    return build_known_prefixes(fixture.histories, roots(fixture), fixture.registry)


def select(fixture, stream, known=None):
    return select_receipt_suffix(stream, hints(fixture) if known is None else known,
        fixture.histories, roots(fixture), fixture.registry)


def test_fresh_known_prefixes_have_no_writable_authoritative_aliases():
    fixture, _, _, _ = setup_cycle()
    before = canonical(fixture.export())
    known = hints(fixture)
    assert known['schema'] == PREFIX_SCHEMA
    assert known['chains']['local-0']['sequence'] == fixture.histories['local-0'].sequence
    known['chains']['local-0']['head'] = '0' * 64
    assert canonical(fixture.export()) == before


def test_all_exact_prefixes_omit_every_row_with_fresh_historical_signatures():
    fixture, _, _, _ = setup_cycle()
    stream = records(fixture); before = canonical(stream)
    chosen = select(fixture, stream)
    assert chosen['records'] == [] and chosen['fallback_reason'] is None
    assert chosen['stats']['verification_calls'] == chosen['stats']['omitted_records'] == len(stream)
    assert len(canonical(stream)) > len(canonical(chosen['records'])) == 2
    assert chosen['stats']['verification_cpu_ns'] > 0
    assert canonical(stream) == before


def test_cold_and_missing_history_have_no_omission_or_authority():
    fixture, _, _, _ = setup_cycle()
    cold = FixtureHierarchy(seed=2026132901)
    stream = records(fixture)
    chosen = select(fixture, stream, hints(cold))
    assert chosen['records'] is stream and chosen['stats']['omitted_records'] == 0
    known = hints(fixture)
    only_own = {'regional-0': fixture.histories['regional-0']}
    chosen = select_receipt_suffix(stream, known, only_own, roots(fixture), fixture.registry)
    assert all(row['chain'] == 'local-0' for row in chosen['records'])


@pytest.mark.parametrize('kind', ['ahead', 'mismatch'])
def test_unmatched_chain_is_retained_while_other_matching_chains_may_shrink(kind):
    fixture, _, _, _ = setup_cycle()
    known = hints(fixture)
    if kind == 'ahead': known['chains']['local-0']['sequence'] += 1
    else: known['chains']['local-0']['head'] = '0' * 64
    chosen = select(fixture, records(fixture), known)
    assert len(chosen['records']) == fixture.histories['local-0'].sequence
    assert all(row['chain'] == 'local-0' for row in chosen['records'])


@pytest.mark.parametrize('attack', ['none', 'version', 'extra', 'unknown', 'bool', 'float', 'negative',
    'headtype', 'headsize', 'field', 'chainslist', 'oversized'])
def test_malformed_vector_returns_complete_identical_stream(attack):
    fixture, _, _, _ = setup_cycle()
    known = hints(fixture); stream = records(fixture)
    if attack == 'none': known = None
    elif attack == 'version': known['schema'] += '-bad'
    elif attack == 'extra': known['result'] = True
    elif attack == 'unknown': known['chains']['other'] = known['chains'].pop('local-0')
    elif attack == 'bool': known['chains']['local-0']['sequence'] = True
    elif attack == 'float': known['chains']['local-0']['sequence'] = 5.0
    elif attack == 'negative': known['chains']['local-0']['sequence'] = -1
    elif attack == 'headtype': known['chains']['local-0']['head'] = 1
    elif attack == 'headsize': known['chains']['local-0']['head'] = 'f' * 63
    elif attack == 'field': known['chains']['local-0']['trusted'] = True
    elif attack == 'chainslist': known['chains'] = []
    elif attack == 'oversized': known['chains'] = {f'chain-{i}': {'sequence': 0, 'head': 'a' * 64} for i in range(65)}
    chosen = select_receipt_suffix(stream, known, fixture.histories, roots(fixture), fixture.registry)
    assert chosen['records'] is stream and chosen['fallback_reason'] is not None


@pytest.mark.parametrize('attack', ['signature', 'quorum', 'metadata', 'row_chain', 'boolean_sequence',
    'floating_sequence', 'boolean_epoch', 'conflict', 'malformed_late'])
def test_no_bad_historical_record_is_hidden_by_a_valid_latest_hint(attack):
    fixture, _, _, _ = setup_cycle()
    stream = records(fixture); bad = stream[0]
    if attack == 'signature': bad['certificate']['signatures'][0]['signature'] = '0' * 128
    elif attack == 'quorum': bad['certificate']['signatures'] = bad['certificate']['signatures'][:1]
    elif attack == 'metadata': bad['extra'] = True
    elif attack == 'row_chain': bad['chain'] = 'regional-0'
    elif attack == 'boolean_sequence': bad['certificate']['body']['sequence'] = True
    elif attack == 'floating_sequence': bad['certificate']['body']['sequence'] = 1.0
    elif attack == 'boolean_epoch': bad['certificate']['body']['epoch'] = False
    elif attack == 'conflict':
        alternate = FixtureHierarchy(seed=2026132901)
        order = alternate.append_operations('local-0', [KeyOwner(999, 'local-0', 0).operation('different', 0)])
        bad['certificate'] = order.to_dict()  # A genuine quorum, wrong authoritative content.
    else: stream.append({'malformed': True})
    before = canonical(stream)
    chosen = select(fixture, stream)
    assert chosen['records'] is stream and chosen['fallback_reason'] is not None
    assert canonical(stream) == before


def test_valid_changed_signer_subset_is_freshly_checked_and_may_be_omitted():
    fixture, _, _, _ = setup_cycle()
    stream = records(fixture); original = Certificate.from_dict(stream[0]['certificate'])
    alternate = fixture_certificate('ORDER', original.body, fixture.genesis['local-0'], fixture.keys,
        signers=fixture.genesis['local-0'].members[1:])
    assert canonical(alternate.to_dict()) != canonical(original.to_dict())
    stream[0]['certificate'] = alternate.to_dict()
    chosen = select(fixture, stream)
    assert chosen['records'] == [] and chosen['stats']['verification_calls'] == len(stream)


def test_older_prefix_keeps_every_advancing_record_in_original_dependency_order_and_copies_output():
    fixture, _, _, prefix = setup_cycle()
    old = FixtureHierarchy(seed=2026132901)
    stream = records(fixture)
    for row in stream[:prefix]: old.histories[row['chain']].apply_order(Certificate.from_dict(row['certificate']))
    chosen = select(fixture, stream, hints(old))
    assert chosen['records'] == stream[prefix:]
    chosen['records'][0]['certificate']['body']['command']['state']['operations'].clear()
    assert stream[prefix]['certificate']['body']['command']['state']['operations']


def test_retained_advancing_signature_is_rejected_by_the_ordinary_receiver(tmp_path):
    fixture, _, _, prefix = setup_cycle()
    book = make_book(tmp_path / 'receiver.sqlite', fixture, chain='global-0')
    stream = records(fixture)
    try:
        book.install(stream[:prefix])
        known = build_known_prefixes(book.adapter.proofs, book.genesis, book.adapter.registry)
        stream[-1]['certificate']['signatures'][0]['signature'] = '0' * 128
        chosen = select(fixture, stream, known)
        assert chosen['records'][-1] == stream[-1]
        with pytest.raises(ProtocolRejected): book.install(chosen['records'])
        assert book.adapter.proofs['regional-0'].sequence == 1
    finally: close_book(book)


def test_disjoint_epoch_prepare_activation_and_later_apply_use_historical_configs(tmp_path):
    fixture, _, _, _ = setup_cycle()
    for chain in ('local-0', 'regional-0'):
        fixture.prepare(chain); fixture.activate(chain, fixture.ready(chain))
    fixture.append_operations('local-0', [KeyOwner(73, 'local-0', 1).operation('new-owner', 5)])
    stream = records(fixture)
    assert select(fixture, stream)['records'] == []
    book = make_book(tmp_path / 'epochs.sqlite', fixture, chain='global-0')
    try:
        book.install(stream)
        assert book.adapter.proofs['local-0'].active.epoch == 1
        assert canonical(book.adapter.proofs['local-0'].to_dict()) == canonical(fixture.histories['local-0'].to_dict())
    finally: close_book(book)


def test_batch_and_ordinary_carried_witness_prefixes_replay_after_suffix(tmp_path):
    fixture = FixtureHierarchy(seed=2026132902)
    operations = [KeyOwner(2026132902, 'local-0', i).operation(f'op-{i}', i) for i in range(2)]
    state = candidate_batch(fixture.ledger('local-0'), [{'kind': 'key_update', 'operations': [op]} for op in operations],
        fixture.histories, fixture.parents)
    fixture.apply('local-0', state)
    fixture.append_operations('local-0', [KeyOwner(2026132902, 'local-0', 3).operation('third', 4)])
    stream = records(fixture)
    book = make_book(tmp_path / 'batch.sqlite', fixture, chain='global-0')
    try:
        book.install(stream[:1])
        known = build_known_prefixes(book.adapter.proofs, book.genesis, book.adapter.registry)
        chosen = select(fixture, stream, known)
        assert chosen['records'] == stream[1:]
        book.install(chosen['records'])
    finally: close_book(book)
    recovered = make_book(tmp_path / 'batch.sqlite', fixture, chain='global-0')
    try:
        assert canonical(recovered.adapter.proofs['local-0'].to_dict()) == canonical(fixture.histories['local-0'].to_dict())
    finally: close_book(recovered)
