"""Bounded advisory ladders; fixture ORDERs assume distributed agreement."""
from copy import deepcopy

import pytest

from abobft.common import Certificate, Configuration, canonical, digest, fixture_certificate
from abobft.harness import FixtureHierarchy
from abobft.keys import KeyOwner
from abobft.stage6k.batches import candidate_batch
from abobft.stage6l.proofs import PREFIX_SCHEMA, select_receipt_suffix
from abobft.stage6p.proofs import (P_LADDER_SCHEMA, MAX_LADDER_POINTS,
    build_frontier_ladder, decode_ladder, ladder_tips, matching_overlap)
from test_stage3_evidence import make_book, close_book
from test_stage6l_proofs import setup_cycle, records, roots


def ladder(fixture):
    return build_frontier_ladder(fixture.histories, roots(fixture), fixture.registry)


def test_exact_ladder_is_bounded_owned_and_projects_original_tips():
    fixture, _, _, _ = setup_cycle()
    for index in range(35):
        fixture.append_operations('local-0', [KeyOwner(8501, 'local-0', index + 1).operation(f'op-{index}', index)])
    before = canonical(fixture.export())
    known = ladder(fixture)
    assert known['schema'] == P_LADDER_SCHEMA
    tip = fixture.histories['local-0'].sequence
    assert [point['sequence'] for point in known['chains']['local-0']] == sorted(
        {tip, 0, *(max(0, tip - d) for d in (1, 2, 4, 8, 16, 32))}, reverse=True)
    assert all(len(points) <= MAX_LADDER_POINTS for points in known['chains'].values())
    assert len(canonical(known)) <= 16384
    projected = ladder_tips(known, roots(fixture))
    assert projected['schema'] == PREFIX_SCHEMA
    assert projected['chains']['local-0'] == known['chains']['local-0'][0]
    projected['chains']['local-0']['head'] = '0' * 64
    assert known['chains']['local-0'][0]['head'] != '0' * 64
    known['chains']['local-0'][1]['head'] = '0' * 64
    assert canonical(fixture.export()) == before


@pytest.mark.parametrize('attack', ['schema', 'extra', 'chains', 'empty', 'unknown', 'points',
    'too_many_points', 'field', 'bool', 'float', 'negative', 'too_large', 'duplicate', 'ascending',
    'head_type', 'head_case', 'head_size'])
def test_malformed_vectors_grant_no_overlap(attack):
    fixture, _, _, _ = setup_cycle()
    known = ladder(fixture)
    points = known['chains']['local-0']
    if attack == 'schema': known['schema'] += '-bad'
    elif attack == 'extra': known['trusted'] = True
    elif attack == 'chains': known['chains'] = []
    elif attack == 'empty': known['chains'] = {}
    elif attack == 'unknown': known['chains']['other'] = points
    elif attack == 'points': known['chains']['local-0'] = {}
    elif attack == 'too_many_points': known['chains']['local-0'] = [dict(sequence=20-i, head='0'*64) for i in range(9)]
    elif attack == 'field': points[0]['trusted'] = True
    elif attack == 'bool': points[0]['sequence'] = True
    elif attack == 'float': points[0]['sequence'] = float(points[0]['sequence'])
    elif attack == 'negative': points[-1]['sequence'] = -1
    elif attack == 'too_large': points[0]['sequence'] = 2**63
    elif attack == 'duplicate': points[1]['sequence'] = points[0]['sequence']
    elif attack == 'ascending': points.reverse()
    elif attack == 'head_type': points[0]['head'] = 1
    elif attack == 'head_case': points[0]['head'] = 'A' * 64
    elif attack == 'head_size': points[0]['head'] = 'f' * 63
    before = canonical(known)
    assert decode_ladder(known, roots(fixture)) is None
    assert matching_overlap(known, fixture.histories, roots(fixture), fixture.registry) is None
    assert canonical(known) == before


def test_total_byte_bound_applies_even_to_otherwise_valid_shapes():
    fixture, _, _, _ = setup_cycle()
    old = fixture.genesis['local-0']
    wide_roots = {f'chain-{i}': Configuration(f'chain-{i}', 0, old.members, old.leader).to_dict()
        for i in range(64)}
    known = {'schema': P_LADDER_SCHEMA, 'chains': {name:
        [dict(sequence=10-i, head='a'*64) for i in range(8)] for name in wide_roots}}
    assert len(canonical(known)) > 16384
    assert decode_ladder(known, wide_roots) is None


def test_ahead_tip_selects_highest_exact_lower_point_and_never_omits_above_it(tmp_path):
    fixture, _, _, _ = setup_cycle(); stream = records(fixture)
    older = make_book(tmp_path / 'older.sqlite', fixture, chain='global-0')
    try:
        older.install(stream[:-2])
        known = ladder(fixture)
        overlap = matching_overlap(known, older.adapter.proofs, roots(fixture), fixture.registry)
        assert overlap['chains']['local-0']['sequence'] == older.adapter.proofs['local-0'].sequence
        selected = select_receipt_suffix(stream, overlap, fixture.histories, roots(fixture), fixture.registry)
        assert selected['records'] == stream[-2:]
        assert selected['stats']['verification_calls'] == len(stream) - 2
        assert selected['stats']['omitted_records'] == len(stream) - 2
    finally: close_book(older)


def test_unknown_history_and_genesis_only_overlap_never_grant_finality():
    fixture, _, _, _ = setup_cycle()
    cold = FixtureHierarchy(seed=2026132901)
    overlap = matching_overlap(ladder(fixture), cold.histories, roots(fixture), fixture.registry)
    assert all(point['sequence'] == 0 for point in overlap['chains'].values())
    assert overlap['chains']['local-0']['head'] == digest({'genesis': fixture.genesis['local-0'].digest})
    chosen = select_receipt_suffix(records(fixture), overlap, fixture.histories, roots(fixture), fixture.registry)
    assert chosen['records'] == records(fixture) and chosen['stats']['omitted_records'] == 0
    missing = matching_overlap(ladder(fixture), {}, roots(fixture), fixture.registry)
    assert missing == ladder_tips(ladder(fixture), roots(fixture))


@pytest.mark.parametrize('position', ['tip', 'old', 'genesis'])
def test_conflicting_in_range_point_forces_whole_optional_filter_fallback(position):
    fixture, _, _, _ = setup_cycle(); known = ladder(fixture)
    index = {'tip': 0, 'old': 1, 'genesis': -1}[position]
    known['chains']['local-0'][index]['head'] = '0' * 64
    assert matching_overlap(known, fixture.histories, roots(fixture), fixture.registry) is None


@pytest.mark.parametrize('attack', ['signature', 'quorum', 'conflict', 'bool', 'metadata', 'late'])
def test_ladder_cannot_hide_bad_exported_record(attack):
    fixture, _, _, _ = setup_cycle(); stream = records(fixture)
    if attack == 'signature': stream[0]['certificate']['signatures'][0]['signature'] = '0' * 128
    elif attack == 'quorum': stream[0]['certificate']['signatures'] = stream[0]['certificate']['signatures'][:1]
    elif attack == 'conflict':
        other = FixtureHierarchy(seed=2026132901)
        stream[0]['certificate'] = other.append_operations('local-0',
            [KeyOwner(981, 'local-0', 0).operation('conflict', 0)]).to_dict()
    elif attack == 'bool': stream[0]['certificate']['body']['sequence'] = True
    elif attack == 'metadata': stream[0]['trust_me'] = True
    else: stream.append({'malformed': True})
    before = canonical(stream)
    overlap = matching_overlap(ladder(fixture), fixture.histories, roots(fixture), fixture.registry)
    chosen = select_receipt_suffix(stream, overlap, fixture.histories, roots(fixture), fixture.registry)
    assert chosen['records'] is stream and chosen['fallback_reason'] is not None
    assert canonical(stream) == before


def test_historic_disjoint_epoch_rows_and_changed_valid_signer_subset_are_freshly_checked(tmp_path):
    fixture, _, _, _ = setup_cycle()
    for chain in ('local-0', 'regional-0'):
        fixture.prepare(chain); fixture.activate(chain, fixture.ready(chain))
    fixture.append_operations('local-0', [KeyOwner(8502, 'local-0', 9).operation('new', 0)])
    stream = records(fixture)
    original = Certificate.from_dict(stream[0]['certificate'])
    stream[0]['certificate'] = fixture_certificate('ORDER', original.body, fixture.genesis['local-0'],
        fixture.keys, signers=fixture.genesis['local-0'].members[1:]).to_dict()
    overlap = matching_overlap(ladder(fixture), fixture.histories, roots(fixture), fixture.registry)
    chosen = select_receipt_suffix(stream, overlap, fixture.histories, roots(fixture), fixture.registry)
    assert chosen['records'] == [] and chosen['stats']['verification_calls'] == len(stream)
    book = make_book(tmp_path / 'epochs.sqlite', fixture, chain='global-0')
    try:
        book.install(stream)
        assert book.adapter.proofs['local-0'].active.epoch == 1
        expected_history = canonical(book.adapter.proofs['local-0'].to_dict())
        assert canonical(book.adapter.proofs['local-0'].machine.application_state) == canonical(fixture.ledger('local-0').snapshot())
    finally: close_book(book)
    book = make_book(tmp_path / 'epochs.sqlite', fixture, chain='global-0')
    try:
        # The valid alternate signer subset is retained durably; fixture's
        # original certificate bytes intentionally differ despite equal state.
        assert canonical(book.adapter.proofs['local-0'].to_dict()) == expected_history
    finally: close_book(book)


def test_versioned_batch_witness_and_later_ordinary_prefix_replay(tmp_path):
    fixture = FixtureHierarchy(seed=2026138506)
    operations = [KeyOwner(8506, 'local-0', i).operation(f'op-{i}', 0) for i in range(2)]
    candidate = candidate_batch(fixture.ledger('local-0'),
        [{'kind': 'key_update', 'operations': [op]} for op in operations], fixture.histories, fixture.parents)
    fixture.apply('local-0', candidate)
    fixture.append_operations('local-0', [KeyOwner(8506, 'local-0', 2).operation('third', 0)])
    stream = records(fixture)
    book = make_book(tmp_path / 'batch.sqlite', fixture, chain='global-0')
    try:
        book.install(stream[:1])
        known = build_frontier_ladder(book.adapter.proofs, book.genesis, book.adapter.registry)
        overlap = matching_overlap(known, fixture.histories, roots(fixture), fixture.registry)
        chosen = select_receipt_suffix(stream, overlap, fixture.histories, roots(fixture), fixture.registry)
        assert chosen['records'] == stream[1:] and chosen['stats']['verification_calls'] == 1
        book.install(chosen['records'])
    finally: close_book(book)
    book = make_book(tmp_path / 'batch.sqlite', fixture, chain='global-0')
    try:
        assert canonical(book.adapter.proofs['local-0'].to_dict()) == canonical(fixture.histories['local-0'].to_dict())
    finally: close_book(book)
