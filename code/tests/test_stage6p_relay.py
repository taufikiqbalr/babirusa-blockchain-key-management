"""Real TCP receipt overlap and durable replay, not a distributed BFT run."""
import asyncio
from copy import deepcopy

import pytest

from abobft.common import ProtocolRejected, canonical
from abobft.continuity import ContinuityLedger
from abobft.harness import FixtureHierarchy
from abobft.keys import KeyOwner
from abobft.stage2.tcp import RPCRejected
from abobft.stage6j.runtime import HistoryWorkRuntime
from abobft.stage6l.proofs import select_receipt_suffix
from abobft.stage6m.proofs import REQUEST_SUFFIX_SCHEMA
from abobft.stage6m.relay import NegotiatedRelayService
from abobft.stage6m.runtime import NegotiatedRuntime
from abobft.stage6p.proofs import P_LADDER_SCHEMA, build_frontier_ladder, ladder_tips, durable_ladder
from abobft.stage6p.relay import FrontierLadderRelayService
from abobft.stage6p.runtime import FrontierLadderRuntime
from test_stage3_evidence import make_book, close_book
from test_stage6l_proofs import setup_cycle, records, roots
from test_stage6m_relay import config as previous_config, server, need


def config(fixture, enabled=False):
    result = previous_config(fixture, True)
    result['stage6l'] = {'receipt_suffix': True}
    result['stage6p'] = {'receipt_frontier_ladder': enabled}
    return result


def runtime(book, fixture, enabled=False, requests=True, receipts=True, cls=FrontierLadderRuntime):
    node = book.replica.node_id
    addresses = {peer: ['127.0.0.1', 0] for peer in fixture.registry}
    flags = {'request_suffix': requests, 'receipt_suffix': receipts}
    if cls is FrontierLadderRuntime: flags['receipt_frontier_ladder'] = enabled
    return cls(node, fixture.keys[node], book.replica, book.adapter, addresses,
        proof_journal=book.journal, evidence_book=book, global_addresses=addresses, **flags)


def warm_pair(tmp_path, fixture, label, enabled):
    stream = records(fixture)
    source = make_book(tmp_path / (label + '_source.sqlite'), fixture, chain='local-0')
    parent = make_book(tmp_path / (label + '_parent.sqlite'), fixture)
    source.install(stream); parent.install(stream[:-1])
    source_rt = runtime(source, fixture, enabled)
    parent_rt = runtime(parent, fixture, False)
    parent_rt.relay = FrontierLadderRelayService(parent_rt, config(fixture, False))
    return source, parent, source_rt, parent_rt


@pytest.mark.parametrize('value', [None, 0, 1, 'true', [], {}])
def test_flags_are_strict_before_durable_construction(value):
    with pytest.raises(ProtocolRejected): FrontierLadderRuntime(receipt_frontier_ladder=value)
    with pytest.raises(ProtocolRejected): FrontierLadderRelayService(None, {'stage6p': {'receipt_frontier_ladder': value}})


@pytest.mark.parametrize('requests,receipts', [(False, False), (False, True), (True, False), (True, True)])
def test_disabled_flag_matches_ordinary_O_sender_bytes(tmp_path, monkeypatch, requests, receipts):
    fixture, cp, _, _ = setup_cycle()
    book = make_book(tmp_path / 'source.sqlite', fixture, chain='local-0')
    book.install(records(fixture)); seen = []
    async def send(self, peer, request):
        assert not self.lock.locked(); seen.append(deepcopy(request)); return {'pending': True}
    monkeypatch.setattr(HistoryWorkRuntime, 'call_peer', send)
    request = dict(op='relay_checkpoint', checkpoint=cp.to_dict(), records=[])
    try:
        for cls in (NegotiatedRuntime, FrontierLadderRuntime):
            rt = runtime(book, fixture, False, requests, receipts, cls)
            asyncio.run(rt.call_peer('regional-0/v00', request))
        assert canonical(seen[0]) == canonical(seen[1])
        assert 'known_prefixes' not in request and 'allow_proof_suffix' not in request
    finally: close_book(book)


@pytest.mark.parametrize('nonempty', [False, True])
def test_probe_and_full_fallback_both_advertise_fresh_ladder_without_extra_RPC(tmp_path, monkeypatch, nonempty):
    fixture, cp, _, _ = setup_cycle(); stream = records(fixture)
    book = make_book(tmp_path / 'source.sqlite', fixture, chain='local-0'); book.install(stream[:-2])
    rt = runtime(book, fixture, True); seen = []
    async def send(self, peer, request):
        assert not self.lock.locked(); seen.append(deepcopy(request)); return {'pending': True}
    monkeypatch.setattr(HistoryWorkRuntime, 'call_peer', send)
    request = dict(op='relay_checkpoint', checkpoint=cp.to_dict(), records=stream if nonempty else [])
    try:
        asyncio.run(rt.call_peer('regional-0/v00', request))
        book.install(stream[-2:])
        asyncio.run(rt.call_peer('regional-0/v00', request))
        assert len(seen) == 2
        assert all(row['known_prefixes']['schema'] == P_LADDER_SCHEMA for row in seen)
        assert seen[0]['known_prefixes']['chains']['local-0'][0]['sequence'] < seen[1]['known_prefixes']['chains']['local-0'][0]['sequence']
        assert ('allow_proof_suffix' in seen[0]) is (not nonempty)
        assert rt.recovery_counters['receipt_frontier_build_calls'] == 2
        assert 'known_prefixes' not in request
    finally: close_book(book)


def test_valid_challenge_keeps_v1_advice_and_ladder_followup_with_exact_two_calls(tmp_path, monkeypatch):
    fixture, cp, _, _ = setup_cycle(); stream = records(fixture)
    source = make_book(tmp_path / 'source.sqlite', fixture, chain='local-0')
    parent = make_book(tmp_path / 'parent.sqlite', fixture)
    source.install(stream[:-1]); parent.install(stream[:-2]); rt = runtime(source, fixture, True)
    known = ladder_tips(build_frontier_ladder(parent.adapter.proofs, parent.genesis, parent.adapter.registry), parent.genesis)
    seen = []
    async def send(self, peer, request):
        assert not self.lock.locked(); seen.append(deepcopy(request))
        return need(cp, known) if len(seen) == 1 else {'pending': True}
    monkeypatch.setattr(HistoryWorkRuntime, 'call_peer', send)
    try:
        assert asyncio.run(rt.call_peer('regional-0/v00', dict(op='relay_checkpoint', checkpoint=cp.to_dict(), records=[]))) == {'pending': True}
        assert len(seen) == 2 and seen[1]['records'] == stream[-2:-1]
        assert all(row['known_prefixes']['schema'] == P_LADDER_SCHEMA for row in seen)
        assert 'allow_proof_suffix' in seen[0] and 'allow_proof_suffix' not in seen[1]
        assert cp.digest in source.adapter.machine.application_state['pending_exports']
    finally: close_book(source); close_book(parent)


@pytest.mark.parametrize('error,expected', [('invalid autonomous checkpoint RPC', 2),
    ('checkpoint has no verified source history', 1), ('invalid certificate signature', 1)])
def test_retry_is_bounded_and_only_for_exact_legacy_metadata_error(tmp_path, monkeypatch, error, expected):
    fixture, cp, _, _ = setup_cycle(); book = make_book(tmp_path / 'source.sqlite', fixture, chain='local-0')
    rt = runtime(book, fixture, True); seen = []
    async def send(self, peer, request):
        seen.append(deepcopy(request))
        if len(seen) == 1: raise RPCRejected(error)
        return {'pending': True}
    monkeypatch.setattr(HistoryWorkRuntime, 'call_peer', send)
    try:
        if expected == 1:
            with pytest.raises(RPCRejected): asyncio.run(rt.call_peer('regional-0/v00', dict(op='relay_checkpoint', checkpoint=cp.to_dict(), records=[])))
        else:
            asyncio.run(rt.call_peer('regional-0/v00', dict(op='relay_checkpoint', checkpoint=cp.to_dict(), records=[])))
            assert 'known_prefixes' not in seen[1] and 'allow_proof_suffix' not in seen[1]
        assert len(seen) == expected
    finally: close_book(book)


@pytest.mark.parametrize('condition', ['fatal', 'stop', 'after_challenge'])
def test_failstop_forbids_frontier_or_followup_network(tmp_path, monkeypatch, condition):
    fixture, cp, _, _ = setup_cycle(); book = make_book(tmp_path / 'source.sqlite', fixture, chain='local-0')
    rt = runtime(book, fixture, True); seen = []
    async def send(self, peer, request):
        seen.append(request); self.stop_event.set()
        return need(cp, ladder_tips(build_frontier_ladder(book.adapter.proofs, book.genesis, book.adapter.registry), book.genesis))
    monkeypatch.setattr(HistoryWorkRuntime, 'call_peer', send)
    if condition == 'fatal': rt.fatal_error = 'durability failure'
    if condition == 'stop': rt.stop_event.set()
    try:
        with pytest.raises(ProtocolRejected, match='stopped'):
            asyncio.run(rt.call_peer('regional-0/v00', dict(op='relay_checkpoint', checkpoint=cp.to_dict(), records=[])))
        assert len(seen) == int(condition == 'after_challenge')
    finally: close_book(book)


def test_no_durable_contract_never_advertises_hint(tmp_path, monkeypatch):
    fixture, cp, _, _ = setup_cycle(); book = make_book(tmp_path / 'source.sqlite', fixture, chain='local-0')
    rt = runtime(book, fixture, True); rt.proof_journal = None; seen = []
    async def send(self, peer, request): seen.append(request); return {'pending': True}
    monkeypatch.setattr(HistoryWorkRuntime, 'call_peer', send)
    try:
        asyncio.run(rt.call_peer('regional-0/v00', dict(op='relay_checkpoint', checkpoint=cp.to_dict(), records=[])))
        assert len(seen) == 1 and 'known_prefixes' not in seen[0]
        assert rt.recovery_counters['receipt_frontier_unavailable'] == 1
    finally: close_book(book)


def test_unavailable_bounded_ladder_falls_back_to_original_v1_tip(tmp_path, monkeypatch):
    fixture, cp, _, _ = setup_cycle(); book = make_book(tmp_path / 'source.sqlite', fixture, chain='local-0')
    book.install(records(fixture)); rt = runtime(book, fixture, True); seen = []
    monkeypatch.setattr('abobft.stage6p.proofs.build_frontier_ladder', lambda *args: None)
    async def send(self, peer, request): seen.append(deepcopy(request)); return {'pending': True}
    monkeypatch.setattr(HistoryWorkRuntime, 'call_peer', send)
    try:
        asyncio.run(rt.call_peer('regional-0/v00', dict(op='relay_checkpoint', checkpoint=cp.to_dict(), records=[])))
        assert seen[0]['known_prefixes']['schema'] == 'abobft-known-prefixes/v1'
        assert rt.recovery_counters['receipt_frontier_v1_fallbacks'] == 1
    finally: close_book(book)


def test_actual_TCP_lower_overlap_reduces_receipt_bytes_with_same_parent_order_and_cold_state(tmp_path):
    fixture, cp, parent_order, _ = setup_cycle()
    # Parent has accepted cp. Source later advances without acknowledging it;
    # its tip is ahead of parent's imported source history.
    fixture.append_operations('local-0', [KeyOwner(8503, 'local-0', 1).operation('other', 0)])
    pairs = [warm_pair(tmp_path, fixture, label, enabled) for label, enabled in [('tip', False), ('ladder', True)]]
    async def scenario():
        listeners = []; answers = []
        try:
            for source, parent, source_rt, parent_rt in pairs:
                seen = []; listener, endpoint = await server(parent_rt, seen); listeners.append(listener)
                peer = parent.replica.node_id; source_rt.global_addresses[peer] = endpoint
                before = canonical(parent.adapter.history.to_dict())
                answer = await source_rt.call_peer(peer, dict(op='relay_checkpoint', checkpoint=cp.to_dict(), records=[]))
                assert len(seen) == 1 and answer['parent_order'] == parent_order.to_dict()
                assert canonical(parent.adapter.history.to_dict()) == before
                assert cp.digest in source.adapter.machine.application_state['pending_exports']
                source.install(answer['records']); answers.append(answer)
            assert len(answers[1]['records']) < len(answers[0]['records'])
            assert pairs[1][2].transport.counters['rx_bytes'] < pairs[0][2].transport.counters['rx_bytes']
            assert pairs[1][2].transport.counters['tx_frames'] == pairs[0][2].transport.counters['tx_frames'] == 1
            assert pairs[1][3].relay.counters['receipt_frontier_additional_omitted_records'] > 0
            assert pairs[1][3].relay.counters['receipt_frontier_additional_verification_calls'] > 0
            # Recognize incoming ladders even with parent's outgoing flagFalse.
            assert not pairs[1][3].relay.receipt_frontier_ladder
            receipt = fixture.acknowledge(cp, parent_order)
            for source, _, _, _ in pairs:
                source.install([dict(chain='local-0', certificate=receipt.to_dict())])
                assert cp.digest not in source.adapter.machine.application_state['pending_exports']
            assert canonical(pairs[0][0].adapter.machine.application_state) == canonical(pairs[1][0].adapter.machine.application_state)
        finally:
            for listener in listeners: listener.close(); await listener.wait_closed()
    try: asyncio.run(scenario())
    finally:
        for source, parent, _, _ in pairs: close_book(source); close_book(parent)
    recovered = [make_book(tmp_path / (label + '_source.sqlite'), fixture, chain='local-0') for label in ('tip', 'ladder')]
    try:
        assert canonical(recovered[0].export()) == canonical(recovered[1].export())
        assert canonical(recovered[1].adapter.machine.application_state) == canonical(fixture.ledger('local-0').snapshot())
    finally:
        for book in recovered: close_book(book)


def test_actual_TCP_cold_proof_negotiation_is_unchanged_before_postimport_filter(tmp_path):
    fixture, cp, parent_order, _ = setup_cycle(); stream = records(fixture)
    pairs = []
    for label, enabled in [('tip', False), ('ladder', True)]:
        source = make_book(tmp_path / (label + '_cold_source.sqlite'), fixture, chain='local-0')
        parent = make_book(tmp_path / (label + '_cold_parent.sqlite'), fixture)
        source.install(stream[:-1]); parent.install(stream[:-2])
        source_rt, parent_rt = runtime(source, fixture, enabled), runtime(parent, fixture)
        parent_rt.relay = FrontierLadderRelayService(parent_rt, config(fixture))
        async def finalize(intent, parent=parent):
            assert intent['kind'] == 'accept_checkpoint'; parent.install(stream[-1:]); return {'pending': False}
        parent_rt.submit_intent = finalize
        pairs.append((source, parent, source_rt, parent_rt))
    async def scenario():
        listeners = []; requests = []; answers = []
        try:
            for source, parent, source_rt, parent_rt in pairs:
                seen = []; listener, endpoint = await server(parent_rt, seen); listeners.append(listener)
                peer = parent.replica.node_id; source_rt.global_addresses[peer] = endpoint
                answer = await source_rt.call_peer(peer, dict(op='relay_checkpoint', checkpoint=cp.to_dict(), records=[]))
                assert len(seen) == 2 and answer['parent_order'] == parent_order.to_dict()
                assert parent_rt.relay.counters['request_suffix_challenges_sent'] == 1
                assert source_rt.recovery_counters['request_suffix_negotiations'] == 1
                assert cp.digest in source.adapter.machine.application_state['pending_exports']
                requests.append(seen); answers.append(answer); source.install(answer['records'])
            # The ladder must not lower M's pre-import challenge frontier.
            assert requests[0][1]['records'] == requests[1][1]['records'] == stream[-2:-1]
            assert answers[0] == answers[1]
            receipt = fixture.acknowledge(cp, parent_order)
            for source, _, _, _ in pairs:
                source.install([dict(chain='local-0', certificate=receipt.to_dict())])
                assert cp.digest not in source.adapter.machine.application_state['pending_exports']
        finally:
            for listener in listeners: listener.close(); await listener.wait_closed()
    try: asyncio.run(scenario())
    finally:
        for source, parent, _, _ in pairs: close_book(source); close_book(parent)
    recovered = [make_book(tmp_path / (label + '_cold_source.sqlite'), fixture, chain='local-0') for label in ('tip', 'ladder')]
    try:
        assert canonical(recovered[0].export()) == canonical(recovered[1].export())
        assert canonical(recovered[0].adapter.machine.application_state) == canonical(recovered[1].adapter.machine.application_state)
    finally:
        for book in recovered: close_book(book)


def test_older_M_parent_treats_unknown_v2_as_full_proof_hint_without_extra_RPC(tmp_path):
    fixture, cp, parent_order, _ = setup_cycle()
    fixture.append_operations('local-0', [KeyOwner(8507, 'local-0', 1).operation('other', 0)])
    source, parent, source_rt, parent_rt = warm_pair(tmp_path, fixture, 'older', True)
    parent_rt.relay = NegotiatedRelayService(parent_rt, config(fixture))
    async def scenario():
        seen = []; listener, endpoint = await server(parent_rt, seen)
        try:
            peer = parent.replica.node_id; source_rt.global_addresses[peer] = endpoint
            answer = await source_rt.call_peer(peer, dict(op='relay_checkpoint', checkpoint=cp.to_dict(), records=[]))
            assert len(seen) == 1 and answer['parent_order'] == parent_order.to_dict()
            assert answer['records'] == parent.export()
            assert cp.digest in source.adapter.machine.application_state['pending_exports']
            assert source_rt.recovery_counters['request_suffix_legacy_retries'] == 0
        finally: listener.close(); await listener.wait_closed()
    try: asyncio.run(scenario())
    finally: close_book(source); close_book(parent)


@pytest.mark.parametrize('path', ['pending', 'challenge', 'nonempty'])
def test_ordinary_dispatch_always_sees_original_v1_tips_before_any_optional_postfilter(tmp_path, monkeypatch, path):
    fixture, cp, _, _ = setup_cycle(); stream = records(fixture)
    book = make_book(tmp_path / 'parent.sqlite', fixture); book.install(stream)
    rt = runtime(book, fixture); relay = FrontierLadderRelayService(rt, config(fixture))
    known = build_frontier_ladder(fixture.histories, roots(fixture), fixture.registry)
    response = {'pending': True} if path != 'challenge' else need(cp, ladder_tips(known, roots(fixture)))
    seen = []
    async def dispatch(self, request): seen.append(deepcopy(request)); return response
    monkeypatch.setattr(NegotiatedRelayService, 'dispatch', dispatch)
    request = dict(op='relay_checkpoint', checkpoint=cp.to_dict(), records=stream if path == 'nonempty' else [], known_prefixes=known)
    if path == 'challenge': request['allow_proof_suffix'] = {'schema': REQUEST_SUFFIX_SCHEMA}
    before = canonical(request)
    try:
        assert asyncio.run(relay.dispatch(request)) is response
        assert seen[0]['known_prefixes'] == ladder_tips(known, roots(fixture))
        assert seen[0]['records'] == request['records']
        assert relay.counters['receipt_frontier_postfilter_attempts'] == 0
        assert canonical(request) == before
    finally: close_book(book)


@pytest.mark.parametrize('attack', ['malformed_hint', 'wrong_head', 'signature', 'conflict', 'bad_stream', 'optional_failure'])
def test_uncertain_optional_filter_preserves_ordinary_finalized_response(tmp_path, monkeypatch, attack):
    fixture, cp, parent_order, _ = setup_cycle(); stream = records(fixture)
    book = make_book(tmp_path / 'parent.sqlite', fixture); book.install(stream)
    rt = runtime(book, fixture); relay = FrontierLadderRelayService(rt, config(fixture))
    known = build_frontier_ladder(fixture.histories, roots(fixture), fixture.registry)
    if attack == 'malformed_hint': known['chains']['local-0'][0]['sequence'] = True
    elif attack == 'wrong_head': known['chains']['local-0'][0]['head'] = '0' * 64
    elif attack == 'signature': stream[0]['certificate']['signatures'][0]['signature'] = '0' * 128
    elif attack == 'conflict':
        other = FixtureHierarchy(seed=2026132901)
        stream[0]['certificate'] = other.append_operations('local-0', [KeyOwner(8504, 'local-0', 1).operation('conflict', 0)]).to_dict()
    elif attack == 'bad_stream': stream.append({'malformed': True})
    response = dict(pending=False, parent_order=parent_order.to_dict(), records=stream)
    async def dispatch(self, request): return response
    monkeypatch.setattr(NegotiatedRelayService, 'dispatch', dispatch)
    if attack == 'optional_failure':
        def fail(*args): raise ProtocolRejected('unsupported optional history')
        monkeypatch.setattr('abobft.stage6p.relay.matching_overlap', fail)
    before = canonical(response)
    try:
        result = asyncio.run(relay.dispatch(dict(op='relay_checkpoint', checkpoint=cp.to_dict(), records=[], known_prefixes=known)))
        assert canonical(result) == before and canonical(response) == before
        assert relay.counters['receipt_frontier_additional_omitted_records'] == 0
    finally: close_book(book)


def test_ladder_cannot_replace_source_durable_export_or_parent_consensus(tmp_path):
    fixture = FixtureHierarchy(seed=2026138505)
    order = fixture.append_operations('local-0', [KeyOwner(8505, 'local-0', 0).operation('one', 0)])
    cp = fixture.checkpoint('local-0', order)
    book = make_book(tmp_path / 'parent.sqlite', fixture); book.install(records(fixture))
    rt = runtime(book, fixture); relay = FrontierLadderRelayService(rt, config(fixture))
    known = build_frontier_ladder(fixture.histories, roots(fixture), fixture.registry)
    before = canonical(book.adapter.history.to_dict())
    try:
        with pytest.raises(ProtocolRejected, match='durably exported'):
            asyncio.run(relay.dispatch(dict(op='relay_checkpoint', checkpoint=cp.to_dict(), records=[], known_prefixes=known)))
        assert canonical(book.adapter.history.to_dict()) == before
        assert not book.adapter.machine.application_state['anchors']
    finally: close_book(book)
