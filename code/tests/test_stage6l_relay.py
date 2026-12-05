"""Actual TCP frames and durable replay; assumed fixture ORDERs are not a BFT run."""
import asyncio
from copy import deepcopy

import pytest

from abobft.common import Certificate, ProtocolRejected, canonical
from abobft.continuity import ContinuityLedger
from abobft.stage2.tcp import RPCRejected, decode_frame, encode_frame
from abobft.stage6j.runtime import HistoryWorkRuntime
from abobft.stage6l.proofs import build_known_prefixes
from abobft.stage6l.relay import FrontierRelayService
from abobft.stage6l.runtime import FrontierRuntime
from test_stage3_evidence import make_book, close_book
from test_stage6l_proofs import records, roots, setup_cycle


def runtime(book, fixture, enabled=False):
    own = book.replica.node_id
    addresses = {node: ['127.0.0.1', 0] for node in fixture.registry}
    return FrontierRuntime(own, fixture.keys[own], book.replica, book.adapter, addresses,
        proof_journal=book.journal, evidence_book=book, global_addresses=addresses, receipt_suffix=enabled)


def config(fixture, enabled=False):
    return dict(parents=fixture.parents, genesis_by_chain=roots(fixture),
        chain_addresses={chain: {node: ['127.0.0.1', 0] for node in nodes[:8]}
            for chain, nodes in fixture.nodes.items()}, stage6l={'receipt_suffix': enabled})


@pytest.mark.parametrize('value', [None, 0, 1, 'true', [], {}])
def test_both_constructors_require_real_boolean_before_durable_work(value):
    with pytest.raises(ProtocolRejected): FrontierRuntime(receipt_suffix=value)
    with pytest.raises(ProtocolRejected): FrontierRelayService(None, {'stage6l': {'receipt_suffix': value}})


def test_false_default_delegates_identical_legacy_request_without_metadata(tmp_path, monkeypatch):
    fixture, checkpoint, _, _ = setup_cycle()
    book = make_book(tmp_path / 'source.sqlite', fixture, chain='local-0')
    rt = runtime(book, fixture)
    request = {'op': 'relay_checkpoint', 'checkpoint': checkpoint.to_dict(), 'records': []}
    seen = []
    async def ordinary(self, peer, outgoing):
        seen.append(outgoing)
        return {'pending': True}
    monkeypatch.setattr(HistoryWorkRuntime, 'call_peer', ordinary)
    try:
        assert asyncio.run(rt.call_peer('regional-0/v00', request)) == {'pending': True}
        assert seen == [request] and seen[0] is request and not rt.recovery_counters
    finally: close_book(book)


@pytest.mark.parametrize('error', ['checkpoint has no verified source history',
    'checkpoint was not durably exported before transmission', 'invalid CHECKPOINT fields', 'unknown error'])
def test_normal_probe_rejection_is_not_duplicated_by_compatibility_retry(tmp_path, monkeypatch, error):
    fixture, checkpoint, _, _ = setup_cycle()
    book = make_book(tmp_path / 'source.sqlite', fixture, chain='local-0')
    rt = runtime(book, fixture, True); seen = []
    async def ordinary(self, peer, outgoing):
        assert not self.lock.locked()
        seen.append(deepcopy(outgoing)); raise RPCRejected(error)
    monkeypatch.setattr(HistoryWorkRuntime, 'call_peer', ordinary)
    request = {'op': 'relay_checkpoint', 'checkpoint': checkpoint.to_dict(), 'records': []}
    try:
        with pytest.raises(RPCRejected, match=error): asyncio.run(rt.call_peer('regional-0/v00', request))
        assert len(seen) == 1 and 'known_prefixes' in seen[0]
        assert 'known_prefixes' not in request
    finally: close_book(book)


def test_exact_legacy_extra_field_rejection_has_one_stateless_unhinted_retry(tmp_path, monkeypatch):
    fixture, checkpoint, _, _ = setup_cycle()
    book = make_book(tmp_path / 'source.sqlite', fixture, chain='local-0')
    rt = runtime(book, fixture, True); seen = []
    async def ordinary(self, peer, outgoing):
        assert not self.lock.locked()
        seen.append(deepcopy(outgoing))
        if 'known_prefixes' in outgoing: raise RPCRejected('invalid autonomous checkpoint RPC')
        return {'pending': True}
    monkeypatch.setattr(HistoryWorkRuntime, 'call_peer', ordinary)
    request = {'op': 'relay_checkpoint', 'checkpoint': checkpoint.to_dict(), 'records': []}
    try:
        assert asyncio.run(rt.call_peer('regional-0/v00', request)) == {'pending': True}
        assert len(seen) == 2 and 'known_prefixes' in seen[0] and seen[1] == request
        assert rt.recovery_counters['receipt_suffix_unhinted_compatibility_retries'] == 1
    finally: close_book(book)


@pytest.mark.parametrize('condition', ['fatal', 'stopped'])
def test_failed_or_stopped_runtime_neither_advertises_nor_calls_network(tmp_path, monkeypatch, condition):
    fixture, _, _, _ = setup_cycle()
    book = make_book(tmp_path / 'source.sqlite', fixture, chain='local-0')
    rt = runtime(book, fixture, True); seen = []
    async def ordinary(self, peer, outgoing): seen.append(outgoing)
    monkeypatch.setattr(HistoryWorkRuntime, 'call_peer', ordinary)
    if condition == 'fatal': rt.fatal_error = 'storage failed'
    else: rt.stop_event.set()
    try:
        with pytest.raises(ProtocolRejected, match='stopped'):
            asyncio.run(rt.call_peer('regional-0/v00', {'op': 'relay_checkpoint'}))
        assert not seen
    finally: close_book(book)


def test_minimal_runtime_without_durable_book_contract_uses_unhinted_request(tmp_path, monkeypatch):
    fixture, _, _, _ = setup_cycle()
    book = make_book(tmp_path / 'source.sqlite', fixture, chain='local-0')
    rt = runtime(book, fixture, True); rt.proof_journal = None; seen = []
    async def ordinary(self, peer, outgoing): seen.append(outgoing); return {'pending': True}
    monkeypatch.setattr(HistoryWorkRuntime, 'call_peer', ordinary)
    request = {'op': 'relay_checkpoint', 'records': []}
    try:
        asyncio.run(rt.call_peer('regional-0/v00', request))
        assert seen == [request] and 'known_prefixes' not in request
    finally: close_book(book)


def test_each_call_reads_new_frontier_and_cancellation_leaves_no_shared_hint(tmp_path, monkeypatch):
    fixture, checkpoint, _, _ = setup_cycle()
    book = make_book(tmp_path / 'source.sqlite', fixture, chain='local-0')
    stream = records(fixture); book.install(stream[:1])
    rt = runtime(book, fixture, True); seen = []
    entered = asyncio.Event(); blocked = asyncio.Event()
    async def ordinary(self, peer, outgoing):
        assert not self.lock.locked()
        seen.append(deepcopy(outgoing))
        if len(seen) == 1: entered.set(); await blocked.wait()
        return {'pending': True}
    monkeypatch.setattr(HistoryWorkRuntime, 'call_peer', ordinary)
    async def scenario():
        request = {'op': 'relay_checkpoint', 'checkpoint': checkpoint.to_dict(), 'records': []}
        first = asyncio.create_task(rt.call_peer('regional-0/v00', request))
        await entered.wait()
        async with rt.lock: book.install(stream[1:2])
        await rt.call_peer('regional-0/v00', request)
        first.cancel()
        with pytest.raises(asyncio.CancelledError): await first
        assert seen[0]['known_prefixes']['chains']['local-0']['sequence'] == 1
        assert seen[1]['known_prefixes']['chains']['local-0']['sequence'] == 2
        assert 'known_prefixes' not in request and not rt.lock.locked()
    try: asyncio.run(scenario())
    finally: close_book(book)


def test_metadata_cannot_create_acceptance_without_a_durable_source_export(tmp_path):
    fixture, _, _, _ = setup_cycle()
    # A fresh source has a source APPLY/QC, but its checkpoint is not queued.
    from abobft.harness import FixtureHierarchy
    from abobft.keys import KeyOwner
    fixture = FixtureHierarchy(seed=2026132903)
    source = fixture.append_operations('local-0', [KeyOwner(3, 'local-0', 0).operation('one', 0)])
    checkpoint = fixture.checkpoint('local-0', source)
    book = make_book(tmp_path / 'parent.sqlite', fixture)
    book.install(records(fixture)); rt = runtime(book, fixture)
    relay = FrontierRelayService(rt, config(fixture)); rt.relay = relay
    known = build_known_prefixes(fixture.histories, roots(fixture), fixture.registry)
    before = canonical(book.adapter.history.to_dict())
    request = dict(op='relay_checkpoint', checkpoint=checkpoint.to_dict(), records=[], known_prefixes=known)
    try:
        with pytest.raises(ProtocolRejected, match='durably exported'):
            asyncio.run(relay.dispatch(request))
        assert canonical(book.adapter.history.to_dict()) == before
        assert not book.adapter.machine.application_state['anchors']
    finally: close_book(book)


def test_pending_response_with_hint_does_not_discharge_source_debt(tmp_path):
    fixture, checkpoint, _, _ = setup_cycle()
    stream = records(fixture)
    book = make_book(tmp_path / 'parent.sqlite', fixture)
    book.install(stream[:-1]); rt = runtime(book, fixture)
    relay = FrontierRelayService(rt, config(fixture)); rt.relay = relay
    admitted = []
    async def queue(intent): admitted.append(intent); return {'pending': True}
    rt.submit_intent = queue
    request = dict(op='relay_checkpoint', checkpoint=checkpoint.to_dict(), records=[],
        known_prefixes=build_known_prefixes(fixture.histories, roots(fixture), fixture.registry))
    try:
        response = asyncio.run(relay.dispatch(request))
        assert response['pending'] is True and 'records' not in response and 'parent_order' not in response
        assert admitted and checkpoint.digest in fixture.ledger('local-0').snapshot()['pending_exports']
        assert relay.counters['receipt_suffix_pending_responses'] == 1
    finally: close_book(book)


def test_actual_tcp_receipt_suffix_reduces_wire_records_then_cold_replays_exact_source_state(tmp_path):
    fixture, checkpoint, parent_order, _ = setup_cycle()
    stream = records(fixture)
    parent_book = make_book(tmp_path / 'parent.sqlite', fixture)
    full_book = make_book(tmp_path / 'full.sqlite', fixture, chain='local-0')
    suffix_book = make_book(tmp_path / 'suffix.sqlite', fixture, chain='local-0')
    parent_book.install(stream); full_book.install(stream[:-1]); suffix_book.install(stream[:-1])
    parent_rt = runtime(parent_book, fixture, False)
    parent_rt.relay = FrontierRelayService(parent_rt, config(fixture, False))
    full_rt, suffix_rt = runtime(full_book, fixture, False), runtime(suffix_book, fixture, True)
    calls = []
    async def scenario():
        async def handle(reader, writer):
            try:
                request = decode_frame(await reader.readuntil(b'\n'), 4 * 1024 * 1024)
                calls.append(deepcopy(request))
                try: response = {'ok': True, 'result': await parent_rt.dispatch(request)}
                except ProtocolRejected as exc: response = {'ok': False, 'error': str(exc)}
                writer.write(encode_frame(response, 4 * 1024 * 1024)); await writer.drain()
            finally:
                writer.close(); await writer.wait_closed()
        server = await asyncio.start_server(handle, '127.0.0.1', 0)
        address = server.sockets[0].getsockname()[:2]
        peer = parent_book.replica.node_id
        full_rt.global_addresses[peer] = suffix_rt.global_addresses[peer] = address
        request = dict(op='relay_checkpoint', checkpoint=checkpoint.to_dict(), records=[])
        try:
            full = await full_rt.call_peer(peer, request)
            suffix = await suffix_rt.call_peer(peer, request)
            assert len(calls) == 2 and 'known_prefixes' not in calls[0] and 'known_prefixes' in calls[1]
            assert full['parent_order'] == suffix['parent_order'] == parent_order.to_dict()
            assert len(suffix['records']) == 1 < len(full['records'])
            assert suffix_rt.transport.counters['rx_bytes'] < full_rt.transport.counters['rx_bytes']
            assert suffix_rt.transport.counters['tx_frames'] == full_rt.transport.counters['tx_frames'] == 1
            assert not parent_rt.relay.receipt_suffix  # A disabled sender still understands metadata.
            assert parent_rt.relay.counters['receipt_suffix_omitted_records'] == len(stream) - 1
            full_book.install(full['records']); suffix_book.install(suffix['records'])
            assert checkpoint.digest in suffix_book.adapter.machine.application_state['pending_exports']
            for chain in full_book.adapter.proofs:
                assert canonical(full_book.adapter.proofs[chain].to_dict()) == canonical(suffix_book.adapter.proofs[chain].to_dict())
            receipt = fixture.acknowledge(checkpoint, parent_order)
            row = {'chain': 'local-0', 'certificate': receipt.to_dict()}
            full_book.install([row]); suffix_book.install([row])
            assert checkpoint.digest not in suffix_book.adapter.machine.application_state['pending_exports']
            assert canonical(full_book.adapter.machine.application_state) == canonical(suffix_book.adapter.machine.application_state)
        finally:
            server.close(); await server.wait_closed()
    try: asyncio.run(scenario())
    finally:
        for book in (parent_book, full_book, suffix_book): close_book(book)
    recovered_full = make_book(tmp_path / 'full.sqlite', fixture, chain='local-0')
    recovered_suffix = make_book(tmp_path / 'suffix.sqlite', fixture, chain='local-0')
    try:
        assert canonical(recovered_full.export()) == canonical(recovered_suffix.export())
        assert canonical(recovered_suffix.adapter.machine.application_state) == canonical(fixture.ledger('local-0').snapshot())
        known = build_known_prefixes(recovered_suffix.adapter.proofs, recovered_suffix.genesis, recovered_suffix.adapter.registry)
        assert known['chains']['local-0']['head'] == recovered_suffix.adapter.history.log_head
    finally:
        close_book(recovered_full); close_book(recovered_suffix)
