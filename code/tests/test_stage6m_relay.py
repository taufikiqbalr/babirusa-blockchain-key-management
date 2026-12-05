"""Real TCP and crash-replay boundaries; fixture QCs assume an agreed log."""
import asyncio
from copy import deepcopy

import pytest

from abobft.common import Certificate, ProtocolRejected, canonical
from abobft.continuity import CheckpointUnavailable
from abobft.stage2.tcp import RPCRejected, decode_frame, encode_frame
from abobft.stage6j.runtime import HistoryWorkRuntime
from abobft.stage6m.proofs import REQUEST_SUFFIX_SCHEMA, build_known_prefixes
from abobft.stage6m.relay import NegotiatedRelayService
from abobft.stage6m.runtime import NegotiatedRuntime
from test_stage3_evidence import make_book, close_book
from test_stage6l_proofs import setup_cycle, records, roots
from test_stage6l_relay import config as previous_config


def config(fixture, enabled=False):
    return {**previous_config(fixture), 'stage6m': {'request_suffix': enabled}}


def runtime(book, fixture, enabled=False, receipts=False):
    node = book.replica.node_id
    addresses = {peer: ['127.0.0.1', 0] for peer in fixture.registry}
    return NegotiatedRuntime(node, fixture.keys[node], book.replica, book.adapter, addresses,
        proof_journal=book.journal, evidence_book=book, global_addresses=addresses,
        request_suffix=enabled, receipt_suffix=receipts)


def marker(request):
    return {**request, 'allow_proof_suffix': {'schema': REQUEST_SUFFIX_SCHEMA}}


def need(checkpoint, known):
    return dict(schema=REQUEST_SUFFIX_SCHEMA, proof_required=True,
        checkpoint_digest=checkpoint.digest, known_prefixes=known)


@pytest.mark.parametrize('value', [None, 0, 1, 'true', [], {}])
def test_flags_are_strict_before_any_durable_construction(value):
    with pytest.raises(ProtocolRejected): NegotiatedRuntime(request_suffix=value)
    with pytest.raises(ProtocolRejected): NegotiatedRelayService(None, {'stage6m': {'request_suffix': value}})


def test_default_runtime_and_nonempty_fallback_do_not_add_request_metadata(tmp_path, monkeypatch):
    fixture, cp, _, _ = setup_cycle()
    book = make_book(tmp_path / 'source.sqlite', fixture, chain='local-0')
    rt = runtime(book, fixture); seen = []
    async def base(self, peer, request):
        assert not self.lock.locked(); seen.append(request); return {'pending': True}
    monkeypatch.setattr(HistoryWorkRuntime, 'call_peer', base)
    request = dict(op='relay_checkpoint', checkpoint=cp.to_dict(), records=[])
    try:
        asyncio.run(rt.call_peer('regional-0/v00', request))
        assert seen == [request] and seen[0] is request
        rt.request_suffix = True
        full = {**request, 'records': records(fixture)}
        asyncio.run(rt.call_peer('regional-0/v00', full))
        assert seen[-1] is full and 'allow_proof_suffix' not in full
    finally: close_book(book)


def test_one_valid_challenge_yields_one_fresh_suffix_followup(tmp_path, monkeypatch):
    fixture, cp, _, _ = setup_cycle(); stream = records(fixture)
    source = make_book(tmp_path / 'source.sqlite', fixture, chain='local-0')
    parent = make_book(tmp_path / 'parent.sqlite', fixture)
    source.install(stream[:-1]); parent.install(stream[:-2])
    rt = runtime(source, fixture, True, True); seen = []
    known = build_known_prefixes(parent.adapter.proofs, parent.genesis, parent.adapter.registry)
    async def base(self, peer, request):
        assert not self.lock.locked(); seen.append(deepcopy(request))
        return need(cp, known) if len(seen) == 1 else {'pending': True}
    monkeypatch.setattr(HistoryWorkRuntime, 'call_peer', base)
    before = canonical(source.adapter.machine.application_state)
    request = dict(op='relay_checkpoint', checkpoint=cp.to_dict(), records=[])
    try:
        assert asyncio.run(rt.call_peer('regional-0/v00', request)) == {'pending': True}
        assert len(seen) == 2 and 'allow_proof_suffix' in seen[0] and 'allow_proof_suffix' not in seen[1]
        assert len(seen[1]['records']) == 1 and seen[1]['records'][0] == stream[-2]
        assert all('known_prefixes' in row for row in seen)
        assert rt.recovery_counters['request_suffix_negotiations'] == 1
        assert rt.recovery_counters['request_suffix_omitted_records'] == len(stream) - 2
        assert canonical(source.adapter.machine.application_state) == before
        assert 'allow_proof_suffix' not in request and 'known_prefixes' not in request
    finally: close_book(source); close_book(parent)


@pytest.mark.parametrize('attack', ['checkpoint', 'schema', 'unknown_chain'])
def test_malformed_challenge_uses_complete_proof_without_authority(tmp_path, monkeypatch, attack):
    fixture, cp, _, _ = setup_cycle(); stream = records(fixture)
    book = make_book(tmp_path / 'source.sqlite', fixture, chain='local-0'); book.install(stream[:-1])
    rt = runtime(book, fixture, True); seen = []
    response = need(cp, build_known_prefixes(book.adapter.proofs, book.genesis, book.adapter.registry))
    if attack == 'checkpoint': response['checkpoint_digest'] = '0' * 64
    elif attack == 'schema': response['schema'] += 'bad'
    else: response['known_prefixes']['chains']['other'] = {'sequence': 0, 'head': '0' * 64}
    async def base(self, peer, request):
        seen.append(deepcopy(request)); return response if len(seen) == 1 else {'pending': True}
    monkeypatch.setattr(HistoryWorkRuntime, 'call_peer', base)
    try:
        asyncio.run(rt.call_peer('regional-0/v00', dict(op='relay_checkpoint', checkpoint=cp.to_dict(), records=[])))
        assert len(seen) == 2 and seen[1]['records'] == stream[:-1]
        assert rt.recovery_counters['request_suffix_malformed_challenges'] == 1
        assert cp.digest in book.adapter.machine.application_state['pending_exports']
    finally: close_book(book)


def test_old_metadata_rejection_has_one_unhinted_retry_without_nested_L_retries(tmp_path, monkeypatch):
    fixture, cp, _, _ = setup_cycle()
    book = make_book(tmp_path / 'source.sqlite', fixture, chain='local-0'); rt = runtime(book, fixture, True, True)
    seen = []
    async def base(self, peer, request):
        seen.append(deepcopy(request))
        if 'allow_proof_suffix' in request or 'known_prefixes' in request:
            raise RPCRejected('invalid autonomous checkpoint RPC')
        return {'pending': True}
    monkeypatch.setattr(HistoryWorkRuntime, 'call_peer', base)
    try:
        asyncio.run(rt.call_peer('regional-0/v00', dict(op='relay_checkpoint', checkpoint=cp.to_dict(), records=[])))
        assert len(seen) == 2 and 'allow_proof_suffix' not in seen[1] and 'known_prefixes' not in seen[1]
        assert rt.recovery_counters['request_suffix_legacy_retries'] == 1
    finally: close_book(book)


@pytest.mark.parametrize('error', ['checkpoint has no verified source history', 'invalid certificate signature', 'storage failed'])
def test_ordinary_rejections_are_not_duplicated_by_new_compatibility_logic(tmp_path, monkeypatch, error):
    fixture, cp, _, _ = setup_cycle(); book = make_book(tmp_path / 'source.sqlite', fixture, chain='local-0')
    rt = runtime(book, fixture, True, True); seen = []
    async def base(self, peer, request): seen.append(request); raise RPCRejected(error)
    monkeypatch.setattr(HistoryWorkRuntime, 'call_peer', base)
    try:
        with pytest.raises(RPCRejected): asyncio.run(rt.call_peer('regional-0/v00', dict(op='relay_checkpoint', checkpoint=cp.to_dict(), records=[])))
        assert len(seen) == 1
    finally: close_book(book)


@pytest.mark.parametrize('after_challenge', [False, True])
def test_failstop_before_probe_or_after_challenge_forbids_followup(tmp_path, monkeypatch, after_challenge):
    fixture, cp, _, _ = setup_cycle(); book = make_book(tmp_path / 'source.sqlite', fixture, chain='local-0')
    rt = runtime(book, fixture, True); seen = []
    async def base(self, peer, request):
        seen.append(request); self.fatal_error = 'durability failed'; self.stop_event.set()
        return need(cp, build_known_prefixes(book.adapter.proofs, book.genesis, book.adapter.registry))
    monkeypatch.setattr(HistoryWorkRuntime, 'call_peer', base)
    if not after_challenge: rt.stop_event.set()
    try:
        with pytest.raises(ProtocolRejected, match='stopped'):
            asyncio.run(rt.call_peer('regional-0/v00', dict(op='relay_checkpoint', checkpoint=cp.to_dict(), records=[])))
        assert len(seen) == int(after_challenge)
    finally: close_book(book)


def test_repeated_need_response_cannot_recurse(tmp_path, monkeypatch):
    fixture, cp, _, _ = setup_cycle(); book = make_book(tmp_path / 'source.sqlite', fixture, chain='local-0')
    rt = runtime(book, fixture, True); seen = []
    response = need(cp, build_known_prefixes(book.adapter.proofs, book.genesis, book.adapter.registry))
    async def base(self, peer, request): seen.append(request); return response
    monkeypatch.setattr(HistoryWorkRuntime, 'call_peer', base)
    try:
        with pytest.raises(RPCRejected, match='repeated'): asyncio.run(rt.call_peer('regional-0/v00', dict(op='relay_checkpoint', checkpoint=cp.to_dict(), records=[])))
        assert len(seen) == 2
    finally: close_book(book)


@pytest.mark.parametrize('attack', ['signature', 'hierarchy', 'malformed', 'unknown_epoch', 'predecessor'])
def test_invalid_checkpoint_ancestry_or_unverified_epoch_never_gets_challenge(tmp_path, attack):
    fixture, cp, _, _ = setup_cycle(); stream = records(fixture)
    book = make_book(tmp_path / 'parent.sqlite', fixture)
    # Full source proof but no regional acceptance makes predecessor observable.
    parent_prefix = stream[:-1]
    if attack == 'predecessor': parent_prefix = [row for row in stream[:-1] if row['chain'] == 'local-0'][:2]
    if attack == 'predecessor':
        # Build a separate source-only durable proof without its receipt, whose
        # source receipt would itself need the missing regional predecessor.
        from test_stage6k_batches import two_exports
        fixture, _, _, cp = two_exports(seed=2026135002)
        stream = records(fixture); parent_prefix = stream
        close_book(book); book = make_book(tmp_path / 'ancestry.sqlite', fixture)
    book.install(parent_prefix); rt = runtime(book, fixture)
    relay = NegotiatedRelayService(rt, config(fixture)); rt.relay = relay
    raw = cp.to_dict()
    if attack == 'signature': raw['signatures'][0]['signature'] = '0' * 128
    elif attack == 'hierarchy': raw['body']['destination_chain'] = 'global-0'
    elif attack == 'malformed': raw['body']['application_height'] = False
    elif attack == 'unknown_epoch': raw['body']['epoch'] = 9
    try:
        with pytest.raises(ProtocolRejected):
            asyncio.run(relay.dispatch(marker(dict(op='relay_checkpoint', checkpoint=raw, records=[]))))
        assert relay.counters['request_suffix_challenges_sent'] == 0
    finally: close_book(book)


async def server(runtime, requests, alter=None):
    async def handle(reader, writer):
        try:
            request = decode_frame(await reader.readuntil(b'\n'), 4 * 1024 * 1024)
            requests.append(deepcopy(request))
            try:
                result = await runtime.dispatch(request)
                if alter is not None: result = alter(result)
                response = {'ok': True, 'result': result}
            except ProtocolRejected as exc: response = {'ok': False, 'error': str(exc)}
            writer.write(encode_frame(response, 4 * 1024 * 1024)); await writer.drain()
        finally:
            writer.close(); await writer.wait_closed()
    listener = await asyncio.start_server(handle, '127.0.0.1', 0, limit=4 * 1024 * 1024)
    return listener, listener.sockets[0].getsockname()[:2]


def pair(tmp_path, fixture, label, enabled):
    stream = records(fixture)
    source = make_book(tmp_path / (label + '_source.sqlite'), fixture, chain='local-0')
    parent = make_book(tmp_path / (label + '_parent.sqlite'), fixture)
    source.install(stream[:-1]); parent.install(stream[:-2])
    source_rt, parent_rt = runtime(source, fixture, enabled), runtime(parent, fixture)
    parent_rt.relay = NegotiatedRelayService(parent_rt, config(fixture, False))
    async def finalize(intent):
        assert intent['kind'] == 'accept_checkpoint'
        parent.install([stream[-1]])
        return {'pending': False}
    parent_rt.submit_intent = finalize
    return source, parent, source_rt, parent_rt


def test_actual_TCP_request_suffix_saves_request_bytes_with_same_two_calls_and_cold_state(tmp_path):
    fixture, cp, parent_order, _ = setup_cycle(); stream = records(fixture)
    full = pair(tmp_path, fixture, 'full', False); suffix = pair(tmp_path, fixture, 'suffix', True)
    async def scenario():
        listeners = []
        try:
            answers, seen = [], []
            for source, parent, source_rt, parent_rt in (full, suffix):
                calls = []; listener, endpoint = await server(parent_rt, calls); listeners.append(listener)
                peer = parent.replica.node_id; source_rt.global_addresses[peer] = endpoint
                probe = dict(op='relay_checkpoint', checkpoint=cp.to_dict(), records=[])
                if source_rt.request_suffix:
                    source_rt.transport.blocked_peers.add(peer)
                    with pytest.raises(ConnectionError): await source_rt.call_peer(peer, probe)
                    assert not calls
                    source_rt.transport.blocked_peers.clear()
                    answer = await source_rt.call_peer(peer, probe)
                else:
                    with pytest.raises(RPCRejected): await source_rt.call_peer(peer, probe)
                    answer = await source_rt.call_peer(peer, {**probe, 'records': source.export()})
                assert len(calls) == 2 and answer['parent_order'] == parent_order.to_dict()
                answers.append(answer); seen.append(calls)
                assert cp.digest in source.adapter.machine.application_state['pending_exports']
                source.install(answer['records'])
            assert len(seen[1][1]['records']) == 1 < len(seen[0][1]['records'])
            assert suffix[2].transport.counters['tx_bytes'] < full[2].transport.counters['tx_bytes']
            assert suffix[2].transport.counters['tx_frames'] == full[2].transport.counters['tx_frames'] == 2
            assert suffix[3].relay.counters['request_suffix_challenges_sent'] == 1
            assert suffix[2].recovery_counters['request_suffix_omitted_records'] > 0
            receipt = fixture.acknowledge(cp, parent_order)
            for source, _, _, _ in (full, suffix):
                source.install([{'chain': 'local-0', 'certificate': receipt.to_dict()}])
                assert cp.digest not in source.adapter.machine.application_state['pending_exports']
            assert canonical(full[0].adapter.machine.application_state) == canonical(suffix[0].adapter.machine.application_state)
        finally:
            for listener in listeners: listener.close(); await listener.wait_closed()
    try: asyncio.run(scenario())
    finally:
        for source, parent, _, _ in (full, suffix): close_book(source); close_book(parent)
    books = [make_book(tmp_path / (label + '_source.sqlite'), fixture, chain='local-0') for label in ('full', 'suffix')]
    try:
        assert canonical(books[0].export()) == canonical(books[1].export())
        assert canonical(books[1].adapter.machine.application_state) == canonical(fixture.ledger('local-0').snapshot())
    finally:
        for book in books: close_book(book)


def test_actual_challenge_interruption_cold_source_restart_never_clears_debt(tmp_path):
    fixture, cp, parent_order, _ = setup_cycle()
    source, parent, source_rt, parent_rt = pair(tmp_path, fixture, 'restart', True)
    async def scenario():
        nonlocal source, source_rt
        calls = []; listener, endpoint = await server(parent_rt, calls)
        peer = parent.replica.node_id; source_rt.global_addresses[peer] = endpoint
        arrived = asyncio.Event(); blocked = asyncio.Event()
        ordinary_send = source_rt._request_suffix_send
        async def gate(target, request):
            if 'allow_proof_suffix' not in request:
                arrived.set(); await blocked.wait()
            return await ordinary_send(target, request)
        source_rt._request_suffix_send = gate
        probe = dict(op='relay_checkpoint', checkpoint=cp.to_dict(), records=[])
        task = asyncio.create_task(source_rt.call_peer(peer, probe))
        try:
            await asyncio.wait_for(arrived.wait(), 2)
            assert len(calls) == 1 and cp.digest not in parent.adapter.machine.application_state['anchors']
            assert cp.digest in source.adapter.machine.application_state['pending_exports']
            task.cancel()
            with pytest.raises(asyncio.CancelledError): await task
            await source_rt.close()
            source = make_book(tmp_path / 'restart_source.sqlite', fixture, chain='local-0')
            source_rt = runtime(source, fixture, True); source_rt.global_addresses[peer] = endpoint
            assert cp.digest in source.adapter.machine.application_state['pending_exports']
            answer = await source_rt.call_peer(peer, probe)
            assert len(calls) == 3 and answer['parent_order'] == parent_order.to_dict()
            assert sum('allow_proof_suffix' in row for row in calls) == 2
            source.install(answer['records'])
            assert cp.digest in source.adapter.machine.application_state['pending_exports']
            receipt = fixture.acknowledge(cp, parent_order)
            source.install([{'chain': 'local-0', 'certificate': receipt.to_dict()}])
            assert cp.digest not in source.adapter.machine.application_state['pending_exports']
        finally:
            if not task.done(): task.cancel(); await asyncio.gather(task, return_exceptions=True)
            listener.close(); await listener.wait_closed()
    try: asyncio.run(scenario())
    finally: close_book(source); close_book(parent)


def test_lying_frontier_rejection_uses_existing_relay_fullproof_fallback_once(tmp_path):
    fixture, cp, parent_order, _ = setup_cycle()
    source, parent, source_rt, parent_rt = pair(tmp_path, fixture, 'lie', True)
    source_rt.relay = NegotiatedRelayService(source_rt, config(fixture, True))
    admitted = []
    async def admit(intent): admitted.append(intent); return {'pending': True}
    source_rt.submit_intent = admit
    lie = build_known_prefixes(source.adapter.proofs, source.genesis, source.adapter.registry)
    async def scenario():
        calls = []
        def alter(response):
            return {**response, 'known_prefixes': lie} if response.get('proof_required') is True else response
        listener, endpoint = await server(parent_rt, calls, alter)
        source_rt.global_addresses[parent.replica.node_id] = endpoint
        try:
            await source_rt.relay._deliver_one()
            assert len(calls) == 3
            assert 'allow_proof_suffix' in calls[0] and all('allow_proof_suffix' not in row for row in calls[1:])
            assert calls[1]['records'] == [] and len(calls[2]['records']) == len(source.export()) - 1
            assert len(admitted) == 1 and admitted[0]['kind'] == 'parent_receipt'
            assert cp.digest in source.adapter.machine.application_state['pending_exports']
            assert source_rt.recovery_counters['request_suffix_negotiation_rejections'] == 1
        finally: listener.close(); await listener.wait_closed()
    try: asyncio.run(scenario())
    finally: close_book(source); close_book(parent)


def test_unexported_checkpoint_challenge_cannot_create_parent_acceptance(tmp_path):
    from abobft.harness import FixtureHierarchy
    from abobft.keys import KeyOwner
    fixture = FixtureHierarchy(seed=2026135003)
    order = fixture.append_operations('local-0', [KeyOwner(3, 'local-0', 0).operation('not-exported', 0)])
    checkpoint = fixture.checkpoint('local-0', order)
    book = make_book(tmp_path / 'parent.sqlite', fixture); book.install(records(fixture))
    rt = runtime(book, fixture); rt.relay = NegotiatedRelayService(rt, config(fixture))
    request = dict(op='relay_checkpoint', checkpoint=checkpoint.to_dict(), records=[])
    before = canonical(book.adapter.history.to_dict())
    try:
        response = asyncio.run(rt.relay.dispatch(marker(request)))
        assert response['proof_required'] is True and 'pending' not in response and 'parent_order' not in response
        with pytest.raises(ProtocolRejected, match='durably exported'):
            asyncio.run(rt.relay.dispatch({**request, 'records': records(fixture)}))
        assert canonical(book.adapter.history.to_dict()) == before
        assert not book.adapter.machine.application_state['anchors']
    finally: close_book(book)


def test_unknown_disjoint_epoch_uses_ordinary_fullproof_fallback_and_valid_replay(tmp_path):
    from abobft.keys import KeyOwner
    fixture, old_cp, old_parent, _ = setup_cycle()
    fixture.acknowledge(old_cp, old_parent)
    old_length = len(fixture.orders)
    old_members = fixture.histories['local-0'].active.members
    fixture.prepare('local-0'); fixture.activate('local-0', fixture.ready('local-0'))
    assert not set(old_members) & set(fixture.histories['local-0'].active.members)
    order = fixture.append_operations('local-0', [KeyOwner(88, 'local-0', 1).operation('after-epoch', 2)])
    checkpoint = fixture.checkpoint('local-0', order); fixture.queue(checkpoint)
    parent_order = fixture.deliver(checkpoint); stream = records(fixture)
    source = make_book(tmp_path / 'source.sqlite', fixture, chain='local-0'); source.install(stream[:-1])
    parent = make_book(tmp_path / 'parent.sqlite', fixture); parent.install(stream[:old_length])
    source_rt, parent_rt = runtime(source, fixture, True), runtime(parent, fixture)
    parent_rt.relay = NegotiatedRelayService(parent_rt, config(fixture))
    async def finalize(intent):
        assert intent['kind'] == 'accept_checkpoint'; parent.install([stream[-1]]); return {'pending': False}
    parent_rt.submit_intent = finalize
    async def scenario():
        calls = []; listener, address = await server(parent_rt, calls)
        peer = parent.replica.node_id; source_rt.global_addresses[peer] = address
        request = dict(op='relay_checkpoint', checkpoint=checkpoint.to_dict(), records=[])
        try:
            with pytest.raises(RPCRejected, match='epoch activation'):
                await source_rt.call_peer(peer, request)
            response = await source_rt.call_peer(peer, {**request, 'records': source.export()})
            assert len(calls) == 2 and parent_rt.relay.counters['request_suffix_challenges_sent'] == 0
            assert 'allow_proof_suffix' in calls[0] and 'allow_proof_suffix' not in calls[1]
            assert response['parent_order'] == parent_order.to_dict()
            assert parent.adapter.proofs['local-0'].active.epoch == 1
            source.install(response['records'])
            assert checkpoint.digest in source.adapter.machine.application_state['pending_exports']
        finally: listener.close(); await listener.wait_closed()
    try: asyncio.run(scenario())
    finally: close_book(source); close_book(parent)
    recovered = make_book(tmp_path / 'parent.sqlite', fixture)
    try:
        assert recovered.adapter.proofs['local-0'].active.epoch == 1
        assert checkpoint.digest in recovered.adapter.machine.application_state['anchors']
    finally: close_book(recovered)
