"""Authenticated administrative composition; fixture prefixes assume agreement."""
import asyncio
from copy import deepcopy
import json

import pytest

from abobft.common import Certificate, Configuration, ProtocolRejected, canonical, digest
from abobft.continuity import ContinuityLedger
from abobft.harness import FixtureHierarchy
from abobft.keys import KeyOwner
from abobft.stage2.application import Stage2Adapter
from abobft.stage2.node import ProofJournal
from abobft.stage2.voting import Replica
from abobft.stage3.evidence import EvidenceBook
from abobft.stage3.runtime import Stage3Runtime
from abobft.stage6k.batches import BATCH_FIELD, candidate_batch, validate_batch_transition
from abobft.stage6k.intents import BatchIntentService
from abobft.stage6q.intents import AdministrativeIntentService
from test_stage3_evidence import make_book, close_book
from test_stage6c_intent_progress import SignedCluster, queue_rows
from test_stage6k_batches import two_exports
from test_stage6l_proofs import records


def administrative_fixture(seed=2026139001):
    fixture = FixtureHierarchy(seed=seed)
    owner = KeyOwner(seed, 'local-0', 0)
    local = fixture.append_operations('local-0', [owner.operation('registered', 0)])
    old_local = fixture.checkpoint('local-0', local); fixture.queue(old_local)
    regional = fixture.deliver(old_local)
    old_upper = fixture.checkpoint('regional-0', regional); fixture.queue(old_upper)
    global_order = fixture.deliver(old_upper)
    new_regional = fixture.append_operations('regional-0',
        [KeyOwner(seed, 'regional-0', 0).operation('regional-original', 0)])
    next_upper = fixture.checkpoint('regional-0', new_regional)
    rotation = owner.operation('rotated', 1)
    local = fixture.append_operations('local-0', [rotation])
    next_local = fixture.checkpoint('local-0', local); fixture.queue(next_local)
    intents = [dict(kind='parent_receipt', checkpoint_digest=old_upper.digest, parent_order=global_order.to_dict()),
        dict(kind='queue_export', checkpoint=next_upper.to_dict()),
        dict(kind='accept_checkpoint', checkpoint=next_local.to_dict())]
    return fixture, intents, old_upper, next_upper, next_local, rotation


def settings(admin=True, general=False, cap=4, pipeline=False, key_cap=32):
    return {'stage6q': {'admin_batch': admin},
        'stage6k': {'batch_intents': general, 'batch_max_steps': cap},
        'stage6h': {'pipeline_scheduler': pipeline},
        'stage3': {'intent_key_batch_max_operations': key_cap}}


def service(tmp_path, fixture, config=None, cls=AdministrativeIntentService):
    book = make_book(tmp_path / 'journal.sqlite', fixture)
    book.install(records(fixture))
    node = book.replica.node_id
    runtime = Stage3Runtime(node, fixture.keys[node], book.replica, book.adapter,
        {peer: ['127.0.0.1', 0] for peer in fixture.registry},
        proof_journal=book.journal, evidence_book=book)
    runtime.intents = cls(runtime, settings() if config is None else config)
    return book, runtime, runtime.intents


async def submit_and_select(svc, intents):
    for intent in intents: await svc.submit(intent)
    async with svc.runtime.lock:
        rows = svc._queued_rows(False)
        first = json.loads(rows[0][1]); command = svc._candidate(first)
        before_rows = queue_rows(svc.runtime)
        before_state = canonical(svc.runtime.adapter.export_state())
        selected, result = svc._prepare_candidate_prefix(rows, 0, first, command)
        assert queue_rows(svc.runtime) == before_rows
        assert canonical(svc.runtime.adapter.export_state()) == before_state
        return selected, result, rows


@pytest.mark.parametrize('value', [None, [], True, 1, {'admin_batch': 1},
    {'admin_batch': None}, {'admin_batch': 'true'}, {'admin_batch': []}])
def test_admin_flag_is_strict_before_runtime_access(value):
    with pytest.raises(ProtocolRejected): AdministrativeIntentService(None, {'stage6q': value})


def test_general_and_admin_batch_flags_cannot_silently_combine():
    with pytest.raises(ProtocolRejected, match='cannot both'):
        AdministrativeIntentService(None, settings(True, True))


@pytest.mark.parametrize('general', [False, True])
def test_false_flag_delegates_exact_general_or_ordinary_prefix(tmp_path, general):
    fixture, intents, *_ = administrative_fixture()
    answers = []
    for label, cls in [('old', BatchIntentService), ('new', AdministrativeIntentService)]:
        folder = tmp_path / label; folder.mkdir()
        book, runtime, svc = service(folder, fixture, settings(False, general), cls)
        try:
            answers.append(asyncio.run(submit_and_select(svc, intents))[:2])
            if cls is AdministrativeIntentService:
                assert not svc.admin_batch_selections
                assert not any(key.startswith('admin_batch_') for key in svc.counters)
        finally: close_book(book)
    assert canonical(answers[0]) == canonical(answers[1])


@pytest.mark.parametrize('cap,expected', [(2, 2), (3, 3), (4, 3)])
def test_three_ready_admin_primitives_use_unchanged_authenticated_compiler(tmp_path, cap, expected):
    fixture, intents, old_upper, next_upper, next_local, rotation = administrative_fixture()
    book, runtime, svc = service(tmp_path, fixture, settings(cap=cap))
    try:
        first, command, rows = asyncio.run(submit_and_select(svc, intents))
        state = command['state']; before = runtime.adapter.machine.application_state
        assert first == intents[0]
        assert state == candidate_batch(ContinuityLedger('regional-0', before), intents[:expected],
            runtime.adapter.proofs, fixture.parents)
        assert len(state[BATCH_FIELD]['steps']) == expected
        assert old_upper.digest not in state['pending_exports'] and old_upper.digest in state['receipts']
        assert next_upper.digest in state['pending_exports']
        assert (next_local.digest in state['anchors']) is (expected == 3)
        assert rotation['operation_id'] not in next_upper.body['operation_ids']
        if expected == 3:
            assert ContinuityLedger('regional-0', state).unexported_operation_ids('global-0') == [rotation['operation_id']]
        observation = svc.admin_batch_selections[-1]
        assert observation == dict(command_digest=digest(command), head_intent_id=rows[0][0],
            intent_ids=[row[0] for row in rows[:expected]], kinds=[row['kind'] for row in intents[:expected]],
            primitive_count=expected)
        assert validate_batch_transition(before, state, 'regional-0', runtime.adapter.proofs, fixture.parents)
    finally: close_book(book)


@pytest.mark.parametrize('boundary', ['key_update', 'checkpoint_refresh', 'control'])
def test_key_refresh_and_control_are_hard_admin_boundaries(tmp_path, boundary):
    fixture, intents, *_ = administrative_fixture()
    if boundary == 'key_update':
        middle = dict(kind=boundary, operations=[KeyOwner(9010, 'regional-0', 1).operation('later-key', 0)])
    elif boundary == 'checkpoint_refresh': middle = dict(kind=boundary)
    else:
        candidate = fixture.candidate('regional-0')
        middle = dict(kind='control', command=dict(type='PREPARE', transition_id='boundary', candidate=candidate.to_dict()))
    book, runtime, svc = service(tmp_path, fixture)
    try:
        first, command, _ = asyncio.run(submit_and_select(svc, [intents[0], middle, intents[1]]))
        assert BATCH_FIELD not in command['state']
        assert command == svc._candidate(first)
        assert not svc.admin_batch_selections
        assert svc.counters['admin_batch_candidate_trials'] == 0
    finally: close_book(book)


def test_ordinary_key_prefix_and_key_cap_are_preserved(tmp_path):
    fixture, intents, *_ = administrative_fixture()
    book, runtime, svc = service(tmp_path, fixture, settings(key_cap=1))
    keys = [dict(kind='key_update', operations=[KeyOwner(9011, 'regional-0', index+2).operation(f'key-{index}', 0)])
        for index in range(2)]
    try:
        first, command, _ = asyncio.run(submit_and_select(svc, keys + [intents[0]]))
        assert first == keys[0] and BATCH_FIELD not in command['state']
        assert 'key-0' in command['state']['operations'] and 'key-1' not in command['state']['operations']
        assert not svc.admin_batch_selections
    finally: close_book(book)


@pytest.mark.parametrize('attack', ['signature', 'missing_export', 'no_effect', 'missing_parent'])
def test_failed_admin_step_stays_queued_while_later_compatible_step_can_compose(tmp_path, attack):
    fixture, intents, old_upper, *_ = administrative_fixture()
    bad = deepcopy(intents[2])
    if attack == 'signature': bad['checkpoint']['signatures'][0]['signature'] = '0' * 128
    elif attack == 'missing_export':
        # Genuine new checkpoint but no finalized source queue_export.
        local = fixture.append_operations('local-0', [KeyOwner(9012, 'local-0', 2).operation('not-exported', 0)])
        bad['checkpoint'] = fixture.checkpoint('local-0', local).to_dict()
    elif attack == 'no_effect': bad = deepcopy(intents[0])
    else: bad = dict(kind='parent_receipt', checkpoint_digest='0'*64, parent_order=intents[0]['parent_order'])
    book, runtime, svc = service(tmp_path, fixture)
    try:
        # A duplicate exact intent would be deduplicated by ordinary admission;
        # use the ready ordinary export as first, followed by an already-done
        # child acceptance for the ineffective-step case.
        if attack == 'no_effect':
            prior = next(iter(runtime.adapter.machine.application_state['anchors'].values()))
            bad = dict(kind='accept_checkpoint', checkpoint=prior)
        first, command, _ = asyncio.run(submit_and_select(svc, [intents[0], bad, intents[1]]))
        assert [step['kind'] for step in command['state'][BATCH_FIELD]['steps']] == ['parent_receipt', 'queue_export']
        assert old_upper.digest in command['state']['receipts']
        assert len(queue_rows(runtime)) == 3 and all(row[4] == 'queued' for row in queue_rows(runtime))
        assert svc.counters['admin_batch_candidate_rejections'] >= 1
    finally: close_book(book)


@pytest.mark.parametrize('total,batched', [(32, True), (33, False)])
def test_imported_originals_across_admin_steps_keep_compiler_32_bound(tmp_path, total, batched):
    fixture = FixtureHierarchy(seed=2026139013)
    originals = [KeyOwner(9013, 'local-0', index).operation(f'original-{index}', 0) for index in range(total)]
    first = fixture.append_operations('local-0', originals[:16])
    cp1 = fixture.checkpoint('local-0', first); fixture.queue(cp1)
    second = fixture.append_operations('local-0', originals[16:])
    cp2 = fixture.checkpoint('local-0', second); fixture.queue(cp2)
    book, runtime, svc = service(tmp_path, fixture)
    try:
        _, command, _ = asyncio.run(submit_and_select(svc,
            [dict(kind='accept_checkpoint', checkpoint=cp.to_dict()) for cp in (cp1, cp2)]))
        assert (BATCH_FIELD in command['state']) is batched
        assert len(command['state']['operations']) == (32 if batched else 16)
    finally: close_book(book)


def test_newly_created_debt_cannot_be_discharged_in_same_batch(tmp_path):
    fixture, intents, _, next_upper, *_ = administrative_fixture()
    # Construct an adversarial genuine parent QC via the explicitly unchanged
    # legacy single-ACCEPT boundary. The transport fixture correctly forbids
    # delivering this never-exported checkpoint through its ordinary relay.
    parent = fixture.apply('global-0', fixture.ledger('global-0').candidate_accept_checkpoint(
        next_upper, fixture.histories['regional-0']))
    receipt = dict(kind='parent_receipt', checkpoint_digest=next_upper.digest, parent_order=parent.to_dict())
    book, runtime, svc = service(tmp_path, fixture)
    try:
        _, command, _ = asyncio.run(submit_and_select(svc, [intents[1], receipt]))
        assert BATCH_FIELD not in command['state']
        assert next_upper.digest in command['state']['pending_exports']
        assert next_upper.digest not in command['state']['receipts']
        assert svc.counters['admin_batch_candidate_rejections'] == 1
    finally: close_book(book)


def test_scan_and_unsigned_trace_are_bounded_without_removing_queued_work(tmp_path):
    fixture, intents, *_ = administrative_fixture()
    book, runtime, svc = service(tmp_path, fixture)
    async def scenario():
        await svc.submit(intents[0])
        for index in range(15):
            await svc.submit(dict(kind='parent_receipt', checkpoint_digest=f'{index:064x}',
                parent_order=intents[0]['parent_order']))
        await svc.submit(intents[1])
        before = queue_rows(runtime)
        rows = svc.connection.execute("SELECT id,payload FROM stage3_intents WHERE status='queued' ORDER BY position").fetchall()
        assert len(rows) == 17
        first = json.loads(rows[0][1]); command = svc._candidate(first)
        _, single = svc._prepare_candidate_prefix(rows, 0, first, command)
        assert BATCH_FIELD not in single['state']
        assert svc.counters['admin_batch_candidate_trials'] == 15
        assert queue_rows(runtime) == before
        # Diagnostic retention cannot grow with workload and never enters the
        # compiler input or changes admission/completion state.
        compatible = [rows[0], rows[-1]]
        for _ in range(20): svc._prepare_candidate_prefix(compatible, 0, first, command)
        assert len(svc.admin_batch_selections) == svc.admin_batch_selections.maxlen == 16
        assert queue_rows(runtime) == before
    try: asyncio.run(scenario())
    finally: close_book(book)


def test_selected_administrative_heads_keep_fair_class_ring_and_queues_untouched(tmp_path):
    fixture, intents, *_ = administrative_fixture()
    book, runtime, svc = service(tmp_path, fixture, settings(pipeline=True))
    async def scenario():
        for intent in intents: await svc.submit(intent)
        for index in range(3):
            await svc.submit(dict(kind='key_update', operations=[KeyOwner(9014, 'regional-0', index+1).operation(f'key-{index}', 0)]))
        before = queue_rows(runtime)
        async with runtime.lock:
            kinds = [json.loads(svc._queued_rows(False)[0][1])['kind'] for _ in range(4)]
        assert kinds == ['parent_receipt', 'queue_export', 'accept_checkpoint', 'key_update']
        assert queue_rows(runtime) == before
    try: asyncio.run(scenario())
    finally: close_book(book)


class AdministrativeCluster(SignedCluster):
    def __init__(self, path, fixture, enabled=True):
        self.path, self.fixture, self.enabled = path, fixture, enabled
        self.names = fixture.genesis['regional-0'].members
        self.runtimes = {node: self.build(node) for node in self.names}

    def build(self, node):
        fixture = self.fixture
        path = self.path / (node.replace('/', '_')+'.sqlite')
        roots = {chain: root.to_dict() for chain, root in fixture.genesis.items()}
        initial = {chain: ContinuityLedger(chain).snapshot() for chain in fixture.chains}
        journal = ProofJournal(path, roots, initial)
        adapter = Stage2Adapter(fixture.genesis['regional-0'], fixture.registry, initial['regional-0'],
            ledger=True, parents=fixture.parents, admitted_nodes=fixture.nodes['regional-0'])
        replica = Replica(node, fixture.keys[node], fixture.registry, adapter, path,
            before_replay=journal.before_replay, participants=self.names)
        journal.finish_replay()
        book = EvidenceBook(adapter, replica, journal, roots, initial)
        book.install(records(fixture))
        runtime = Stage3Runtime(node, fixture.keys[node], replica, adapter,
            {peer: ['127.0.0.1',0] for peer in self.names}, proof_journal=journal, evidence_book=book)
        runtime.intents = AdministrativeIntentService(runtime, settings(self.enabled))
        runtime.captured = []; runtime.transport.send_many = runtime.captured.extend
        async def unavailable(*args, **kwargs): raise ConnectionError('no sockets in signed voting fixture')
        runtime.call_peer = unavailable
        return runtime

    async def restart(self, node):
        await self.runtimes[node].close()
        self.runtimes[node] = self.build(node)
        return self.runtimes[node]


@pytest.mark.parametrize('enabled', [False, True])
@pytest.mark.parametrize('leader', [False, True])
def test_real_four_voter_admin_finality_pending_barrier_and_cold_restart(tmp_path, enabled, leader):
    fixture, intents, old_upper, next_upper, next_local, rotation = administrative_fixture()
    async def scenario():
        cluster = AdministrativeCluster(tmp_path, fixture, enabled)
        sender = cluster.names[0 if leader else 1]
        runtime = cluster.runtimes[sender]
        initial_sequence = runtime.adapter.sequence
        try:
            for intent in intents: await runtime.intents.submit(intent)
            await runtime.intents.tick()
            proposed = runtime.replica._slot()['request']['state']
            assert (BATCH_FIELD in proposed) is enabled
            assert old_upper.digest in runtime.adapter.machine.application_state['pending_exports']
            before_rows = queue_rows(runtime); before_cursor = runtime.intents._class_cursor
            await runtime.intents.tick()
            assert queue_rows(runtime) == before_rows and runtime.intents._class_cursor == before_cursor
            cluster.pump_captured(sender)
            if not enabled:
                for _ in range(2):
                    await runtime.intents.tick(); cluster.pump_captured(sender)
            expected_sequence = initial_sequence + (1 if enabled else 3)
            assert {rt.adapter.sequence for rt in cluster.runtimes.values()} == {expected_sequence}
            assert len({rt.adapter.log_head for rt in cluster.runtimes.values()}) == 1
            for rt in cluster.runtimes.values():
                state = rt.adapter.machine.application_state
                assert old_upper.digest not in state['pending_exports'] and old_upper.digest in state['receipts']
                assert next_upper.digest in state['pending_exports'] and next_local.digest in state['anchors']
                assert rotation['operation_id'] not in next_upper.body['operation_ids']
                assert ContinuityLedger('regional-0', state).unexported_operation_ids('global-0') == [rotation['operation_id']]
            await runtime.intents.tick()
            assert all(row[4] == 'done' for row in queue_rows(runtime))
            expected = canonical(runtime.adapter.export_state())
            replacement = await cluster.restart(sender)
            assert canonical(replacement.adapter.export_state()) == expected
            assert all(row[4] == 'done' for row in queue_rows(replacement))
        finally: await cluster.close()
    asyncio.run(scenario())


def test_prepared_admin_batch_cold_restart_preserves_debt_until_actual_commit_quorum(tmp_path):
    fixture, intents, old_upper, *_ = administrative_fixture()
    async def scenario():
        cluster = AdministrativeCluster(tmp_path, fixture)
        sender = cluster.names[0]; runtime = cluster.runtimes[sender]
        initial_sequence = runtime.adapter.sequence
        try:
            for intent in intents: await runtime.intents.submit(intent)
            await runtime.intents.tick()
            messages = list(runtime.captured); runtime.captured.clear()
            held = cluster.pump(messages, hold_kinds={'COMMIT'})
            assert held and all(rt.replica.status()['prepared'] for rt in cluster.runtimes.values())
            assert all(rt.adapter.sequence == initial_sequence for rt in cluster.runtimes.values())
            replacement = await cluster.restart(sender)
            rows = queue_rows(replacement)
            assert replacement.replica.status()['pending']
            assert old_upper.digest in replacement.adapter.machine.application_state['pending_exports']
            await replacement.intents.tick()
            assert queue_rows(replacement) == rows
            cluster.pump(held)
            assert {rt.adapter.sequence for rt in cluster.runtimes.values()} == {initial_sequence + 1}
            assert all(old_upper.digest not in rt.adapter.machine.application_state['pending_exports'] for rt in cluster.runtimes.values())
            assert all(old_upper.digest in rt.adapter.machine.application_state['receipts'] for rt in cluster.runtimes.values())
        finally: await cluster.close()
    asyncio.run(scenario())
