"""Independent checks of actual saved phase votes and copied journal pins."""
from collections import deque
from copy import deepcopy
from hashlib import sha256
import json
import shutil
import sqlite3
from types import SimpleNamespace

import pytest

from abobft.common import (Configuration, ProtocolRejected, canonical,
    fixture_keys, public_registry, sign_vote)
from abobft.continuity import ContinuityLedger
from abobft.keys import KeyOwner
from abobft.stage2.application import Stage2Adapter
from abobft.stage2.evidence import audit_commit_proof as audit_full_commit_proof
from abobft.stage2.node import ProofJournal
from abobft.stage2.wire import sign_message
from abobft.stage6o.audit import (AUDIT_SCHEMA, DIGEST_SCHEMA, FULL_SCHEMA,
    _copied_mode_pins, audit_digest_commit_proof, audit_prefix)
from abobft.stage6o.voting import DigestVoteReplica


def actual_network(path, mode):
    """Create fixture journals with real independent replicas, never vote stubs."""
    names = tuple('n'+str(i) for i in range(4))
    keys = fixture_keys(names, seed=2026137101)
    registry = public_registry(keys)
    config = Configuration('local-0', 0, names, names[0])
    initial = ContinuityLedger(config.chain).snapshot()
    roots, initials = {config.chain:config.to_dict()}, {config.chain:initial}
    public = dict(genesis=config.to_dict(), registry=registry, initial_state=initial,
        ledger=True, parents={}, genesis_by_chain=roots, initial_states=initials,
        addresses={name:['127.0.0.1', 25000+i] for i,name in enumerate(names)},
        stage5c={'compact_runtime':False}, stage6o={'digest_votes':mode})
    path.mkdir(parents=True)
    (path/'local-0.config.json').write_bytes(canonical(public))
    journals, replicas = {}, {}
    try:
        for name in names:
            database = path/name/'replica.sqlite'
            journal = journals[name] = ProofJournal(database, roots, initials)
            adapter = Stage2Adapter(config, registry, initial, ledger=True, parents={},
                admitted_nodes=names)
            replicas[name] = DigestVoteReplica(name, keys[name], registry, adapter,
                database, participants=names, digest_votes=mode,
                before_replay=journal.before_replay)
            journal.finish_replay()
        operation = KeyOwner(2026137101, config.chain, 0).operation('audit-original', 1000)
        candidate = ContinuityLedger(config.chain, initial).candidate_operations([operation])
        pending = deque(replicas[names[0]].propose({'type':'APPLY','state':candidate}))
        delivered = 0
        while pending:
            node, message = pending.popleft()
            pending.extend(replicas[node].receive(deepcopy(message)))
            delivered += 1
            assert delivered < 20000
        assert {replica.adapter.sequence for replica in replicas.values()} == {1}
        message = next(message for _,message in replicas[names[0]].store.outbound()
            if message['kind']=='ORDER_VOTE')
        case = dict(completed=True, seed=2026137101, public_registry=registry,
            cohort=[operation], service_observations=[], offered_start_ms=1000,
            observation_end_ms=2000, drain_end_ms=3000, deadline_ms=500)
        return SimpleNamespace(mode=mode, names=names, keys=keys, registry=registry,
            config=config, qc=deepcopy(message['body']['commit_qc']),
            order=deepcopy(message['body']['order']), directory=path, case=case)
    finally:
        for replica in replicas.values():
            replica.close()
        for journal in journals.values():
            journal.close()


@pytest.fixture(scope='module')
def networks(tmp_path_factory):
    root = tmp_path_factory.mktemp('o-independent-phase-evidence')
    return {mode:actual_network(root/str(mode), mode) for mode in (False, True)}


def resign(message, network, **changes):
    body = {**message['body'], **changes}
    return sign_message(message['kind'], body, message['sender'], network.keys[message['sender']])


@pytest.mark.parametrize('mode', [False, True])
def test_independent_verifier_accepts_actual_matching_mode_and_rejects_cross_mode(networks, mode):
    network = networks[mode]
    before = canonical(network.qc)
    verifier = audit_digest_commit_proof if mode else audit_full_commit_proof
    other = audit_full_commit_proof if mode else audit_digest_commit_proof
    result = verifier(network.qc, network.config, network.registry, network.order)
    assert result['view'] == 0
    assert result['prepare_signers'] == len({m['sender'] for m in network.qc['prepared']['prepares']})
    assert result['commit_signers'] == len({m['sender'] for m in network.qc['commits']})
    assert min(result['prepare_signers'], result['commit_signers']) >= network.config.quorum
    assert canonical(network.qc) == before
    with pytest.raises(ProtocolRejected):
        other(network.qc, network.config, network.registry, network.order)


@pytest.mark.parametrize('mode', [False, True])
def test_full_copied_prefix_checks_actual_mode_pins_and_quorums_without_replica_methods(networks, mode, monkeypatch):
    network = networks[mode]
    before = {path:sha256(path.read_bytes()).hexdigest()
        for path in network.directory.rglob('replica.sqlite*')}
    def forbidden(*args, **kwargs):
        raise AssertionError('the independent auditor invoked an engine verifier')
    monkeypatch.setattr(DigestVoteReplica, '_verify_prepared', forbidden)
    monkeypatch.setattr(DigestVoteReplica, '_verify_commit', forbidden)
    result = audit_prefix(network.case, network.directory)
    assert result['completed'] and result['original_journals_unchanged']
    assert result['actual_finalized_orders'] == 1
    assert result['phase_vote_audit_schema'] == AUDIT_SCHEMA
    assert result['assigned_digest_votes'] is mode
    assert result['phase_vote_schema'] == (DIGEST_SCHEMA if mode else FULL_SCHEMA)
    assert result['phase_mode_pins_verified'] == 4
    assert result['phase_mode_pins_by_node'] == dict.fromkeys(network.names, result['phase_vote_schema'])
    assert result['stable_vote_full_value_bindings'] >= 4
    count = result['independently_checked_commit_proofs']
    assert count > 0
    assert result['independently_checked_digest_commit_proofs'] == (count if mode else 0)
    assert result['independently_checked_full_value_commit_proofs'] == (0 if mode else count)
    assert {path:sha256(path.read_bytes()).hexdigest() for path in before} == before


@pytest.mark.parametrize('attack', ['duplicate_prepare','few_prepares','duplicate_commit','few_commits',
    'prepare_signature','commit_signature','proposal_signature','proposal_kind','prepare_kind','commit_kind',
    'wrong_digest','wrong_schema','extra_value','wrong_view','wrong_chain','wrong_epoch',
    'wrong_configuration','wrong_sequence','boolean_view','float_epoch','unauthorized',
    'wrong_leader','legacy_prepare','legacy_commit','extra_qc','malformed_prepared'])
def test_fresh_independent_checks_reject_saved_proof_tampering(networks, attack):
    network = networks[True]
    qc, registry = deepcopy(network.qc), dict(network.registry)
    prepares, commits = qc['prepared']['prepares'], qc['commits']
    if attack == 'duplicate_prepare': prepares[-1] = deepcopy(prepares[0])
    elif attack == 'few_prepares': qc['prepared']['prepares'] = prepares[:2]
    elif attack == 'duplicate_commit': commits[-1] = deepcopy(commits[0])
    elif attack == 'few_commits': qc['commits'] = commits[:2]
    elif attack.endswith('_signature'):
        message = {'prepare':prepares[0], 'commit':commits[0],
            'proposal':qc['prepared']['proposal']}[attack.split('_')[0]]
        message['signature'] = '00'*64
    elif attack in {'proposal_kind','prepare_kind','commit_kind'}:
        message = {'proposal':qc['prepared']['proposal'], 'prepare':prepares[0],
            'commit':commits[0]}[attack.split('_')[0]]
        replacement = sign_message('REQUEST', message['body'], message['sender'], network.keys[message['sender']])
        message.clear(); message.update(replacement)
    elif attack == 'unauthorized':
        key = fixture_keys(('outsider',), seed=2026137102)['outsider']
        registry.update(public_registry({'outsider':key}))
        prepares[0] = sign_message('PREPARE', prepares[0]['body'], 'outsider', key)
    elif attack == 'wrong_leader':
        proposal = qc['prepared']['proposal']
        qc['prepared']['proposal'] = sign_message('PREPREPARE', proposal['body'], 'n1', network.keys['n1'])
    elif attack.startswith('legacy_'):
        kind = 'PREPARE' if attack.endswith('prepare') else 'COMMIT'
        target = prepares if kind=='PREPARE' else commits
        message = target[0]
        target[0] = sign_message(kind, qc['prepared']['proposal']['body'], message['sender'], network.keys[message['sender']])
    elif attack == 'extra_qc': qc['extra'] = True
    elif attack == 'malformed_prepared': qc['prepared'] = []
    else:
        change = {'wrong_digest':{'value_digest':'0'*64}, 'wrong_schema':{'schema':FULL_SCHEMA},
            'extra_value':{'value':network.order}, 'wrong_view':{'view':1},
            'wrong_chain':{'chain':'other'}, 'wrong_epoch':{'epoch':1},
            'wrong_configuration':{'configuration':'0'*64}, 'wrong_sequence':{'sequence':2},
            'boolean_view':{'view':False}, 'float_epoch':{'epoch':0.0}}[attack]
        prepares[0] = resign(prepares[0], network, **change)
    with pytest.raises(ProtocolRejected):
        audit_digest_commit_proof(qc, network.config, registry, network.order)


@pytest.mark.parametrize('field,value', [('sequence',True),('epoch',False),('configuration','0'*64),
    ('chain','foreign'),('previous','0'*64)])
def test_independent_proof_requires_exact_order_and_known_configuration(networks, field, value):
    network = networks[True]
    with pytest.raises(ProtocolRejected):
        audit_digest_commit_proof(network.qc, network.config, network.registry,
            {**network.order, field:value})
    wrong = Configuration('local-0', 1, network.names, 'n0', previous=network.config.digest)
    with pytest.raises(ProtocolRejected):
        audit_digest_commit_proof(network.qc, wrong, network.registry, network.order)


def tiny_pin_fixture(directory, mode=True):
    """New test-only SQLite files; no actual campaign journals are opened."""
    directory.mkdir()
    for chain in range(3):
        nodes = ['chain'+str(chain)+'/v'+str(i) for i in range(8)]
        (directory/(str(chain)+'.config.json')).write_text(json.dumps(dict(
            stage6o={'digest_votes':mode}, addresses=dict.fromkeys(nodes, None))))
        for node in nodes:
            database = directory/node.replace('/','_')/'replica.sqlite'
            database.parent.mkdir()
            with sqlite3.connect(database) as db:
                db.execute('CREATE TABLE metadata (key TEXT PRIMARY KEY,value TEXT)')
                db.execute('CREATE TABLE outbound (id INTEGER PRIMARY KEY,message TEXT)')
                db.execute('INSERT INTO metadata VALUES (?,?)', ('identity',json.dumps(dict(
                    node=node,phase_vote_schema=DIGEST_SCHEMA if mode else FULL_SCHEMA))))
    return directory


@pytest.mark.parametrize('mode', [False, True])
def test_all_twenty_four_copied_journal_pins_are_checked(tmp_path, mode):
    directory = tiny_pin_fixture(tmp_path/'pins', mode)
    assigned, pins, bindings = _copied_mode_pins(directory)
    assert assigned is mode and len(pins)==24 and bindings==0
    assert set(pins.values()) == {DIGEST_SCHEMA if mode else FULL_SCHEMA}
    database = directory/'chain2_v7'/'replica.sqlite'
    with sqlite3.connect(database) as db:
        identity = json.loads(db.execute('SELECT value FROM metadata').fetchone()[0])
        identity['phase_vote_schema'] = FULL_SCHEMA if mode else DIGEST_SCHEMA
        db.execute('UPDATE metadata SET value=?', (json.dumps(identity),))
    with pytest.raises(ProtocolRejected, match='mode pin mismatch'):
        _copied_mode_pins(directory)


@pytest.mark.parametrize('attack', ['mixed','integer_flag','unknown_flag','missing_database',
    'missing_identity','wrong_node','missing_pin','duplicate_roster'])
def test_mode_preflight_rejects_unsupported_or_ambiguous_assignments(tmp_path, attack):
    directory = tiny_pin_fixture(tmp_path/'pins')
    path = directory/'2.config.json'
    config = json.loads(path.read_text())
    database = directory/'chain2_v7'/'replica.sqlite'
    if attack == 'mixed': config['stage6o']['digest_votes'] = False
    elif attack == 'integer_flag': config['stage6o']['digest_votes'] = 1
    elif attack == 'unknown_flag': config['stage6o']['unknown'] = True
    elif attack == 'duplicate_roster': config['addresses'] = {'chain0/v0':None}
    elif attack == 'missing_database': database.unlink()
    else:
        with sqlite3.connect(database) as db:
            if attack == 'missing_identity': db.execute('DELETE FROM metadata')
            else:
                identity = json.loads(db.execute('SELECT value FROM metadata').fetchone()[0])
                if attack == 'wrong_node': identity['node'] = 'chain0/v0'
                else: identity.pop('phase_vote_schema')
                db.execute('UPDATE metadata SET value=?', (json.dumps(identity),))
    path.write_text(json.dumps(config))
    with pytest.raises(ProtocolRejected):
        _copied_mode_pins(directory)


@pytest.mark.parametrize('mode', [False, True])
def test_repeated_qc_cannot_hide_another_genuinely_signed_stable_order(networks, tmp_path, mode):
    network = networks[mode]
    directory = tmp_path/'tampered-fixture-copy'
    shutil.copytree(network.directory, directory)
    other = {**network.order, 'sequence':network.order['sequence']+1}
    vote = sign_vote('ORDER', other, 'n0', network.keys['n0'])
    message = sign_message('ORDER_VOTE', dict(order=other,
        vote={'node':vote.node,'signature':vote.signature}, commit_qc=network.qc),
        'n0', network.keys['n0'])
    with sqlite3.connect(directory/'n0'/'replica.sqlite') as db:
        db.execute('INSERT INTO outbound(recipient,message) VALUES (?,?)', ('n1', canonical(message).decode()))
    with pytest.raises(ProtocolRejected, match='stable vote does not bind its full prepared ORDER'):
        audit_prefix(network.case, directory)
