"""Mutation checks for saved-evidence auditing, using real queue-produced logs."""
from collections import deque
from copy import deepcopy
import json
import sqlite3

import pytest

from abobft.common import (Certificate, Configuration, ProtocolRejected, Vote,
    canonical, fixture_keys, public_registry)
from abobft.stage2.application import Stage2Adapter
from abobft.stage2.evidence import audit_case, audit_commit_proof
from abobft.stage2.voting import Replica
from abobft.stage2.wire import sign_message


def make_case(directory, *, transition=False):
    seed = 2026103101
    nodes = tuple(f"local-0/v{i:02}" for i in range(4))
    keys = fixture_keys(nodes, seed)
    registry = public_registry(keys)
    genesis = Configuration("local-0", 0, nodes, nodes[0])
    config = dict(genesis=genesis.to_dict(), registry=registry, initial_state={},
        ledger=False, parents={}, genesis_by_chain={"local-0": genesis.to_dict()},
        initial_states={"local-0": {}}, addresses={n: {"host": "127.0.0.1", "port": 25000+i}
            for i, n in enumerate(nodes)})
    (directory / "local-0.config.json").write_text(json.dumps(config))
    replicas = {}
    for node in nodes:
        path = directory / node.replace("/", "_") / "replica.sqlite"
        replicas[node] = Replica(node, keys[node], registry, Stage2Adapter(genesis, registry),
                                 path, participants=nodes)

    def commit(command):
        queue = deque(replicas[nodes[0]].propose(command))
        deliveries = 0
        while queue:
            recipient, message = queue.popleft()
            queue.extend(replicas[recipient].receive(message))
            deliveries += 1
            assert deliveries < 10000

    try:
        commit(dict(type="APPLY", state={"value": 1}))
        if transition:
            candidate = Configuration("local-0", 1, nodes, nodes[0], genesis.digest)
            commit(dict(type="PREPARE", candidate=candidate.to_dict(), transition_id="attested"))
            votes = []
            for node, replica in replicas.items():
                replica.persist_observer_state()
                body = replica.adapter.machine.ready_content()
                vote = replica.adapter.ready_vote(node, keys[node])
                with replica.store.connection:
                    replica.store.connection.execute("CREATE TABLE stage2_attestations "
                        "(id INTEGER PRIMARY KEY AUTOINCREMENT,purpose TEXT,body TEXT,vote TEXT,own_sequence INTEGER)")
                    replica.store.connection.execute("INSERT INTO stage2_attestations "
                        "(purpose,body,vote,own_sequence) VALUES(?,?,?,?)", (
                            "READY", canonical(body).decode(), canonical(vote).decode(), 2))
                votes.append(Vote(**vote))
            ready = Certificate("READY", canonical(body).decode(), tuple(votes))
            commit(dict(type="ACTIVATE", transition_id="attested", ready=ready.to_dict()))
        history = replicas[nodes[0]].history()
        statuses = {}
        for node, replica in replicas.items():
            statuses[node] = dict(replica.status(), phase=replica.adapter.machine.phase,
                application_height=replica.adapter.machine.application_height)
        case = dict(completed=True, seed=seed, replica_processes=4,
            finalized_orders=len(history), public_registry=registry, statuses=statuses,
            orders=[dict(chain="local-0", sequence=record["body"]["sequence"], certificate=record)
                    for record in history])
    finally:
        for replica in replicas.values():
            replica.close()
    return case, keys, genesis


@pytest.fixture
def evidence(tmp_path):
    case, keys, genesis = make_case(tmp_path)
    return tmp_path, case, keys, genesis


def test_audit_accepts_real_independent_queue_journals(evidence):
    directory, case, _, _ = evidence
    result = audit_case(case, directory)
    assert result["completed"]
    assert result["replica_journals"] == 4
    assert result["finalized_orders"] == 1
    assert result["replayed_order_instances"] == 4
    assert result["stable_vote_process_attestations"] == 4
    assert result["independently_checked_commit_proofs"] >= 1
    assert not result["attestation_journal_available"]


@pytest.mark.parametrize("mutation", ["count", "seed", "processes", "status_sequence", "status_head", "status_epoch", "status_active", "body", "registry"])
def test_receipt_mutations_are_detected(evidence, mutation):
    directory, case, _, _ = evidence
    case = deepcopy(case)
    first = next(iter(case["statuses"]))
    if mutation == "count":
        case["finalized_orders"] += 1
    elif mutation == "seed":
        case["seed"] += 1
    elif mutation == "processes":
        case["replica_processes"] += 1
    elif mutation == "status_sequence":
        case["statuses"][first]["sequence"] = 0
    elif mutation == "status_head":
        case["statuses"][first]["log_head"] = "0" * 64
    elif mutation == "status_epoch":
        case["statuses"][first]["epoch"] = 1
    elif mutation == "status_active":
        case["statuses"][first]["active"] = False
    elif mutation == "body":
        case["orders"][0]["certificate"]["body"]["command"]["state"]["value"] = 99
    else:
        case["public_registry"][first] = "0" * 64
    with pytest.raises(ProtocolRejected):
        audit_case(case, directory)


@pytest.mark.parametrize("mutation", ["delete_stable_votes", "other_process_signature", "journal_prefix", "journal_identity"])
def test_persistent_journal_mutations_are_detected(evidence, mutation):
    directory, case, keys, _ = evidence
    nodes = tuple(keys)
    paths = [directory / node.replace("/", "_") / "replica.sqlite" for node in nodes]
    if mutation == "delete_stable_votes":
        for path in paths[:3]:
            with sqlite3.connect(path) as db:
                for rowid, encoded in db.execute("SELECT id,message FROM outbound").fetchall():
                    if json.loads(encoded)["kind"] == "ORDER_VOTE":
                        db.execute("DELETE FROM outbound WHERE id=?", (rowid,))
    elif mutation == "other_process_signature":
        with sqlite3.connect(paths[0]) as db:
            rowid, encoded = db.execute("SELECT id,message FROM outbound LIMIT 1").fetchone()
            message = json.loads(encoded)
            other = sign_message(message["kind"], message["body"], nodes[1], keys[nodes[1]])
            db.execute("UPDATE outbound SET message=? WHERE id=?", (canonical(other).decode(), rowid))
    elif mutation == "journal_prefix":
        with sqlite3.connect(paths[0]) as db:
            state = json.loads(db.execute("SELECT value FROM state WHERE id=1").fetchone()[0])
            state["history"] = []
            db.execute("UPDATE state SET value=? WHERE id=1", (canonical(state).decode(),))
    else:
        with sqlite3.connect(paths[0]) as db:
            identity = json.loads(db.execute("SELECT value FROM metadata WHERE key='identity'").fetchone()[0])
            identity["node"] = nodes[1]
            db.execute("UPDATE metadata SET value=? WHERE key='identity'", (canonical(identity).decode(),))
    with pytest.raises(ProtocolRejected):
        audit_case(case, directory)


@pytest.mark.parametrize("mutation", ["prepare_quorum", "commit_quorum", "duplicate_prepare", "wrong_primary", "boolean_sequence", "wrong_order"])
def test_commit_proof_mutations_are_detected(evidence, mutation):
    directory, case, keys, genesis = evidence
    first = next(iter(keys))
    path = directory / first.replace("/", "_") / "replica.sqlite"
    with sqlite3.connect(path) as db:
        messages = [json.loads(row[0]) for row in db.execute("SELECT message FROM outbound")]
    qc = deepcopy(next(message["body"]["commit_qc"] for message in messages if message["kind"] == "ORDER_VOTE"))
    value = case["orders"][0]["certificate"]["body"]
    if mutation == "prepare_quorum":
        qc["prepared"]["prepares"] = qc["prepared"]["prepares"][:2]
    elif mutation == "commit_quorum":
        qc["commits"] = qc["commits"][:2]
    elif mutation == "duplicate_prepare":
        qc["prepared"]["prepares"] = [qc["prepared"]["prepares"][0]] * 3
    elif mutation == "wrong_primary":
        proposal = qc["prepared"]["proposal"]
        wrong = tuple(keys)[1]
        qc["prepared"]["proposal"] = sign_message("PREPREPARE", proposal["body"], wrong, keys[wrong])
    elif mutation == "boolean_sequence":
        body = deepcopy(qc["prepared"]["proposal"]["body"])
        body["sequence"] = True
        sender = qc["prepared"]["proposal"]["sender"]
        qc["prepared"]["proposal"] = sign_message("PREPREPARE", body, sender, keys[sender])
    else:
        value = deepcopy(value)
        value["command"]["state"]["value"] = 2
    with pytest.raises(ProtocolRejected):
        audit_commit_proof(qc, genesis, case["public_registry"], value)


def test_required_attestation_journals_cannot_be_assumed_for_old_runs(evidence):
    directory, case, _, _ = evidence
    with pytest.raises(ProtocolRejected, match="attestation journals"):
        audit_case(case, directory, require_attestations=True)


def test_ready_certificates_match_independent_durable_attestations(tmp_path):
    case, _, _ = make_case(tmp_path, transition=True)
    result = audit_case(case, tmp_path, require_attestations=True)
    assert result["attestation_journal_available"]
    assert result["attestation_rows"] == 4
    assert result["matched_ready_checkpoint_process_attestations"] == 4


@pytest.mark.parametrize("mutation", ["missing", "before_prepare", "wrong_signature"])
def test_ready_attestation_mutations_are_detected(tmp_path, mutation):
    case, _, _ = make_case(tmp_path, transition=True)
    path = next(tmp_path.glob("*/replica.sqlite"))
    with sqlite3.connect(path) as db:
        if mutation == "missing":
            db.execute("DELETE FROM stage2_attestations")
        elif mutation == "before_prepare":
            db.execute("UPDATE stage2_attestations SET own_sequence=0")
        else:
            rowid, encoded = db.execute("SELECT id,vote FROM stage2_attestations LIMIT 1").fetchone()
            vote = json.loads(encoded)
            vote["signature"] = "00" * 64
            db.execute("UPDATE stage2_attestations SET vote=? WHERE id=?", (canonical(vote).decode(), rowid))
    with pytest.raises(ProtocolRejected):
        audit_case(case, tmp_path, require_attestations=True)
