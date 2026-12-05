"""Obsolete view proofs remain immutable while live locks stay unchanged."""
from copy import deepcopy
from hashlib import sha256
import json
import sqlite3

import pytest

from abobft.common import (Certificate, Configuration, ProtocolRejected, canonical,
                          fixture_keys, public_registry, verify_certificate)
from abobft.stage2.application import Stage2Adapter
from abobft.stage2.voting import Replica
from abobft.stage2.wire import sign_message
from abobft.stage5c.compaction import (CompactedReplica, SealedSlotStore,
    materialize_audit_database, materialize_audit_state)
from test_stage2_voting import pump


# Ordinary Replica slot schema, independently fixed for the storage contract.
VIEW_MAPS = ("proposals", "prepares", "commits", "prepare_sent", "commit_sent",
             "proposal_sent", "view_changes", "new_views", "vc_sent")


def cluster(directory=None, cls=CompactedReplica):
    names = ("n0", "n1", "n2", "n3")
    keys = fixture_keys(names)
    registry = public_registry(keys)
    genesis = Configuration("local", 0, names, "n0")
    replicas = {node: cls(node, keys[node], registry, Stage2Adapter(genesis, registry),
        ":memory:" if directory is None else directory / (node + ".sqlite")) for node in names}
    return replicas, keys, registry, genesis


def close(replicas):
    for replica in replicas.values():
        replica.close()


def preparation_only(replicas, output):
    return pump(replicas, output, drop=lambda _, message:
        message["kind"] in {"COMMIT", "ORDER_VOTE", "ORDER_CERT"})


def timeout_round(replicas):
    return [item for replica in replicas.values() for item in replica.timeout()]


def test_signed_high_view_trace_and_complete_audit_state_match_uncompacted_engine():
    ordinary, _, _, _ = cluster(cls=Replica)
    compact, _, _, _ = cluster()
    command = dict(type="APPLY", state=dict(original="preserved"))
    try:
        assert preparation_only(ordinary, ordinary["n0"].propose(command)) == preparation_only(
            compact, compact["n0"].propose(command))
        first_size = None
        for view in range(1, 17):
            old_output, new_output = timeout_round(ordinary), timeout_round(compact)
            assert old_output == new_output
            assert preparation_only(ordinary, old_output) == preparation_only(compact, new_output)
            for node, replica in compact.items():
                slot = replica._slot()
                assert slot["view"] == view
                assert slot["prepared"] == ordinary[node]._slot()["prepared"]
                for name in VIEW_MAPS:
                    assert all(int(key) >= view for key in slot[name])
                assert materialize_audit_state(replica.store.connection) == ordinary[node].store.load()
                assert replica.store.outbound() == ordinary[node].store.outbound()
                assert replica.status() == ordinary[node].status()
            size = len(canonical(compact["n0"].state["slots"]))
            if first_size is None:
                first_size = size
        # Structural assertion only: no elapsed-time or host-speed condition.
        assert size < 2 * first_size
        assert size * 2 < len(canonical(ordinary["n0"].state["slots"]))
        assert compact["n0"].store.connection.execute(
            "SELECT COUNT(*) FROM archived_slot_views").fetchone()[0] > 16
    finally:
        close(ordinary)
        close(compact)


def test_prepared_commit_locks_and_stable_votes_survive_restart_and_real_order_progress(tmp_path):
    replicas, keys, registry, genesis = cluster(tmp_path)
    command = dict(type="APPLY", state=dict(original="restart"))
    try:
        pump(replicas, replicas["n0"].propose(command), drop=lambda _, message:
            message["kind"] in {"ORDER_VOTE", "ORDER_CERT"})
        fields = ("prepared", "commit_qc", "order_lock", "order_sent", "order_votes", "request")
        locks = {node: {key: deepcopy(replica._slot()[key]) for key in fields}
                 for node, replica in replicas.items()}
        assert all(replica.status()["order_locked"] for replica in replicas.values())
        for _ in range(8):
            pump(replicas, timeout_round(replicas), drop=lambda _, message: message["kind"] != "VIEW_CHANGE")
        for node, replica in replicas.items():
            assert {key: replica._slot()[key] for key in fields} == locks[node]
            assert replica._slot()["prepared"]["proposal"]["body"]["view"] == 0
        close(replicas)
        replicas = {node: CompactedReplica(node, keys[node], registry, Stage2Adapter(genesis, registry),
            tmp_path / (node + ".sqlite")) for node in keys}
        for node, replica in replicas.items():
            assert {key: replica._slot()[key] for key in fields} == locks[node]
        output = [item for replica in replicas.values() for item in replica.store.outbound()
                  if item[1]["kind"] == "ORDER_VOTE"]
        pump(replicas, output)
        assert all(replica.adapter.sequence == 1 for replica in replicas.values())
        for replica in replicas.values():
            certificate = Certificate.from_dict(replica.history()[0])
            verify_certificate(certificate, genesis, registry, "ORDER")
            assert certificate.body["command"] == command
            full = materialize_audit_state(replica.store.connection)
            old = full["slots"][genesis.digest + ":1"]
            assert old["prepared"] == locks[replica.node_id]["prepared"]
            assert old["proposals"]["0"] == old["prepared"]["proposal"]
            assert replica.store.connection.execute("SELECT COUNT(*) FROM sealed_slots").fetchone()[0] == 1
    finally:
        close(replicas)


def test_current_future_maps_and_arbitrary_sized_view_identities_remain_exact():
    replicas, keys, registry, _ = cluster()
    try:
        replica = replicas["n0"]
        output = replica.propose(dict(type="APPLY", state=dict(original=1)))
        proposal = next(message for _, message in output if message["kind"] == "PREPREPARE")
        huge = 10 ** 40
        body = dict(proposal["body"], view=huge)
        future = sign_message("PREPARE", body, "n2", keys["n2"])
        replica.receive(future)
        replica.timeout()
        assert replica._slot()["prepares"][str(huge)]["n2"] == future
        future_change = sign_message("VIEW_CHANGE", dict(replica._ctx(huge + 1),
            prepared=None, commit_qc=None), "n2", keys["n2"])
        replica.receive(future_change)
        before = deepcopy(replica._slot()["view_changes"][str(huge + 1)])
        replica.receive(sign_message("VIEW_CHANGE", dict(replica._ctx(huge + 1),
            prepared=None, commit_qc=None), "n3", keys["n3"]))
        assert replica._slot()["view"] == huge + 1
        archived = replica.store.connection.execute("SELECT view_key,obsolete_before_view FROM archived_slot_views "
            "WHERE map_name='prepares' AND view_key=?", (str(huge),)).fetchone()
        assert archived == (str(huge), str(huge + 1))
        assert replica._slot()["view_changes"][str(huge + 1)]["n2"] == before["n2"]
        full = materialize_audit_state(replica.store.connection)
        assert full["slots"][replica._slot_key()]["prepares"][str(huge)]["n2"] == future
    finally:
        close(replicas)


@pytest.mark.parametrize("failure_table", ["archived_slot_views", "state", "outbound"])
def test_archive_completed_slot_live_state_and_new_output_roll_back_atomically(failure_table):
    replicas, _, _, _ = cluster(cls=Replica)
    try:
        replica = replicas["n0"]
        pump(replicas, replica.propose(dict(type="APPLY", state=dict(first=1))))
        replica.propose(dict(type="APPLY", state=dict(second=2)))
        output = replica.timeout()
        store = SealedSlotStore(replica.store, replica.adapter)
        db = store.connection
        before, durable, outbound = deepcopy(replica.state), replica.store.load(), replica.store.outbound()
        operation = "UPDATE" if failure_table == "state" else "INSERT"
        db.execute(f"CREATE TRIGGER injected_failure BEFORE {operation} ON {failure_table} "
                   "BEGIN SELECT RAISE(ABORT,'injected transaction failure'); END")
        with pytest.raises(sqlite3.IntegrityError, match="injected"):
            store.persist(replica.state, output)
        assert replica.state == before and replica.store.load() == durable
        assert replica.store.outbound() == outbound
        assert db.execute("SELECT COUNT(*) FROM sealed_slots").fetchone()[0] == 0
        assert db.execute("SELECT COUNT(*) FROM archived_slot_views").fetchone()[0] == 0
        db.execute("DROP TRIGGER injected_failure")
        store.persist(replica.state, output)
        assert materialize_audit_state(db) == before
        assert db.execute("SELECT COUNT(*) FROM sealed_slots").fetchone()[0] == 1
        assert db.execute("SELECT COUNT(*) FROM archived_slot_views").fetchone()[0] > 0
        assert replica.store.outbound() == outbound + output
    finally:
        close(replicas)


@pytest.mark.parametrize("operation", ["UPDATE archived_slot_views SET payload='{}'", "DELETE FROM archived_slot_views"])
def test_archived_view_rows_are_immutable(operation):
    replicas, _, _, _ = cluster()
    try:
        replica = replicas["n0"]
        replica.propose(dict(type="APPLY", state=dict(value=1)))
        replica.timeout()
        with pytest.raises(sqlite3.IntegrityError, match="immutable"):
            with replica.store.connection:
                replica.store.connection.execute(operation)
    finally:
        close(replicas)


@pytest.mark.parametrize("damage", ["hash", "boundary", "noncanonical", "overlap", "orphan", "unknown_map", "view_alias", "binary_payload"])
def test_materializer_rejects_corrupt_archived_view_proofs(damage):
    replicas, _, _, _ = cluster()
    try:
        replica = replicas["n0"]
        replica.propose(dict(type="APPLY", state=dict(value=1)))
        replica.timeout()
        db = replica.store.connection
        entry = list(db.execute("SELECT slot_key,configuration,sequence,map_name,view_key,obsolete_before_view,"
            "payload,payload_sha256,identity_sha256 FROM archived_slot_views WHERE map_name='proposals'").fetchone())
        if damage in {"overlap", "orphan"}:
            state = replica.store.load()
            if damage == "orphan":
                state["slots"] = {}
            else:
                state["slots"][entry[0]][entry[3]][entry[4]] = json.loads(entry[6])
            with db:
                db.execute("UPDATE state SET value=?", (canonical(state).decode(),))
        else:
            if damage == "hash":
                entry[7] = "0" * 64
            elif damage == "boundary":
                entry[5] = "0"
            elif damage == "noncanonical":
                entry[6] = json.dumps(json.loads(entry[6]), indent=2)
                entry[7] = sha256(entry[6].encode()).hexdigest()
            elif damage == "unknown_map":
                entry[3] = "unknown"
            elif damage == "view_alias":
                entry[4] = "00"
            elif damage == "binary_payload":
                entry[6] = entry[6].encode()
            entry[8] = sha256(canonical(dict(slot_key=entry[0], configuration=entry[1], sequence=entry[2],
                map_name=entry[3], view_key=entry[4], obsolete_before_view=entry[5], payload_sha256=entry[7]))).hexdigest()
            with db:
                db.execute("DROP TRIGGER archived_slot_views_no_update")
                db.execute("UPDATE archived_slot_views SET slot_key=?,configuration=?,sequence=?,map_name=?,view_key=?,"
                    "obsolete_before_view=?,payload=?,payload_sha256=?,identity_sha256=? WHERE map_name='proposals'", entry)
        with pytest.raises(ProtocolRejected, match="archived view"):
            materialize_audit_state(db)
    finally:
        close(replicas)


def test_materialization_only_changes_a_new_copy_and_legacy_databases_remain_readable(tmp_path):
    replicas, _, _, _ = cluster(tmp_path / "source")
    try:
        preparation_only(replicas, replicas["n0"].propose(dict(type="APPLY", state=dict(value=1))))
        for _ in range(3):
            preparation_only(replicas, timeout_round(replicas))
        expected = materialize_audit_state(replicas["n0"].store.connection)
    finally:
        close(replicas)
    source, target = tmp_path / "source/n0.sqlite", tmp_path / "copy/n0.sqlite"
    original_hash = sha256(source.read_bytes()).hexdigest()
    materialize_audit_database(source, target)
    assert sha256(source.read_bytes()).hexdigest() == original_hash
    with sqlite3.connect(target) as db:
        assert json.loads(db.execute("SELECT value FROM state").fetchone()[0]) == expected
    ordinary, _, _, _ = cluster(cls=Replica)
    compact, _, _, _ = cluster()
    try:
        command = dict(type="APPLY", state=dict(legacy=True))
        pump(ordinary, ordinary["n0"].propose(command))
        pump(compact, compact["n0"].propose(command))
        assert materialize_audit_state(ordinary["n0"].store.connection) == ordinary["n0"].store.load()
        db = compact["n0"].store.connection
        assert db.execute("SELECT COUNT(*) FROM archived_slot_views").fetchone()[0] == 0
        with db:
            db.execute("DROP TABLE archived_slot_views")
        assert materialize_audit_state(db) == ordinary["n0"].store.load()
    finally:
        close(ordinary)
        close(compact)
