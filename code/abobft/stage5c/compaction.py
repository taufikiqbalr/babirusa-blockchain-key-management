"""Archive completed slots and superseded views outside the live snapshot.

This changes local storage layout, not quorum rules or the BFT wire protocol.
The archive, compact live snapshot and every new outbound message share one
SQLite FULL-synchronous transaction. Historical proof payloads remain immutable;
An unfinished slot retains every current/future view and all of its safety
locks. Obsolete transient view maps move to a separate immutable archive in
that same transaction; audit copies reconstruct their complete ordinary state.
There is no application cache, fitness memoization, key reuse or weakened
signature verification.
"""
from __future__ import annotations

from hashlib import sha256
import json
from pathlib import Path
import shutil
import sqlite3

from abobft.common import Certificate, ProtocolRejected, canonical
from abobft.stage2.voting import Replica


# These are the only view-indexed maps read by the unchanged voting engine.
# Old PREPREPARE/PREPARE/COMMIT/VIEW_CHANGE/NEW_VIEW handlers return before
# consulting them after a view advance. Highest prepared/committed evidence,
# stable ORDER votes, request and lock fields are deliberately absent here.
VIEW_MAPS = ("proposals", "prepares", "commits", "prepare_sent", "commit_sent",
             "proposal_sent", "view_changes", "new_views", "vc_sent")


def _view_number(value):
    """Canonical arbitrary-sized decimal view; SQLite stores it as TEXT."""
    if not isinstance(value, str):
        raise ProtocolRejected("invalid archived view identity")
    try:
        number = int(value)
    except ValueError as exc:
        raise ProtocolRejected("invalid archived view identity") from exc
    if number < 0 or str(number) != value:
        raise ProtocolRejected("invalid archived view identity")
    return number


def _view_identity_hash(row):
    # Bind the immutable payload digest to the exact slot, map, source view and
    # pruning boundary. The payload hash separately checks its original bytes.
    key, configuration, sequence, name, view, boundary, _, payload_hash = row
    return sha256(canonical(dict(slot_key=key, configuration=configuration,
        sequence=sequence, map_name=name, view_key=view,
        obsolete_before_view=boundary, payload_sha256=payload_hash))).hexdigest()


def _checked_view_row(row, slot):
    key, configuration, sequence, name, view, boundary, payload, payload_hash, identity_hash = row
    if (any(not isinstance(value, str) for value in
            (key, configuration, name, view, boundary, payload, payload_hash, identity_hash))
            or type(sequence) is not int or sequence < 1 or key != f"{configuration}:{sequence}"
            or name not in VIEW_MAPS or not isinstance(slot, dict)
            or type(slot.get("view")) is not int or slot["view"] < 0
            or not _view_number(view) < _view_number(boundary) <= slot["view"]
            or sha256(payload.encode()).hexdigest() != payload_hash
            or _view_identity_hash(row[:-1]) != identity_hash):
        raise ProtocolRejected("invalid archived view context, hash or boundary")
    try:
        value = json.loads(payload)
    except (ValueError, TypeError, RecursionError) as exc:
        raise ProtocolRejected("invalid archived view payload") from exc
    if canonical(value).decode() != payload:
        raise ProtocolRejected("noncanonical archived view payload")
    return value


class SealedSlotStore:
    """Use the existing replica connection; never acquire a signing key."""
    def __init__(self, original, adapter):
        self.original, self.adapter = original, adapter
        self.connection, self.path = original.connection, original.path
        if self.connection.execute("PRAGMA synchronous").fetchone()[0] != 2:
            raise ProtocolRejected("completed-slot sealing requires unchanged FULL synchronization")
        with self.connection:
            self.connection.execute("CREATE TABLE IF NOT EXISTS sealed_slots ("
                "slot_key TEXT PRIMARY KEY,configuration TEXT NOT NULL,sequence INTEGER NOT NULL,"
                "payload TEXT NOT NULL,payload_sha256 TEXT NOT NULL,decision_digest TEXT NOT NULL)")
            self.connection.execute("CREATE TRIGGER IF NOT EXISTS sealed_slots_no_update "
                "BEFORE UPDATE ON sealed_slots BEGIN SELECT RAISE(ABORT,'sealed slot is immutable'); END")
            self.connection.execute("CREATE TRIGGER IF NOT EXISTS sealed_slots_no_delete "
                "BEFORE DELETE ON sealed_slots BEGIN SELECT RAISE(ABORT,'sealed slot is immutable'); END")
            self.connection.execute("CREATE TABLE IF NOT EXISTS archived_slot_views ("
                "slot_key TEXT NOT NULL,configuration TEXT NOT NULL,sequence INTEGER NOT NULL,"
                "map_name TEXT NOT NULL,view_key TEXT NOT NULL,obsolete_before_view TEXT NOT NULL,"
                "payload TEXT NOT NULL,payload_sha256 TEXT NOT NULL,identity_sha256 TEXT NOT NULL,"
                "PRIMARY KEY(slot_key,map_name,view_key))")
            self.connection.execute("CREATE TRIGGER IF NOT EXISTS archived_slot_views_no_update "
                "BEFORE UPDATE ON archived_slot_views BEGIN SELECT RAISE(ABORT,'archived view is immutable'); END")
            self.connection.execute("CREATE TRIGGER IF NOT EXISTS archived_slot_views_no_delete "
                "BEFORE DELETE ON archived_slot_views BEGIN SELECT RAISE(ABORT,'archived view is immutable'); END")

    def __getattr__(self, name):
        return getattr(self.original, name)

    def _plan(self, state):
        if not isinstance(state.get("slots"), dict) or not isinstance(state.get("history"), list):
            raise ProtocolRejected("completed-slot sealing requires the ordinary voting-state schema")
        candidates=[]
        for key, slot in state["slots"].items():
            if not isinstance(key, str) or ":" not in key:
                raise ProtocolRejected("invalid voting-slot identity")
            configuration, encoded = key.rsplit(":",1)
            if not encoded.isdigit() or int(encoded)<1:
                raise ProtocolRejected("invalid voting-slot sequence")
            sequence=int(encoded)
            if sequence<=self.adapter.sequence:
                candidates.append((key,configuration,sequence,slot))
        # Copy the verified application prefix only once per sealing event,
        # rather than copying it for every incoming vote or stale message.
        verified=self.adapter.history.to_dict()["orders"] if candidates else []
        rows=[]
        for key,configuration,sequence,slot in candidates:
            if sequence>len(verified) or sequence>len(state["history"]):
                raise ProtocolRejected("cannot seal outside the verified stable prefix")
            reference=Certificate.from_dict(verified[sequence-1])
            persisted=Certificate.from_dict(state["history"][sequence-1])
            body=reference.body
            if (body["sequence"]!=sequence or body["configuration"]!=configuration
                    or reference.digest!=persisted.digest):
                raise ProtocolRejected("completed slot does not match the verified ORDER decision")
            payload=canonical(slot).decode()
            row=(key,configuration,sequence,payload,sha256(payload.encode()).hexdigest(),reference.digest)
            old=self.connection.execute("SELECT slot_key,configuration,sequence,payload,payload_sha256,decision_digest "
                "FROM sealed_slots WHERE slot_key=?",(key,)).fetchone()
            if old is not None and old!=row:
                raise ProtocolRejected("completed slot conflicts with its immutable archive")
            rows.append((row,old is None))
        return rows

    def _plan_views(self, remaining):
        """Project obsolete maps without mutating any live voting dictionary."""
        projected = {}
        rows = []
        for key, slot in remaining.items():
            if (not isinstance(slot, dict) or type(slot.get("view")) is not int
                    or slot["view"] < 0):
                raise ProtocolRejected("view archival requires an ordinary voting slot")
            configuration, encoded = key.rsplit(":", 1)
            sequence = int(encoded)
            current = slot["view"]
            replacement = slot
            for name in VIEW_MAPS:
                values = slot.get(name)
                if not isinstance(values, dict):
                    raise ProtocolRejected("view archival requires ordinary per-view maps")
                obsolete = [view for view in values if _view_number(view) < current]
                if not obsolete:
                    continue
                if replacement is slot:
                    replacement = dict(slot)
                replacement[name] = {view: value for view, value in values.items() if view not in obsolete}
                for view in obsolete:
                    payload = canonical(values[view]).decode()
                    prefix = (key, configuration, sequence, name, view, str(current), payload,
                              sha256(payload.encode()).hexdigest())
                    row = (*prefix, _view_identity_hash(prefix))
                    old = self.connection.execute("SELECT slot_key,configuration,sequence,map_name,view_key,"
                        "obsolete_before_view,payload,payload_sha256,identity_sha256 FROM archived_slot_views "
                        "WHERE slot_key=? AND map_name=? AND view_key=?", (key, name, view)).fetchone()
                    if old is not None:
                        # Reinstalling an already materialized proof is allowed
                        # only when its exact immutable bytes/context agree.
                        _checked_view_row(old, slot)
                        if old[:5] != row[:5] or old[6:8] != row[6:8]:
                            raise ProtocolRejected("view conflicts with its immutable archive")
                        row = old
                    rows.append((row, old is None))
            projected[key] = replacement
        return projected, rows

    def persist(self, state, outbound=()):
        """Commit proofs, current locks and all new output before pruning memory."""
        planned=self._plan(state)
        sealed={row[0] for row,_ in planned}
        remaining={key:value for key,value in state["slots"].items() if key not in sealed}
        remaining,views=self._plan_views(remaining)
        projected={**state,"slots":remaining}
        encoded=canonical(projected).decode()
        messages=[(recipient,canonical(message).decode()) for recipient,message in outbound]
        with self.connection:
            for row,is_new in planned:
                if is_new:
                    self.connection.execute("INSERT INTO sealed_slots VALUES(?,?,?,?,?,?)",row)
            for row,is_new in views:
                if is_new:
                    self.connection.execute("INSERT INTO archived_slot_views VALUES(?,?,?,?,?,?,?,?,?)",row)
            self.connection.execute("INSERT INTO state(id,value) VALUES(1,?) ON CONFLICT(id) "
                "DO UPDATE SET value=excluded.value WHERE state.value<>excluded.value",(encoded,))
            self.connection.executemany("INSERT INTO outbound(recipient,message) VALUES(?,?)",messages)
        # Failed transactions leave the original in-memory proof dictionaries
        # intact. Native _finish also retains its outbound list on failure.
        state["slots"]=remaining


def install_compaction(replica):
    """Install before runtime.start, on this replica's existing store/connection.

    Recovery first replays the ordinary full ORDER history. It never treats an
    archived slot or a telemetry report as a substitute for a certified prefix.
    Installing twice is harmless; storage cannot be reverted into voting state
    by this API. This function has no controller or private-key access.
    """
    if isinstance(replica.store,SealedSlotStore):
        return replica.store
    if len(replica.state.get("history",[]))!=replica.adapter.sequence:
        raise ProtocolRejected("install completed-slot sealing only after verified crash replay")
    store=SealedSlotStore(replica.store,replica.adapter)
    store.persist(replica.state)
    replica.store=store
    return store


class CompactedReplica(Replica):
    """Optional build-runtime factory with the unchanged Replica constructor."""
    def __init__(self,*args,**kwargs):
        super().__init__(*args,**kwargs)
        install_compaction(self)


def materialize_audit_state(connection):
    """Return a merged ordinary state on an audit copy; do not write anything.

    Hash/decision linkage is checked here. A public-prefix auditor still has to
    verify the returned ORDER certificates and each archived signed phase proof
    against pinned roots; this helper does not establish consensus safety.
    """
    row=connection.execute("SELECT value FROM state WHERE id=1").fetchone()
    if row is None:
        raise ProtocolRejected("audit materialization requires a persisted voting state")
    state=json.loads(row[0])
    tables={r[0] for r in connection.execute("SELECT name FROM sqlite_master WHERE type='table'")}
    sealed_rows = (connection.execute(
            "SELECT slot_key,configuration,sequence,payload,payload_sha256,decision_digest FROM sealed_slots ORDER BY sequence,slot_key")
        if "sealed_slots" in tables else ())
    for key,configuration,sequence,payload,payload_hash,decision in sealed_rows:
        if (key!=f"{configuration}:{sequence}" or type(sequence) is not int
                or not 1<=sequence<=len(state["history"])
                or sha256(payload.encode()).hexdigest()!=payload_hash or key in state["slots"]):
            raise ProtocolRejected("invalid or overlapping archived voting-slot evidence")
        reference=Certificate.from_dict(state["history"][sequence-1])
        body=reference.body
        if body["configuration"]!=configuration or body["sequence"]!=sequence or reference.digest!=decision:
            raise ProtocolRejected("archived slot does not bind the materialized ORDER prefix")
        decoded=json.loads(payload)
        if not isinstance(decoded,dict) or canonical(decoded).decode()!=payload:
            raise ProtocolRejected("noncanonical archived voting-slot evidence")
        state["slots"][key]=decoded
    if "archived_slot_views" in tables:
        for entry in connection.execute("SELECT slot_key,configuration,sequence,map_name,view_key,"
                "obsolete_before_view,payload,payload_sha256,identity_sha256 FROM archived_slot_views "
                "ORDER BY sequence,slot_key,map_name,view_key"):
            key, _, _, name, view, *_ = entry
            slot = state["slots"].get(key)
            value = _checked_view_row(entry, slot)
            if not isinstance(slot.get(name), dict) or view in slot[name]:
                raise ProtocolRejected("invalid or overlapping archived view evidence")
            slot[name][view] = value
    return state


def materialize_audit_database(source,destination):
    """Copy a stopped journal and materialize only that separate destination."""
    source,destination=Path(source),Path(destination)
    if source.resolve()==destination.resolve() or destination.exists():
        raise ProtocolRejected("audit destination must be a new path distinct from original evidence")
    destination.parent.mkdir(parents=True,exist_ok=True)
    for suffix in ("","-wal","-shm"):
        item=Path(str(source)+suffix)
        if item.exists():shutil.copyfile(item,Path(str(destination)+suffix))
    connection=sqlite3.connect(destination)
    try:
        state=materialize_audit_state(connection)
        with connection:
            connection.execute("UPDATE state SET value=? WHERE id=1",(canonical(state).decode(),))
        return dict(materialized_slots=len(state["slots"]),scope="temporary audit copy only")
    finally:
        connection.close()
