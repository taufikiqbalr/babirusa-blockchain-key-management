"""Read-only independent replay of saved autonomous-process evidence.

The stage-two auditor verifies every recorded voting/attestation path. This
extension additionally replays each process's own certified prefix with its
actual dependency-journal interleaving, then checks autonomous-service tables.
It never runs Replica, EvidenceBook, IntentService or a private-key operation.
Valid retained histories remain unbounded; storage sizes are reported, not
presented as a constant-space property or an optimizer performance result.
"""
from __future__ import annotations

from hashlib import sha256
import json
import math
from pathlib import Path
import sqlite3

from abobft.common import Certificate, Configuration, ProtocolRejected, canonical, digest
from abobft.continuity import ContinuityLedger
from abobft.stage2.application import Stage2Adapter
from abobft.stage2.evidence import audit_case as audit_stage2_case


def _require(condition, explanation):
    if not condition:
        raise ProtocolRejected("stage-three saved evidence: " + explanation)


def audit_case(case, directory):
    """Audit stopped deployment journals without issuing or collecting votes."""
    base = audit_stage2_case(case, directory, require_attestations=True)
    try:
        extra = _audit_autonomous_tables(case, Path(directory))
    except (KeyError, TypeError, ValueError, AttributeError, IndexError, sqlite3.Error) as exc:
        if isinstance(exc, ProtocolRejected):
            raise
        raise ProtocolRejected("stage-three saved evidence: malformed journal/configuration") from exc
    return {**base, **extra, "completed": True,
        "scope": "saved_autonomous_process_replay_not_complete_consensus_proof"}


def _audit_autonomous_tables(case, directory):
    configs = {}
    for path in sorted(directory.glob("*.config.json")):
        config = json.loads(path.read_text())
        chain = config["genesis"]["chain"]
        configs[chain] = config
    nodes = {node: chain for chain, config in configs.items() for node in config["addresses"]}
    reference_state = {chain: config["initial_state"] for chain, config in configs.items()}
    for row in case["orders"]:
        command = row["certificate"]["body"]["command"]
        if command.get("type") == "APPLY":
            reference_state[row["chain"]] = command["state"]

    results, cursor_rows = {}, {}
    totals = {name: 0 for name in ("dependency_batches", "dependency_records",
        "own_order_instances", "intent_rows", "queued_intents", "done_intents",
        "superseded_intents", "retry_rows", "retained_discharged_retry_rows",
        "cursor_rows", "retained_outbound_rows", "retained_database_bytes",
        "retained_journal_sidecar_bytes", "retained_proof_payload_bytes")}
    for node, chain in sorted(nodes.items()):
        config = configs[chain]
        path = directory / node.replace("/", "_") / "replica.sqlite"
        _require(path.is_file(), "missing replica journal")
        config_limits = config.get("stage3", {})
        limit = config_limits.get("intent_queue_limit", 256)
        _require(type(limit) is int and 1 <= limit <= 65536, "invalid configured queue limit")
        with sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True) as db:
            db.execute("BEGIN")
            tables = {row[0] for row in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
            _require({"stage2_proof_events", "stage2_attestations", "stage3_intents",
                "stage3_peer_cursors"} <= tables, "required autonomous tables missing")
            state = json.loads(db.execute("SELECT value FROM state WHERE id=1").fetchone()[0])
            own = state["history"]
            events = db.execute("SELECT id,own_sequence,records FROM stage2_proof_events ORDER BY id").fetchall()
            adapter = Stage2Adapter(Configuration.from_dict(config["genesis"]), config["registry"],
                config["initial_state"], ledger=config.get("ledger", False), parents=config.get("parents"),
                admitted_nodes=tuple(config["addresses"]))
            event_index, previous_sequence = 0, -1
            seen, exported = {}, []

            def record_public(row):
                cert = Certificate.from_dict(row["certificate"])
                key = (row["chain"], cert.body["sequence"])
                if key in seen:
                    _require(seen[key] == cert.digest, "conflicting retained public stream")
                    return
                seen[key] = cert.digest
                exported.append(row)

            def restore_dependencies():
                nonlocal event_index, previous_sequence
                while event_index < len(events):
                    _, sequence, encoded = events[event_index]
                    _require(type(sequence) is int and 0 <= sequence <= len(own), "dependency own position")
                    _require(sequence >= previous_sequence, "dependency positions are not monotone")
                    if sequence > adapter.sequence:
                        break
                    records = json.loads(encoded)
                    _require(isinstance(records, list) and len(records) <= 4096, "dependency batch bounds")
                    adapter.install_proof_orders(records, config["genesis_by_chain"], config["initial_states"])
                    for record in records:
                        record_public(record)
                    totals["dependency_batches"] += 1
                    totals["dependency_records"] += len(records)
                    totals["retained_proof_payload_bytes"] += len(encoded.encode())
                    previous_sequence = sequence
                    event_index += 1

            for record in own:
                restore_dependencies()
                adapter.apply_order(Certificate.from_dict(record))
                record_public({"chain": chain, "certificate": record})
                totals["own_order_instances"] += 1
            restore_dependencies()
            _require(event_index == len(events), "dependency journal needs unavailable own prefix")
            _require(adapter.export_state()["orders"] == own, "replayed own signed history differs")
            _require(adapter.machine.application_state == reference_state[chain], "replayed application state differs from declared chain")
            if "snapshots" in case:
                _require(case["snapshots"][node] == adapter.export_state(), "reported process snapshot differs from its replay")
            pending, receipts = {}, {}
            if config.get("ledger", False):
                ledger = ContinuityLedger(chain, adapter.machine.application_state)
                ledger_state = ledger.snapshot()
                pending, receipts = ledger_state["pending_exports"], ledger_state["receipts"]

            intent_rows = db.execute("SELECT id,position,kind,payload,status,attempts,last_error FROM stage3_intents ORDER BY position").fetchall()
            counts = {status: 0 for status in ("queued", "done", "superseded")}
            last_position = 0
            for identity, position, kind, encoded, status, attempts, error in intent_rows:
                _require(type(position) is int and position > last_position, "intent positions must increase")
                last_position = position
                _require(status in counts and type(attempts) is int and attempts >= 0, "intent status/attempts")
                _require(isinstance(error, str) and len(error) <= 512, "intent diagnostic bounds")
                payload = json.loads(encoded)
                _require(isinstance(payload, dict) and payload.get("kind") == kind, "intent kind/payload")
                shapes = {"key_update": {"kind", "operations"},
                    "queue_export": {"kind", "checkpoint"}, "accept_checkpoint": {"kind", "checkpoint"},
                    "parent_receipt": {"kind", "checkpoint_digest", "parent_order"},
                    "checkpoint_refresh": {"kind"}, "control": {"kind", "command"}}
                _require(kind in shapes and set(payload) == shapes[kind], "intent admission fields")
                _require(len(canonical(payload)) <= 1024 * 1024, "intent payload byte bound")
                identity_input = payload
                if kind == "checkpoint_refresh":
                    # The identity is bound to the active configuration at
                    # admission, which may precede the final configuration.
                    candidates = {config["genesis"]["epoch"]: config["genesis"]}
                    prepared_candidates = {}
                    for own_record in own:
                        command = own_record["body"]["command"]
                        if command.get("type") == "PREPARE":
                            prepared_candidates[command["transition_id"]] = command["candidate"]
                        elif command.get("type") == "ACTIVATE":
                            candidate = prepared_candidates[command["transition_id"]]
                            candidates[candidate["epoch"]] = candidate
                    possible = {digest({**payload, "configuration": Configuration.from_dict(candidate).digest})
                                for candidate in candidates.values()}
                    _require(identity in possible, "checkpoint refresh identity")
                else:
                    if kind in {"queue_export", "accept_checkpoint"}:
                        identity_input = {"kind": kind, "checkpoint": Certificate.from_dict(payload["checkpoint"]).digest}
                    _require(identity == digest(identity_input), "intent content identity")
                counts[status] += 1
            _require(counts["queued"] <= limit, "queued intent admission exceeds configured limit")
            totals["intent_rows"] += len(intent_rows)
            for status, count in counts.items():
                totals[{"queued": "queued_intents", "done": "done_intents", "superseded": "superseded_intents"}[status]] += count

            retries = []
            discharged_retries = 0
            if "stage3_relay_retry" in tables:
                retries = db.execute("SELECT checkpoint,attempts,next_retry,last_error,turn FROM stage3_relay_retry").fetchall()
                for identity, attempts, next_retry, error, turn in retries:
                    _require(identity in pending or identity in receipts, "retry row names no replicated obligation/receipt")
                    _require(type(attempts) is int and attempts >= 0 and type(turn) is int and turn >= 0,
                             "retry attempts/turn")
                    _require(isinstance(next_retry, (int, float)) and not isinstance(next_retry, bool)
                             and math.isfinite(next_retry) and next_retry >= 0, "retry time")
                    _require(isinstance(error, str) and len(error) <= 512, "retry diagnostic bound")
                    if identity in receipts:
                        discharged_retries += 1
            elif config.get("ledger", False):
                _require(False, "ledger runtime lacks relay retry table")
            totals["retry_rows"] += len(retries)
            totals["retained_discharged_retry_rows"] += discharged_retries
            cursors = db.execute("SELECT peer,cursor FROM stage3_peer_cursors").fetchall()
            for peer, cursor in cursors:
                _require(peer in config.get("global_addresses", config["addresses"])
                         and peer != node and type(cursor) is int and cursor >= 0, "peer cursor identity/offset")
            cursor_rows[node] = cursors
            totals["cursor_rows"] += len(cursors)
            outbox_rows = db.execute("SELECT COUNT(*) FROM outbound").fetchone()[0]
            totals["retained_outbound_rows"] += outbox_rows
            size = path.stat().st_size
            sidecar_size = sum(candidate.stat().st_size for candidate in
                (Path(str(path) + "-wal"), Path(str(path) + "-shm")) if candidate.exists())
            totals["retained_database_bytes"] += size
            totals["retained_journal_sidecar_bytes"] += sidecar_size
            results[node] = {"chain": chain, "sequence": adapter.sequence,
                "head": adapter.log_head, "application_state_digest": digest(adapter.machine.application_state),
                "public_stream_records": len(exported), "public_stream_sha256": sha256(canonical(exported)).hexdigest(),
                "dependency_batches": len(events), "intent_status_counts": counts,
                "retry_rows": len(retries), "discharged_retry_rows_awaiting_cleanup": discharged_retries,
                "pending_exports": len(pending), "receipts": len(receipts),
                "database_bytes": size, "sidecar_bytes": sidecar_size, "outbox_rows": outbox_rows}

    for node, cursors in cursor_rows.items():
        for peer, cursor in cursors:
            if peer in results:
                _require(cursor <= results[peer]["public_stream_records"], "peer cursor exceeds retained peer public stream")
    return {"stage3": {"completed": True, "replicas": results, "totals": totals,
        "proof_interleaving_verified": True, "public_cursor_bounds_verified": True,
        "retry_rows_may_linger_after_discharge_until_next_tick": True,
        "storage_claim": "complete histories and outboxes retained; no constant-space claim",
        "intent_finalized_semantics": "desired effect observed in certified ledger, not necessarily exact submitted command bytes"}}
