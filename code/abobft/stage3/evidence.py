"""Append-stable public evidence exchange, replayed from pinned roots.

Imports preserve each valid finalized prefix even if a later record is invalid.
The peer cursor advances only after a complete page succeeds. No network reply
or snapshot can replace a quorum-certified own-chain ORDER.
"""
from __future__ import annotations

import json

from abobft.common import Certificate, ProtocolRejected


class EvidenceBook:
    def __init__(self, adapter, replica, proof_journal, genesis_by_chain, initial_states):
        self.adapter, self.replica, self.journal = adapter, replica, proof_journal
        self.genesis = genesis_by_chain
        self.initial_states = initial_states
        self.connection = proof_journal.connection
        self.connection.execute("CREATE TABLE IF NOT EXISTS stage3_peer_cursors "
                                "(peer TEXT PRIMARY KEY,cursor INTEGER NOT NULL)")
        self.connection.commit()

    def get_cursor(self, peer):
        row = self.connection.execute("SELECT cursor FROM stage3_peer_cursors WHERE peer=?", (peer,)).fetchone()
        return 0 if row is None else row[0]

    def set_cursor(self, peer, cursor):
        if not isinstance(peer, str) or type(cursor) is not int or cursor < self.get_cursor(peer):
            raise ProtocolRejected("invalid durable peer evidence cursor")
        with self.connection:
            self.connection.execute("INSERT INTO stage3_peer_cursors VALUES(?,?) "
                "ON CONFLICT(peer) DO UPDATE SET cursor=excluded.cursor", (peer, cursor))

    def export(self):
        # Own ORDER k precedes all imports journalled at own_sequence k.
        # A new local decision or import therefore appends to this stream.
        groups = {}
        for sequence, encoded in self.connection.execute(
                "SELECT own_sequence,records FROM stage2_proof_events ORDER BY id"):
            groups.setdefault(sequence, []).extend(json.loads(encoded))
        result, seen = [], {}

        def append(row):
            certificate = Certificate.from_dict(row["certificate"])
            key = (row["chain"], certificate.body["sequence"])
            if key in seen:
                if seen[key] != certificate.digest:
                    raise ProtocolRejected("conflicting durable public evidence")
                return
            seen[key] = certificate.digest
            result.append(row)

        for row in groups.get(0, []):
            append(row)
        for certificate in self.replica.history():
            body = certificate["body"]
            append({"chain": body["chain"], "certificate": certificate})
            for row in groups.get(body["sequence"], []):
                append(row)
        return result

    def install(self, records):
        """Called under the runtime lock; each accepted record is durable."""
        if not isinstance(records, list) or len(records) > 4096:
            raise ProtocolRejected("invalid evidence batch bounds")
        outbound = []
        for row in records:
            try:
                if not isinstance(row, dict) or set(row) != {"chain", "certificate"}:
                    raise ProtocolRejected("invalid public evidence record")
                chain = row["chain"]
                cert = Certificate.from_dict(row["certificate"])
                if chain not in self.genesis or cert.body["chain"] != chain:
                    raise ProtocolRejected("evidence has no pinned genesis")
                if chain == self.adapter.active.chain:
                    outbound.extend(self.replica.sync_certificates([cert.to_dict()]))
                else:
                    previous = self.adapter.proofs.get(chain)
                    known = previous is not None and cert.body["sequence"] <= previous.sequence
                    # Even duplicate content must carry valid signatures.
                    self.adapter.install_proof_orders([row], self.genesis, self.initial_states)
                    if not known:
                        self.journal.append(self.adapter.sequence, [row])
            except (KeyError, TypeError, ValueError, AttributeError, IndexError) as exc:
                raise ProtocolRejected("malformed public evidence record") from exc
        return outbound
