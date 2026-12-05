"""Atomic local voting journal. The private signing key is never stored here."""
from __future__ import annotations

import json
import os
import sqlite3
from pathlib import Path

from abobft.common import ProtocolRejected, canonical


class DurableStore:
    """Persist the complete small sequential-replica state before network output.

    A single replica process owns this connection. SQLite FULL synchronization is
    used; this is crash persistence, not protection against disk rollback or an
    attacker controlling the operating system.
    """

    def __init__(self, path, identity: dict):
        self.path = str(path)
        if self.path != ":memory:":
            Path(self.path).parent.mkdir(parents=True, exist_ok=True)
        self.connection = sqlite3.connect(self.path, timeout=30)
        self.connection.execute("PRAGMA journal_mode=WAL")
        self.connection.execute("PRAGMA synchronous=FULL")
        self.connection.execute("CREATE TABLE IF NOT EXISTS metadata (key TEXT PRIMARY KEY, value TEXT NOT NULL)")
        self.connection.execute("CREATE TABLE IF NOT EXISTS state (id INTEGER PRIMARY KEY CHECK(id=1), value TEXT NOT NULL)")
        self.connection.execute("CREATE TABLE IF NOT EXISTS outbound (id INTEGER PRIMARY KEY AUTOINCREMENT, recipient TEXT NOT NULL, message TEXT NOT NULL)")
        encoded = canonical(identity).decode()
        saved = self.connection.execute("SELECT value FROM metadata WHERE key='identity'").fetchone()
        if saved and saved[0] != encoded:
            self.connection.close()
            raise ProtocolRejected("voting journal belongs to another replica or trust root")
        with self.connection:
            self.connection.execute("INSERT OR IGNORE INTO metadata(key,value) VALUES('identity',?)", (encoded,))
        if self.path != ":memory:":
            os.chmod(self.path, 0o600)

    def load(self):
        row = self.connection.execute("SELECT value FROM state WHERE id=1").fetchone()
        return json.loads(row[0]) if row else None

    def persist(self, state: dict, outbound=()):
        """One transaction durably records vote locks and their outbound messages."""
        encoded = canonical(state).decode()
        rows = [(recipient, canonical(message).decode()) for recipient, message in outbound]
        with self.connection:
            self.connection.execute("INSERT INTO state(id,value) VALUES(1,?) ON CONFLICT(id) DO UPDATE SET value=excluded.value", (encoded,))
            self.connection.executemany("INSERT INTO outbound(recipient,message) VALUES(?,?)", rows)

    def outbound(self):
        return [(recipient, json.loads(message)) for recipient, message in
                self.connection.execute("SELECT recipient,message FROM outbound ORDER BY id")]

    def close(self):
        self.connection.close()
