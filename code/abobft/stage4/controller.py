"""Persistent, zero-private-key controller for certified multi-tier adaptation.

Public telemetry proposes a configuration. Only ordinary old-committee BFT
ordering, incoming signed readiness and certified activation can install it.
One controller coordinates one hierarchy in this research prototype; controller
replication and production management authorization are outside its claims.
"""
from __future__ import annotations

import argparse
import asyncio
import json
from pathlib import Path
import signal
import sqlite3
import time

from abobft.common import (Certificate, Configuration, ProtocolRejected, Vote,
    canonical, digest, verify_certificate)
from abobft.continuity import EpochHistory
from abobft.validation import LedgerValidator
from abobft.stage2.tcp import RPCRejected, rpc_call


class PublicEvidence:
    """Own no signing key; replay genuine public certificates from pinned roots."""
    def __init__(self, config, connection):
        self.config, self.connection = config, connection
        self.registry = config["registry"]
        self.histories = {}
        connection.execute("CREATE TABLE IF NOT EXISTS stage4_evidence "
            "(id INTEGER PRIMARY KEY,chain TEXT,sequence INTEGER,certificate TEXT,UNIQUE(chain,sequence))")
        connection.execute("CREATE TABLE IF NOT EXISTS stage4_peer_cursors(peer TEXT PRIMARY KEY,cursor INTEGER)")
        connection.commit()
        for chain, genesis in config["genesis_by_chain"].items():
            self.histories[chain] = EpochHistory(Configuration.from_dict(genesis), self.registry,
                application_state=config["initial_states"][chain],
                application_validator=LedgerValidator(chain, self.histories, config["parents"]))
        for chain, encoded in connection.execute("SELECT chain,certificate FROM stage4_evidence ORDER BY id"):
            self.histories[chain].apply_order(Certificate.from_dict(json.loads(encoded)))

    def install(self, records):
        if not isinstance(records, list) or len(records) > 16:
            raise ProtocolRejected("invalid controller evidence page")
        for row in records:
            if not isinstance(row, dict) or set(row) != {"chain", "certificate"}:
                raise ProtocolRejected("invalid controller evidence record")
            chain = row["chain"]
            if chain not in self.histories:
                raise ProtocolRejected("controller evidence has no pinned genesis")
            cert = Certificate.from_dict(row["certificate"])
            h = self.histories[chain]
            if (cert.body.get("chain") != chain or type(cert.body.get("sequence")) is not int
                    or cert.body["sequence"] < 1):
                raise ProtocolRejected("controller evidence chain mismatch")
            if cert.body["sequence"] <= h.sequence:
                existing = h.to_dict()["orders"][cert.body["sequence"] - 1]
                if Certificate.from_dict(existing).digest != cert.digest:
                    raise ProtocolRejected("conflicting controller certified prefix")
                verify_certificate(cert, h.configuration_for(cert.body["epoch"]), self.registry, "ORDER")
                continue
            h.apply_order(cert)
            with self.connection:
                self.connection.execute("INSERT INTO stage4_evidence(chain,sequence,certificate) VALUES(?,?,?)",
                    (chain, cert.body["sequence"], canonical(cert.to_dict()).decode()))


class AdaptiveController:
    def __init__(self, config, db_path, *, rpc=None):
        from .monitor import PublicMonitor
        self.config = json.loads(canonical(config))
        self.policy = dict(config.get("stage4", {}))
        self.method = self.policy.get("method", "babirusa")
        if self.method not in {"babirusa", "greedy", "local", "retain"}:
            raise ProtocolRejected("unsupported controller selector")
        self.addresses = config["global_addresses"]
        self.chain_nodes = {c: tuple(sorted(nodes)) for c, nodes in config["addresses_by_chain"].items()}
        self.connection = sqlite3.connect(str(db_path), timeout=30)
        self.connection.execute("PRAGMA journal_mode=WAL")
        self.connection.execute("PRAGMA synchronous=FULL")
        self.connection.execute("CREATE TABLE IF NOT EXISTS stage4_metadata(key TEXT PRIMARY KEY,value TEXT)")
        identity = digest(config)
        old = self.connection.execute("SELECT value FROM stage4_metadata WHERE key='configuration'").fetchone()
        if old is not None and old[0] != identity:
            self.connection.close()
            raise ProtocolRejected("controller restart configuration changed")
        self.connection.execute("INSERT OR IGNORE INTO stage4_metadata VALUES('configuration',?)", (identity,))
        self.connection.execute("CREATE TABLE IF NOT EXISTS stage4_decisions "
            "(id INTEGER PRIMARY KEY,chain TEXT,active TEXT,snapshot TEXT,policy TEXT,search TEXT,"
            "acceptance TEXT,transition_id TEXT UNIQUE,status TEXT,created_ms REAL,updated_ms REAL,last_error TEXT)")
        self.connection.execute("CREATE TABLE IF NOT EXISTS stage4_events "
            "(id INTEGER PRIMARY KEY,decision_id INTEGER,kind TEXT,payload TEXT,created_ms REAL)")
        self.connection.execute("CREATE TABLE IF NOT EXISTS stage4_cycles "
            "(id INTEGER PRIMARY KEY,cpu_ms REAL,wall_ms REAL,created_ms REAL)")
        self.connection.execute("CREATE TABLE IF NOT EXISTS stage4_residence(configuration TEXT PRIMARY KEY,first_observed_ms REAL)")
        self.connection.commit()
        self.evidence = PublicEvidence(config, self.connection)
        self.rpc_override = rpc
        self.monitor = PublicMonitor(config, self.call)
        self.stop_event = asyncio.Event()
        self.peer_positions = {c: 0 for c in self.chain_nodes}
        self.last_observation = {}
        self.errors = []
        self.phase_costs = {"monitor_cpu_ms": 0., "search_cpu_ms": 0., "controller_cpu_ms": 0.}
        self.chains = tuple(sorted(self.chain_nodes, key=lambda c: self._depth(c)))

    def _depth(self, chain):
        depth, seen = 0, set()
        while chain in self.config["parents"]:
            if chain in seen:
                raise ProtocolRejected("cyclic hierarchy")
            seen.add(chain)
            chain = self.config["parents"][chain]
            depth += 1
        return depth

    async def call(self, peer, request):
        if peer not in self.addresses:
            raise ProtocolRejected("controller called unadmitted endpoint")
        if self.rpc_override is not None:
            return await self.rpc_override(peer, request)
        return await rpc_call(self.addresses[peer], request,
            timeout=self.policy.get("rpc_timeout_seconds", 1.5), max_frame_bytes=8 * 1024 * 1024)

    async def refresh(self):
        for chain in self.chains:
            peers = self.chain_nodes[chain]
            peer = peers[self.peer_positions[chain] % len(peers)]
            self.peer_positions[chain] += 1
            row = self.connection.execute("SELECT cursor FROM stage4_peer_cursors WHERE peer=?", (peer,)).fetchone()
            after = row[0] if row else 0
            try:
                response = await self.call(peer, {"op": "evidence", "after": after, "limit": 16})
                if (not isinstance(response, dict) or set(response) != {"records", "cursor", "total"}
                        or not isinstance(response["records"], list) or len(response["records"]) > 16
                        or type(response["cursor"]) is not int or type(response["total"]) is not int
                        or not after <= response["cursor"] <= response["total"]
                        or response["cursor"] - after != len(response["records"])):
                    raise ProtocolRejected("invalid controller peer page")
                self.evidence.install(response["records"])
                with self.connection:
                    self.connection.execute("INSERT INTO stage4_peer_cursors VALUES(?,?) ON CONFLICT(peer) "
                        "DO UPDATE SET cursor=excluded.cursor", (peer, response["cursor"]))
            except (OSError, ConnectionError, TimeoutError, RPCRejected, ProtocolRejected) as exc:
                self.errors.append(str(exc)[:512])
                self.errors = self.errors[-32:]

    def _update(self, identity, status, error=""):
        with self.connection:
            self.connection.execute("UPDATE stage4_decisions SET status=?,updated_ms=?,last_error=? WHERE id=?",
                (status, time.time() * 1000, str(error)[:512], identity))

    def _event(self, identity, kind, payload):
        with self.connection:
            self.connection.execute("INSERT INTO stage4_events(decision_id,kind,payload,created_ms) VALUES(?,?,?,?)",
                (identity, kind, canonical(payload).decode(), time.time() * 1000))

    def _error(self, identity, error):
        with self.connection:
            self.connection.execute("UPDATE stage4_decisions SET last_error=?,updated_ms=? WHERE id=?",
                (str(error)[:512], time.time() * 1000, identity))

    async def _submit_control(self, history, command):
        # Request through a responsive member. The receiver/core rechecks the
        # current certified context before voting; no coordinator signs ORDER.
        for peer in history.active.members:
            try:
                status = await self.call(peer, {"op": "status"})
                if status["configuration"] != history.active.digest or status["sequence"] != history.sequence:
                    continue
                return await self.call(peer, {"op": "intent", "intent": {"kind": "control", "command": command}})
            except (OSError, ConnectionError, TimeoutError, RPCRejected, ProtocolRejected):
                continue
        raise ProtocolRejected("no responsive member at the verified controller prefix")

    async def resume_transition(self, row):
        identity, chain, active_json, search_json, transition, status, created = row
        h = self.evidence.histories[chain]
        active = Configuration.from_dict(json.loads(active_json))
        candidate = Configuration.from_dict(json.loads(search_json)["candidate"])
        resolved = h.machine.transition_history.get(transition)
        if resolved:
            if resolved["candidate"] != candidate.to_dict():
                self._update(identity, "superseded", "transition identifier names another candidate")
                return
            self._update(identity, "activated" if resolved["status"] == "ACTIVATED" else "aborted")
            self._event(identity, "certified_resolution", resolved)
            return
        if h.active.digest != active.digest:
            self._update(identity, "superseded", "active configuration changed before this decision")
            return
        if h.machine.phase == "ACTIVE":
            if status in {"activating", "aborting"}:
                # A stale public read is not permission to forget the pending
                # resolution. Refresh until its certified prefix is available.
                return
            command = {"type": "PREPARE", "candidate": candidate.to_dict(), "transition_id": transition}
            await self._submit_control(h, command)
            self._update(identity, "preparing")
            return
        pending = h.machine.pending_transition
        if pending["transition_id"] != transition or pending["candidate"] != candidate.to_dict():
            self._update(identity, "superseded", "different transition already prepared")
            return
        body = h.machine.ready_content()
        if status == "aborting":
            await self._submit_control(h, {"type": "ABORT", "transition_id": transition})
            return
        if status == "activating":
            row = self.connection.execute("SELECT payload FROM stage4_events WHERE decision_id=? "
                "AND kind='incoming_readiness' ORDER BY id DESC LIMIT 1", (identity,)).fetchone()
            if row is None:
                raise ProtocolRejected("activation intent lacks its durable exact READY")
            ready = Certificate.from_dict(json.loads(row[0]))
            verify_certificate(ready, candidate, self.config["registry"], "READY")
            if ready.body != body:
                raise ProtocolRejected("durable activation READY no longer matches prepared snapshot")
            await self._submit_control(h, {"type": "ACTIVATE", "transition_id": transition, "ready": ready.to_dict()})
            return
        votes = []
        for peer in candidate.members:
            try:
                response = await self.call(peer, {"op": "ready"})
                if response.get("body") != body or response.get("vote", {}).get("node") != peer:
                    raise ProtocolRejected("incoming readiness does not bind exact snapshot/identity")
                vote = Vote(**response["vote"])
                # Verify individual identity cryptographically, even before q.
                from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey
                from abobft.common import signature_message
                Ed25519PublicKey.from_public_bytes(bytes.fromhex(self.config["registry"][peer])).verify(
                    bytes.fromhex(vote.signature), signature_message("READY", body))
                votes.append(vote)
            except Exception as exc:
                # Invalid/unavailable individual responders cannot form READY.
                from cryptography.exceptions import InvalidSignature
                if not isinstance(exc, (OSError, ConnectionError, TimeoutError, RPCRejected,
                        ProtocolRejected, KeyError, TypeError, ValueError, InvalidSignature)):
                    raise
        if len(votes) >= candidate.quorum:
            ready = Certificate("READY", canonical(body).decode(), tuple(votes))
            verify_certificate(ready, candidate, self.config["registry"], "READY")
            self._event(identity, "incoming_readiness", ready.to_dict())
            self._update(identity, "activating")
            await self._submit_control(h, {"type": "ACTIVATE", "transition_id": transition, "ready": ready.to_dict()})
        elif time.time() * 1000 - created > self.policy.get("readiness_timeout_ms", 15000):
            # Request an ordered abort; a timer never mutates installed epoch.
            self._update(identity, "aborting")
            await self._submit_control(h, {"type": "ABORT", "transition_id": transition})
        else:
            self._event(identity, "readiness_pending", {"valid_votes": len(votes), "required": candidate.quorum})

    async def tick(self):
        cpu, wall = time.process_time(), time.perf_counter()
        try:
            await self._tick()
        finally:
            # Inclusive controller CPU contains monitoring, public evidence
            # verification and search. Never add it again to component CPU.
            with self.connection:
                self.connection.execute("INSERT INTO stage4_cycles(cpu_ms,wall_ms,created_ms) VALUES(?,?,?)",
                    (1000 * (time.process_time() - cpu), 1000 * (time.perf_counter() - wall), time.time() * 1000))

    async def _tick(self):
        from .selection import optimize
        from .policy import choose_budget, accept_switch
        cpu_start = time.process_time()
        await self.refresh()
        row = self.connection.execute("SELECT id,chain,active,search,transition_id,status,created_ms "
            "FROM stage4_decisions WHERE status IN ('planned','preparing','activating','aborting') ORDER BY id LIMIT 1").fetchone()
        if row:
            try:
                await self.resume_transition(row)
            except (OSError, ConnectionError, TimeoutError, RPCRejected, ProtocolRejected) as exc:
                self._error(row[0], str(exc))
            return
        maximum = self.policy.get("max_decisions")
        if maximum is not None:
            if type(maximum) is not int or maximum < 1:
                raise ProtocolRejected("invalid declared finite decision episode")
            if self.connection.execute("SELECT COUNT(*) FROM stage4_decisions").fetchone()[0] >= maximum:
                return
        now = time.time() * 1000
        for chain in self.chains:
            h = self.evidence.histories[chain]
            if h.machine.phase != "ACTIVE":
                continue
            if now - self.last_observation.get(chain, -1e30) < self.policy.get("decision_interval_ms", 2500):
                continue
            last = self.connection.execute("SELECT MAX(updated_ms) FROM stage4_decisions WHERE chain=? AND status='activated'", (chain,)).fetchone()[0]
            with self.connection:
                self.connection.execute("INSERT OR IGNORE INTO stage4_residence VALUES(?,?)", (h.active.digest, now))
            observed = self.connection.execute("SELECT first_observed_ms FROM stage4_residence WHERE configuration=?", (h.active.digest,)).fetchone()[0]
            waiver = h.active.epoch == 0 and self.policy.get("initial_genesis_residence_waiver", False) is True
            elapsed = 1e12 if waiver else now - max(observed, last or observed)
            policy = {**self.policy, "elapsed_since_activation_ms": elapsed,
                "residence_basis": "explicit initial genesis experiment waiver" if waiver else "persisted certified-configuration observation"}
            snapshot = await self.monitor.collect(chain)
            snapshot["active_configuration"] = h.active.to_dict()
            snapshot["active_members"] = list(h.active.members)
            snapshot["verified_sequence"] = h.sequence
            snapshot["verified_head"] = h.log_head
            self.last_observation[chain] = now
            if policy["elapsed_since_activation_ms"] < policy.get("minimum_residence_ms", 5000):
                continue
            budget = choose_budget(snapshot, policy)
            policy["requested_search_budget"] = budget
            # A zero invocation budget still pays one incumbent assessment.
            policy["budget"] = max(1, budget)
            if budget == 0:
                # Retention still has a paid, auditable incumbent assessment.
                method = "retain"
            else:
                method = self.method
            seed = int(self.policy.get("seed", 2026103104)) + 1009 * sum(len(x.to_dict()["orders"]) for x in self.evidence.histories.values())
            invocation_cpu, invocation_wall = time.process_time(), time.perf_counter()
            result = optimize(snapshot, h.active, policy, seed, method=method)
            result["invocation_cpu_ms"] = 1000 * (time.process_time() - invocation_cpu)
            result["invocation_wall_ms"] = 1000 * (time.perf_counter() - invocation_wall)
            result["certified_context"] = {"chain": chain, "configuration": h.active.digest,
                "sequence": h.sequence, "log_head": h.log_head,
                "evidence_id": self.connection.execute("SELECT COALESCE(MAX(id),0) FROM stage4_evidence").fetchone()[0]}
            acceptance = accept_switch(snapshot, h.active, result, policy)
            self.phase_costs["search_cpu_ms"] += result["cpu_ms"]
            created = time.time() * 1000
            # No engine mutation occurs between forecast and this durable
            # advisory record; actual nodes additionally check the context.
            transition = digest({"controller": digest(self.config), "chain": chain,
                "active": h.active.digest, "candidate": result["candidate"], "decision_ms": created})
            status = "planned" if acceptance["accept"] else "retained"
            with self.connection:
                cursor = self.connection.execute("INSERT INTO stage4_decisions(chain,active,snapshot,policy,search,acceptance,transition_id,status,created_ms,updated_ms,last_error) "
                    "VALUES(?,?,?,?,?,?,?,?,?,?,?)", (chain, canonical(h.active.to_dict()).decode(), canonical(snapshot).decode(),
                        canonical(policy).decode(), canonical(result).decode(), canonical(acceptance).decode(), transition, status,
                        created, created, ""))
                identity = cursor.lastrowid
            self._event(identity, "selection_paid", {"evaluations": result["evaluations"], "cpu_ms": result["cpu_ms"],
                "invocation_cpu_ms": result["invocation_cpu_ms"], "requested_budget": budget, "effective_assessment_budget": policy["budget"]})
            if acceptance["accept"]:
                await self.resume_transition((identity, chain, canonical(h.active.to_dict()).decode(),
                    canonical(result).decode(), transition, "planned", created))
                break
        self.phase_costs["controller_cpu_ms"] += 1000 * (time.process_time() - cpu_start)

    async def run(self):
        while not self.stop_event.is_set():
            try:
                await self.tick()
            except (OSError, ConnectionError, TimeoutError, RPCRejected, ProtocolRejected) as exc:
                self.errors.append(str(exc)[:512])
                self.errors = self.errors[-32:]
            await asyncio.sleep(self.policy.get("poll_seconds", .10))

    def close(self):
        self.connection.close()


async def run_controller(config_path, db_path):
    config = json.loads(Path(config_path).read_text())
    controller = AdaptiveController(config, db_path)
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, controller.stop_event.set)
    try:
        print(json.dumps({"ready": True, "role": "adaptive_controller", "private_key_count": 0}), flush=True)
        await controller.run()
    finally:
        controller.close()


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", required=True)
    parser.add_argument("--db", required=True)
    args = parser.parse_args(argv)
    asyncio.run(run_controller(args.config, args.db))


if __name__ == "__main__":
    main()
