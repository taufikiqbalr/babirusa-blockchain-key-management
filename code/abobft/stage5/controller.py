"""Matched controller with an explicit drain-admission reference policy.

Both arms use the SAME Stage 4 PBFT-inspired voting, signatures, durable retry,
commit assistance and transport. This treatment changes only whether observed
outgoing checkpoint debt blocks PREPARE. It is a control-policy contrast, not
an implementation or reproduction of another published BFT protocol.
"""
from __future__ import annotations

import argparse
import asyncio
import json
from pathlib import Path
import signal
import time

from abobft.common import ProtocolRejected, canonical, digest
from abobft.continuity import ContinuityLedger
from abobft.stage2.tcp import RPCRejected
from abobft.stage4.controller import AdaptiveController


class Stage5Controller(AdaptiveController):
    def __init__(self, config, db_path, **kwargs):
        super().__init__(config, db_path, **kwargs)
        self.reference_policy = config.get("stage5", {}).get("reference_policy", "continuity")
        if self.reference_policy not in {"continuity", "drain_before_prepare"}:
            raise ProtocolRejected("unknown Stage 5 transition admission policy")
        self.connection.execute("CREATE TABLE IF NOT EXISTS stage5_admission_events "
            "(id INTEGER PRIMARY KEY,chain TEXT,sequence INTEGER,policy TEXT,allowed INTEGER,debt TEXT,created_ms REAL)")
        self.connection.execute("CREATE TABLE IF NOT EXISTS stage5_scheduler "
            "(singleton INTEGER PRIMARY KEY CHECK(singleton=1),next_chain INTEGER NOT NULL)")
        self.connection.execute("INSERT OR IGNORE INTO stage5_scheduler VALUES(1,0)")
        self.connection.execute("CREATE UNIQUE INDEX IF NOT EXISTS stage5_one_pending_per_chain "
            "ON stage4_decisions(chain) WHERE status IN ('planned','preparing','activating','aborting')")
        self.connection.commit()

    async def _tick(self):
        """Fair chain scheduling around the unchanged Stage 4 decision rules.

        Decision arithmetic below is explicitly copied from the frozen
        ``stage4.controller.AdaptiveController._tick``. The Stage 5 changes are
        restricted to scheduling: one unresolved transition per chain, a
        persistent rotating chain start, and a global insertion-count ceiling.
        A blocked local drain cannot suppress service of another tier. Both
        transition policies and all four selectors receive this same scheduler.
        """
        cpu_start = time.process_time()
        try:
            await self.refresh()
            maximum = self.policy.get("max_decisions")
            if maximum is not None and (type(maximum) is not int or maximum < 1):
                raise ProtocolRejected("invalid declared finite decision episode")
            start = self.connection.execute("SELECT next_chain FROM stage5_scheduler WHERE singleton=1").fetchone()[0]
            if type(start) is not int or not 0 <= start < len(self.chains):
                raise ProtocolRejected("invalid persistent chain scheduling position")
            chains = self.chains[start:]+self.chains[:start]
            with self.connection:
                self.connection.execute("UPDATE stage5_scheduler SET next_chain=? WHERE singleton=1",
                    ((start+1) % len(self.chains),))
            now = time.time()*1000
            for chain in chains:
                row = self.connection.execute("SELECT id,chain,active,search,transition_id,status,created_ms "
                    "FROM stage4_decisions WHERE chain=? AND status IN ('planned','preparing','activating','aborting') "
                    "ORDER BY id LIMIT 1", (chain,)).fetchone()
                try:
                    if row is not None:
                        await self.resume_transition(row)
                        # Even a just-resolved transition needs another
                        # certified refresh before deciding again on this chain.
                        continue
                    if maximum is not None and self.connection.execute(
                            "SELECT COUNT(*) FROM stage4_decisions").fetchone()[0] >= maximum:
                        continue
                    await self._decide_chain(chain, now)
                except (OSError, ConnectionError, TimeoutError, RPCRejected, ProtocolRejected) as exc:
                    if row is not None:
                        self._error(row[0], str(exc))
                    else:
                        self.errors.append(str(exc)[:512])
                        self.errors = self.errors[-32:]
        finally:
            self.phase_costs["controller_cpu_ms"] += 1000*(time.process_time()-cpu_start)

    async def _decide_chain(self, chain, now):
        """Frozen Stage 4 selection, accounting, seed and acceptance semantics."""
        from abobft.stage4.selection import optimize
        from abobft.stage4.policy import choose_budget, accept_switch

        h = self.evidence.histories[chain]
        if h.machine.phase != "ACTIVE":
            return
        if now-self.last_observation.get(chain, -1e30) < self.policy.get("decision_interval_ms", 2500):
            return
        last = self.connection.execute("SELECT MAX(updated_ms) FROM stage4_decisions WHERE chain=? AND status='activated'", (chain,)).fetchone()[0]
        with self.connection:
            self.connection.execute("INSERT OR IGNORE INTO stage4_residence VALUES(?,?)", (h.active.digest, now))
        observed = self.connection.execute("SELECT first_observed_ms FROM stage4_residence WHERE configuration=?", (h.active.digest,)).fetchone()[0]
        waiver = h.active.epoch == 0 and self.policy.get("initial_genesis_residence_waiver", False) is True
        elapsed = 1e12 if waiver else now-max(observed, last or observed)
        policy = {**self.policy, "elapsed_since_activation_ms": elapsed,
            "residence_basis": "explicit initial genesis experiment waiver" if waiver else "persisted certified-configuration observation"}
        snapshot = await self.monitor.collect(chain)
        snapshot["active_configuration"] = h.active.to_dict()
        snapshot["active_members"] = list(h.active.members)
        snapshot["verified_sequence"] = h.sequence
        snapshot["verified_head"] = h.log_head
        self.last_observation[chain] = now
        if policy["elapsed_since_activation_ms"] < policy.get("minimum_residence_ms", 5000):
            return
        budget = choose_budget(snapshot, policy)
        policy["requested_search_budget"] = budget
        policy["budget"] = max(1, budget)
        method = "retain" if budget == 0 else self.method
        seed = int(self.policy.get("seed", 2026103104))+1009*sum(
            len(x.to_dict()["orders"]) for x in self.evidence.histories.values())
        invocation_cpu, invocation_wall = time.process_time(), time.perf_counter()
        result = optimize(snapshot, h.active, policy, seed, method=method)
        result["invocation_cpu_ms"] = 1000*(time.process_time()-invocation_cpu)
        result["invocation_wall_ms"] = 1000*(time.perf_counter()-invocation_wall)
        result["certified_context"] = {"chain": chain, "configuration": h.active.digest,
            "sequence": h.sequence, "log_head": h.log_head,
            "evidence_id": self.connection.execute("SELECT COALESCE(MAX(id),0) FROM stage4_evidence").fetchone()[0]}
        acceptance = accept_switch(snapshot, h.active, result, policy)
        self.phase_costs["search_cpu_ms"] += result["cpu_ms"]
        created = time.time()*1000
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
            "invocation_cpu_ms": result["invocation_cpu_ms"], "requested_budget": budget,
            "effective_assessment_budget": policy["budget"]})
        if acceptance["accept"]:
            try:
                await self.resume_transition((identity, chain, canonical(h.active.to_dict()).decode(),
                    canonical(result).decode(), transition, "planned", created))
            except (OSError, ConnectionError, TimeoutError, RPCRejected, ProtocolRejected) as exc:
                self._error(identity, str(exc))

    async def _submit_control(self, history, command):
        if command.get("type") == "PREPARE":
            parent = self.config["parents"].get(history.active.chain)
            ledger = ContinuityLedger(history.active.chain, history.machine.application_state)
            debt = [] if parent is None else ledger.unacknowledged_operation_ids(parent)
            allowed = self.reference_policy == "continuity" or not debt
            with self.connection:
                self.connection.execute("INSERT INTO stage5_admission_events(chain,sequence,policy,allowed,debt,created_ms) VALUES(?,?,?,?,?,?)",
                    (history.active.chain, history.sequence, self.reference_policy, int(allowed),
                     canonical(debt).decode(), time.time() * 1000))
            if not allowed:
                raise ProtocolRejected("drain reference awaits observed outgoing checkpoint receipts before PREPARE")
        return await super()._submit_control(history, command)


async def run(config_path, db_path):
    controller = Stage5Controller(json.loads(Path(config_path).read_text()), db_path)
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, controller.stop_event.set)
    try:
        print(json.dumps({"ready": True, "role": "stage5_matched_controller", "private_key_count": 0}), flush=True)
        await controller.run()
    finally:
        controller.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", required=True)
    parser.add_argument("--db", required=True)
    args = parser.parse_args()
    asyncio.run(run(args.config, args.db))


if __name__ == "__main__":
    main()
