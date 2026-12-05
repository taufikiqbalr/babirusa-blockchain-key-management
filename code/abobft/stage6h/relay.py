"""Opt-in bounded export creation alongside ordinary durable debt delivery.

All certificates use the existing individual vote verifier and ordinary export
candidate checks. The durable intent queue only suppresses redundant scheduling;
it never establishes export finality or discharges source debt.
"""
from __future__ import annotations

import asyncio
import json

from abobft.common import Certificate, ProtocolRejected, canonical, verify_certificate
from abobft.continuity import checkpoint_content
from abobft.stage3.relay import RelayService


class PipelineRelayService(RelayService):
    def __init__(self, runtime, config=None, **kwargs):
        settings = (config or {}).get("stage6h", {})
        if (not isinstance(settings, dict)
                or type(settings.get("pipelined_exports", False)) is not bool):
            raise ValueError("stage6h pipelined_exports must be explicitly boolean")
        self.pipelined_exports = settings.get("pipelined_exports", False)
        self._creation_task = None
        self._closing = False
        super().__init__(runtime, config, **kwargs)

    def _queued_export(self, ledger, config):
        """Inspect current admission rows; authenticate feasible candidates anew.

        This runs under the ordinary runtime lock. Invalid/stale rows remain in
        their existing queue and cannot block a fresh candidate. A queued entry
        is only a reason to avoid another vote round, never receipt authority.
        """
        service = getattr(self.runtime, "intents", None)
        connection = getattr(service, "connection", None)
        if connection is None:
            return False
        rows = connection.execute("SELECT payload FROM stage3_intents "
            "WHERE kind='queue_export' AND status='queued' ORDER BY position").fetchall()
        head = ledger.export_head(self.parent)
        for encoded, in rows:
            try:
                intent = json.loads(encoded)
                if (not isinstance(intent, dict) or set(intent) != {"kind", "checkpoint"}
                        or intent["kind"] != "queue_export"):
                    continue
                certificate = Certificate.from_dict(intent["checkpoint"])
                body = certificate.body
                if (certificate.purpose != "CHECKPOINT" or body.get("chain") != self.chain
                        or body.get("destination_chain") != self.parent
                        or type(body.get("epoch")) is not int or body["epoch"] != config.epoch
                        or body.get("configuration") != config.digest
                        or body.get("previous_checkpoint") != head):
                    continue
                # Complete ordinary verification includes historical membership,
                # the actual source APPLY, height, payload and outgoing ancestry.
                ledger.candidate_queue_export(certificate, self.runtime.adapter.history)
                return True
            except (ProtocolRejected, KeyError, TypeError, ValueError, AttributeError):
                self.counters["queued_export_unusable_rows"] += 1
        return False

    async def _quorum_votes(self, config, body):
        """Obtain a real quorum without waiting for an unnecessary straggler."""
        tasks = [asyncio.create_task(self._checkpoint_vote(node, body),
            name=f"stage6h:checkpoint-vote:{node}") for node in config.members]
        valid = []
        try:
            for answer in asyncio.as_completed(tasks):
                vote = await answer
                if vote is not None:
                    valid.append(vote)
                    if len(valid) >= config.quorum:
                        return tuple(sorted(valid, key=lambda item: item.node))
            return tuple(sorted(valid, key=lambda item: item.node))
        finally:
            for task in tasks:
                if not task.done():
                    task.cancel()
            # Cancellation does not revoke an attestation already journalled by
            # a peer. All started coroutines are joined before this call exits.
            await asyncio.gather(*tasks, return_exceptions=True)

    async def _create_export(self):
        if not self.pipelined_exports:
            return await super()._create_export()
        runtime = self.runtime
        async with runtime.lock:
            status = runtime.replica.status()
            if (self._closing or self.paused or not status.get("active")
                    or runtime.adapter.machine.phase != "ACTIVE"):
                return
            ledger = self._ledger()
            state = ledger.snapshot()
            pending = sum(row["destination_chain"] == self.parent
                          for row in state["pending_exports"].values())
            if pending >= self.max_outstanding or not ledger.unexported_operation_ids(self.parent):
                return
            config = runtime.adapter.active
            if self._queued_export(ledger, config):
                self.counters["queued_export_rounds_avoided"] += 1
                return
            source = next(runtime.adapter.history.iter_apply_orders(
                epoch=config.epoch, newest=True, require_operations=True), None)
            body = None if source is None else checkpoint_content(runtime.adapter.history,
                Certificate.from_dict(source), self.parent, ledger.export_head(self.parent))
        if body is None:
            await runtime.submit_intent({"kind": "checkpoint_refresh"})
            self.counters["checkpoint_refresh_intents"] += 1
            return
        valid = await self._quorum_votes(config, body)
        if len(valid) < config.quorum:
            self.counters["checkpoint_quorum_unavailable"] += 1
            return
        certificate = Certificate("CHECKPOINT", canonical(body).decode(), valid)
        verify_certificate(certificate, config, runtime.adapter.registry, "CHECKPOINT")
        async with runtime.lock:
            if (self._closing or self.paused or runtime.adapter.active.digest != config.digest
                    or runtime.adapter.machine.phase != "ACTIVE"
                    or self._ledger().export_head(self.parent) != body["previous_checkpoint"]):
                self.counters["checkpoint_stale_candidates"] += 1
                return
            # Another sender may have admitted a feasible candidate while these
            # votes were in flight. Its ordinary queue/BFT processing owns it.
            if self._queued_export(self._ledger(), runtime.adapter.active):
                self.counters["queued_export_rounds_avoided"] += 1
                return
        await runtime.submit_intent({"kind": "queue_export", "checkpoint": certificate.to_dict()})
        self.counters["queue_export_intents"] += 1

    async def _creation_cycle(self):
        try:
            await self._create_export()
        except ProtocolRejected as exc:
            self._last_error = str(exc)[:512]
            self.counters["scheduling_rejections"] += 1
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            self.runtime.fatal_error = f"relay_export:{type(exc).__name__}:{exc}"
            self.runtime.stop_event.set()
            raise

    def _start_creation(self):
        supervisor = getattr(self.runtime, "_task", None)
        if callable(supervisor):
            return supervisor("relay_export", self._creation_cycle())
        task = asyncio.create_task(self._creation_cycle(), name=f"stage6h:relay-export:{self.chain}")
        # Minimal in-process fixtures may lack the deployed runtime supervisor.
        # Retrieve failures promptly; the fatal flag and stop event remain set.
        task.add_done_callback(lambda done: None if done.cancelled() else done.exception())
        return task

    async def tick(self):
        if not self.pipelined_exports:
            return await super().tick()
        if self._closing or self._tick_lock.locked() or self.parent is None or self.paused:
            return
        async with self._tick_lock:
            if self._creation_task is not None and self._creation_task.done():
                finished, self._creation_task = self._creation_task, None
                finished.result()
            if self._creation_task is None:
                self._creation_task = self._start_creation()
            # A slow checkpoint voter cannot postpone already durable debt.
            # The tick lock still permits only one delivery attempt at a time.
            await self._deliver_one()

    async def close(self):
        self._closing = True
        await super().close()
        if self._creation_task is not None:
            self._creation_task.cancel()
            await asyncio.gather(self._creation_task, return_exceptions=True)
            self._creation_task = None


PipelinedRelayService = PipelineRelayService
