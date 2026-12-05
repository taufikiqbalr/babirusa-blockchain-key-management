"""Bounded transient transport work for the current voting position.

The durable consensus outbox remains the audit/recovery source. This service
coalesces exact duplicate envelopes only while queued or in flight, and omits
obsolete unsent phase packets when the local finalized position/view advances.
These are best-effort packet scheduling decisions, not application or fitness
caching. No vote, checkpoint obligation, certificate or lock is deleted.
"""
from __future__ import annotations

import asyncio
from hashlib import sha256

from abobft.stage2.tcp import decode_frame, encode_frame, FrameRejected, RPCRejected, rpc_call
from abobft.stage3.runtime import ControlledTransport


def replica_position(replica):
    """Return the next voting position, including its current local view."""
    return {**replica._ctx(), "view": replica._slot()["view"]}


class CurrentPositionTransport(ControlledTransport):
    """Per-peer FIFO with exact in-flight coalescing and stale packet removal."""

    def __init__(self, *args, current_position, **kwargs):
        super().__init__(*args, **kwargs)
        self.current_position = current_position
        self._pending_identities = {}
        self._queue_positions = {}

    def _eligible(self, message, current):
        kind = message.get("kind")
        body = message.get("body", {})
        if not isinstance(body, dict):
            return False
        if kind == "ORDER_VOTE":
            position = body.get("order", {})
        elif kind == "ORDER_CERT":
            position = body.get("certificate", {}).get("body", {})
        else:
            position = body
        if not isinstance(position, dict) or position.get("chain") != current["chain"]:
            return False
        sequence = position.get("sequence")
        if type(sequence) is not int:
            return False
        # A stable ORDER certificate is first emitted after local finality.
        # Preserve that immediately previous decision (also across ACTIVATE)
        # for direct observer delivery. Older certified history uses anti-entropy.
        if kind == "ORDER_CERT" and sequence == current["sequence"] - 1:
            return True
        if any(type(position.get(field)) is not type(current[field])
               or position.get(field) != current[field]
               for field in ("chain", "epoch", "configuration", "sequence")):
            return False
        if kind in {"PREPREPARE", "PREPARE", "COMMIT", "VIEW_CHANGE", "NEW_VIEW"}:
            return type(body.get("view")) is int and body["view"] >= current["view"]
        # REQUEST has no view. A stable ORDER vote remains meaningful after
        # view changes, as in the unchanged voting core's recovery path.
        return kind in {"REQUEST", "ORDER_VOTE", "ORDER_CERT"}

    @staticmethod
    def _position_key(current):
        return tuple(current[field] for field in
                     ("chain", "epoch", "configuration", "sequence", "view"))

    def _forget(self, recipient, identity):
        self._pending_identities[recipient].discard(identity)

    def _prune_queued(self, recipient, current):
        key = self._position_key(current)
        if self._queue_positions.get(recipient) == key:
            return
        self._queue_positions[recipient] = key
        queue = self._queues[recipient]
        retained = []
        while True:
            try:
                identity, request = queue.get_nowait()
            except asyncio.QueueEmpty:
                break
            queue.task_done()
            if self._eligible(request["message"], current):
                retained.append((identity, request))
            else:
                self._forget(recipient, identity)
                self.counters["dropped_obsolete_queued"] += 1
        for item in retained:
            queue.put_nowait(item)

    def enqueue(self, recipient, message):
        if self._closing:
            self.counters["dropped_shutdown"] += 1
            return False
        if recipient not in self.addresses:
            self.counters["dropped_unknown_peer"] += 1
            return False
        if recipient in self.blocked_peers:
            self.counters["dropped_policy"] += 1
            return False
        current = self.current_position()
        if not self._eligible(message, current):
            self.counters["dropped_obsolete_enqueue"] += 1
            return False
        # Identity includes the complete signed envelope, not merely a value or
        # message kind. Changed signatures/bodies are distinct transport work.
        encoded = encode_frame({"op": "message", "message": message}, self.max_frame_bytes)
        identity = sha256(encoded).digest()
        pending = self._pending_identities.setdefault(recipient, set())
        if identity in pending:
            self.counters["coalesced_exact_messages"] += 1
            return True
        request = decode_frame(encoded, self.max_frame_bytes)
        if recipient not in self._queues:
            self._queues[recipient] = asyncio.Queue(maxsize=self.queue_limit)
            self._workers[recipient] = asyncio.create_task(self._worker(recipient))
        self._prune_queued(recipient, current)
        try:
            self._queues[recipient].put_nowait((identity, request))
        except asyncio.QueueFull:
            self.counters["dropped_queue_full"] += 1
            return False
        pending.add(identity)
        self.counters["enqueued_messages"] += 1
        self.counters["peak_pending_per_peer"] = max(
            self.counters["peak_pending_per_peer"], len(pending))
        return True

    async def _worker(self, recipient):
        queue = self._queues[recipient]
        while not self._closing:
            identity, request = await queue.get()
            try:
                for attempt in range(self.retry_attempts):
                    if not self._eligible(request["message"], self.current_position()):
                        self.counters["dropped_obsolete_worker"] += 1
                        break
                    if recipient in self.blocked_peers:
                        self.counters["dropped_policy"] += 1
                        break
                    if self.delay_seconds:
                        await asyncio.sleep(self.delay_seconds)
                    # Recheck after delay/backoff so a queue cannot spend its
                    # service budget transmitting superseded view traffic.
                    if not self._eligible(request["message"], self.current_position()):
                        self.counters["dropped_obsolete_worker"] += 1
                        break
                    if recipient in self.blocked_peers:
                        self.counters["dropped_policy"] += 1
                        break
                    try:
                        await rpc_call(self.addresses[recipient], request,
                            timeout=self.request_timeout, max_frame_bytes=self.max_frame_bytes,
                            counters=self.counters)
                        self.counters["delivered_messages"] += 1
                        break
                    except (RPCRejected, FrameRejected):
                        self.counters["rejected_messages"] += 1
                        break
                    except (OSError, ConnectionError, TimeoutError):
                        self.counters["send_failures"] += 1
                        if attempt + 1 == self.retry_attempts:
                            self.counters["dropped_retry_exhausted"] += 1
                        else:
                            self.counters["send_retries"] += 1
                            await asyncio.sleep(min(0.025 * 2 ** attempt, 0.5))
            finally:
                self._forget(recipient, identity)
                queue.task_done()

    def status(self):
        result = super().status()
        result.update({"exact_inflight_coalescing": True,
            "obsolete_phase_packet_omission": True,
            "pending_envelope_identities": sum(map(len, self._pending_identities.values())),
            "durable_outbox_deleted": False})
        return result

    async def close(self):
        await super().close()
        for recipient, queue in self._queues.items():
            while True:
                try:
                    identity, _ = queue.get_nowait()
                except asyncio.QueueEmpty:
                    break
                self._forget(recipient, identity)
                queue.task_done()
                self.counters["dropped_shutdown_queued"] += 1
