"""Autonomous recovery around the unchanged stage-two voting engine.

Timeouts grow to a declared finite cap.  This is useful recovery engineering,
not a proof of liveness under an arbitrary unknown synchrony bound. Repeated
requests and preparation state do not restart the progress timer. Only an
advanced finalized position/configuration or a higher view does so.

The management network-policy RPC is a localhost experimental fault control,
not an authenticated production administration interface. Signed consensus and
certificate verification remain the authority for accepted state.
"""
from __future__ import annotations

import asyncio
from collections import Counter
import hashlib
import json
import math
import time

from abobft.common import ProtocolRejected
from abobft.stage2.node import NodeRuntime
from abobft.stage2.tcp import (AsyncPeerTransport, FrameRejected, RPCRejected,
                              encode_frame, rpc_call)


class ControlledTransport(AsyncPeerTransport):
    """Finite, per-peer delivery without concurrent duplicate retry floods.

    The pending identity set exists only while an envelope is queued or in
    flight. It is transport bookkeeping, not an application, proof, or fitness
    cache: a completed/failed attempt never prevents a fresh durable retry.
    """

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.blocked_peers: set[str] = set()
        self.delay_seconds = 0.0
        self.delivery_position = None
        self._pending_envelopes: dict[str, set[bytes]] = {}

    def _identity(self, message):
        # Use the same complete finite frame as the actual transport. Neither
        # kind, signature, nor a view number alone identifies an envelope.
        return hashlib.sha256(encode_frame({"op": "message", "message": message},
                                           self.max_frame_bytes)).digest()

    def _superseded(self, message):
        """Omit only own transient votes obsolete at our durable position.

        REQUEST and ORDER proof traffic is never pruned, nor is unknown,
        foreign, or future-position traffic. Receivers still authenticate every
        delivered envelope with the unchanged voting handlers.
        """
        if (self.delivery_position is None or not isinstance(message, dict)
                or message.get("sender") != self.node_id
                or message.get("kind") not in {
                    "PREPREPARE", "PREPARE", "COMMIT", "VIEW_CHANGE", "NEW_VIEW"}):
            return False
        body = message.get("body")
        if not isinstance(body, dict):
            return False
        configuration, sequence, view = self.delivery_position()
        if (body.get("configuration") != configuration
                or type(body.get("sequence")) is not int
                or type(body.get("view")) is not int):
            return False
        return (body["sequence"] < sequence
                or body["sequence"] == sequence and body["view"] < view)

    def enqueue(self, recipient, message):
        if self._closing or recipient not in self.addresses:
            return super().enqueue(recipient, message)
        if recipient in self.blocked_peers:
            self.counters["dropped_policy"] += 1
            return False
        if self._superseded(message):
            self.counters["dropped_superseded"] += 1
            return False
        identity = self._identity(message)
        pending = self._pending_envelopes.setdefault(recipient, set())
        if identity in pending:
            self.counters["coalesced_pending_messages"] += 1
            return True
        # super.enqueue freezes a JSON copy, checks peer/shutdown/queue bounds,
        # and creates its ordinary independent FIFO worker for this peer.
        if not super().enqueue(recipient, message):
            return False
        pending.add(identity)
        self.counters["max_pending_per_peer"] = max(
            self.counters["max_pending_per_peer"], len(pending))
        return True

    async def _worker(self, recipient):
        queue = self._queues[recipient]
        while not self._closing:
            request = await queue.get()
            identity = self._identity(request["message"])
            try:
                for attempt in range(self.retry_attempts):
                    if recipient in self.blocked_peers:
                        self.counters["dropped_policy"] += 1
                        break
                    if self._superseded(request["message"]):
                        self.counters["dropped_superseded"] += 1
                        break
                    if self.delay_seconds:
                        await asyncio.sleep(self.delay_seconds)
                    if recipient in self.blocked_peers:
                        self.counters["dropped_policy"] += 1
                        break
                    if self._superseded(request["message"]):
                        self.counters["dropped_superseded"] += 1
                        break
                    try:
                        await rpc_call(self.addresses[recipient], request,
                            timeout=self.request_timeout,
                            max_frame_bytes=self.max_frame_bytes,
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
                self._pending_envelopes[recipient].discard(identity)
                queue.task_done()

    def status(self):
        return {**super().status(),
                "pending_envelopes": sum(map(len, self._pending_envelopes.values())),
                "pending_limit_per_peer": self.queue_limit + 1,
                "coalescing_scope": "queued and in-flight complete envelopes only"}

    async def close(self):
        await super().close()
        # Queued envelopes were not delivered. Durable recovery owns retries
        # after shutdown; no transient identity survives restart.
        self._pending_envelopes.clear()


def _setting(settings, name, default):
    return settings.get(name, default) if isinstance(settings, dict) else getattr(settings, name, default)


class Stage3Runtime(NodeRuntime):
    """Current-position retransmission, bounded timeout growth and anti-entropy.

    The evidence book is injected by the application integration. Its public
    interface is supplied through ``evidence_records`` and ``install_evidence``;
    these methods may be overridden by an application runtime. The independent
    relay service is attached before ``start`` and owns its own durable retry
    ledger. All voting and proof changes use ``lock``; no network wait holds it.
    """

    def __init__(self, node_id, private_key, replica, adapter, addresses, *,
                 timeout_seconds=0.5, transport_options=None, proof_journal=None,
                 stage3_settings=None, evidence_book=None, global_addresses=None,
                 relay=None, intent_handler=None):
        super().__init__(node_id, private_key, replica, adapter, addresses,
            timeout_seconds=timeout_seconds, transport_options=transport_options,
            proof_journal=proof_journal)
        self.transport = ControlledTransport(node_id, addresses, self.dispatch,
                                             **(transport_options or {}))
        self.transport.delivery_position = lambda: (
            self.adapter.active.digest, self.adapter.sequence + 1,
            self.replica._slot()["view"])
        settings = stage3_settings or {}
        self.max_timeout_seconds = _setting(settings, "max_timeout_seconds", max(2.0, timeout_seconds))
        self.retry_interval = _setting(settings, "retry_interval_seconds", 0.15)
        self.catchup_interval = _setting(settings, "catchup_interval_seconds", 0.25)
        self.max_resends_per_cycle = _setting(settings, "max_resends_per_cycle", 64)
        if (type(self.max_resends_per_cycle) is not int or not 1 <= self.max_resends_per_cycle <= 4096
                or any(isinstance(v, bool) or not isinstance(v, (int, float))
                       or not math.isfinite(v) or v <= 0
                       for v in (self.max_timeout_seconds, self.retry_interval, self.catchup_interval))
                or not timeout_seconds <= self.max_timeout_seconds <= 60):
            raise ValueError("invalid stage-three recovery limits")
        self.global_addresses = dict(global_addresses or addresses)
        self.evidence_book = evidence_book
        self.relay = relay
        self.intent_handler = intent_handler
        self.intents = None
        self.background_errors: list[str] = []
        self.recovery_counters: Counter = Counter()
        self.last_rejected_evidence = None
        self._background_tasks: dict[str, asyncio.Task] = {}
        self._observed_view = None
        self._retry_cursor = 0
        self._retry_peer_cursors: dict[str, int] = {}
        self._retry_peer_cursor = 0
        self._retry_position = None
        self._peer_cursor = 0
        self._started = False
        # These indexes select only the unfinished position; the complete
        # historical outbox is retained for audit, not retransmitted each tick.
        connection = self.replica.store.connection
        connection.execute("CREATE INDEX IF NOT EXISTS stage3_outbound_position ON outbound "
            "(json_extract(message,'$.body.configuration'),json_extract(message,'$.body.sequence'),id)")
        connection.execute("CREATE INDEX IF NOT EXISTS stage3_outbound_order_position ON outbound "
            "(json_extract(message,'$.body.order.configuration'),json_extract(message,'$.body.order.sequence'),id)")
        connection.commit()

    def effective_timeout(self, view=None):
        if view is None:
            view = self.replica.status()["view"]
        # Avoid exponent overflow from adversarially large authenticated views.
        exponent = min(max(int(view), 0), 32)
        return min(self.max_timeout_seconds, self.timeout_seconds * 2 ** exponent)

    def _observe_progress(self):
        state = self.replica.status()
        position = (state["configuration"], state["sequence"])
        view = state["view"]
        if position != self._progress or view != self._observed_view:
            self._progress, self._observed_view = position, view
            self._deadline = time.monotonic() + self.effective_timeout(view)
        return state

    def _task(self, name, coroutine):
        async def supervised():
            try:
                await coroutine
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                detail = f"{name}:{type(exc).__name__}:{exc}"
                self.background_errors.append(detail)
                self.fatal_error = detail
                self.stop_event.set()
        task = asyncio.create_task(supervised(), name=f"stage3:{self.node_id}:{name}")
        self._background_tasks[name] = task
        return task

    async def start(self):
        if self._started:
            raise RuntimeError("runtime already started")
        self._started = True
        await self.transport.start()
        self._observe_progress()
        # Unlike stage two, startup never floods peers with the historical
        # outbox. Recurrent current-position replay and certificates recover it.
        self._timer_task = self._task("timer", self._timer())
        self._task("retransmit", self._retransmit_loop())
        self._task("anti_entropy", self._anti_entropy_loop())
        self._task("intents", self._intent_loop())
        if self.relay is not None:
            await self.relay.start()

    async def _timer(self):
        while not self.stop_event.is_set():
            await asyncio.sleep(min(self.timeout_seconds / 5, 0.05))
            async with self.lock:
                state = self._observe_progress()
                if (state.get("active") and state.get("pending")
                        and time.monotonic() >= self._deadline):
                    self.transport.send_many(self._core_call(self.replica.timeout))
                    self.timeout_count += 1
                    after = self._observe_progress()
                    self._deadline = time.monotonic() + self.effective_timeout(after["view"])

    def current_retransmissions(self):
        """Read at most one durable envelope per peer with rotating cursors.

        This never constructs a fresh vote or re-signs received traffic. REQUEST
        does not contain a view; ORDER_VOTE survives view changes because its
        durable committed value cannot be discarded by a later view. Independent
        peer and envelope cursors prevent REQUEST from winning every replay
        cycle. A view advance changes eligibility without restarting either
        sweep; only a new configuration or sequence resets the cursors.
        Immediate newly generated protocol output is not throttled.
        """
        state = self.replica.status()
        position = (state["configuration"], state["sequence"] + 1)
        if position != self._retry_position:
            self._retry_position, self._retry_cursor = position, 0
            self._retry_peer_cursors.clear()
            self._retry_peer_cursor = 0
        if not state.get("pending"):
            return []
        configuration, sequence = position
        view = state["view"]
        query = """SELECT MIN(id),recipient,message FROM outbound WHERE id>? AND recipient=? AND
          json_extract(message,'$.sender')=? AND
          ((json_extract(message,'$.body.configuration')=? AND
            json_extract(message,'$.body.sequence')=? AND
            (json_extract(message,'$.kind')='REQUEST' OR
             json_extract(message,'$.body.view')=?)) OR
           (json_extract(message,'$.kind')='ORDER_VOTE' AND
            json_extract(message,'$.body.order.configuration')=? AND
            json_extract(message,'$.body.order.sequence')=?))
          GROUP BY recipient,message ORDER BY MIN(id) LIMIT 1"""
        peers = tuple(sorted(peer for peer in self.transport.addresses if peer != self.node_id))
        selected = []
        # Both queries and admitted output have a finite per-cycle quota. A
        # missing peer row consumes a visit, so empty peers cannot cause an
        # unbounded scan. A wrapped peer gets its first row on its next visit.
        for _ in range(min(len(peers), self.max_resends_per_cycle)):
            recipient = peers[self._retry_peer_cursor % len(peers)]
            self._retry_peer_cursor += 1
            cursor = self._retry_peer_cursors.get(recipient, 0)
            row = self.replica.store.connection.execute(query,
                (cursor, recipient, self.node_id, configuration, sequence, view,
                 configuration, sequence)).fetchone()
            if row is None:
                self._retry_peer_cursors[recipient] = 0
                continue
            identity, recipient, message = row
            self._retry_peer_cursors[recipient] = identity
            self._retry_cursor = identity
            selected.append((recipient, json.loads(message)))
        self.recovery_counters["replay_peer_visits"] += min(len(peers), self.max_resends_per_cycle)
        return selected

    async def _retransmit_loop(self):
        while not self.stop_event.is_set():
            async with self.lock:
                messages = self._core_call(self.current_retransmissions)
                self.transport.send_many(messages)
                self.recovery_counters["retransmit_cycles"] += 1
                self.recovery_counters["retransmitted_current_messages"] += len(messages)
            await asyncio.sleep(self.retry_interval)

    async def call_peer(self, peer, request):
        if peer not in self.global_addresses:
            raise ProtocolRejected("unknown global peer")
        if peer in self.transport.blocked_peers:
            self.recovery_counters["blocked_peer_calls"] += 1
            raise ConnectionError("peer omitted by research network policy")
        if self.transport.delay_seconds:
            await asyncio.sleep(self.transport.delay_seconds)
        if peer in self.transport.blocked_peers:
            self.recovery_counters["blocked_peer_calls"] += 1
            raise ConnectionError("peer omitted by research network policy")
        return await rpc_call(self.global_addresses[peer], {"source": self.node_id, **request},
            timeout=self.transport.request_timeout,
            max_frame_bytes=self.transport.max_frame_bytes,
            counters=self.transport.counters)

    def evidence_records(self):
        if self.evidence_book is None:
            return self.replica.history()
        return self.evidence_book.export()

    async def install_evidence(self, records):
        async with self.lock:
            if self.evidence_book is None:
                outbound = self._core_call(self.replica.sync_certificates, records)
            else:
                outbound = self._core_call(self.evidence_book.install, records)
            self.transport.send_many(outbound or [])
            self._observe_progress()
            self.recovery_counters["evidence_imports"] += 1

    async def submit_intent(self, intent):
        if self.intents is not None:
            return await self.intents.submit(intent)
        if self.intent_handler is None:
            raise ProtocolRejected("logical request handling is not configured")
        # Application intent handlers own their lock/durability discipline; they
        # may need a network wait and therefore cannot inherit a held lock here.
        return await self.intent_handler(intent)

    async def _intent_loop(self):
        while not self.stop_event.is_set():
            if self.intents is not None:
                await self.intents.tick()
            await asyncio.sleep(self.retry_interval)

    async def import_peer_evidence(self, peer):
        async with self.lock:
            after = self.evidence_book.get_cursor(peer) if self.evidence_book is not None else 0
        payload = await self.call_peer(peer, {"op": "evidence", "after": after, "limit": 16})
        if (not isinstance(payload, dict) or set(payload) != {"records", "cursor", "total"}
                or not isinstance(payload["records"], list)
                or len(payload["records"]) > 16
                or type(payload["cursor"]) is not int or type(payload["total"]) is not int
                or not after <= payload["cursor"] <= payload["total"]
                or payload["cursor"] - after != len(payload["records"])):
            raise ProtocolRejected("invalid paginated public evidence response")
        await self.install_evidence(payload["records"])
        if self.evidence_book is not None:
            async with self.lock:
                self._core_call(self.evidence_book.set_cursor, peer, payload["cursor"])
        return payload

    async def _anti_entropy_loop(self):
        peers = tuple(sorted(peer for peer in self.global_addresses if peer != self.node_id))
        while not self.stop_event.is_set():
            if peers:
                peer = peers[self._peer_cursor % len(peers)]
                self._peer_cursor += 1
                try:
                    await self.import_peer_evidence(peer)
                except (OSError, ConnectionError, TimeoutError):
                    self.recovery_counters["anti_entropy_unavailable"] += 1
                except (ProtocolRejected, RPCRejected, FrameRejected) as exc:
                    self.recovery_counters["anti_entropy_rejected"] += 1
                    self.last_rejected_evidence = str(exc)
                else:
                    self.recovery_counters["anti_entropy_successes"] += 1
            await asyncio.sleep(self.catchup_interval)

    async def dispatch(self, request):
        operation = request.get("op")
        if self.fatal_error is not None:
            raise ProtocolRejected("node stopped after background or durable-storage failure")
        if operation == "network_policy":
            blocked = request.get("blocked", [])
            delay = request.get("delay_seconds", 0.0)
            if (not isinstance(blocked, list) or any(not isinstance(p, str) for p in blocked)
                    or not set(blocked) <= set(self.global_addresses)
                    or isinstance(delay, bool) or not isinstance(delay, (int, float))
                    or not math.isfinite(delay) or not 0 <= delay <= 5):
                raise ProtocolRejected("invalid research network policy")
            self.transport.blocked_peers = set(blocked)
            self.transport.delay_seconds = float(delay)
            return {"blocked": sorted(self.transport.blocked_peers), "delay_seconds": delay,
                    "scope": "localhost research control; unauthenticated"}
        if operation == "message":
            sender = request.get("message", {}).get("sender")
            if sender in self.transport.blocked_peers:
                self.transport.counters["rejected_policy"] += 1
                raise ProtocolRejected("sender omitted by research network policy")
        elif request.get("source") in self.transport.blocked_peers:
            self.transport.counters["rejected_policy"] += 1
            raise ProtocolRejected("source omitted by research network policy")
        if operation == "evidence":
            after, limit = request.get("after", 0), request.get("limit", 16)
            if type(after) is not int or after < 0 or type(limit) is not int or not 1 <= limit <= 64:
                raise ProtocolRejected("invalid public evidence page bounds")
            async with self.lock:
                records = self.evidence_records()
                if after > len(records):
                    raise ProtocolRejected("evidence cursor exceeds this peer's history")
                page = records[after:after + limit]
                return {"records": page, "cursor": after + len(page), "total": len(records)}
        if operation == "ledger":
            async with self.lock:
                return self.adapter.machine.application_state
        if operation == "install_evidence":
            await self.install_evidence(request["records"])
            return {"installed": True, "sequence": self.adapter.sequence}
        if operation in {"relay_checkpoint", "relay_status", "relay_policy"}:
            if self.relay is None:
                raise ProtocolRejected("autonomous relay is not configured")
            return await self.relay.dispatch(request)
        if operation in {"intent", "key_update"}:
            if self.intents is not None:
                return await self.intents.dispatch(request)
            return await self.submit_intent(request["intent"])
        result = await super().dispatch(request)
        if operation == "status":
            result["runtime"].update({
                "stage": 3, "effective_timeout_seconds": self.effective_timeout(),
                "timeout_cap_seconds": self.max_timeout_seconds,
                "background_errors": list(self.background_errors),
                "background_tasks": {name: ("done" if task.done() else "running")
                                     for name, task in self._background_tasks.items()},
                "recovery": dict(self.recovery_counters),
                "retained_storage": {
                    "outbound_rows": self.replica.store.connection.execute(
                        "SELECT COUNT(*) FROM outbound").fetchone()[0],
                    "own_order_certificates": len(self.replica.state["history"]),
                    "voting_slots": len(self.replica.state["slots"]),
                    "historical_outbox_retransmission": False,
                    "garbage_collection_implemented": False,
                    "max_current_resends_per_cycle": self.max_resends_per_cycle,
                    "max_current_resends_per_peer_per_cycle": 1,
                },
                "last_rejected_evidence": self.last_rejected_evidence,
                "research_network_policy": {"blocked": sorted(self.transport.blocked_peers),
                    "delay_seconds": self.transport.delay_seconds},
            })
        return result

    async def close(self):
        self.stop_event.set()
        if self.relay is not None:
            await self.relay.close()
        for task in self._background_tasks.values():
            task.cancel()
        await asyncio.gather(*self._background_tasks.values(), return_exceptions=True)
        self._background_tasks.clear()
        # Avoid the base closing the already joined timer twice.
        self._timer_task = None
        await super().close()
