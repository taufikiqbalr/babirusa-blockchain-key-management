"""Bounded asynchronous TCP framing for the stage-two research prototype.

Peers exchange one finite JSON object per TCP connection.  Ed25519 protocol
envelopes are authenticated by the replica, not by this transport.  Management
RPC is deliberately restricted to the configured interface (localhost in the
experiments); it is not an authenticated public administration service.

Byte counters measure encoded application frames handed to/read from TCP. They
exclude IP/TCP headers, retransmissions and cryptographic computation, and must
not be interpreted as physical network traffic or a performance comparison.
"""
from __future__ import annotations

import asyncio
from collections import Counter
import contextlib
import json
from typing import Any, Awaitable, Callable, Mapping


class FrameRejected(ValueError):
    """An untrusted frame failed its finite-JSON or size constraints."""


class RPCRejected(ValueError):
    """The remote runtime rejected a request; retransmission cannot repair it."""


def encode_frame(value: dict, max_frame_bytes: int) -> bytes:
    if not isinstance(value, dict):
        raise FrameRejected("RPC frames must be JSON objects")
    try:
        encoded = json.dumps(value, sort_keys=True, separators=(",", ":"),
                             allow_nan=False, ensure_ascii=True).encode() + b"\n"
    except (TypeError, ValueError, RecursionError) as exc:
        raise FrameRejected("RPC frames require finite JSON") from exc
    if len(encoded) > max_frame_bytes:
        raise FrameRejected("frame exceeds configured byte limit")
    return encoded


def decode_frame(raw: bytes, max_frame_bytes: int) -> dict:
    if not raw or not raw.endswith(b"\n") or len(raw) > max_frame_bytes:
        raise FrameRejected("incomplete or oversized frame")
    def reject_constant(value):
        raise FrameRejected("non-finite JSON number")
    try:
        value = json.loads(raw, parse_constant=reject_constant)
    except (ValueError, UnicodeError, RecursionError) as exc:
        raise FrameRejected("malformed finite JSON frame") from exc
    if not isinstance(value, dict):
        raise FrameRejected("RPC frames must be JSON objects")
    return value


def address(value: Any) -> tuple[str, int]:
    if isinstance(value, Mapping):
        host, port = value.get("host"), value.get("port")
    elif isinstance(value, (list, tuple)) and len(value) == 2:
        host, port = value
    else:
        raise ValueError("address requires host and port")
    if not isinstance(host, str) or not host or type(port) is not int or not 0 <= port <= 65535:
        raise ValueError("invalid TCP address")
    return host, port


async def _close(writer: asyncio.StreamWriter) -> None:
    writer.close()
    # Cancellation must reach the caller.  Suppressing it here can revive a
    # cancelled worker/service loop and make its shutdown gather wait forever.
    with contextlib.suppress(OSError, ConnectionError):
        await writer.wait_closed()


async def rpc_call(endpoint, request: dict, *, timeout: float = 2.0,
                   max_frame_bytes: int = 4 * 1024 * 1024,
                   counters: Counter | None = None) -> Any:
    """Perform one RPC; only transport failures are suitable for retry."""
    payload = encode_frame(request, max_frame_bytes)
    host, port = address(endpoint)
    async with asyncio.timeout(timeout):
        reader, writer = await asyncio.open_connection(host, port, limit=max_frame_bytes)
        try:
            writer.write(payload)
            if counters is not None:
                counters["tx_bytes"] += len(payload)
                counters["tx_frames"] += 1
            await writer.drain()
            try:
                raw = await reader.readuntil(b"\n")
            except asyncio.IncompleteReadError as exc:
                if counters is not None:
                    counters["rx_bytes"] += len(exc.partial)
                raise ConnectionError("remote closed before complete response") from exc
            except asyncio.LimitOverrunError as exc:
                raise FrameRejected("remote response exceeds byte limit") from exc
            if counters is not None:
                counters["rx_bytes"] += len(raw)
                counters["rx_frames"] += 1
            response = decode_frame(raw, max_frame_bytes)
            if response.get("ok") is not True:
                raise RPCRejected(str(response.get("error", "remote rejection")))
            return response.get("result")
        finally:
            await _close(writer)


class AsyncPeerTransport:
    """A bounded FIFO per destination with bounded reconnect attempts.

    Enqueue is nonblocking; exhaustion is reported to the runtime.  Delivery is
    best effort: exceeding the retry count records a drop.  Consensus recovery
    must tolerate these omissions; this layer never fabricates acknowledgments.
    """
    def __init__(self, node_id: str, addresses: Mapping,
                 handler: Callable[[dict], Awaitable[Any]], *,
                 max_frame_bytes: int = 4 * 1024 * 1024,
                 queue_limit: int = 4096, request_timeout: float = 2.0,
                 retry_attempts: int = 4, max_connections: int = 128):
        if (not isinstance(node_id, str) or node_id not in addresses
                or type(max_frame_bytes) is not int or max_frame_bytes < 128
                or type(queue_limit) is not int or queue_limit < 1
                or type(retry_attempts) is not int or retry_attempts < 1
                or not 0 < request_timeout <= 60
                or type(max_connections) is not int or max_connections < 1):
            raise ValueError("invalid transport limits or node identity")
        self.node_id = node_id
        self.addresses = {node: address(endpoint) for node, endpoint in addresses.items()}
        self.handler = handler
        self.max_frame_bytes = max_frame_bytes
        self.queue_limit = queue_limit
        self.request_timeout = request_timeout
        self.retry_attempts = retry_attempts
        self.counters: Counter = Counter()
        self._queues: dict[str, asyncio.Queue] = {}
        self._workers: dict[str, asyncio.Task] = {}
        self._connections: set[asyncio.Task] = set()
        self._max_connections = max_connections
        self._connection_slots = asyncio.Semaphore(max_connections)
        self._server: asyncio.AbstractServer | None = None
        self._closing = False

    @property
    def endpoint(self) -> tuple[str, int]:
        if self._server is None or not self._server.sockets:
            return self.addresses[self.node_id]
        host, port, *_ = self._server.sockets[0].getsockname()
        return host, port

    async def start(self) -> None:
        if self._server is not None:
            raise RuntimeError("transport already started")
        host, port = self.addresses[self.node_id]
        self._server = await asyncio.start_server(self._accept, host, port,
            limit=self.max_frame_bytes, backlog=128)

    async def _accept(self, reader: asyncio.StreamReader,
                      writer: asyncio.StreamWriter) -> None:
        if len(self._connections) >= self._max_connections:
            self.counters["dropped_connection_limit"] += 1
            await _close(writer)
            return
        task = asyncio.current_task()
        if task is not None:
            self._connections.add(task)
        try:
            async with self._connection_slots:
                async with asyncio.timeout(self.request_timeout):
                    try:
                        raw = await reader.readuntil(b"\n")
                        self.counters["rx_bytes"] += len(raw)
                        self.counters["rx_frames"] += 1
                        request = decode_frame(raw, self.max_frame_bytes)
                        result = await self.handler(request)
                        response = {"ok": True, "result": result}
                    except asyncio.IncompleteReadError as exc:
                        self.counters["rx_bytes"] += len(exc.partial)
                        self.counters["rejected_frames"] += 1
                        response = {"ok": False, "error": "incomplete request frame"}
                    except asyncio.LimitOverrunError:
                        self.counters["rejected_frames"] += 1
                        response = {"ok": False, "error": "request exceeds byte limit"}
                    except (FrameRejected, ValueError, KeyError, TypeError) as exc:
                        self.counters["rejected_frames"] += 1
                        response = {"ok": False, "error": str(exc)[:512]}
                    try:
                        payload = encode_frame(response, self.max_frame_bytes)
                    except FrameRejected:
                        self.counters["oversized_responses"] += 1
                        payload = encode_frame({"ok": False,
                            "error": "response exceeds configured byte limit"}, self.max_frame_bytes)
                    writer.write(payload)
                    self.counters["tx_bytes"] += len(payload)
                    self.counters["tx_frames"] += 1
                    await writer.drain()
        except (TimeoutError, ConnectionError, OSError):
            self.counters["connection_errors"] += 1
        finally:
            await _close(writer)
            if task is not None:
                self._connections.discard(task)

    def send_many(self, messages) -> None:
        for recipient, message in messages:
            self.enqueue(recipient, message)

    def enqueue(self, recipient: str, message: dict) -> bool:
        if self._closing:
            self.counters["dropped_shutdown"] += 1
            return False
        if recipient not in self.addresses:
            self.counters["dropped_unknown_peer"] += 1
            return False
        # Validate and freeze a JSON copy before mutable caller-owned data leaves.
        request = decode_frame(encode_frame({"op": "message", "message": message},
                                           self.max_frame_bytes), self.max_frame_bytes)
        if recipient not in self._queues:
            self._queues[recipient] = asyncio.Queue(maxsize=self.queue_limit)
            self._workers[recipient] = asyncio.create_task(self._worker(recipient))
        try:
            self._queues[recipient].put_nowait(request)
        except asyncio.QueueFull:
            self.counters["dropped_queue_full"] += 1
            return False
        self.counters["enqueued_messages"] += 1
        return True

    async def _worker(self, recipient: str) -> None:
        queue = self._queues[recipient]
        while True:
            request = await queue.get()
            try:
                for attempt in range(self.retry_attempts):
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
                queue.task_done()

    async def drain(self, timeout: float = 5.0) -> None:
        async with asyncio.timeout(timeout):
            await asyncio.gather(*(queue.join() for queue in self._queues.values()))

    def status(self) -> dict:
        return {"counters": dict(self.counters),
                "queued_messages": sum(q.qsize() for q in self._queues.values()),
                "queue_limit_per_peer": self.queue_limit,
                "max_frame_bytes": self.max_frame_bytes}

    async def close(self) -> None:
        self._closing = True
        if self._server is not None:
            self._server.close()
            await self._server.wait_closed()
        for task in (*self._workers.values(), *self._connections):
            task.cancel()
        await asyncio.gather(*self._workers.values(), *self._connections,
                             return_exceptions=True)
        self._workers.clear()
        self._connections.clear()
