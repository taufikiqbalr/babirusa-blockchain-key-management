"""Independent TCP process for the Basic HotStuff kernel.

The local management port is an experimental trusted interface. Peer envelopes
are cryptographically authenticated. Network policy injects only omissions and
send delay; it never edits a QC, replica vote or committed outcome.
"""
from __future__ import annotations

import argparse
import asyncio
from collections import Counter
import contextlib
import json
from pathlib import Path
import signal
import time

from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

from ..common import ProtocolRejected
from ..stage2.tcp import AsyncPeerTransport
from .hotstuff import BasicHotStuff


class HotStuffRuntime:
    def __init__(self, config, node, key, db_path):
        self.config, self.node = config, node
        self.kernel = BasicHotStuff(node, key, config["configuration"], config["registry"], db_path=db_path)
        self.stopping = asyncio.Event()
        self.blocked, self.delay_seconds = set(), 0.0
        self.counters = Counter()
        self.phase_counts = Counter()
        self.transport = AsyncPeerTransport(node, config["addresses"], self.handle,
            max_frame_bytes=8*1024*1024, queue_limit=128, request_timeout=.35,
            retry_attempts=1, max_connections=64)
        self.base_timeout = float(config.get("base_timeout_seconds", .6))
        self.timeout_cap = float(config.get("timeout_cap_seconds", 3.0))
        self.retry_seconds = float(config.get("retry_seconds", .15))
        if not 0 < self.base_timeout <= self.timeout_cap <= 60 or not .01 <= self.retry_seconds <= 10:
            raise ValueError("invalid HotStuff timing controls")
        self.entered_at = time.monotonic()
        self.seen_view = self.kernel.view
        self.last_retry = 0.0
        self.observed_commits = []

    def send(self, messages):
        for recipient, envelope in messages:
            if recipient != self.node and recipient in self.blocked:
                self.counters["injected_outbound_omissions"] += 1
                continue
            self.phase_counts[envelope["kind"]] += 1
            self.transport.enqueue(recipient, envelope)

    async def handle(self, request):
        op = request.get("op")
        if op == "message":
            envelope = request.get("message")
            sender = envelope.get("sender") if isinstance(envelope, dict) else None
            if sender in self.blocked:
                self.counters["injected_inbound_omissions"] += 1
                return dict(omitted=True)
            if self.delay_seconds: await asyncio.sleep(self.delay_seconds)
            started_cpu = time.process_time_ns()
            old_count = len(self.kernel.state["committed_commands"])
            try:
                self.send(self.kernel.receive(envelope))
            except ProtocolRejected:
                self.counters["rejected_protocol_messages"] += 1
                raise
            finally:
                self.counters["kernel_cpu_ns"] += time.process_time_ns()-started_cpu
            for command in self.kernel.state["committed_commands"][old_count:]:
                self.observed_commits.append(dict(command_id=command["command_id"],
                    committed_observed_ms=time.time()*1000, view=self.kernel.view))
            self._observe_view()
            return dict(accepted=True)
        if op == "submit":
            started_cpu = time.process_time_ns()
            self.send(self.kernel.submit(request["command"]))
            self.counters["kernel_cpu_ns"] += time.process_time_ns()-started_cpu
            return dict(admitted=True, command_id=request["command"]["command_id"])
        if op == "status":
            return dict(**self.kernel.status(), transport=self.transport.status(),
                runtime_counters=dict(self.counters), phase_send_counts=dict(self.phase_counts),
                commit_observations=list(self.observed_commits), pid=__import__("os").getpid(),
                process_cpu_ns=time.process_time_ns(),
                timing=dict(base_timeout_seconds=self.base_timeout, timeout_cap_seconds=self.timeout_cap,
                    retry_seconds=self.retry_seconds, liveness_conditional_on_cap=True))
        if op == "history": return self.kernel.history()
        if op == "network_policy":
            blocked = request.get("blocked", [])
            delay = request.get("delay_seconds", 0.)
            if (not isinstance(blocked, list) or not set(blocked) <= set(self.config["addresses"])
                    or type(delay) not in (int, float) or not 0 <= delay <= 5):
                raise ProtocolRejected("invalid experimental network policy")
            self.blocked, self.delay_seconds = set(blocked), float(delay)
            return dict(blocked=sorted(self.blocked), delay_seconds=self.delay_seconds)
        if op == "stop": self.stopping.set(); return dict(stopping=True)
        raise ProtocolRejected("unknown HotStuff management operation")

    def _observe_view(self):
        if self.kernel.view != self.seen_view:
            self.seen_view = self.kernel.view
            self.entered_at = time.monotonic()

    async def run(self):
        await self.transport.start()
        self.send(self.kernel.resend())
        try:
            while not self.stopping.is_set():
                self._observe_view()
                now = time.monotonic()
                interval = min(self.timeout_cap,
                    self.base_timeout*2**min(self.kernel.state["failure_streak"], 20))
                if now-self.entered_at >= interval:
                    self.counters["timeouts"] += 1
                    self.send(self.kernel.timeout())
                    self._observe_view()
                if now-self.last_retry >= self.retry_seconds:
                    self.send(self.kernel.resend())
                    self.last_retry = now
                try: await asyncio.wait_for(self.stopping.wait(), timeout=.025)
                except TimeoutError: pass
        finally:
            await self.transport.close()
            self.kernel.close()


async def main_async(args):
    config = json.loads(Path(args.config).read_text())
    key = Ed25519PrivateKey.from_private_bytes(bytes.fromhex(Path(args.private_key).read_text().strip()))
    runtime = HotStuffRuntime(config, args.node_id, key, args.db)
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        with contextlib.suppress(NotImplementedError): loop.add_signal_handler(sig, runtime.stopping.set)
    print(json.dumps(dict(ready=True, role="basic_hotstuff_replica", node=args.node_id)), flush=True)
    await runtime.run()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--config", required=True)
    parser.add_argument("--node-id", required=True)
    parser.add_argument("--private-key", required=True)
    parser.add_argument("--db", required=True)
    asyncio.run(main_async(parser.parse_args()))


if __name__ == "__main__": main()
