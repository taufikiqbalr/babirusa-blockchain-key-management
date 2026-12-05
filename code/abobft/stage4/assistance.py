"""Recover a current-position commit proof without weakening the voting core.

An observer can receive a complete signed commit certificate while voters move
to another view before assembling that certificate themselves. The stage-three
retransmitter deliberately resends only current-view PREPARE/COMMIT messages.
This additive recovery service exposes existing public commit evidence and lets
an active voter verify it and sign its own stable ORDER vote. It never rewinds a
view, invents a quorum, changes membership, or replaces a durable ORDER lock.

This engineering recovery rule is enabled for every stage-four selector. It is
not an optimizer contribution or a general partial-synchrony liveness proof.
"""
from __future__ import annotations

import asyncio
from collections import Counter
from copy import deepcopy

from abobft.common import ProtocolRejected
from abobft.stage2.tcp import FrameRejected, RPCRejected


class CommitAssistance:
    """Pull one configured chain peer per tick; verify under the voting lock."""

    def __init__(self, runtime):
        self.runtime = runtime
        self.counters = Counter()
        self.last_rejection = None
        self._cursor = 0
        self._task = None

    def snapshot(self):
        return {"enabled": True, "counters": dict(self.counters),
                "last_rejection": self.last_rejection,
                "scope": "verified current-position commit proof recovery"}

    async def dispatch(self, request):
        if request.get("op") != "commit_evidence":
            raise ProtocolRejected("unknown commit assistance operation")
        runtime = self.runtime
        if runtime.fatal_error is not None:
            raise ProtocolRejected("node stopped after background or durable-storage failure")
        source = request.get("source")
        if source is not None and (not isinstance(source, str)
                                   or source not in runtime.replica.participants):
            raise ProtocolRejected("commit evidence peer is outside this chain")
        if source in runtime.transport.blocked_peers:
            raise ProtocolRejected("source omitted by research network policy")
        if set(request) - {"op", "source", "chain", "epoch", "configuration", "sequence"}:
            raise ProtocolRejected("invalid commit evidence request fields")
        async with runtime.lock:
            position = runtime.replica._ctx()
            if any(type(request.get(k)) is not type(v) or request.get(k) != v
                   for k, v in position.items()):
                raise ProtocolRejected("commit evidence request does not match current position")
            # Reading evidence neither signs nor allocates a voting slot.
            qc = runtime.replica.state["slots"].get(
                runtime.replica._slot_key(), {}).get("commit_qc")
            self.counters["public_reads"] += 1
            return {"position": dict(position), "commit_qc": deepcopy(qc)}

    def install(self, qc):
        """Install actual evidence while the caller owns ``runtime.lock``.

        This mirrors the core's existing ORDER_VOTE recovery path: the same
        signature, configuration, sequence, leader and application checks apply.
        Only a local active voter may contribute a new stable signature.
        """
        replica = self.runtime.replica
        checked = replica._verify_commit(qc)
        if replica.node_id not in replica.adapter.active.members:
            raise ProtocolRejected("inactive observer cannot emit an assisted ORDER vote")
        before = deepcopy(replica.state)
        before_out = list(replica._out)
        try:
            replica._emit_order(checked["value"], deepcopy(qc))
        except ProtocolRejected:
            replica.state = before
            replica._out = before_out
            raise
        # State and outbound are committed atomically before network delivery.
        # SQL/OSError exceptions propagate to the runtime's fatal supervision.
        outbound = replica._finish()
        if outbound:
            self.counters["own_vote_emissions"] += 1
        self.counters["verified_commit_proofs"] += 1
        return outbound

    async def tick(self):
        runtime = self.runtime
        async with runtime.lock:
            if runtime.node_id not in runtime.adapter.active.members:
                return
            position = runtime.replica._ctx()
            # Only same-chain admitted transport peers are queried. Incoming
            # observers are useful evidence carriers but gain no voting power.
            peers = tuple(peer for peer in runtime.replica.participants
                          if peer != runtime.node_id and peer in runtime.global_addresses)
            if not peers:
                return
            peer = peers[self._cursor % len(peers)]
            self._cursor += 1
        self.counters["peer_queries"] += 1
        try:
            payload = await runtime.call_peer(peer, {"op": "commit_evidence", **position})
            if (not isinstance(payload, dict) or set(payload) != {"position", "commit_qc"}
                    or payload["position"] != position):
                raise ProtocolRejected("invalid public commit evidence response")
            qc = payload["commit_qc"]
            if qc is None:
                self.counters["empty_responses"] += 1
                return
            async with runtime.lock:
                # Position may advance while the RPC is in flight. Verification
                # independently rejects stale/future evidence; no view rewind.
                outbound = runtime._core_call(self.install, qc)
                runtime.transport.send_many(outbound)
                runtime._observe_progress()
        except (OSError, ConnectionError, TimeoutError):
            # Durable-storage failures set fatal_error in _core_call and are
            # re-raised rather than misclassified as mere peer unavailability.
            if runtime.fatal_error:
                raise
            self.counters["unavailable_peers"] += 1
        except (ProtocolRejected, RPCRejected, FrameRejected) as exc:
            self.counters["rejected_proofs"] += 1
            self.last_rejection = str(exc)

    async def _loop(self):
        while not self.runtime.stop_event.is_set():
            await self.tick()
            await asyncio.sleep(self.runtime.catchup_interval)

    async def start(self):
        if self._task is not None:
            raise RuntimeError("commit assistance already started")
        self._task = self.runtime._task("commit_assistance", self._loop())

    async def close(self):
        if self._task is not None:
            self._task.cancel()
            await asyncio.gather(self._task, return_exceptions=True)
            self._task = None
