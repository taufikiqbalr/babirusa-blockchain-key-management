"""Read-only snapshots of existing durable queues and relay bookkeeping.

The caller holds the ordinary runtime lock. These unsigned observations are
diagnostics only: queue admission, retry counts and an RPC reply do not establish
key finality, receipt finality, or checkpoint visibility. No snapshot is retained
between requests and no signature-verification result is reused.
"""
from __future__ import annotations

from collections import Counter
import time


SCHEMA = "stage6f/upstream-diagnostics/v1"


def snapshot(runtime):
    """Read actual services without submitting, rebasing or resolving an intent."""
    intent_service = runtime.intents
    if intent_service is None:
        intents = None
    else:
        rows = intent_service.connection.execute(
            "SELECT kind,status,COUNT(*) FROM stage3_intents "
            "GROUP BY kind,status ORDER BY kind,status").fetchall()
        queued = Counter({kind: 0 for kind in sorted(intent_service.KINDS)})
        states = Counter()
        for kind, status, count in rows:
            states[status] += count
            if status == "queued":
                queued[kind] += count
        intents = dict(
            counts_by_kind_and_status=[dict(kind=kind, status=status, count=count)
                                       for kind, status, count in rows],
            counts_by_status=dict(sorted(states.items())),
            queued_by_kind=dict(sorted(queued.items())),
            queued_total=sum(queued.values()),
            queued_control=queued["control"], queued_key_updates=queued["key_update"],
            queued_checkpoint_work=sum(queued[kind] for kind in (
                "queue_export", "accept_checkpoint", "parent_receipt", "checkpoint_refresh")),
            counters=dict(intent_service.counters),
            admission_limit=intent_service.limit,
            key_batch_max_operations=intent_service.key_batch_max_operations,
        )
    status = runtime.replica.status()
    return dict(schema=SCHEMA, collected_ms=time.time() * 1000,
        node=runtime.node_id, chain=runtime.adapter.active.chain,
        mechanisms=dict(arm_idle_pending_timeout=runtime.arm_idle_pending_timeout,
                        active_voting_only=runtime.replica.active_voting_only),
        routing_counters=dict(runtime.replica.routing_counters),
        consensus={key: status[key] for key in (
            "configuration", "epoch", "sequence", "view", "leader", "pending", "active")},
        intents=intents,
        relay=None if runtime.relay is None else runtime.relay.snapshot(),
        scope="unsigned read-only service diagnostics; declared observer collects after its cutoff; no finality or visibility inference")
