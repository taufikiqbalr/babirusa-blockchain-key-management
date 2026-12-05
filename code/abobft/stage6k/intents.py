"""Compose available ordinary requests without acknowledging unfinalized work."""
import json

from abobft.common import ProtocolRejected
from abobft.continuity import ContinuityLedger
from abobft.stage6h.intents import PipelineIntentService
from .batches import BATCH_FIELD, MAX_BATCH_STEPS, candidate_batch


class BatchIntentService(PipelineIntentService):
    COMPOSABLE = frozenset({"key_update", "queue_export", "accept_checkpoint", "parent_receipt"})

    def __init__(self, runtime, config=None, **kwargs):
        values = (config or {}).get("stage6k", {})
        if not isinstance(values, dict) or type(values.get("batch_intents", False)) is not bool:
            raise ProtocolRejected("stage6k batch_intents must be explicitly boolean")
        cap = values.get("batch_max_steps", 4)
        if type(cap) is not int or not 2 <= cap <= MAX_BATCH_STEPS:
            raise ProtocolRejected("batch_max_steps must be an integer in [2, 8]")
        self.batch_intents = values.get("batch_intents", False)
        self.batch_max_steps = cap
        super().__init__(runtime, config, **kwargs)

    def _prepare_candidate_prefix(self, rows, index, intent, command):
        first, ordinary = super()._prepare_candidate_prefix(rows, index, intent, command)
        if not self.batch_intents or first["kind"] not in self.COMPOSABLE:
            return first, ordinary
        adapter = self.runtime.adapter
        # The base tick already holds the ordinary runtime lock, verifies that
        # no position is pending, and defers application while PREPARING.
        ledger = ContinuityLedger(adapter.active.chain, adapter.machine.application_state)
        selected, result = [first], ordinary
        for _, encoded in rows[index + 1:]:
            if len(selected) >= self.batch_max_steps:
                break
            try:
                following = json.loads(encoded)
                if following.get("kind") not in self.COMPOSABLE:
                    # Reconfiguration controls and explicit refresh requests
                    # remain ordinary scheduling boundaries.
                    break
                if following["kind"] == "key_update":
                    prior_keys = [row for row in selected if row["kind"] == "key_update"]
                    if prior_keys and (sum(len(row["operations"]) for row in prior_keys)
                            + len(following["operations"]) > self.key_batch_max_operations):
                        # The existing cap limits combining key request rows,
                        # even when an administrative primitive is also present.
                        # One already-admitted multi-operation API keeps its
                        # original contract, as in the ordinary prefix builder.
                        self.counters["batch_key_cap_deferrals"] += 1
                        continue
                self.counters["batch_candidate_trials"] += 1
                state = candidate_batch(ledger, selected + [following], adapter.proofs, adapter.parents)
            except (ProtocolRejected, KeyError, TypeError, ValueError, IndexError, AttributeError):
                # Leave incompatible, idempotent or unavailable requests in
                # their existing queue. This cannot finalize or remove debt.
                self.counters["batch_candidate_rejections"] += 1
                continue
            selected.append(following)
            result = {"type": "APPLY", "state": state}
        if len(selected) > 1:
            self.counters["batch_selected_commands"] += 1
            self.counters["batch_selected_steps"] += len(result["state"][BATCH_FIELD]["steps"])
        # The original first intent remains the ordinary logical forward.
        # Active nonleaders also broadcast the full compiled command through
        # the unchanged signed REQUEST path. Other originals stay queued until
        # their effects appear in a certified ledger, including after replay.
        return first, result
