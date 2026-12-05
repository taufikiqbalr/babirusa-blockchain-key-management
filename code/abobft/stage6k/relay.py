"""Opt-in causal scheduling of already-authoritative outgoing checkpoint debt.

This changes only which due durable obligation is attempted next. It never
coalesces or deletes an authoritative checkpoint, acknowledges an RPC response,
changes a voting quorum, or creates a new application transition. The disabled
branch delegates to the exact existing relay. Unfinalized candidate coalescing
is deliberately outside this class until coordinated with the intent scheduler.
"""
from __future__ import annotations

from abobft.common import Certificate, ProtocolRejected
from abobft.stage6h.relay import PipelineRelayService


class AncestryRelayService(PipelineRelayService):
    def __init__(self, runtime, config=None, **kwargs):
        settings = (config or {}).get("stage6k", {})
        if (not isinstance(settings, dict)
                or type(settings.get("ancestry_first_debt", False)) is not bool):
            raise ValueError("stage6k ancestry_first_debt must be explicitly boolean")
        self._ancestry_first_debt = settings.get("ancestry_first_debt", False)
        super().__init__(runtime, config, **kwargs)

    @property
    def ancestry_first_debt(self):
        return self._ancestry_first_debt

    def _record_retries(self, pending):
        if not self.ancestry_first_debt:
            return super()._record_retries(pending)
        # Fresh admissions join the back of the retry rotation. A perpetual
        # stream of turn=0 descendants must not starve older receipt recovery.
        # These rows schedule debt only; deleting them never acknowledges it.
        with self.connection:
            known = {identity for identity, in self.connection.execute(
                "SELECT checkpoint FROM stage3_relay_retry")}
            turn = self.connection.execute(
                "SELECT COALESCE(MAX(turn),0) FROM stage3_relay_retry").fetchone()[0]
            for identity in sorted(set(pending) - known):
                turn += 1
                self.connection.execute("INSERT INTO stage3_relay_retry "
                    "(checkpoint,attempts,next_retry,last_error,turn) VALUES(?,0,0,'',?)",
                    (identity, turn))
                self.counters["ancestry_retry_rows_reconstructed"] += 1
            for identity in known - set(pending):
                self.connection.execute("DELETE FROM stage3_relay_retry WHERE checkpoint=?", (identity,))

    def _predecessor_ready(self, state, identity, parent_state):
        """Read current certified source/parent states under runtime.lock.

        A source receipt is itself a previously ordered proof of exact parent
        acceptance. Otherwise the predecessor must appear as the exact same
        checkpoint in the already verified parent's anchor map. A CHECKPOINT
        QC, retry row, queued receipt intent or transport acknowledgement alone
        cannot satisfy this scheduling prerequisite.
        """
        pending = state["pending_exports"]
        try:
            current = Certificate.from_dict(pending[identity]["checkpoint"])
            body = current.body
            if (current.purpose != "CHECKPOINT" or current.digest != identity
                    or body["chain"] != self.chain or body["destination_chain"] != self.parent
                    or pending[identity]["destination_chain"] != self.parent):
                return False, "unusable"
            previous = body["previous_checkpoint"]
            if previous == "":
                return True, "root"
            if not isinstance(previous, str):
                return False, "unusable"
            # Retain the authoritative predecessor, even when a later checkpoint
            # already covers every original. Nothing here removes old debt.
            if previous in state["receipts"]:
                receipt = state["receipts"][previous]
                if receipt.get("parent_chain") != self.parent:
                    return False, "unusable"
                predecessor = Certificate.from_dict(receipt["checkpoint"])
                proof = "source_receipt"
            elif previous in pending:
                predecessor = Certificate.from_dict(pending[previous]["checkpoint"])
                proof = "parent_anchor"
            else:
                return False, "missing_predecessor"
            if (predecessor.purpose != "CHECKPOINT" or predecessor.digest != previous
                    or predecessor.body["chain"] != self.chain
                    or predecessor.body["destination_chain"] != self.parent):
                return False, "unusable"
            if proof == "source_receipt":
                return True, proof
            if not isinstance(parent_state, dict) or not isinstance(parent_state.get("anchors"), dict):
                return False, "parent_unavailable"
            raw = parent_state["anchors"].get(previous)
            if raw is None:
                return False, "parent_predecessor_unaccepted"
            accepted = Certificate.from_dict(raw)
            if (accepted.purpose != "CHECKPOINT" or accepted.digest != previous
                    or accepted.body != predecessor.body):
                return False, "unusable"
            return True, proof
        except (ProtocolRejected, KeyError, TypeError, ValueError, AttributeError):
            # These are scheduling hints only. Unknown state cannot authorize
            # skipping an ancestor; ordinary verification still runs on send.
            return False, "unusable"

    def _due_debt_rows(self, state):
        """Keep legacy retry rotation among causally ready due obligations.

        Descendants receive no negative acknowledgement or extra backoff while
        waiting. Their original retry rows survive, so they become immediately
        eligible when a fresh certified parent anchor/source receipt appears. New
        rows join behind existing turns to prevent fresh-work starvation.
        An unavailable due ancestor continues ordinary rotating-peer retries;
        a new descendant with turn=0 cannot repeatedly preempt that ancestor.
        """
        if not self.ancestry_first_debt:
            return super()._due_debt_rows(state)
        pending = state["pending_exports"]
        history = self.runtime.adapter.proofs.get(self.parent)
        parent_state = None if history is None else history.machine.application_state
        ready = []
        rows = self.connection.execute("SELECT checkpoint,attempts FROM stage3_relay_retry "
            "WHERE next_retry<=? ORDER BY turn,checkpoint", (self.clock(),)).fetchall()
        for identity, attempts in rows:
            if identity not in pending or pending[identity]["destination_chain"] != self.parent:
                continue
            self.counters["ancestry_due_rows"] += 1
            usable, reason = self._predecessor_ready(state, identity, parent_state)
            self.counters["ancestry_" + reason] += 1
            if usable:
                ready.append((identity, attempts))
            else:
                self.counters["ancestry_wait_rows"] += 1
        return ready

