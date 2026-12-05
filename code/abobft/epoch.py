"""Certified epoch changes over an already agreed, authenticated BFT log.

This module is a deterministic replicated-state-machine prototype.  It does
not implement network consensus: uniqueness of an ORDER decision at a given
log position is an explicit assumption supplied by the underlying BFT log.
The optimizer is outside this safety kernel and can only propose PREPAREs.
Application external validity is a separate obligation: by default APPLY
accepts any finite JSON object.  Production-specific key-state/checkpoint
invariants require a deterministic application_validator; JSON alone cannot
establish checkpoint continuity or valid key-management operations.
"""

from __future__ import annotations

import json
from typing import Any, Callable, Mapping

from .common import (
    Certificate,
    Configuration,
    ProtocolRejected,
    digest,
    validate_registry,
    verify_certificate,
)


def _copy_json(value: Any) -> Any:
    """Copy only JSON values; never retain application-owned mutable objects."""
    try:
        return json.loads(json.dumps(value, sort_keys=True, allow_nan=False))
    except (TypeError, ValueError) as exc:
        raise ProtocolRejected("value must be finite JSON") from exc


def _exact_keys(value: Any, expected: set[str], label: str) -> dict:
    if not isinstance(value, dict) or set(value) != expected:
        raise ProtocolRejected(f"invalid {label} fields")
    return value


def _identifier(value: Any, label: str) -> str:
    if not isinstance(value, str) or not value or len(value) > 256:
        raise ProtocolRejected(f"invalid {label}")
    return value


class EpochMachine:
    """Authenticate and execute application, prepare, activate and abort orders.

    An old-configuration ORDER containing ACTIVATE is the sole activation
    authority.  READY is evidence that the candidate configuration possesses
    the exact frozen state; READY alone is never a decision.  PREPARE freezes
    application execution until an ordered ACTIVATE or ordered ABORT.  There
    is deliberately no local timeout rollback.

    Liveness of that ordered recovery remains an assumption about the old
    configuration's BFT service.  This prototype does not claim to recover
    when that service permanently loses its required quorum.
    """

    def __init__(
        self,
        genesis: Configuration,
        registry: Mapping,
        application_state: dict | None = None,
        application_validator: Callable[[dict, dict], object] | None = None,
    ) -> None:
        if genesis.epoch != 0 or genesis.previous:
            raise ProtocolRejected("genesis must be epoch zero without a predecessor")
        owned_registry = validate_registry(registry)
        if not set(genesis.members) <= set(owned_registry):
            raise ProtocolRejected("genesis contains an unadmitted identity")
        if application_validator is not None and not callable(application_validator):
            raise ProtocolRejected("application validator must be callable")
        state = {} if application_state is None else _copy_json(application_state)
        if not isinstance(state, dict):
            raise ProtocolRejected("application state must be a JSON object")
        self._genesis = genesis
        self._registry = owned_registry
        self._application_validator = application_validator
        self._initial_application_state = _copy_json(state)
        self._active = genesis
        self._sequence = 0
        self._log_head = digest({"genesis": genesis.digest})
        self._phase = "ACTIVE"
        self._application_height = 0
        self._application_state = state
        self._pending: dict | None = None
        self._history: dict[str, dict] = {}
        self._orders: list[dict] = []

    @property
    def active(self) -> Configuration:
        return self._active

    @property
    def sequence(self) -> int:
        return self._sequence

    @property
    def log_head(self) -> str:
        return self._log_head

    @property
    def phase(self) -> str:
        return self._phase

    @property
    def application_height(self) -> int:
        return self._application_height

    @property
    def application_state(self) -> dict:
        return _copy_json(self._application_state)

    @property
    def pending_transition(self) -> dict | None:
        return _copy_json(self._pending)

    @property
    def transition_history(self) -> dict:
        return _copy_json(self._history)

    def order_content(self, command: dict) -> dict:
        """Return the exact next ORDER body for the current configuration."""
        if not isinstance(command, dict):
            raise ProtocolRejected("command must be a JSON object")
        return {
            "chain": self.active.chain,
            "epoch": self.active.epoch,
            "configuration": self.active.digest,
            "sequence": self.sequence + 1,
            "previous": self.log_head,
            "command": _copy_json(command),
        }

    def snapshot(self) -> dict:
        """Return the pending frozen snapshot or a current application snapshot."""
        if self._pending is not None:
            return _copy_json(self._pending["snapshot"])
        return {
            "chain": self.active.chain,
            "configuration": self.active.to_dict(),
            "application_height": self.application_height,
            "application_state": self.application_state,
            "sequence": self.sequence,
            "previous": self.log_head,
        }

    def ready_content(self) -> dict:
        """Return the exact candidate-configuration READY certificate body."""
        if self._pending is None:
            raise ProtocolRejected("no prepared transition")
        candidate = Configuration.from_dict(self._pending["candidate"])
        return {
            "chain": candidate.chain,
            "epoch": candidate.epoch,
            "configuration": candidate.digest,
            "transition_id": self._pending["transition_id"],
            "previous_configuration": self.active.digest,
            "prepare": self._pending["prepare"],
            "snapshot": self._pending["snapshot_digest"],
        }

    def apply_order(self, certificate: Certificate) -> dict:
        """Verify and apply one order atomically; reject stale or invalid input.

        Every validation happens before the first mutation.  This matters for
        replay and for a validator checking a proposed command before voting.
        """
        verify_certificate(certificate, self.active, self._registry, purpose="ORDER")
        body = _exact_keys(
            certificate.body,
            {"chain", "epoch", "configuration", "sequence", "previous", "command"},
            "ORDER",
        )
        if (
            body["chain"] != self.active.chain
            or body["epoch"] != self.active.epoch
            or body["configuration"] != self.active.digest
        ):
            raise ProtocolRejected("ORDER configuration context does not match")
        if type(body["sequence"]) is not int or body["sequence"] != self.sequence + 1:
            raise ProtocolRejected("ORDER sequence is not the next position")
        if body["previous"] != self.log_head:
            raise ProtocolRejected("ORDER predecessor does not match")
        command = body["command"]
        if not isinstance(command, dict):
            raise ProtocolRejected("ORDER command must be an object")
        operation = command.get("type")
        if not isinstance(operation, str):
            raise ProtocolRejected("command type must be a string")
        new_state = None
        candidate = None
        transition_id = None

        if operation == "APPLY":
            _exact_keys(command, {"type", "state"}, "APPLY")
            if self.phase != "ACTIVE":
                raise ProtocolRejected("application execution is frozen during preparation")
            new_state = _copy_json(command["state"])
            if not isinstance(new_state, dict):
                raise ProtocolRejected("application state must be a JSON object")
            if self._application_validator is not None:
                # A validator receives copies, so it cannot rewrite either the
                # existing state or the proposed signed command by aliasing.
                result = self._application_validator(
                    self.application_state, _copy_json(new_state)
                )
                if result is False:
                    raise ProtocolRejected("application state transition was rejected")
        elif operation == "PREPARE":
            _exact_keys(command, {"type", "candidate", "transition_id"}, "PREPARE")
            if self.phase != "ACTIVE":
                raise ProtocolRejected("a transition is already prepared")
            transition_id = _identifier(command["transition_id"], "transition identifier")
            if transition_id in self._history:
                raise ProtocolRejected("transition identifier has already been finalized")
            candidate = Configuration.from_dict(command["candidate"])
            if not set(candidate.members) <= set(self._registry):
                raise ProtocolRejected("candidate contains an unadmitted identity")
            if (
                candidate.chain != self.active.chain
                or candidate.epoch != self.active.epoch + 1
                or candidate.previous != self.active.digest
            ):
                raise ProtocolRejected("candidate does not extend the active configuration")
            if len(candidate.members) != len(self.active.members):
                raise ProtocolRejected("prototype requires unchanged security size")
            if candidate.fault_bound != self.active.fault_bound:
                raise ProtocolRejected("prototype requires unchanged fault bound")
        elif operation in {"ACTIVATE", "ABORT"}:
            expected = {"type", "transition_id"}
            if operation == "ACTIVATE":
                expected.add("ready")
            _exact_keys(command, expected, operation)
            transition_id = _identifier(command["transition_id"], "transition identifier")
            if self.phase != "PREPARING" or self._pending is None:
                raise ProtocolRejected("no prepared transition to finalize")
            if transition_id != self._pending["transition_id"]:
                raise ProtocolRejected("transition identifier does not match preparation")
            if operation == "ACTIVATE":
                candidate = Configuration.from_dict(self._pending["candidate"])
                ready = Certificate.from_dict(command["ready"])
                verify_certificate(ready, candidate, self._registry, purpose="READY")
                if ready.body != self.ready_content():
                    raise ProtocolRejected("READY does not attest the exact prepared snapshot")
        else:
            raise ProtocolRejected("unknown ORDER command")

        # No mutation above this line.  The common cryptographic objects must
        # already have validated their own serialization and configuration.
        order_dict = _copy_json(certificate.to_dict())
        order_digest = certificate.digest
        sequence = body["sequence"]
        if operation == "APPLY":
            self._application_state = new_state
            self._application_height += 1
        elif operation == "PREPARE":
            snapshot = {
                "chain": self.active.chain,
                "configuration": self.active.to_dict(),
                "application_height": self.application_height,
                "application_state": self.application_state,
                "sequence": sequence,
                "previous": self.log_head,
            }
            self._pending = {
                "transition_id": transition_id,
                "candidate": candidate.to_dict(),
                "prepare": order_digest,
                "snapshot": snapshot,
                "snapshot_digest": digest(snapshot),
            }
            self._phase = "PREPARING"
        elif operation in {"ACTIVATE", "ABORT"}:
            final = {
                "status": "ACTIVATED" if operation == "ACTIVATE" else "ABORTED",
                "prepare": self._pending["prepare"],
                "snapshot": self._pending["snapshot_digest"],
                "decision": order_digest,
                "sequence": sequence,
                "application_height": self.application_height,
                "previous_configuration": self.active.digest,
                "candidate": self._pending["candidate"],
            }
            if operation == "ACTIVATE":
                self._active = candidate
            self._history[transition_id] = final
            self._pending = None
            self._phase = "ACTIVE"
        self._sequence = sequence
        self._log_head = order_digest
        self._orders.append(order_dict)
        return {
            "type": operation,
            "sequence": self.sequence,
            "application_height": self.application_height,
            "configuration": self.active.digest,
            "phase": self.phase,
            "transition_id": transition_id,
        }

    def export_state(self) -> dict:
        """Export an auditable history, not an unauthenticated state shortcut."""
        return {
            "schema": 1,
            "genesis": self._genesis.to_dict(),
            "initial_application_state": _copy_json(self._initial_application_state),
            "orders": _copy_json(self._orders),
        }

    @classmethod
    def from_state(
        cls,
        value: dict,
        registry: Mapping,
        *,
        application_validator: Callable[[dict, dict], object] | None = None,
        expected_genesis: Configuration | None = None,
        expected_initial_state: dict | None = None,
        expected_log_head: str | None = None,
    ) -> "EpochMachine":
        """Restore by rechecking every QC against an externally trusted genesis.

        Callers importing data from another participant must supply their own
        expected_genesis and, if nonempty, expected_initial_state.  A history
        cannot authenticate its own trust root.  Supply expected_log_head from
        durable local storage to reject truncation/rollback of a valid prefix.
        Reuse the same application_validator as live execution; a JSON history
        does not serialize or authenticate its application validity policy.
        """
        _exact_keys(
            value,
            {"schema", "genesis", "initial_application_state", "orders"},
            "epoch history",
        )
        if type(value["schema"]) is not int or value["schema"] != 1:
            raise ProtocolRejected("unsupported epoch history schema")
        genesis = Configuration.from_dict(value["genesis"])
        if expected_genesis is not None and genesis.digest != expected_genesis.digest:
            raise ProtocolRejected("history genesis does not match trusted genesis")
        initial = _copy_json(value["initial_application_state"])
        if expected_initial_state is not None and initial != expected_initial_state:
            raise ProtocolRejected("history initial state does not match trusted state")
        if not isinstance(value["orders"], list):
            raise ProtocolRejected("history orders must be a list")
        machine = cls(genesis, registry, initial, application_validator)
        for serialized in value["orders"]:
            machine.apply_order(Certificate.from_dict(serialized))
        if expected_log_head is not None and machine.log_head != expected_log_head:
            raise ProtocolRejected("history head does not match durable log head")
        return machine
