"""Finite model/implementation cross-check under an assumed agreed BFT log.

This is bounded executable testing, not formal verification or a distributed
BFT proof.  It explores two fixed epoch-1 candidates, arbitrary transitions
between the ten listed actions, and signed concrete histories up to a stated
depth.  Every outgoing action is checked at each reached state below the
bound; deduplication includes the concrete history and saved READY QCs, not
merely an abstract projection.  Message delivery, Byzantine signing strategy,
network agreement and additional configurations/epochs are outside the model.
"""

from __future__ import annotations

from collections import Counter, deque
from copy import deepcopy
from dataclasses import dataclass, replace

from .common import (
    Certificate,
    Configuration,
    ProtocolRejected,
    canonical,
    digest,
    fixture_certificate,
    fixture_keys,
    public_registry,
    verify_certificate,
)
from .epoch import EpochMachine


ACTIONS = (
    "prepare_A", "prepare_B", "ready_A", "ready_B", "activate_A", "activate_B",
    "abort_A", "abort_B", "timeout", "app",
)


@dataclass(frozen=True)
class _Abstract:
    """Protocol rules independent of EpochMachine/certificate parsing."""

    active_epoch: int = 0
    active_label: str = "genesis"
    phase: str = "ACTIVE"
    pending: str | None = None
    outcomes: tuple[tuple[str, str], ...] = ()
    application_height: int = 0
    sequence: int = 0
    saved_readies: tuple[str, ...] = ()


def _predict(state: _Abstract, action: str) -> tuple[bool, _Abstract, str]:
    """Specify allowed transitions without consulting concrete implementation."""
    if action == "timeout":
        return False, state, "timeout_without_authority"
    if action == "app":
        if state.phase != "ACTIVE":
            return False, state, "application_during_prepare"
        return True, replace(state, sequence=state.sequence + 1,
                             application_height=state.application_height + 1), "application"
    kind, label = action.split("_")
    if kind == "prepare":
        if state.phase != "ACTIVE":
            return False, state, "competing_prepare"
        if label in dict(state.outcomes):
            return False, state, "terminal_transition_replay"
        if state.active_epoch != 0:
            return False, state, "candidate_not_next_epoch"
        return True, replace(state, phase="PREPARING", pending=label,
                             sequence=state.sequence + 1), "prepare"
    if kind == "ready":
        if state.phase != "PREPARING" or state.pending != label:
            return False, state, "ready_wrong_or_missing_prepare"
        saved = tuple(sorted(set(state.saved_readies) | {label}))
        return True, replace(state, saved_readies=saved), "ready_observation_only"
    if state.phase != "PREPARING" or state.pending != label:
        return False, state, "decision_wrong_or_missing_prepare"
    if kind == "activate" and label not in state.saved_readies:
        return False, state, "activation_without_ready"
    outcome = "ACTIVATED" if kind == "activate" else "ABORTED"
    outcomes = tuple(sorted(state.outcomes + ((label, outcome),)))
    changed = dict(phase="ACTIVE", pending=None, outcomes=outcomes,
                   sequence=state.sequence + 1)
    if kind == "activate":
        changed.update(active_epoch=1, active_label=label)
    return True, replace(state, **changed), outcome.lower()


def _projection(state: _Abstract) -> dict:
    return {
        "active_epoch": state.active_epoch,
        "active_label": state.active_label,
        "phase": state.phase,
        "pending": state.pending,
        "outcomes": dict(state.outcomes),
        "application_height": state.application_height,
        "sequence": state.sequence,
        "saved_readies": list(state.saved_readies),
        "application_state": {},
    }


def _actual_projection(machine: EpochMachine, saved: dict, configurations: dict) -> dict:
    labels = {configuration.digest: label for label, configuration in configurations.items()}
    pending = machine.pending_transition
    return {
        "active_epoch": machine.active.epoch,
        "active_label": labels.get(machine.active.digest, "UNEXPECTED_CONFIGURATION"),
        "phase": machine.phase,
        "pending": pending["transition_id"][-1:] if pending else None,
        "outcomes": {transition[-1:]: details["status"]
                     for transition, details in machine.transition_history.items()},
        "application_height": machine.application_height,
        "sequence": machine.sequence,
        "saved_readies": sorted(saved),
        "application_state": machine.application_state,
    }


def _concrete_state(machine: EpochMachine, saved: dict) -> dict:
    """Include runtime fields as well as the signed replay history."""
    return {
        "export": machine.export_state(),
        "active": machine.active.to_dict(),
        "sequence": machine.sequence,
        "log_head": machine.log_head,
        "phase": machine.phase,
        "height": machine.application_height,
        "application_state": machine.application_state,
        "pending": machine.pending_transition,
        "outcomes": machine.transition_history,
        "saved_readies": {label: certificate.to_dict() for label, certificate in saved.items()},
    }


def _attempt(machine: EpochMachine, saved: dict, action: str,
             configurations: dict, keys: dict, registry: dict) -> None:
    """Exercise public APIs; fixture signing assumes an underlying agreed log."""
    if action.startswith("ready_"):
        label = action[-1:]
        candidate = configurations[label]
        certificate = fixture_certificate("READY", machine.ready_content(), candidate, keys)
        verify_certificate(certificate, candidate, registry, purpose="READY")
        saved[label] = certificate
        return
    if action == "app":
        command = {"type": "APPLY", "state": {}}
    elif action == "timeout":
        # A local timeout may request an abort but has no quorum authority.
        pending = machine.pending_transition
        transition = pending["transition_id"] if pending else "transition-A"
        body = machine.order_content({"type": "ABORT", "transition_id": transition})
        machine.apply_order(Certificate("ORDER", canonical(body).decode(), ()))
        return
    else:
        kind, label = action.split("_")
        command = {"type": kind.upper(), "transition_id": f"transition-{label}"}
        if kind == "prepare":
            command["candidate"] = configurations[label].to_dict()
        elif kind == "activate":
            command["ready"] = saved[label].to_dict() if label in saved else {}
    certificate = fixture_certificate("ORDER", machine.order_content(command), machine.active, keys)
    machine.apply_order(certificate)


def run_bounded_checks(max_depth: int = 5) -> dict:
    """Return counts and counterexamples for the declared finite experiment.

    READY acquisition is an auxiliary action, not an ordered application
    decision.  The APP action submits an unchanged empty state and advances
    application height.  The two fixed candidates can become epoch 1 only;
    this experiment does not generalize to unbounded reconfiguration.
    """
    if type(max_depth) is not int or not 0 <= max_depth <= 6:
        raise ValueError("bounded exploration depth must be an integer from 0 to 6")
    nodes = tuple(f"bounded-{index:02}" for index in range(12))
    keys = fixture_keys(nodes, seed=2026102901)
    registry = public_registry(keys)
    genesis = Configuration("bounded-local", 0, nodes[:4], nodes[0])
    configurations = {
        "genesis": genesis,
        "A": Configuration(genesis.chain, 1, nodes[4:8], nodes[4], genesis.digest),
        "B": Configuration(genesis.chain, 1, nodes[8:12], nodes[8], genesis.digest),
    }
    initial = EpochMachine(genesis, registry)
    initial_key = digest(_concrete_state(initial, {}))
    queue = deque([(_Abstract(), initial, {}, ())])
    seen = {initial_key}
    depths = Counter({0: 1})
    coverage: Counter = Counter()
    violations = []
    attempted = accepted = rejected = expanded = 0
    while queue:
        model, machine, saved, path = queue.popleft()
        if len(path) >= max_depth:
            continue
        expanded += 1
        for action in ACTIONS:
            attempted += 1
            expected_accept, expected_model, reason = _predict(model, action)
            coverage[reason] += 1
            # EpochMachine contains only owned JSON/immutable crypto metadata;
            # there are no network callbacks or shared mutable simulation state.
            branch_machine, branch_saved = deepcopy(machine), dict(saved)
            before = _concrete_state(branch_machine, branch_saved)
            error = None
            try:
                _attempt(branch_machine, branch_saved, action, configurations, keys, registry)
                actual_accept = True
            except ProtocolRejected as exc:
                actual_accept, error = False, str(exc)
            except Exception as exc:  # Preserve a counterexample instead of hiding a crash.
                actual_accept, error = False, f"{type(exc).__name__}: {exc}"
                violations.append({"kind": "unexpected_exception", "path": list(path + (action,)),
                                   "error": error})
            accepted += actual_accept
            rejected += not actual_accept
            after = _concrete_state(branch_machine, branch_saved)
            if not actual_accept and before != after:
                violations.append({"kind": "non_atomic_rejection", "path": list(path + (action,)),
                                   "error": error})
            actual_state = _actual_projection(branch_machine, branch_saved, configurations)
            expected_state = _projection(expected_model)
            if actual_accept != expected_accept or actual_state != expected_state:
                violations.append({"kind": "model_implementation_mismatch",
                                   "path": list(path + (action,)), "expected_accept": expected_accept,
                                   "actual_accept": actual_accept, "expected": expected_state,
                                   "actual": actual_state, "error": error})
                continue
            if actual_accept:
                state_key = digest(after)
                if state_key not in seen:
                    seen.add(state_key)
                    next_path = path + (action,)
                    depths[len(next_path)] += 1
                    queue.append((expected_model, branch_machine, branch_saved, next_path))
    return {
        "schema_version": 1,
        "experiment": "bounded abstract-model / concrete epoch-kernel cross-check",
        "max_depth": max_depth,
        "actions": list(ACTIONS),
        "state_count": len(seen),
        "expanded_states": expanded,
        "states_by_depth": {str(depth): count for depth, count in sorted(depths.items())},
        "attempted_edges": attempted,
        "accepted_edges": accepted,
        "rejected_edges": rejected,
        "coverage": dict(sorted(coverage.items())),
        "unresolved_violations": violations,
        "assumptions": [
            "ORDER certificate uniqueness/agreement is supplied by an underlying BFT log.",
            "Public deterministic keys and fixture certificates do not execute that BFT log.",
            "One genesis and two fixed admitted epoch-1 candidates, each n=4 and f=1.",
            "Every outgoing action is checked below the declared depth; dedup retains concrete history and saved READY QCs.",
            "No asynchronous network, Byzantine signing schedule or unbounded-epoch proof is modeled.",
        ],
    }
