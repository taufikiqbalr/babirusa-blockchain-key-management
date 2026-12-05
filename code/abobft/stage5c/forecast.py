"""Invocation-local preparation of the unchanged Stage 5b measured model.

Preparation owns an immutable public snapshot and verifies the measured profile
once. Each score independently evaluates its committee; no candidate or fitness
value is memoized. Constants are algebraic terms of one frozen decision model,
not observations of previously evaluated committees.
"""
from __future__ import annotations

from dataclasses import dataclass
import json
from types import FunctionType, MappingProxyType
from typing import Mapping

from abobft.common import Configuration, ProtocolRejected, canonical
from abobft.stage5b import calibration as original


def _already_verified(_):
    """Only installed in a function-local copy after profile verification."""


def _local_function(function, **bindings):
    return FunctionType(function.__code__, dict(function.__globals__, **bindings),
        function.__name__, function.__defaults__, function.__closure__)


def _key(engine, component, *, state_bytes=0, queue_depth=0,
         estimator="queue", scope=None):
    return engine, component, state_bytes, queue_depth, estimator, scope


@dataclass(frozen=True, slots=True)
class _Piece:
    chain: str
    component: str
    count: int
    role: str
    middle: float


@dataclass(frozen=True, slots=True)
class _Node:
    node: str
    available: bool
    rtt_ms: float | None


@dataclass(frozen=True, slots=True)
class _View:
    quorum_available: bool
    leader_available: bool
    quorum_rtt_ms: float | None
    leader_rtt_ms: float | None


@dataclass(frozen=True, slots=True)
class PreparedForecast:
    """An immutable model for exactly one public decision context.

    ``score`` returns the prior model's numerical score without constructing a
    nested trace. ``predict`` reconstructs that complete trace using an isolated
    copy of the original predictor and its unchanged gain-gate implementation.
    Timing and call accounting belong to the invoking search/controller, so all
    preparation, score calls and trace reconstruction can be charged once.
    """
    active: Configuration
    profile_id: str
    estimator: str
    horizon_ms: float
    min_gain_ms: float
    prospective_cpu_ms: float
    sunk_cpu_ms: float
    _active_digest: str
    _path_json: bytes
    _profile_json: bytes
    _stages: Mapping[tuple, bytes]
    _pieces: tuple[_Piece, ...]
    _nodes: Mapping[str, _Node]
    _base_view: _View
    _path_order: tuple[str, ...]
    _base_unavailable: tuple[str, ...]
    _outstanding: bool
    _receipt_cost: float
    _switch_cost: float
    _recovery_middle: float

    def _candidate(self, members, leader):
        if (not isinstance(members, (list, tuple))
                or len(members) != len(self.active.members)):
            raise ProtocolRejected("prepared forecast requires a fixed-security committee")
        members = tuple(members)
        changed = (members, leader) != (self.active.members, self.active.leader)
        candidate = (Configuration(self.active.chain, self.active.epoch + 1,
            members, leader, self._active_digest) if changed else self.active)
        return candidate, changed

    def score(self, members, leader, *, prospective_cpu_ms=None, sunk_cpu_ms=None):
        """Fresh scalar candidate evaluation, including original cost semantics.

        This does not establish feasibility or authorize a handover. The search
        still checks admitted availability/domain limits and the controller must
        apply ``predict(...)["gain_gate"]`` and certified epoch transitions.
        """
        candidate, changed = self._candidate(members, leader)
        prospective = (self.prospective_cpu_ms if prospective_cpu_ms is None else
            original._number(prospective_cpu_ms, "prospective CPU"))
        sunk = (self.sunk_cpu_ms if sunk_cpu_ms is None else
            original._number(sunk_cpu_ms, "sunk CPU"))
        base_view = self._base_view
        if changed:
            available = [node for node in candidate.members
                if node in self._nodes and self._nodes[node].available]
            quorum = len(available) >= candidate.quorum
            leader_available = candidate.leader in available
            quorum_rtt = (sorted(self._nodes[node].rtt_ms for node in available)
                [candidate.quorum - 1] if quorum else None)
            leader_rtt = self._nodes[candidate.leader].rtt_ms if leader_available else None
        else:
            quorum, leader_available = base_view.quorum_available, base_view.leader_available
            quorum_rtt, leader_rtt = base_view.quorum_rtt_ms, base_view.leader_rtt_ms
        delta = 0.
        if (changed and quorum and base_view.quorum_available
                and leader_available and base_view.leader_available):
            delta = 3 * (quorum_rtt - base_view.quorum_rtt_ms)
            delta += .5 * (leader_rtt - base_view.leader_rtt_ms)
        forward = []
        required = False
        for piece in self._pieces:
            if piece.role != "forward_visibility":
                continue
            # All recoveries are appended later in complete path order, just
            # as in the original model, independent of which tier is selected.
            if piece.component == "view_recovery":
                continue
            if piece.chain == self.active.chain:
                required = True
                offset = delta if piece.component in ("order", "parent_anchor") else 0.
                value = max(0, piece.middle + offset) * piece.count
            else:
                value = piece.middle * piece.count
            forward.append(value)
        for chain in self._path_order:
            if chain == self.active.chain:
                if required and not leader_available:
                    forward.append(self._recovery_middle)
            else:
                forward.extend(piece.middle * piece.count for piece in self._pieces
                    if piece.chain == chain and piece.component == "view_recovery")
        unavailable = [value for value in self._base_unavailable
            if value != self.active.chain + ":quorum"]
        if required and not quorum:
            unavailable.append(self.active.chain + ":quorum")
        visibility = (self.horizon_ms if unavailable and self._outstanding else
            min(self.horizon_ms, sum(forward)))
        return visibility + self._receipt_cost + (self._switch_cost if changed else 0) + prospective + sunk

    def predict(self, members, leader, *, prospective_cpu_ms=None, sunk_cpu_ms=None):
        """Fresh complete original-model prediction, including exact gain gate."""
        candidate, _ = self._candidate(members, leader)
        def component(_profile, engine, component, **kwargs):
            key = _key(engine, component, **kwargs)
            if key not in self._stages:
                raise ProtocolRejected("prepared model does not cover this stage context")
            # Each trace owns its stage dictionaries; callers cannot mutate
            # either the model or another trace through returned JSON objects.
            return json.loads(self._stages[key])
        predictor = _local_function(original.predict, _verify_profile=_already_verified,
            component_prediction=component)
        return predictor(json.loads(self._path_json), self.active, candidate,
            json.loads(self._profile_json), estimator=self.estimator,
            prospective_cpu_ms=self.prospective_cpu_ms if prospective_cpu_ms is None else prospective_cpu_ms,
            sunk_cpu_ms=self.sunk_cpu_ms if sunk_cpu_ms is None else sunk_cpu_ms,
            horizon_ms=self.horizon_ms, min_gain_ms=self.min_gain_ms)


def prepare_forecast(complete_path, active, profile, *, estimator="measured_constant",
        prospective_cpu_ms=0, sunk_cpu_ms=0, horizon_ms=5000, min_gain_ms=1):
    """Validate and prepare one immutable model; never retain candidate scores.

    Inputs must be finite JSON public telemetry, with configuration dictionaries
    inside the path. A subsequent observation needs a new preparation. The
    caller must include preparation CPU in its total search overhead.
    """
    original._verify_profile(profile)
    active = original._config(active)
    original._require(estimator in ("measured_constant", "queue"), "unknown component estimator")
    prospective = original._number(prospective_cpu_ms, "prospective CPU")
    sunk = original._number(sunk_cpu_ms, "sunk CPU")
    horizon = original._number(horizon_ms, "positive horizon", minimum=1)
    threshold = original._number(min_gain_ms, "switch gain threshold")
    # Canonical bytes own the entire context; no mutable caller object survives.
    path_json = canonical(complete_path)
    owned_path = json.loads(path_json)
    owned_profile = json.loads(canonical(profile))
    snapshots, _, chains, engine, _ = original._path_inputs(owned_path, active, owned_profile)
    verified_component = _local_function(original.component_prediction,
        _verify_profile=_already_verified)
    stages = {}
    for chain in chains:
        snapshot = snapshots[chain]
        for name in original.COMPONENTS:
            preferred = owned_path.get("preferred_scopes", {}).get(name)
            for scope in {None, preferred}:
                kwargs = dict(state_bytes=snapshot.get("state_bytes", 0),
                    queue_depth=snapshot.get("queue_depth", 0), estimator=estimator, scope=scope)
                stages[_key(engine, name, **kwargs)] = canonical(
                    verified_component(owned_profile, engine, name, **kwargs))
                # The original fallback intentionally omits queue_depth.
                kwargs["queue_depth"] = 0
                stages[_key(engine, name, **kwargs)] = canonical(
                    verified_component(owned_profile, engine, name, **kwargs))
    profile_json = canonical(dict(profile_id=owned_profile["profile_id"], engines=owned_profile["engines"]))
    def component(_profile, engine, name, **kwargs):
        return json.loads(stages[_key(engine, name, **kwargs)])
    predictor = _local_function(original.predict, _verify_profile=_already_verified,
        component_prediction=component)
    retained = predictor(owned_path, active, active, json.loads(profile_json),
        estimator=estimator, prospective_cpu_ms=prospective, sunk_cpu_ms=sunk,
        horizon_ms=horizon, min_gain_ms=threshold)
    target = snapshots[active.chain]
    nodes = {}
    for row in target.get("nodes", []):
        # Last identity wins exactly as in _current_committee. Search validation
        # independently rejects duplicate admitted node rows.
        available = row.get("available") is True
        nodes[row["node"]] = _Node(row["node"], available,
            original._number(row.get("rtt_ms"), "observed RTT") if available else None)
    pieces = tuple(_Piece(item["chain"], item["component"], item["count"], item["role"],
        item["measurement"]["estimate_ms"]) for item in retained["components"])
    def estimate(name):
        value = component(None, engine, name, state_bytes=target.get("state_bytes",0),
            estimator=estimator, scope=owned_path.get("preferred_scopes",{}).get(name))
        return value["estimate_ms"] if value["available"] else horizon
    view = retained["retain"]["views"][active.chain]
    return PreparedForecast(active, owned_profile["profile_id"], estimator, horizon, threshold,
        prospective, sunk, active.digest, path_json, profile_json, MappingProxyType(stages),
        pieces, MappingProxyType(nodes), _View(view["quorum_available"],view["leader_available"],
            view["quorum_rtt_ms"],view["leader_rtt_ms"]), tuple(chains),
        tuple(retained["retain"]["unavailable_observations"]),
        bool(retained["workload"]["unique_global_outstanding_count"]),
        retained["receipt_operational_cost_ms"],
        sum(estimate(name) for name in ("prepare_order", "ready_phase", "activate_order")),
        estimate("view_recovery"))
