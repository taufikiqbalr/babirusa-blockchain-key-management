"""Check the finite cross-check and its ability to expose injected defects."""

import pytest

from abobft.bounded import run_bounded_checks
from abobft.common import ProtocolRejected
from abobft.epoch import EpochMachine


def test_declared_depth_five_experiment_checks_every_outgoing_edge():
    result = run_bounded_checks()
    assert result["max_depth"] == 5
    assert result["state_count"] == 108
    assert result["expanded_states"] == 55
    assert result["attempted_edges"] == 550
    assert result["accepted_edges"] == 115
    assert result["rejected_edges"] == 435
    assert result["attempted_edges"] == result["expanded_states"] * len(result["actions"])
    assert result["attempted_edges"] == result["accepted_edges"] + result["rejected_edges"]
    assert result["state_count"] == sum(result["states_by_depth"].values())
    assert result["unresolved_violations"] == []
    for rejection in ("terminal_transition_replay", "application_during_prepare",
                      "activation_without_ready", "timeout_without_authority",
                      "candidate_not_next_epoch"):
        assert result["coverage"][rejection] > 0
    assert any("underlying BFT log" in statement for statement in result["assumptions"])


def test_zero_depth_makes_no_claim_about_unexplored_edges():
    result = run_bounded_checks(0)
    assert result["state_count"] == 1
    assert result["expanded_states"] == result["attempted_edges"] == 0
    assert result["states_by_depth"] == {"0": 1}
    assert result["unresolved_violations"] == []


def test_depth_six_includes_abort_ready_and_alternative_candidate_progress():
    # Six actions suffice for prepare A / READY A / abort A / prepare B /
    # READY B / activate B.  Saved READY QCs are in the concrete dedup key,
    # so this branch is retained separately from aborting without READY A.
    result = run_bounded_checks(6)
    assert result["state_count"] == 197
    assert result["expanded_states"] == 108
    assert result["attempted_edges"] == 1080
    assert result["accepted_edges"] == 212
    assert result["rejected_edges"] == 868
    assert result["coverage"]["activated"] == 16
    assert result["coverage"]["terminal_transition_replay"] == 72
    assert result["unresolved_violations"] == []


@pytest.mark.parametrize("depth", [-1, 7, True, 1.5, None])
def test_bound_is_explicit_and_finite(depth):
    with pytest.raises(ValueError):
        run_bounded_checks(depth)


def test_checker_records_counterexample_for_injected_freeze_bypass(monkeypatch):
    original = EpochMachine.apply_order

    def broken(self, certificate):
        command = certificate.body.get("command", {})
        if self.phase == "PREPARING" and command.get("type") == "APPLY":
            # Simulate a defect that permits application progress while READY
            # still binds an earlier prepared snapshot.
            self._phase = "ACTIVE"
            return original(self, certificate)
        return original(self, certificate)

    monkeypatch.setattr(EpochMachine, "apply_order", broken)
    result = run_bounded_checks(2)
    mismatch = [row for row in result["unresolved_violations"]
                if row["kind"] == "model_implementation_mismatch"]
    assert mismatch
    assert any(row["path"] == ["prepare_A", "app"]
               and row["expected_accept"] is False
               and row["actual_accept"] is True for row in mismatch)


def test_checker_detects_mutation_before_rejection(monkeypatch):
    original = EpochMachine.apply_order

    def broken(self, certificate):
        try:
            return original(self, certificate)
        except ProtocolRejected:
            self._application_height += 1
            raise

    monkeypatch.setattr(EpochMachine, "apply_order", broken)
    result = run_bounded_checks(1)
    non_atomic = [row for row in result["unresolved_violations"]
                  if row["kind"] == "non_atomic_rejection"]
    assert non_atomic
    assert any(row["path"] == ["timeout"] for row in non_atomic)
