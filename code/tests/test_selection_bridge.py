"""Integration/accounting checks, not evidence of new service superiority."""
from copy import deepcopy
from dataclasses import replace

import pytest

from abobft.common import Configuration, ProtocolRejected
from abobft.harness import FixtureHierarchy
from abobft.selection_bridge import prepare_command, propose_from_existing_search


def search_inputs(system,seed=2026102910):
    # The old repository is optional. Tests skip only when it is not on the
    # Python path; the study runner explicitly requires it for this bridge.
    np=pytest.importorskip("numpy")
    selection=pytest.importorskip("li_bft.selection")
    from li_bft.deadline_forecast import DeadlineRiskContext
    from li_bft.participation_forecast import make_context
    rng=np.random.default_rng(seed)
    settings=selection.Settings(validators=16,size=4,domain_cap=1,population=4,budget=24,eval_ms=0.)
    public=selection.PublicMetrics(np.arange(16)%4,rng.uniform(5,70,16),rng.uniform(.55,.99,16))
    public=replace(public,service_context=make_context(public,(0,1,2,4)))
    risk=DeadlineRiskContext(proposal_bytes=4256,batch_requests=16,operation_count=16,application_verify_ms=.05)
    return settings,public,risk


@pytest.mark.parametrize("variant",["family","none","local","greedy4"])
def test_existing_paid_search_only_proposes_until_certified_activation(variant):
    system=FixtureHierarchy()
    history=system.histories["local-0"]
    before=history.to_dict()
    settings,public,risk=search_inputs(system)
    result=propose_from_existing_search(history.active,system.nodes["local-0"],public,settings,risk,31,variant=variant)
    assert history.to_dict() == before
    assert result["installed"] is False
    # Budget is a ceiling. Native local search can finish after exhausting its
    # feasible neighbourhood; do not fabricate extra work to fill the ceiling.
    if variant == "greedy4":
        assert result["evaluations"] == 4
    else:
        assert 4 <= result["evaluations"] <= 24
    paid=result["paid_audit"]["evaluation_log"]
    assert len(paid) == result["evaluations"]
    assert [row["call"] for row in paid] == list(range(1,len(paid)+1))
    if variant == "family":
        assert result["paid_audit"]["native"]["family_donation_calls"] > 0
    candidate=Configuration.from_dict(result["candidate"])
    assert candidate.previous == history.active.digest
    system.order("local-0",prepare_command(result,history.sequence+1))
    assert history.active.epoch == 0
    system.activate("local-0",system.ready("local-0"))
    assert history.active == candidate


def test_identity_mapping_cannot_silently_change_admitted_voters():
    system=FixtureHierarchy()
    settings,public,risk=search_inputs(system)
    with pytest.raises(ProtocolRejected):
        propose_from_existing_search(system.histories["local-0"].active,("one",),public,settings,risk,31)
