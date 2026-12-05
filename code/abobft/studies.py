"""Reproducible correctness scenarios; deliberately no latency or TPS model."""
from __future__ import annotations

from .common import Certificate, Configuration, ProtocolRejected, digest
from .harness import FixtureHierarchy
from .keys import KeyOwner


def exercise_hierarchy(seed: int, variant: str | None = None) -> dict:
    """Reconfigure all tiers and deliver historical and new-epoch checkpoints.

    Network delays are represented solely as chosen event order. No elapsed
    time, load capacity or protocol-speed inference is available from this run.
    """
    system=FixtureHierarchy(seed)
    owner=KeyOwner(seed,"local-0",0)
    registration=owner.operation("registration",0)
    order1=system.append_operations("local-0",[registration])
    debt_before_queue=system.ledger("local-0").unexported_operation_ids("regional-0")
    assert debt_before_queue == ["registration"]
    local1=system.checkpoint("local-0",order1)
    system.queue(local1)
    assert system.ledger("local-0").unexported_operation_ids("regional-0") == []
    selected=None
    if variant is not None:
        from .selection_bridge import development_inputs,prepare_command,propose_from_existing_search
        settings,public,risk=development_inputs(seed)
        selected=propose_from_existing_search(system.histories["local-0"].active,
            system.nodes["local-0"],public,settings,risk,seed+1000,variant=variant)
        system.order("local-0",prepare_command(selected,system.histories["local-0"].sequence+1))
    else:
        system.prepare("local-0")
    frozen=system.histories["local-0"].machine.snapshot()
    assert local1.digest in frozen["application_state"]["pending_exports"]
    system.activate("local-0",system.ready("local-0"))
    assert system.histories["regional-0"].sequence == 0
    regional_order1=system.deliver(local1)
    regional1=system.checkpoint("regional-0",regional_order1)
    system.queue(regional1)
    system.prepare("regional-0")
    system.activate("regional-0",system.ready("regional-0"))
    assert system.histories["global-0"].sequence == 0
    global_order1=system.deliver(regional1)
    system.prepare("global-0")
    system.activate("global-0",system.ready("global-0"))
    # These receipts reference genuinely old-epoch parent orders. They remain
    # valid evidence after both parent committees have changed.
    system.acknowledge(local1,regional_order1)
    system.acknowledge(regional1,global_order1)
    for chain in system.chains:
        assert system.histories[chain].active.epoch == 1
    remote_before=system.ledger("global-0").snapshot()["key_records"][owner.owner_id]
    assert remote_before["version"] == 1
    rotation=owner.operation("rotation",1)
    revocation=owner.operation("revocation",2,"revoke")
    order2=system.append_operations("local-0",[rotation,revocation])
    local2=system.checkpoint("local-0",order2)
    system.queue(local2)
    # Remote freshness does not precede the actual hierarchical commits.
    assert system.ledger("global-0").snapshot()["key_records"][owner.owner_id]["version"] == 1
    regional_order2=system.deliver(local2)
    system.acknowledge(local2,regional_order2)
    regional2=system.checkpoint("regional-0",regional_order2)
    system.queue(regional2)
    global_order2=system.deliver(regional2)
    system.acknowledge(regional2,global_order2)
    final=system.ledger("global-0").snapshot()
    assert sorted(final["operations"]) == ["registration","revocation","rotation"]
    assert final["key_records"][owner.owner_id]["kind"] == "revoke"
    assert final["key_records"][owner.owner_id]["version"] == 3
    for chain,parent in system.parents.items():
        assert not system.ledger(chain).unacknowledged_operation_ids(parent)
    before=system.ledger("regional-0").snapshot()
    assert system.ledger("regional-0").candidate_accept_checkpoint(local1,system.histories["local-0"]) == before
    # Expired/aborted incoming readiness has no residual authority.
    system.prepare("local-0",candidate=system.candidate("local-0",8),transition_id="abort-recovery")
    ready=system.ready("local-0")
    system.abort("local-0")
    rejected=False
    before_abort=system.histories["local-0"].to_dict()
    try:
        system.order("local-0",dict(type="ACTIVATE",transition_id="abort-recovery",ready=ready.to_dict()))
    except ProtocolRejected:
        rejected=True
    assert rejected and system.histories["local-0"].to_dict() == before_abort
    return dict(seed=seed,selector=variant or "fixed_disjoint_fixture",
        scope="correctness_integration_not_performance",
        checks=dict(all_three_tiers_activated=True,delayed_old_epoch_checkpoint_accepted=True,
            local_activation_without_parent_response=True,regional_activation_without_global_response=True,
            pending_obligations_preserved=True,all_original_operations_conserved=True,
            revocation_reached_global=True,remote_freshness_not_premature=True,
            duplicate_historical_checkpoint_idempotent=True,late_aborted_activation_rejected=True),
        original_operations=3,global_operations=len(final["operations"]),
        finalized_orders=len(system.orders),final_epochs={c:h.active.epoch for c,h in system.histories.items()},
        selector_proposal=selected,trace=system.export())
