"""Read-only bridge to the existing, paid Babirusa search implementation.

This is a proposal integration test, not a new optimizer, a service benchmark,
or a safety condition. Search operates on public telemetry and cannot issue an
ORDER or READY certificate. The existing repository is an optional dependency.
"""
from __future__ import annotations

from pathlib import Path
from time import process_time

from .common import Configuration, ProtocolRejected, digest


def propose_from_existing_search(active: Configuration, nodes: tuple[str, ...], public,
                                settings, risk_context, seed: int, *, variant="family") -> dict:
    """Use the previously implemented four-anchor search, retaining its audit.

    ``nodes`` maps old integer identities to this prototype's admitted identities.
    This adapter does not install the result. The caller still needs PREPARE,
    READY and old-configuration ACTIVATE through the certified state machine.
    """
    cpu_start = process_time()
    from li_bft.deadline_search import DeadlineSearchSession
    from li_bft.selection import Choice

    if (not isinstance(nodes, tuple) or len(nodes) != settings.validators
            or len(set(nodes)) != len(nodes) or not set(active.members) <= set(nodes)
            or len(active.members) != settings.size):
        raise ProtocolRejected("optimizer identity map does not match the active configuration")
    index = {node:i for i,node in enumerate(nodes)}
    previous = Choice(tuple(sorted(index[node] for node in active.members)),index[active.leader])
    session = DeadlineSearchSession(public,settings,previous,seed,variant=variant,risk_context=risk_context)
    session.advance_to(settings.budget)
    result = session.export_result()
    choice = result.choice
    candidate = Configuration(active.chain,active.epoch+1,
        tuple(sorted(nodes[node] for node in choice.members)),nodes[choice.leader],active.digest)
    # No family or fitness state is retained between invocations. Duplicate
    # candidate evaluations remain in the inherited paid audit.
    audit = result.diagnostics
    return dict(candidate=candidate.to_dict(),variant=variant,
        evaluations=result.evaluations,selected_objective=audit["selected_objective"],
        paid_audit=audit,adapter_cpu_ms=1000*(process_time()-cpu_start),
        source_repository=str(Path(__import__("li_bft.deadline_search",fromlist=["x"]).__file__).resolve().parents[2]),
        optimizer_audit_sha256=digest(audit),
        installed=False,scope="single_chain_existing_search_proposal_only",
        cooperative_multitier_search_implemented=False)


def prepare_command(proposal: dict, next_sequence: int) -> dict:
    candidate = Configuration.from_dict(proposal["candidate"])
    if type(next_sequence) is not int or next_sequence < 1:
        raise ProtocolRejected("next ordered sequence required")
    transition = digest(dict(configuration=candidate.digest,sequence=next_sequence,
                             domain="abobft/optimizer-transition/v1"))
    return dict(type="PREPARE",candidate=candidate.to_dict(),transition_id=transition)


def development_inputs(seed: int):
    """Declared public telemetry fixture for proposal integration, no fault oracle."""
    from dataclasses import replace
    import numpy as np
    from li_bft.selection import Settings, PublicMetrics
    from li_bft.deadline_forecast import DeadlineRiskContext
    from li_bft.participation_forecast import make_context
    rng=np.random.default_rng(seed)
    settings=Settings(validators=16,size=4,domain_cap=1,population=4,budget=24,eval_ms=0.)
    public=PublicMetrics(np.arange(16)%4,rng.uniform(5,70,16),rng.uniform(.55,.99,16))
    public=replace(public,service_context=make_context(public,(0,1,2,4)))
    risk=DeadlineRiskContext(proposal_bytes=4256,batch_requests=16,operation_count=16,application_verify_ms=.05)
    return settings,public,risk
