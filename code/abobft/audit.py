"""Reconstruct saved correctness traces; not an independent consensus proof."""
from __future__ import annotations

from .common import Certificate, Configuration, ProtocolRejected, digest
from .harness import FixtureHierarchy
from .keys import verify_operation


def _replay_case(case: dict) -> dict:
    if not isinstance(case,dict) or type(case.get("seed")) is not int:
        raise ProtocolRejected("saved correctness case requires an integer fixture seed")
    allowed={"fixed_disjoint_fixture","family","none","local","greedy4"}
    if not isinstance(case.get("selector"),str) or case["selector"] not in allowed:
        raise ProtocolRejected("unknown saved selector label")
    if case.get("scope") != "correctness_integration_not_performance":
        raise ProtocolRejected("wrong saved-case scope")
    proposal=case["selector_proposal"]
    if case["selector"] == "fixed_disjoint_fixture":
        if proposal is not None:
            raise ProtocolRejected("fixed fixture cannot claim optimizer work")
    else:
        if not isinstance(proposal,dict) or proposal.get("variant") != case["selector"]:
            raise ProtocolRejected("selector label differs from optimizer proposal")
        paid=proposal["paid_audit"]
        if (proposal.get("installed") is not False
                or proposal.get("cooperative_multitier_search_implemented") is not False
                or paid.get("variant") != case["selector"]
                or type(proposal.get("evaluations")) is not int
                or proposal["evaluations"] != len(paid["evaluation_log"])
                or proposal["optimizer_audit_sha256"] != digest(paid)
                or [r["call"] for r in paid["evaluation_log"]] != list(range(1,proposal["evaluations"]+1))):
            raise ProtocolRejected("saved paid-search metadata is inconsistent")
    system=FixtureHierarchy(case["seed"])
    trace=case["trace"]
    if (trace["scope"] != "conditional_ordered_log_no_network_or_service_benchmark"
            or trace["registry"] != system.registry
            or trace["genesis"] != {c:g.to_dict() for c,g in system.genesis.items()}
            or trace["topology"] != system.parents):
        raise ProtocolRejected("saved trace does not match its pinned fixture context")
    count=0
    first_local_prepare=None
    for row in trace["orders"]:
        cert=Certificate.from_dict(row["certificate"])
        chain=row["chain"]
        if chain not in system.histories:
            raise ProtocolRejected("saved order names an unknown chain")
        event=system.histories[chain].apply_order(cert)
        if chain == "local-0" and event["type"] == "PREPARE" and first_local_prepare is None:
            first_local_prepare=cert.body["command"]["candidate"]
        if row["event"] != event:
            raise ProtocolRejected("saved event differs from verified ordered replay")
        count+=1
    if {c:h.to_dict() for c,h in system.histories.items()} != trace["histories"]:
        raise ProtocolRejected("saved source prefixes differ from the complete event replay")
    if proposal is not None:
        if proposal["candidate"] != first_local_prepare:
            raise ProtocolRejected("search proposal differs from the actually prepared configuration")
        candidate=Configuration.from_dict(proposal["candidate"])
        selected=paid["selected_choice"]
        nodes=system.nodes["local-0"]
        if (any(type(i) is not int or not 0<=i<len(nodes) for i in selected["members"])
                or type(selected["leader"]) is not int or not 0<=selected["leader"]<len(nodes)
                or tuple(sorted(nodes[i] for i in selected["members"])) != candidate.members
                or nodes[selected["leader"]] != candidate.leader):
            raise ProtocolRejected("selected paid choice differs from the certified committee proposal")
    epochs={c:h.active.epoch for c,h in system.histories.items()}
    global_state=system.histories["global-0"].machine.application_state
    local_state=system.histories["local-0"].machine.application_state
    if global_state["operations"] != local_state["operations"]:
        raise ProtocolRejected("global original-operation conservation failed")
    originals=global_state["operations"]
    for original in originals.values():
        verify_operation(original)
    if sorted(originals) != ["registration","revocation","rotation"]:
        raise ProtocolRejected("fixture original-operation cohort differs")
    records=global_state["key_records"]
    if len(records) != 1 or next(iter(records.values()))["kind"] != "revoke":
        raise ProtocolRejected("global finalized state lacks the expected revocation")
    for chain,parent in system.parents.items():
        ledger=system.ledger(chain)
        if ledger.unacknowledged_operation_ids(parent):
            raise ProtocolRejected("saved final state leaves original obligations unacknowledged")
    if (case["finalized_orders"] != count or case["final_epochs"] != epochs
            or case["global_operations"] != len(originals)
            or case["original_operations"] != len(originals)):
        raise ProtocolRejected("reported endpoint differs from saved-trace reconstruction")
    return dict(seed=case["seed"],selector=case["selector"],verified_orders=count,
        global_original_operations=len(originals),final_epochs=epochs,
        final_global_revocation=True,replay_passed=True,
        scope="saved_fixture_replay_not_independent_protocol_proof")


def replay_case(case: dict) -> dict:
    """Reject malformed saved artifacts through one explicit validation error."""
    try:
        return _replay_case(case)
    except ProtocolRejected:
        raise
    except (KeyError,TypeError,ValueError,IndexError,AttributeError) as exc:
        raise ProtocolRejected("malformed saved correctness trace") from exc
