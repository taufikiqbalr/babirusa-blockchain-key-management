"""Boundary extraction fixtures do not replace signed-journal validation."""
import json
from pathlib import Path

from abobft.stage5b.measurements import extract_case


def fixture(tmp_path,*,negative=False,late=False):
    trace="extract-fixture"
    n=0
    def event(node,chain,kind,wall,**fields):
        nonlocal n
        n+=1
        return dict(event_id=f"e{n}",trace_id=trace,engine="pbft",node=node,chain=chain,
                    kind=kind,wall_ms=wall,monotonic_ns=int(wall*1e6),**fields)
    rows=[event("local-0/v01","local-0","intent_admitted",10,intent_id="key",intent_kind="key_update",operation_ids=["op"],checkpoint_digest=None),
          event("local-0/v01","local-0","proposal_observed",15,first_proposal_ns=15_000_000,command_digest="apply",command_type="APPLY",operation_ids=["op"]),
          event("local-0/v01","local-0","order_finalized",25,command_digest="apply",command_type="APPLY",proposal_to_final_ms=10,operation_ids=["op"],export_ids=[],anchor_ids=[],receipt_ids=[],state_bytes=100),
          event("local-0/v01","local-0","checkpoint_collection",30,checkpoint_digest="cp",elapsed_ms=4,state_bytes=100),
          event("local-0/v01","local-0","proposal_observed",31,command_digest="queue",command_type="APPLY",operation_ids=["op"]),
          event("local-0/v01","local-0","order_finalized",40,command_digest="queue",command_type="APPLY",proposal_to_final_ms=9,operation_ids=["op"],export_ids=["cp"],anchor_ids=[],receipt_ids=[],state_bytes=200),
          event("regional-0/v02","regional-0","intent_admitted",35 if negative else 50,intent_id="accept",intent_kind="accept_checkpoint",checkpoint_digest="cp"),
          event("regional-0/v02","regional-0","order_finalized",60,command_digest="anchor",command_type="APPLY",proposal_to_final_ms=None,operation_ids=["op"],export_ids=[],anchor_ids=["cp"],receipt_ids=[],state_bytes=210),
          event("local-0/v03","local-0","intent_admitted",70,intent_id="receipt",intent_kind="parent_receipt",checkpoint_digest="cp"),
          event("local-0/v03","local-0","order_finalized",110 if late else 80,command_digest="receipt",command_type="APPLY",proposal_to_final_ms=None,operation_ids=["op"],export_ids=[],anchor_ids=[],receipt_ids=["cp"],state_bytes=220)]
    # Another replica has identical state; it must not add normal-order samples.
    rows.append(event("local-0/v02","local-0","order_finalized",26,command_digest="apply",command_type="APPLY",proposal_to_final_ms=11,operation_ids=["op"],export_ids=[],anchor_ids=[],receipt_ids=[],state_bytes=100))
    for row in rows:
        path=tmp_path/row["node"].replace("/","_")/"observations.jsonl"
        path.parent.mkdir(exist_ok=True)
        with path.open("a") as stream:stream.write(json.dumps(row)+"\n")
    case=dict(trace_id=trace,engine="descriptive-engine-label",completed=True,drain_end_ms=100,administratively_observed_until_ms=100,
        cohort=[dict(operation_id="op",source_chain="local-0",issued_ms=0),dict(operation_id="missing",source_chain="local-0",issued_ms=1)],
        service_observations=[dict(operation_id="op",tier="global",observed_at_ms=90,observing_node="global-0/v01")],
        prescribed_transitions=[],public_samples=[])
    (tmp_path/"case.json").write_text(json.dumps(case))


def test_local_monotonic_order_queue_and_cross_node_pipeline_pairs(tmp_path):
    fixture(tmp_path)
    result=extract_case(tmp_path)
    by={row["component"]:row for row in result["observations"] if row["component"]!="full_path_visibility"}
    assert result["coverage"]["complete_order"]==2
    assert by["intent_wait"]["duration_ms"]==5
    assert by["forward_edge"]["duration_ms"]==10
    assert by["parent_anchor"]["duration_ms"]==10
    assert by["receipt_discovery"]["duration_ms"]==10
    assert by["receipt_order"]["duration_ms"]==10
    assert by["forward_edge"]["scope"]=="same_host_wall_duration"
    assert by["order"]["scope"]=="monotonic_duration"
    assert by["forward_edge"]["evidence"]["events"][0]["sha256"]
    assert result["engine"]=="pbft"
    missing=next(row for row in result["observations"] if row["component"]=="full_path_visibility" and row["context"]["operation_id"]=="missing")
    assert missing["event_observed"] is False and missing["duration_ms"]==99


def test_negative_clock_order_is_coverage_not_zero_or_fitted_sample(tmp_path):
    fixture(tmp_path,negative=True)
    result=extract_case(tmp_path)
    assert result["coverage"]["negative_or_discontinuous_forward_edge"]==1
    assert not any(row["component"]=="forward_edge" for row in result["observations"])


def test_late_receipt_finality_is_not_moved_inside_administrative_window(tmp_path):
    fixture(tmp_path,late=True)
    result=extract_case(tmp_path)
    assert result["coverage"]["events_after_administrative_cutoff"]==1
    assert result["coverage"]["partial_receipt_order"]==1
    assert not any(row["component"]=="receipt_order" for row in result["observations"])
