"""Signed deterministic extraction fixtures, not claims of live BFT execution."""
from copy import deepcopy
from hashlib import sha256
import json
from pathlib import Path
import sqlite3

import pytest

from abobft.common import (Certificate, Configuration, ProtocolRejected, canonical,
    digest, fixture_certificate, fixture_keys, public_registry)
from abobft.continuity import ContinuityLedger, EpochHistory, checkpoint_content
from abobft.keys import KeyOwner
from abobft.stage6.finality_v2 import extract_finality


def _fixture(directory):
    chains = ("local-0", "global-0")
    nodes = {chain: tuple(f"{chain}/v{i:02}" for i in range(8)) for chain in chains}
    keys = fixture_keys([node for group in nodes.values() for node in group], 681)
    registry = public_registry(keys)
    roots = {chain: Configuration(chain, 0, members[:4], members[0]) for chain, members in nodes.items()}
    initials = {chain: ContinuityLedger(chain).snapshot() for chain in chains}
    histories = {chain: EpochHistory(roots[chain], registry, initials[chain]) for chain in chains}
    parents = {"local-0": "global-0"}

    def order(chain, command):
        history = histories[chain]
        cert = fixture_certificate("ORDER", history.machine.order_content(command), history.active, keys)
        history.apply_order(cert)
        return cert

    def ledger(chain):
        return ContinuityLedger(chain, histories[chain].machine.application_state)

    owner = KeyOwner(681, "local-0", 0)
    first = owner.operation("warmup", 100, "register")
    second = owner.operation("postdecision", 500, "rotate")
    missing = KeyOwner(681, "local-0", 1).operation("missing", 700)
    future = KeyOwner(681, "local-0", 2).operation("future", 11000)
    first_order = order("local-0", dict(type="APPLY", state=ledger("local-0").candidate_operations([first])))
    cp1 = fixture_certificate("CHECKPOINT", checkpoint_content(histories["local-0"], first_order, "global-0"), roots["local-0"], keys)
    export1 = order("local-0", dict(type="APPLY", state=ledger("local-0").candidate_queue_export(cp1, histories["local-0"])))
    anchor1 = order("global-0", dict(type="APPLY", state=ledger("global-0").candidate_accept_checkpoint(cp1, histories["local-0"])))
    active = roots["global-0"]
    candidate = Configuration("global-0", 1, nodes["global-0"][4:], nodes["global-0"][4], active.digest)
    prepare = order("global-0", dict(type="PREPARE", candidate=candidate.to_dict(), transition_id="transition"))
    ready = fixture_certificate("READY", histories["global-0"].machine.ready_content(), candidate, keys)
    activate = order("global-0", dict(type="ACTIVATE", transition_id="transition", ready=ready.to_dict()))
    second_order = order("local-0", dict(type="APPLY", state=ledger("local-0").candidate_operations([second])))
    cp2 = fixture_certificate("CHECKPOINT", checkpoint_content(histories["local-0"], second_order, "global-0", cp1.digest), roots["local-0"], keys)
    export2 = order("local-0", dict(type="APPLY", state=ledger("local-0").candidate_queue_export(cp2, histories["local-0"])))
    anchor2 = order("global-0", dict(type="APPLY", state=ledger("global-0").candidate_accept_checkpoint(cp2, histories["local-0"])))
    for chain in chains:
        config = dict(genesis=roots[chain].to_dict(), registry=registry, initial_state=initials[chain],
            genesis_by_chain={name: root.to_dict() for name, root in roots.items()}, initial_states=initials,
            parents=parents, ledger=True, addresses={node: ["127.0.0.1", 10000+i] for i, node in enumerate(nodes[chain])})
        (directory / (chain + ".config.json")).write_bytes(canonical(config))
        for node in nodes[chain]:
            folder = directory / node.replace("/", "_")
            folder.mkdir()
            with sqlite3.connect(folder / "replica.sqlite") as db:
                db.execute("CREATE TABLE state(id INTEGER PRIMARY KEY,value TEXT)")
                db.execute("INSERT INTO state VALUES(1,?)", (canonical(dict(slots={}, history=histories[chain].to_dict()["orders"])).decode(),))
                db.execute("CREATE TABLE metadata(key TEXT PRIMARY KEY,value TEXT)")
                identity = dict(node=node, registry=registry, genesis=roots[chain].digest)
                db.execute("INSERT INTO metadata VALUES('identity',?)", (canonical(identity).decode(),))
    case = dict(schema="stage6/paired-calibration-case/v1", trace_id="finality-fixture", completed=True,
        cohort=[first, second, missing, future], cohort_tags={"warmup": "warmup", "postdecision": "postdecision", "missing": "postdecision", "future": "postdecision"},
        public_registry=registry, offered_start_ms=0, administratively_observed_until_ms=10000, deadline_ms=8000,
        prespecified_item=dict(decision_offset_ms=400), service_observations=[])
    events = []

    def event(node, kind, wall, **fields):
        row = dict(event_id=f"event-{len(events)}", trace_id=case["trace_id"], engine="fixture-not-live-consensus",
            node=node, chain=node.split("/")[0], kind=kind, wall_ms=wall, monotonic_ns=int(wall*1e6), **fields)
        events.append(row)
        return row

    def finalized(node, cert, wall, *, duration=None):
        return event(node, "order_finalized", wall, sequence=cert.body["sequence"], epoch=cert.body["epoch"],
            configuration=cert.body["configuration"], certificate_digest=cert.digest,
            command_digest=digest(cert.body["command"]), command_type=cert.body["command"]["type"],
            proposal_to_final_ms=duration, operation_ids=[], export_ids=[], anchor_ids=[], receipt_ids=[])

    def poll(chain, cert, operation, wall):
        case["service_observations"].append(dict(chain=chain, tier=chain.split("-")[0],
            observing_node=chain + "/v01", operation_id=operation["operation_id"],
            observed_at_ms=wall, verified_sequence_upper_bound=cert.body["sequence"], observed_head=cert.digest))

    finalized("local-0/v05", first_order, 110)
    finalized("local-0/v01", first_order, 120)
    finalized("local-0/v01", export1, 210)
    event("global-0/v02", "intent_admitted", 220, intent_kind="accept_checkpoint", checkpoint_digest=cp1.digest)
    finalized("global-0/v05", anchor1, 310)
    finalized("global-0/v02", anchor1, 320)
    finalized("global-0/v01", anchor1, 321)
    finalized("global-0/v01", prepare, 410)
    finalized("global-0/v01", activate, 450)
    finalized("local-0/v01", second_order, 520)
    finalized("local-0/v01", export2, 560)
    event("global-0/v05", "intent_admitted", 570, intent_kind="accept_checkpoint", checkpoint_digest=cp2.digest)
    event("global-0/v05", "proposal_observed", 600, first_proposal_ns=600_000_000,
        sequence=anchor2.body["sequence"], command_digest=digest(anchor2.body["command"]), command_type="APPLY")
    finalized("global-0/v01", anchor2, 605)
    finalized("global-0/v05", anchor2, 610, duration=10)
    poll("local-0", first_order, first, 130)
    poll("local-0", second_order, second, 530)
    poll("global-0", anchor1, first, 340)
    poll("global-0", anchor2, second, 650)
    state = dict(case=case, events=events, cp1=cp1, cp2=cp2, first_order=first_order, anchor1=anchor1,
        anchor2=anchor2, keys=keys, roots=roots)
    _save(directory, state)
    return state


def _save(directory, state):
    (directory / "case.json").write_bytes(canonical(state["case"]) + b"\n")
    for path in directory.rglob("observations.jsonl"):
        path.unlink()
    for row in state["events"]:
        with (directory / row["node"].replace("/", "_") / "observations.jsonl").open("ab") as stream:
            stream.write(canonical(row) + b"\n")


def _endpoint(result, operation, chain="global-0", endpoint="active_committee_qc"):
    return next(row for row in result["all_original_endpoints"]
        if row["operation_id"] == operation and row["chain"] == chain and row["endpoint"] == endpoint)


def test_first_authorized_qc_is_not_three_replica_copies_or_fixed_reader_poll(tmp_path):
    _fixture(tmp_path)
    result = extract_finality(tmp_path)
    assert _endpoint(result, "warmup")["visible_ms"] == 320
    assert _endpoint(result, "postdecision")["visible_ms"] == 610
    assert _endpoint(result, "postdecision")["epoch"] == 1
    assert _endpoint(result, "postdecision")["observing_node"] == "global-0/v05"
    assert _endpoint(result, "postdecision", endpoint="fixed_remote_v01_poll")["visible_ms"] == 650
    assert _endpoint(result, "postdecision")["certificate_digest"]
    assert "upper bound" in _endpoint(result, "postdecision")["scope"]


def test_nested_anchor_originals_come_from_verified_state_not_empty_telemetry_ids(tmp_path):
    state = _fixture(tmp_path)
    assert state["anchor2"].body["command"]["state"]["anchors"][state["cp2"].digest]["body"]["operation_ids"] == ["postdecision", "warmup"]
    assert all(not row.get("operation_ids") for row in state["events"] if row["kind"] == "order_finalized")
    result = extract_finality(tmp_path)
    assert _endpoint(result, "postdecision")["event_observed"]


def test_postdecision_filter_preserves_all_offered_denominator_and_censors(tmp_path):
    _fixture(tmp_path)
    result = extract_finality(tmp_path, cohort_filter="postdecision")
    assert result["all_offered_count"] == 4 and result["selected_offered_count"] == 3
    assert len(result["all_original_endpoints"]) == 16
    assert len(result["original_endpoints"]) == 12
    missing, future = _endpoint(result, "missing"), _endpoint(result, "future")
    assert not missing["event_observed"] and missing["duration_ms"] == 9300
    assert missing["restricted_cost_ms"] == 8000
    assert future["planned_after_stop"] and future["duration_ms"] is None and future["restricted_cost_ms"] is None


def test_old_case_without_tags_uses_frozen_decision_offset(tmp_path):
    state = _fixture(tmp_path)
    del state["case"]["cohort_tags"]
    _save(tmp_path, state)
    result = extract_finality(tmp_path, cohort_filter="postdecision")
    assert result["selected_offered_count"] == 3
    assert all(row["operation_id"] != "warmup" for row in result["original_endpoints"])


def test_sync_roles_do_not_become_voting_start_failures(tmp_path):
    _fixture(tmp_path)
    rows = extract_finality(tmp_path)["order_observations"]
    learner = next(row for row in rows if row["node"] == "global-0/v05" and row["sequence"] == 1)
    retired = next(row for row in rows if row["node"] == "global-0/v01" and row["epoch"] == 1)
    complete = next(row for row in rows if row["node"] == "global-0/v05" and row["epoch"] == 1)
    active_sync = next(row for row in rows if row["node"] == "global-0/v02")
    assert learner["role"] == "learner_sync" and retired["role"] == "retired_member_sync"
    assert learner["status"] == retired["status"] == "sync_observation_not_a_voting_start_failure"
    assert active_sync["status"] == "active_qc_observed_without_local_proposal_interval"
    assert complete["duration_ms"] == 10 and complete["status"] == "complete_active_proposal_interval"


@pytest.mark.parametrize("field,value", [("certificate_digest", "0"*64), ("command_digest", "1"*64),
    ("configuration", "2"*64), ("epoch", 99), ("sequence", 99)])
def test_finalize_event_requires_exact_same_node_actual_order(tmp_path, field, value):
    state = _fixture(tmp_path)
    row = next(row for row in state["events"] if row["kind"] == "order_finalized")
    row[field] = value
    _save(tmp_path, state)
    with pytest.raises(ProtocolRejected):
        extract_finality(tmp_path)


def test_invalid_signature_on_an_unselected_replica_copy_is_not_hidden_by_content_digest(tmp_path):
    _fixture(tmp_path)
    path = tmp_path / "local-0_v00" / "replica.sqlite"
    with sqlite3.connect(path) as db:
        state = json.loads(db.execute("SELECT value FROM state WHERE id=1").fetchone()[0])
        signature = state["history"][0]["signatures"][0]["signature"]
        state["history"][0]["signatures"][0]["signature"] = ("0" if signature[0] != "0" else "1") + signature[1:]
        db.execute("UPDATE state SET value=? WHERE id=1", (canonical(state).decode(),))
    with pytest.raises(ProtocolRejected):
        extract_finality(tmp_path)


def test_valid_union_qc_cannot_substitute_for_observing_nodes_missing_own_history(tmp_path):
    _fixture(tmp_path)
    path = tmp_path / "global-0_v05" / "replica.sqlite"
    with sqlite3.connect(path) as db:
        state = json.loads(db.execute("SELECT value FROM state WHERE id=1").fetchone()[0])
        state["history"] = []
        db.execute("UPDATE state SET value=? WHERE id=1", (canonical(state).decode(),))
    with pytest.raises(ProtocolRejected, match="same replica retained history"):
        extract_finality(tmp_path)


def test_fixed_poll_must_bind_its_head_and_exact_offered_original(tmp_path):
    state = _fixture(tmp_path)
    state["case"]["service_observations"][-1]["observed_head"] = "0" * 64
    _save(tmp_path, state)
    with pytest.raises(ProtocolRejected, match="poll head/original"):
        extract_finality(tmp_path)


def test_missing_upstream_admission_never_hides_later_dependency_rows(tmp_path):
    state = _fixture(tmp_path)
    state["events"] = [row for row in state["events"] if row["kind"] != "intent_admitted"]
    _save(tmp_path, state)
    result = extract_finality(tmp_path)
    rows = {row["component"]: row for row in result["dependency_coverage"] if row["checkpoint_digest"] == state["cp1"].digest}
    assert set(rows) == {"source_export", "forward_edge", "parent_anchor", "receipt_discovery", "receipt_order"}
    assert rows["source_export"]["status"] == "observed_boundary" and rows["source_export"]["duration_ms"] is None
    assert rows["forward_edge"]["status"] == "right_censored"
    assert rows["parent_anchor"]["status"] == "missing_start_boundary"
    assert rows["receipt_discovery"]["status"] == "right_censored"
    assert rows["receipt_order"]["status"] == "not_started_upstream"


def test_missing_anchor_keeps_downstream_not_started_rows(tmp_path):
    state = _fixture(tmp_path)
    state["events"] = [row for row in state["events"] if not (row["chain"] == "global-0" and row["kind"] == "order_finalized")]
    _save(tmp_path, state)
    result = extract_finality(tmp_path)
    rows = {row["component"]: row for row in result["dependency_coverage"] if row["checkpoint_digest"] == state["cp1"].digest}
    assert rows["parent_anchor"]["status"] == "right_censored"
    assert rows["receipt_discovery"]["status"] == rows["receipt_order"]["status"] == "not_started_upstream"


def test_unobserved_original_has_explicit_all_edge_downstream_coverage(tmp_path):
    _fixture(tmp_path)
    rows = [row for row in extract_finality(tmp_path)["dependency_coverage"] if row.get("operation_id") == "missing"]
    assert len(rows) == 5 and all(row["status"] == "not_started_upstream" for row in rows)
    assert all(row["duration_ms"] is None for row in rows)


def test_events_after_cutoff_cannot_create_finality(tmp_path):
    state = _fixture(tmp_path)
    state["case"]["administratively_observed_until_ms"] = 600
    state["case"]["service_observations"] = [row for row in state["case"]["service_observations"] if row["observed_at_ms"] <= 600]
    state["events"] = [row for row in state["events"] if not (row["node"] == "global-0/v01" and row.get("epoch") == 1)]
    _save(tmp_path, state)
    result = extract_finality(tmp_path)
    row = _endpoint(result, "postdecision")
    assert not row["event_observed"] and row["duration_ms"] == 100 and row["restricted_cost_ms"] is None
    assert result["coverage"]["events_after_administrative_cutoff"] > 0


def test_original_wal_shm_and_base_bytes_remain_unchanged(tmp_path):
    _fixture(tmp_path)
    path = tmp_path / "local-0_v01" / "replica.sqlite"
    with sqlite3.connect(path) as db:
        db.execute("PRAGMA journal_mode=WAL")
        db.execute("CREATE TABLE read_only_extraction_guard(value TEXT)")
        db.execute("INSERT INTO read_only_extraction_guard VALUES('keep')")
        db.commit()
        def inventory():
            return {str(item.relative_to(tmp_path)): sha256(item.read_bytes()).hexdigest()
                for item in tmp_path.rglob("replica.sqlite*") if item.is_file()}
        before = inventory()
        assert str(path.relative_to(tmp_path)) + "-wal" in before
        result = extract_finality(tmp_path)
        assert result["original_journals_and_sidecars_unchanged"]
        assert inventory() == before


def test_telemetry_cannot_move_between_replica_files(tmp_path):
    state = _fixture(tmp_path)
    path = tmp_path / "local-0_v01" / "observations.jsonl"
    row = deepcopy(next(row for row in state["events"] if row["node"] == "local-0/v05"))
    row["event_id"] = "misplaced-event"
    with path.open("ab") as stream:
        stream.write(canonical(row) + b"\n")
    with pytest.raises(ProtocolRejected, match="file identity mismatch"):
        extract_finality(tmp_path)
