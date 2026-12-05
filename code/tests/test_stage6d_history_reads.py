"""Signed-prefix relay lookups, without full-history read amplification.

FixtureHierarchy assumes an agreed ORDER log. These tests exercise authentic
certificate verification and relay barriers, not distributed throughput.
"""
import asyncio
from copy import deepcopy

import pytest

from abobft.common import Certificate, ProtocolRejected, canonical
from test_stage3_relay import AssumedLogCluster


def deny_full_history(history, monkeypatch):
    def forbidden():
        raise AssertionError("relay lookup serialized the complete history")
    monkeypatch.setattr(history, "to_dict", forbidden)


def complete_round(cluster, name, owner_seed=55):
    operation = cluster.append(name, owner_seed=owner_seed)
    asyncio.run(cluster.relay("local-0").tick())
    return operation


def test_lookup_preserves_earliest_and_latest_signed_record_and_copies_only_matches(monkeypatch):
    cluster = AssumedLogCluster()
    try:
        for index in range(8):
            complete_round(cluster, f"original-{index}", owner_seed=400 + index)
        history = cluster.fixture.histories["local-0"]
        originals = history.to_dict()["orders"]
        expected = [row for row in originals if row["body"]["command"]["type"] == "APPLY"]
        assert len(expected) >= 24
        import abobft.continuity as continuity
        copied = []
        original_copy = continuity._copy

        def counted(value):
            copied.append(value)
            return original_copy(value)

        monkeypatch.setattr(continuity, "_copy", counted)
        deny_full_history(history, monkeypatch)
        actual = next(history.iter_apply_orders(epoch=0, newest=True, require_operations=True))
        assert actual == expected[-1]
        assert len(copied) == 1 and copied[0] is history._orders[-1]
        copied.clear()
        assert list(history.iter_apply_orders()) == expected
        assert len(copied) == len(expected)
        assert list(history.iter_apply_orders(epoch=7)) == []
    finally:
        cluster.close()


def test_returned_record_has_no_mutable_alias_to_verified_history():
    cluster = AssumedLogCluster()
    try:
        operation = cluster.append()
        history = cluster.fixture.histories["local-0"]
        before = history.to_dict()
        selected = next(history.iter_apply_orders())
        selected["body"]["command"]["state"]["operations"][operation["operation_id"]]["version"] = 999
        selected["signatures"][0]["signature"] = "00" * 64
        assert history.to_dict() == before
    finally:
        cluster.close()


@pytest.mark.parametrize("options", [
    {"epoch": True}, {"epoch": -1}, {"epoch": "0"}, {"newest": 1},
    {"require_operations": 1}, {"state_maps": ["anchors"], "state_key": "id"},
    {"state_maps": ("",), "state_key": "id"}, {"state_maps": ("anchors",)},
    {"state_maps": ("anchors",), "state_key": ""}, {"state_key": "id"},
])
def test_lookup_rejects_ambiguous_filter_arguments(options):
    cluster = AssumedLogCluster()
    try:
        with pytest.raises(ProtocolRejected):
            list(cluster.fixture.histories["local-0"].iter_apply_orders(**options))
    finally:
        cluster.close()


def test_relay_uses_earliest_parent_receipt_and_latest_source_without_full_serialization(monkeypatch):
    cluster = AssumedLogCluster()
    try:
        first = complete_round(cluster, "first", owner_seed=601)
        history = cluster.fixture.histories["regional-0"]
        identity = next(iter(cluster.fixture.ledger("regional-0").snapshot()["anchors"]))
        earliest = next(row for row in history.to_dict()["orders"]
                        if identity in row["body"]["command"].get("state", {}).get("anchors", {}))
        complete_round(cluster, "second", owner_seed=602)
        assert history.sequence > earliest["body"]["sequence"]
        for source in cluster.fixture.histories.values():
            deny_full_history(source, monkeypatch)
        assert cluster.relay("regional-0")._included_order(identity) == earliest
        asyncio.run(cluster.relay("regional-0").tick())
        state = cluster.fixture.ledger("global-0").snapshot()
        assert first["operation_id"] in state["operations"]
        assert len(state["operations"]) == 2
        assert cluster.relay("local-0").snapshot()["unacknowledged_originals"] == 0
    finally:
        cluster.close()


def test_relay_lookup_keeps_unexported_checkpoint_barrier_and_checks_each_signature(monkeypatch):
    cluster = AssumedLogCluster()
    try:
        operation = cluster.append()
        fixture = cluster.fixture
        source = fixture.histories["local-0"]
        checkpoint = fixture.checkpoint("local-0", Certificate.from_dict(source.order_record(1)))
        request = {"op": "relay_checkpoint", "checkpoint": checkpoint.to_dict(),
                   "records": cluster.runtimes[fixture.nodes["local-0"][0]].evidence_records()}
        parent = cluster.relay("regional-0")
        with pytest.raises(ProtocolRejected, match="not durably exported"):
            asyncio.run(parent.dispatch(request))
        assert operation["operation_id"] not in fixture.ledger("regional-0").snapshot()["operations"]
        fixture.queue(checkpoint)
        request["records"] = parent.runtime.evidence_records()
        deny_full_history(source, monkeypatch)
        import abobft.continuity as continuity
        original_verifier = continuity.verify_certificate
        verified = []

        def counted(certificate, *args, **kwargs):
            if certificate.purpose == "CHECKPOINT":
                verified.append(certificate.digest)
            return original_verifier(certificate, *args, **kwargs)

        monkeypatch.setattr(continuity, "verify_certificate", counted)
        answer = asyncio.run(parent.dispatch(request))
        assert answer["pending"] is False
        first_count = len(verified)
        assert first_count > 0
        repeated = asyncio.run(parent.dispatch(request))
        assert repeated["parent_order"] == answer["parent_order"]
        assert len(verified) > first_count
        for attack in ("signature", "quorum"):
            changed = deepcopy(request)
            if attack == "signature":
                changed["checkpoint"]["signatures"][0]["signature"] = "00" * 64
            else:
                changed["checkpoint"]["signatures"] = changed["checkpoint"]["signatures"][:1]
            with pytest.raises(ProtocolRejected):
                asyncio.run(parent.dispatch(changed))
        assert parent._included_order(checkpoint.digest) == answer["parent_order"]
    finally:
        cluster.close()


def test_relay_current_epoch_requires_refresh_then_uses_current_epoch_apply(monkeypatch):
    cluster = AssumedLogCluster()
    try:
        fixture = cluster.fixture
        cluster.append()
        fixture.prepare("local-0")
        fixture.activate("local-0", fixture.ready("local-0"))
        history = fixture.histories["local-0"]
        assert history.active.epoch == 1
        assert list(history.iter_apply_orders(epoch=1)) == []
        deny_full_history(history, monkeypatch)
        # The incoming committee's first process is offset four.
        relay = cluster.relay("local-0", offset=4)
        asyncio.run(relay._create_export())
        assert relay.runtime.intents == [{"kind": "checkpoint_refresh"}]
        new_apply = history.order_record(history.sequence)
        assert new_apply["body"]["epoch"] == 1 and new_apply["body"]["command"]["type"] == "APPLY"
        asyncio.run(relay._create_export())
        exported = relay.runtime.intents[-1]
        assert exported["kind"] == "queue_export"
        body = exported["checkpoint"]["body"]
        assert body["epoch"] == 1 and body["source_order"] == Certificate.from_dict(new_apply).digest
        assert canonical(body) == canonical(history.verify_checkpoint(Certificate.from_dict(exported["checkpoint"])))
    finally:
        cluster.close()
