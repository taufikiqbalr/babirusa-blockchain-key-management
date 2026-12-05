from copy import deepcopy
import asyncio
from types import SimpleNamespace

import pytest

from abobft.common import Configuration, ProtocolRejected
from abobft.stage2.tcp import RPCRejected
from abobft.stage6.telemetry_v2 import SCHEMA, collect_snapshot, summarize_snapshot


def _config(epoch=2):
    return Configuration("global-0", epoch,
        tuple(f"global-0/v{i:02}" for i in range(4)), "global-0/v01",
        "a" * 64 if epoch else "")


def _status(config, node, *, view=2, sequence=8):
    return dict(node=node, chain=config.chain, epoch=config.epoch,
        configuration=config.digest, sequence=sequence, view=view,
        leader=config.members[(config.members.index(config.leader) + view) % 4],
        active=node in config.members, pending=False)


def _snapshot():
    config = _config()
    rounds = []
    for i, rtt in enumerate((10., 20., 100.)):
        begin = 1000. + 200. * i
        nodes = [dict(node=f"global-0/v{j:02}", started_ms=begin + 1,
            observed_at_ms=begin + 110, available=True, rtt_ms=rtt + j,
            status=_status(config, f"global-0/v{j:02}"), error=None)
            for j in range(8)]
        rounds.append(dict(index=i, started_ms=begin, observed_at_ms=begin + 120, nodes=nodes))
    return dict(schema=SCHEMA, chain=config.chain, active_configuration=config.to_dict(),
        started_ms=999., observed_at_ms=1600., rounds=rounds,
        ledger_metadata=dict(source_node="global-0/v00", operations_count=3,
            pending_exports_count=2), ledger_error=None)


def _summarize(snapshot):
    return summarize_snapshot(snapshot, max_age_ms=1000, at_ms=1700)


def _all_status(snapshot, change):
    for round_ in snapshot["rounds"]:
        for node in round_["nodes"]:
            change(node["status"])


def test_repeated_median_mad_and_dynamic_leader_come_from_current_verified_epoch():
    snap = _snapshot()
    original = deepcopy(snap)
    summary = _summarize(snap)
    assert summary["supported"]
    assert summary["features"]["current_leader"] == "global-0/v03"
    assert summary["features"]["current_view"] == 2
    assert summary["features"]["active_epoch"] == 2
    assert summary["features"]["active_quorum_rtt_ms"] == 22
    assert summary["features"]["active_leader_rtt_ms"] == 23
    assert summary["features"]["active_leader_rtt_mad_ms"] == 10
    assert summary["features"]["observation_age_ms"] == 701
    assert snap == original  # Repeated summarization never mutates raw evidence.


def test_standbys_are_current_knowledge_observations_never_future_active_quorum():
    summary = _summarize(_snapshot())
    assert len(summary["candidate_observations"]) == 4
    assert all(row["knowledge_supported"] and not row["is_active_member"]
        and row["status"]["active"] is False for row in summary["candidate_observations"])
    assert "candidate_quorum_available" not in summary["features"]


@pytest.mark.parametrize("field,bad", [
    ("epoch", 0), ("configuration", "b" * 64), ("chain", "regional-0"),
    ("node", "global-0/forged"), ("leader", "global-0/v00"), ("view", -1),
    ("sequence", True), ("active", False), ("pending", None),
])
def test_responsive_wrong_context_cannot_create_a_current_quorum(field, bad):
    snap = _snapshot()
    _all_status(snap, lambda status: status.update({field: bad}))
    summary = _summarize(snap)
    assert not summary["supported"]
    assert summary["node_diagnostics"]
    assert summary["features"]["active_quorum_rtt_ms"] is None


def test_one_lagging_follower_does_not_destroy_a_repeated_matching_quorum():
    snap = _snapshot()
    for round_ in snap["rounds"]:
        round_["nodes"][0]["status"]["epoch"] = 1
    summary = _summarize(snap)
    assert summary["supported"]
    assert summary["features"]["active_quorum_rtt_ms"] == 23
    assert summary["nodes"][0]["knowledge_supported"] is False


def test_unavailable_current_leader_closes_support_even_with_three_followers():
    snap = _snapshot()
    for round_ in snap["rounds"]:
        round_["nodes"][3].update(available=False, rtt_ms=None, status=None)
    summary = _summarize(snap)
    assert not summary["supported"]
    assert "current-view leader lacks repeated valid observations" in summary["unsupported_reasons"]
    assert summary["features"]["active_leader_rtt_ms"] is None


def test_conflicting_current_views_cannot_be_combined_across_rounds():
    snap = _snapshot()
    for node in snap["rounds"][1]["nodes"]:
        node["status"].update(view=1, leader="global-0/v02")
    summary = _summarize(snap)
    assert not summary["supported"]
    assert "current quorum view or leader changed across probe rounds" in summary["unsupported_reasons"]


def test_two_two_view_split_has_no_current_quorum():
    snap = _snapshot()
    for round_ in snap["rounds"]:
        for node in round_["nodes"][:2]:
            node["status"].update(view=1, leader="global-0/v02")
    summary = _summarize(snap)
    assert not summary["supported"]
    assert all(row is None for row in summary["round_quorum_positions"])


def test_same_view_at_different_positions_does_not_create_quorum():
    snap = _snapshot()
    for round_ in snap["rounds"]:
        for index, node in enumerate(round_["nodes"][:4]):
            node["status"]["sequence"] = index
    assert not _summarize(snap)["supported"]


def test_position_progress_is_allowed_but_regression_is_rejected():
    snap = _snapshot()
    for index, round_ in enumerate(snap["rounds"]):
        for node in round_["nodes"]:
            node["status"]["sequence"] = 8 + index
    assert _summarize(snap)["supported"]
    for node in snap["rounds"][2]["nodes"]:
        node["status"]["sequence"] = 7
    summary = _summarize(snap)
    assert not summary["supported"]
    assert "current quorum sequence regressed across probe rounds" in summary["unsupported_reasons"]


def test_freshness_uses_oldest_probe_not_last_round_or_ledger_read():
    snap = _snapshot()
    result = summarize_snapshot(snap, max_age_ms=700, at_ms=1700)
    assert not result["supported"]  # Last round completed only 180 ms ago.
    assert "oldest public observation exceeds freshness limit" in result["unsupported_reasons"]


@pytest.mark.parametrize("bad", [float("nan"), float("inf"), -1, True])
def test_nonfinite_negative_or_boolean_rtt_is_not_a_fast_node(bad):
    snap = _snapshot()
    snap["rounds"][0]["nodes"][0]["rtt_ms"] = bad
    with pytest.raises(ProtocolRejected):
        _summarize(snap)


def test_failed_probe_cannot_have_fabricated_zero_latency():
    snap = _snapshot()
    snap["rounds"][0]["nodes"][0].update(available=False, rtt_ms=0, status=None)
    with pytest.raises(ProtocolRejected, match="failed probe cannot invent"):
        _summarize(snap)


def test_duplicate_node_cannot_count_twice_towards_a_quorum():
    snap = _snapshot()
    snap["rounds"][0]["nodes"][1] = deepcopy(snap["rounds"][0]["nodes"][0])
    with pytest.raises(ProtocolRejected, match="unique probe node"):
        _summarize(snap)


def test_backwards_clock_or_future_snapshot_is_rejected():
    snap = _snapshot()
    snap["rounds"][1]["nodes"][0]["observed_at_ms"] = 1000
    with pytest.raises(ProtocolRejected, match="clock boundaries"):
        _summarize(snap)
    with pytest.raises(ProtocolRejected, match="precede decision"):
        summarize_snapshot(_snapshot(), max_age_ms=1000, at_ms=1500)


def test_absent_standby_is_retained_but_cannot_claim_candidate_knowledge():
    snap = _snapshot()
    for round_ in snap["rounds"]:
        round_["nodes"][4].update(available=False, rtt_ms=None, status=None)
    summary = _summarize(snap)
    assert summary["supported"]  # Current quorum still observed; candidate check is separate.
    candidate = next(row for row in summary["candidate_observations"] if row["node"].endswith("04"))
    assert not candidate["knowledge_supported"]
    assert candidate["median_rtt_ms"] is None


def test_real_async_collector_runs_nodes_concurrently_preserves_rounds_and_public_metadata():
    async def scenario():
        config = _config()
        active, peak, calls = 0, 0, []

        async def rpc(node, request, timeout):
            nonlocal active, peak
            calls.append((node, request["op"]))
            if request["op"] == "ledger":
                return dict(operations={"original": {}}, pending_exports={"cp": {}}, anchors={}, receipts={})
            active += 1
            peak = max(peak, active)
            try:
                await asyncio.sleep(.001)
                return _status(config, node)
            finally:
                active -= 1

        deployment = SimpleNamespace(nodes={config.chain: [f"global-0/v{i:02}" for i in range(8)]}, rpc=rpc)
        snap = await collect_snapshot(deployment, config.chain, config, round_interval_ms=0)
        assert peak == 8
        assert len(snap["rounds"]) == 3
        assert len([row for row in calls if row[1] == "probe"]) == 24
        assert calls[-1] == ("global-0/v00", "ledger")
        assert snap["ledger_metadata"]["pending_exports_count"] == 1
        assert snap["ledger_metadata"]["operations_count"] == 1
        assert summarize_snapshot(snap, 2000, snap["observed_at_ms"])["supported"]

    asyncio.run(scenario())


def test_rpc_rejections_and_optional_ledger_failure_remain_explicit():
    async def scenario():
        config = _config()

        async def rpc(node, request, timeout):
            if request["op"] == "ledger" or node.endswith("v04"):
                raise RPCRejected("research fixture unavailable")
            return _status(config, node)

        deployment = SimpleNamespace(nodes={config.chain: [f"global-0/v{i:02}" for i in range(8)]}, rpc=rpc)
        snap = await collect_snapshot(deployment, config.chain, config, round_interval_ms=0)
        assert snap["ledger_metadata"] is None and "RPCRejected" in snap["ledger_error"]
        failed = snap["rounds"][0]["nodes"][4]
        assert failed["available"] is False and failed["rtt_ms"] is None
        assert summarize_snapshot(snap, 2000, snap["observed_at_ms"])["supported"]

    asyncio.run(scenario())


def test_collect_requires_explicit_current_configuration_and_unique_deployed_nodes():
    async def scenario():
        config = _config()
        deployment = SimpleNamespace(nodes={config.chain: list(config.members)})
        with pytest.raises(ProtocolRejected, match="explicit verified current Configuration"):
            await collect_snapshot(deployment, config.chain, config.to_dict())
        deployment.nodes[config.chain].append(config.members[0])
        with pytest.raises(ProtocolRejected, match="unique deployed nodes"):
            await collect_snapshot(deployment, config.chain, config)
        with pytest.raises(ProtocolRejected, match="at least three"):
            await collect_snapshot(deployment, config.chain, config, rounds=2)

    asyncio.run(scenario())
