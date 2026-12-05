"""Repeated public telemetry for a *new* calibration campaign.

These unsigned management observations are advisory, not voting certificates or
a Byzantine failure detector.  The caller supplies the independently verified
current Configuration.  No genesis configuration, outcome, fault schedule or
optimizer label is inferred here, and no observation is cached between calls.
"""
from __future__ import annotations

import asyncio
from collections import Counter
from copy import deepcopy
import math
import statistics
import time

from abobft.common import Configuration, ProtocolRejected, canonical
from abobft.stage2.tcp import RPCRejected


SCHEMA = "stage6b/repeated-public-snapshot/v2"
STATUS_FIELDS = ("node", "chain", "epoch", "configuration", "view", "leader",
    "sequence", "active", "pending")


def _require(condition, message):
    if not condition:
        raise ProtocolRejected("Stage 6b public telemetry: " + message)


def _number(value, label):
    _require(type(value) in (int, float) and math.isfinite(value) and value >= 0,
        "finite nonnegative " + label)
    return float(value)


def _configuration(value, chain):
    _require(isinstance(value, Configuration) and value.chain == chain,
        "explicit verified current Configuration for this chain required")
    return value


def _status_reason(status, node, config):
    if not isinstance(status, dict):
        return "missing public status"
    if status.get("node") != node or status.get("chain") != config.chain:
        return "public node identity or chain mismatch"
    if (type(status.get("epoch")) is not int or status["epoch"] != config.epoch
            or status.get("configuration") != config.digest):
        return "public epoch or configuration differs from verified current authority"
    if (type(status.get("view")) is not int or status["view"] < 0
            or type(status.get("sequence")) is not int or status["sequence"] < 0):
        return "invalid public position"
    expected = config.members[(config.members.index(config.leader) + status["view"]) % len(config.members)]
    if status.get("leader") != expected:
        return "public leader inconsistent with current view"
    if type(status.get("active")) is not bool or status["active"] != (node in config.members):
        return "public active membership inconsistent with verified configuration"
    if type(status.get("pending")) is not bool:
        return "invalid public pending flag"
    return None


async def collect_snapshot(deployment, chain, active_configuration, *, rounds=3,
        round_interval_ms=80):
    """Probe all deployed nodes concurrently per round; retain every result.

    RTT is measured on a monotonic clock.  Wall timestamps preserve freshness
    boundaries; any backward wall-clock observation makes the snapshot invalid.
    A ledger read contributes public counts only and is not an outcome feature.
    A cancelled caller is allowed to cancel the in-flight probes normally.
    """
    config = _configuration(active_configuration, chain)
    _require(type(rounds) is int and rounds >= 3, "at least three probe rounds")
    interval = _number(round_interval_ms, "round interval")
    nodes = list(deployment.nodes[chain])
    _require(nodes and all(isinstance(node, str) and node for node in nodes)
        and len(nodes) == len(set(nodes)) and set(config.members) <= set(nodes),
        "unique deployed nodes covering verified committee")
    started = time.time() * 1000
    result = dict(schema=SCHEMA, chain=chain, active_configuration=config.to_dict(),
        started_ms=started, observed_at_ms=None, rounds=[], ledger_metadata=None,
        ledger_error=None, scope="unsigned public probes; no fault or outcome labels")

    async def probe(node):
        began = time.time() * 1000
        before = time.monotonic_ns()
        row = dict(node=node, started_ms=began, observed_at_ms=None,
            available=False, rtt_ms=None, status=None, error=None)
        try:
            value = await deployment.rpc(node, {"op": "probe"}, timeout=.6)
            _require(isinstance(value, dict), "public probe response object")
            status = {key: value.get(key) for key in STATUS_FIELDS}
            canonical(status)
            row.update(available=True, rtt_ms=(time.monotonic_ns() - before) / 1e6,
                status=status)
        except (OSError, ConnectionError, TimeoutError, ProtocolRejected, RPCRejected) as exc:
            row["error"] = type(exc).__name__ + ": " + str(exc)[:256]
        row["observed_at_ms"] = time.time() * 1000
        return row

    for index in range(rounds):
        if index:
            await asyncio.sleep(interval / 1000)
        begin = time.time() * 1000
        values = await asyncio.gather(*(probe(node) for node in nodes))
        result["rounds"].append(dict(index=index, started_ms=begin,
            observed_at_ms=time.time() * 1000, nodes=values))
    # The source is fixed by the supplied authority, never by later outcomes.
    source = config.members[0]
    begin = time.time() * 1000
    try:
        ledger = await deployment.rpc(source, {"op": "ledger"}, timeout=.8)
        _require(isinstance(ledger, dict), "public ledger response object")
        metadata = dict(source_node=source, started_ms=begin,
            observed_at_ms=time.time() * 1000, state_bytes=len(canonical(ledger)))
        for field in ("operations", "pending_exports", "anchors", "receipts"):
            values = ledger.get(field)
            _require(isinstance(values, (dict, list)), "public ledger collection " + field)
            metadata[field + "_count"] = len(values)
        result["ledger_metadata"] = metadata
    except (OSError, ConnectionError, TimeoutError, ProtocolRejected, RPCRejected) as exc:
        result["ledger_error"] = type(exc).__name__ + ": " + str(exc)[:256]
    result["observed_at_ms"] = time.time() * 1000
    # Snapshot creation performs the same structural checks as later readers.
    summary = summarize_snapshot(result, max_age_ms=60000,
        at_ms=result["observed_at_ms"])
    result["nodes"] = summary["nodes"]
    return result


def summarize_snapshot(snapshot, max_age_ms, at_ms):
    """Return robust features or explicit reasons that close advisory support.

    Malformed/nonfinite artifacts raise ProtocolRejected.  Well-formed stale,
    unavailable or inconsistent observations are retained with support=False.
    A responsive standby is described as knowing the CURRENT authority; its
    response is never counted as a vote or a future candidate active quorum.
    """
    _require(isinstance(snapshot, dict) and snapshot.get("schema") == SCHEMA,
        "versioned snapshot schema")
    chain = snapshot.get("chain")
    config = Configuration.from_dict(snapshot.get("active_configuration"))
    _configuration(config, chain)
    age_limit = _number(max_age_ms, "maximum observation age")
    at = _number(at_ms, "decision time")
    started = _number(snapshot.get("started_ms"), "snapshot start")
    ended = _number(snapshot.get("observed_at_ms"), "snapshot completion")
    _require(started <= ended <= at, "snapshot clock boundaries precede decision")
    raw_rounds = snapshot.get("rounds")
    _require(isinstance(raw_rounds, list) and len(raw_rounds) >= 3,
        "at least three raw probe rounds")
    reasons, diagnostics = [], []
    if at - started > age_limit:
        reasons.append("oldest public observation exceeds freshness limit")
    histories, expected_nodes, group_history = {}, None, []
    previous_end = started
    for index, round_ in enumerate(raw_rounds):
        _require(isinstance(round_, dict) and round_.get("index") == index,
            "consecutive probe round identities")
        begin = _number(round_.get("started_ms"), "round start")
        end = _number(round_.get("observed_at_ms"), "round completion")
        _require(previous_end <= begin <= end <= ended, "ordered round clock boundaries")
        previous_end = end
        raw_nodes = round_.get("nodes")
        _require(isinstance(raw_nodes, list) and raw_nodes, "nonempty probe node rows")
        identities = [row.get("node") for row in raw_nodes if isinstance(row, dict)]
        _require(len(identities) == len(raw_nodes)
            and all(isinstance(node, str) and node for node in identities)
            and len(set(identities)) == len(identities), "unique probe node identities")
        if expected_nodes is None:
            expected_nodes = set(identities)
            _require(set(config.members) <= expected_nodes, "all active members retained in every round")
        _require(set(identities) == expected_nodes, "same deployed node set in every round")
        groups = Counter()
        for row in raw_nodes:
            node = row["node"]
            node_begin = _number(row.get("started_ms"), "node probe start")
            node_end = _number(row.get("observed_at_ms"), "node probe completion")
            _require(begin <= node_begin <= node_end <= end, "node clock boundaries inside round")
            _require(type(row.get("available")) is bool, "boolean probe availability")
            if row["available"]:
                _number(row.get("rtt_ms"), "observed monotonic RTT")
            else:
                _require(row.get("rtt_ms") is None, "failed probe cannot invent an RTT")
            issue = (_status_reason(row.get("status"), node, config)
                if row["available"] else "probe unavailable")
            histories.setdefault(node, []).append((row, issue))
            if issue:
                diagnostics.append(dict(round=index, node=node, reason=issue))
            elif node in config.members:
                status = row["status"]
                groups[(status["sequence"], status["view"], status["leader"]) ] += 1
        matches = [key for key, count in groups.items() if count >= config.quorum]
        if len(matches) != 1:
            reasons.append("round " + str(index) + " lacks a matching current-authority position quorum")
            group_history.append(None)
        else:
            group_history.append(matches[0])
    good_groups = [key for key in group_history if key is not None]
    if len({(key[1], key[2]) for key in good_groups}) > 1:
        reasons.append("current quorum view or leader changed across probe rounds")
    if any(after[0] < before[0] for before, after in zip(good_groups, good_groups[1:])):
        reasons.append("current quorum sequence regressed across probe rounds")
    nodes = []
    for node, history in sorted(histories.items()):
        valid = [row for row, issue in history if issue is None]
        rtts = [row["rtt_ms"] for row in valid]
        median = statistics.median(rtts) if rtts else None
        nodes.append(dict(node=node, is_active_member=node in config.members,
            observed_rounds=len(history), valid_rounds=len(valid),
            knowledge_supported=len(valid) == len(raw_rounds),
            median_rtt_ms=median,
            rtt_mad_ms=statistics.median(abs(value - median) for value in rtts) if rtts else None,
            rtt_min_ms=min(rtts) if rtts else None, rtt_max_ms=max(rtts) if rtts else None,
            status=deepcopy(valid[-1]["status"]) if valid else None,
            unsupported_reasons=sorted({issue for _, issue in history if issue})))
    available = [row for row in nodes if row["is_active_member"] and row["knowledge_supported"]]
    view, leader, sequence = None, None, None
    if good_groups:
        sequence, view, leader = good_groups[-1]
    usable = [row for row in available if row["status"]["view"] == view
        and row["status"]["leader"] == leader and row["status"]["sequence"] == sequence]
    if len(usable) < config.quorum:
        reasons.append("insufficient repeatedly observed current-position active members")
    leader_row = next((row for row in usable if row["node"] == leader), None)
    if leader_row is None:
        reasons.append("current-view leader lacks repeated valid observations")
    order = sorted(row["median_rtt_ms"] for row in usable)
    features = dict(active_epoch=config.epoch, active_configuration=config.digest,
        active_sequence=sequence, current_view=view, current_leader=leader,
        active_quorum_rtt_ms=order[config.quorum - 1] if len(order) >= config.quorum else None,
        active_leader_rtt_ms=None if leader_row is None else leader_row["median_rtt_ms"],
        active_leader_rtt_mad_ms=None if leader_row is None else leader_row["rtt_mad_ms"],
        observation_age_ms=at - started,
        active_pending_nodes=sum(row["status"]["pending"] for row in usable))
    canonical(snapshot)
    return dict(schema="stage6b/repeated-public-summary/v2", supported=not reasons,
        unsupported_reasons=list(dict.fromkeys(reasons)), features=features, nodes=nodes,
        candidate_observations=[deepcopy(row) for row in nodes if not row["is_active_member"]],
        round_quorum_positions=[None if row is None else dict(sequence=row[0], view=row[1], leader=row[2])
            for row in group_history], node_diagnostics=diagnostics,
        public_ledger_metadata=deepcopy(snapshot.get("ledger_metadata")),
        scope="unsigned public current-authority observations; standby knowledge is not future quorum certification")
