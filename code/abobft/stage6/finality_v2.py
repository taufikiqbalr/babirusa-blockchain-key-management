"""Read-only, QC-linked observations for the Stage 6b diagnostic campaign.

A QC already contains a signing quorum.  Replica copies are timing observations,
not additional votes or independent trials.  All times remain unsigned recorded
upper bounds.  This extractor verifies ordered certificate/application histories;
the separate stopped-prefix auditor also checks original voting/attestation logs.
"""
from __future__ import annotations

from collections import Counter, defaultdict
from hashlib import sha256
import json
import math
from pathlib import Path
import sqlite3
import tempfile

from abobft.common import Certificate, Configuration, ProtocolRejected, digest, verify_certificate
from abobft.continuity import EpochHistory
from abobft.stage5c.compaction import materialize_audit_database
from abobft.validation import LedgerValidator


def _require(condition, text):
    if not condition:
        raise ProtocolRejected("stage6b finality: " + text)


def _number(value, label):
    _require(type(value) in (int, float) and math.isfinite(value), "finite " + label)
    return float(value)


def _sha(path):
    return sha256(Path(path).read_bytes()).hexdigest()


def _inventory(directory):
    return {str(path.relative_to(directory)): _sha(path)
        for path in sorted(directory.rglob("replica.sqlite*")) if path.is_file()}


def _load_histories(directory, case):
    """Materialize all replicas only on copies and authenticate the signed union."""
    configs, nodes, input_hashes = {}, {}, {}
    registry = None
    for path in sorted(directory.glob("*.config.json")):
        config = json.loads(path.read_text())
        if "genesis" not in config:
            continue
        chain = config["genesis"]["chain"]
        _require(chain not in configs, "duplicate chain configuration")
        configs[chain] = config
        registry = config["registry"] if registry is None else registry
        _require(config["registry"] == registry, "inconsistent pinned registry")
        input_hashes[str(path.relative_to(directory))] = _sha(path)
        for node in config["addresses"]:
            _require(node not in nodes and node in registry, "ambiguous replica identity")
            nodes[node] = chain
    _require(bool(configs) and set(registry) == set(nodes), "complete pinned replica roster")
    _require(case.get("public_registry", registry) == registry, "case registry differs from pinned registry")
    roots = {chain: config["genesis"] for chain, config in configs.items()}
    initials = {chain: config["initial_state"] for chain, config in configs.items()}
    parents = next(iter(configs.values())).get("parents", {})
    for config in configs.values():
        _require(config.get("genesis_by_chain", roots) == roots
            and config.get("initial_states", initials) == initials
            and config.get("parents", {}) == parents, "inconsistent pinned dependency roots")
    before = _inventory(directory)
    own, union, materialization, retained_certificates = {}, {}, {}, []

    def remember(chain, raw):
        cert = Certificate.from_dict(raw)
        body = cert.body
        _require(chain in configs and body.get("chain") == chain
            and type(body.get("sequence")) is int and body["sequence"] > 0, "ORDER chain/position")
        key = chain, body["sequence"]
        _require(key not in union or union[key].digest == cert.digest, "conflicting retained ORDER contents")
        union[key] = cert
        retained_certificates.append((key, cert))

    try:
        with tempfile.TemporaryDirectory(prefix="stage6b-finality-copies-") as temporary:
            for node, chain in sorted(nodes.items()):
                relative = Path(node.replace("/", "_")) / "replica.sqlite"
                source, target = directory / relative, Path(temporary) / relative
                _require(source.is_file(), "missing replica journal: " + node)
                materialization[node] = materialize_audit_database(source, target)
                with sqlite3.connect(target.resolve().as_uri() + "?mode=ro", uri=True) as db:
                    state = json.loads(db.execute("SELECT value FROM state WHERE id=1").fetchone()[0])
                    tables = {row[0] for row in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
                    if "metadata" in tables:
                        row = db.execute("SELECT value FROM metadata WHERE key='identity'").fetchone()
                        _require(row is not None, "missing journal identity")
                        identity = json.loads(row[0])
                        _require(identity.get("node") == node and identity.get("registry") == registry
                            and identity.get("genesis") == Configuration.from_dict(roots[chain]).digest,
                            "journal identity differs from pinned replica")
                    own[node] = state["history"]
                    _require(isinstance(own[node], list), "replica history list")
                    for sequence, raw in enumerate(own[node], 1):
                        _require(raw["body"]["sequence"] == sequence, "noncontiguous own journal prefix")
                        remember(chain, raw)
                    if "stage2_proof_events" in tables:
                        for encoded, in db.execute("SELECT records FROM stage2_proof_events ORDER BY id"):
                            for row in json.loads(encoded):
                                remember(row["chain"], row["certificate"])
    finally:
        _require(_inventory(directory) == before, "original journal/sidecar bytes or inventory changed")
    input_hashes.update(before)
    histories = {}
    for chain, config in configs.items():
        histories[chain] = EpochHistory(Configuration.from_dict(roots[chain]), registry,
            application_state=initials[chain],
            application_validator=LedgerValidator(chain, histories, parents) if config.get("ledger") else None)
    remaining, records, configurations = dict(union), {}, defaultdict(dict)
    while remaining:
        progressed = False
        for chain, history in histories.items():
            key = chain, history.sequence + 1
            if key not in remaining:
                continue
            cert = remaining[key]
            active = history.active
            try:
                history.apply_order(cert)
            except ProtocolRejected:
                continue
            configurations[chain][active.epoch] = active
            state = history.machine.application_state
            # State, rather than telemetry's often-empty operation_ids field,
            # establishes originals in cumulative checkpoint/ANCHOR payloads.
            originals = state.get("operations", {})
            _require(isinstance(originals, dict), "application original-operation map")
            anchors = state.get("anchors", {})
            for raw in anchors.values():
                checkpoint = Certificate.from_dict(raw)
                source = checkpoint.body["chain"]
                body = histories[source].verify_checkpoint(checkpoint)
                _require(set(body["operation_ids"]) <= set(originals), "ANCHOR originals absent from applied state")
            records[key] = dict(certificate=cert, authority=active,
                originals=dict(originals), exports=dict(state.get("pending_exports", {})),
                anchors=dict(anchors), receipts=dict(state.get("receipts", {})))
            del remaining[key]
            progressed = True
        _require(progressed, "retained ORDER union has no valid causal application replay")
    for chain, history in histories.items():
        configurations[chain][history.active.epoch] = history.active
    # Content identity intentionally ignores signer subsets.  Authenticate all
    # retained variants, including ones superseded by another replica's copy.
    for key, cert in retained_certificates:
        verify_certificate(cert, records[key]["authority"], registry, "ORDER")
    return dict(configs=configs, nodes=nodes, parents=parents, histories=histories,
        own=own, records=records, configurations=configurations, hashes=input_hashes,
        materialization=materialization, raw_journals_unchanged=True)


def _events(directory, case, cutoff, verified):
    rows, hashes, coverage, identities = [], {}, Counter(), set()
    for path in sorted(directory.rglob("observations.jsonl")):
        name = str(path.relative_to(directory))
        hashes[name] = _sha(path)
        expected_node = next((node for node in verified["nodes"]
            if Path(name).parent == Path(node.replace("/", "_"))), None)
        _require(expected_node is not None, "telemetry file outside pinned replica roster")
        for line_number, line in enumerate(path.read_text().splitlines(), 1):
            try:
                row = json.loads(line)
            except json.JSONDecodeError as exc:
                raise ProtocolRejected("stage6b finality: malformed telemetry JSON") from exc
            _require(row.get("trace_id") == case["trace_id"], "mixed telemetry trace")
            _require(row.get("node") == expected_node
                and row.get("chain") == verified["nodes"][expected_node], "telemetry file identity mismatch")
            identity = row.get("event_id")
            _require(isinstance(identity, str) and identity not in identities, "distinct telemetry event identities")
            identities.add(identity)
            at = _number(row.get("wall_ms"), "telemetry wall time")
            if at > cutoff:
                coverage["events_after_administrative_cutoff"] += 1
                continue
            rows.append(dict(row, _evidence=dict(path=name, sha256=hashes[name], line=line_number, event_id=identity)))
    rows.sort(key=lambda row: (row["wall_ms"], row["event_id"]))
    return rows, hashes, coverage


def _role(node, authority, configurations):
    if node in authority.members:
        return "authorized_active_member"
    if any(epoch < authority.epoch and node in config.members for epoch, config in configurations.items()):
        return "retired_member_sync"
    return "learner_sync"


def _link_finalizations(events, verified):
    linked, order_rows, coverage = [], [], Counter()
    proposals = defaultdict(list)
    for event in events:
        if event["kind"] == "proposal_observed":
            proposals[(event["node"], event.get("sequence"), event.get("command_digest"))].append(event)
    for event in events:
        if event["kind"] != "order_finalized":
            continue
        node, chain, sequence = event["node"], event["chain"], event.get("sequence")
        _require(type(sequence) is int and 1 <= sequence <= len(verified["own"][node]),
            "finalize event outside same replica retained history")
        cert = Certificate.from_dict(verified["own"][node][sequence - 1])
        record = verified["records"][(chain, sequence)]
        body, authority = cert.body, record["authority"]
        _require(event.get("certificate_digest") == cert.digest == record["certificate"].digest,
            "finalize event certificate digest differs from actual ORDER")
        _require(event.get("epoch") == body["epoch"] and event.get("configuration") == body["configuration"]
            and event.get("command_digest") == digest(body["command"])
            and event.get("command_type") == body["command"]["type"], "finalize event context differs from actual ORDER")
        role = _role(node, authority, verified["configurations"][chain])
        candidates = [row for row in proposals[(node, sequence, event["command_digest"]) ]
            if row["wall_ms"] <= event["wall_ms"]
            and type(row.get("monotonic_ns")) is int and type(event.get("monotonic_ns")) is int
            and row["monotonic_ns"] <= event["monotonic_ns"]]
        proposal = min(candidates, key=lambda row: row["monotonic_ns"]) if candidates else None
        reported_duration = event.get("proposal_to_final_ms")
        measured_duration = None
        if role == "authorized_active_member" and proposal is not None and reported_duration is not None:
            reported_duration = _number(reported_duration, "proposal-to-final duration")
            _require(reported_duration >= 0, "nonnegative proposal-to-final duration")
            first_ns = proposal.get("first_proposal_ns", proposal["monotonic_ns"])
            _require(type(first_ns) is int and first_ns <= proposal["monotonic_ns"], "local proposal start boundary")
            measured_duration = (event["monotonic_ns"] - first_ns) / 1e6
            # Recorder.write occurs just after the measured expression.  Keep
            # the expression's exact recorded duration and independently bound
            # it by the timestamp of that same process's recorder call.
            _require(reported_duration <= measured_duration + 1e-6, "duration exceeds same-process recorder interval")
            status = "complete_active_proposal_interval"
        elif role == "authorized_active_member":
            status = "active_qc_observed_without_local_proposal_interval"
        else:
            status = "sync_observation_not_a_voting_start_failure"
        coverage[role] += 1
        coverage[status] += 1
        row = dict(chain=chain, node=node, sequence=sequence, epoch=body["epoch"],
            configuration=authority.digest, certificate_digest=cert.digest,
            command_type=body["command"]["type"], role=role, status=status,
            observed_at_ms=event["wall_ms"], duration_ms=reported_duration if status.startswith("complete_") else None,
            event_observed=True, local_proposal_observed=proposal is not None,
            evidence=[event["_evidence"]] + ([] if proposal is None else [proposal["_evidence"]]),
            scope="unsigned recorded QC observation; local voting interval only when a matching active-member proposal is recorded")
        order_rows.append(row)
        linked.append(dict(event=event, record=record, row=row))
    return linked, order_rows, coverage


def _operation_endpoint(operation, chain, endpoint, event, cutoff, horizon):
    issued = _number(operation["issued_ms"], "planned original issue")
    after = issued > cutoff
    at = None if event is None else event["observed_at_ms"]
    _require(at is None or issued <= at <= cutoff, "original observation outside planned follow-up")
    duration = None if after else (cutoff if at is None else at) - issued
    mature = not after and cutoff - issued >= horizon
    restricted = None if duration is None or (at is None and not mature) else min(duration, horizon)
    row = dict(operation_id=operation["operation_id"], kind=operation.get("kind"), source_chain=operation["source_chain"],
        chain=chain, tier=chain.split("-")[0], endpoint=endpoint, issued_ms=issued, visible_ms=at,
        duration_ms=duration, event_observed=event is not None, censor_at_ms=None if event is not None else cutoff,
        planned_after_stop=after, horizon_ms=horizon, mature_followup=mature, restricted_cost_ms=restricted,
        scope="unsigned first recorded authorized-active QC observation upper bound" if endpoint == "active_committee_qc"
            else "unchanged fixed-v01 first-poll remote-reader visibility upper bound")
    if event is not None:
        row.update({key: event[key] for key in ("observing_node", "certificate_digest", "epoch", "configuration", "evidence") if key in event})
    return row


def _dependency_rows(case, verified, events, linked, cutoff, cohort):
    """Every checkpoint's downstream stages remain visible after upstream gaps."""
    checkpoints, exports, anchors, receipts = {}, {}, {}, {}
    admissions = defaultdict(list)
    for item in linked:
        event, record = item["event"], item["record"]
        for identity, entry in record["exports"].items():
            cert = Certificate.from_dict(entry["checkpoint"])
            _require(identity == cert.digest, "export identity differs from checkpoint")
            checkpoints[identity] = cert
            exports.setdefault(identity, event)
        for identity, raw in record["anchors"].items():
            cert = Certificate.from_dict(raw)
            _require(identity == cert.digest, "anchor identity differs from checkpoint")
            checkpoints[identity] = cert
            anchors.setdefault((identity, event["node"]), event)
        for identity, receipt in record["receipts"].items():
            cert = Certificate.from_dict(receipt["checkpoint"])
            _require(identity == cert.digest, "receipt identity differs from checkpoint")
            checkpoints[identity] = cert
            receipts.setdefault((identity, event["node"]), event)
    for event in events:
        if event["kind"] == "intent_admitted" and event.get("intent_kind") in {"accept_checkpoint", "parent_receipt"}:
            identity = event.get("checkpoint_digest")
            if identity in checkpoints:
                cert = checkpoints[identity]
                expected_chain = cert.body["destination_chain"] if event["intent_kind"] == "accept_checkpoint" else cert.body["chain"]
                _require(event["chain"] == expected_chain, "checkpoint admission on wrong chain")
                admissions[(identity, event["intent_kind"])].append(event)
    result = []

    def add(identity, component, chain, start, end, *, upstream):
        if start is None:
            status = "not_started_upstream" if end is None else "missing_start_boundary"
            duration = None
        elif end is None:
            status, duration = "right_censored", cutoff - start["wall_ms"]
        elif end["wall_ms"] < start["wall_ms"]:
            status, duration = "negative_or_discontinuous_boundary", None
        else:
            status, duration = "complete", end["wall_ms"] - start["wall_ms"]
        if component == "source_export" and start is not None:
            status, duration = "observed_boundary", None
        result.append(dict(checkpoint_digest=identity, chain=chain, component=component, status=status,
            duration_ms=duration, start_ms=None if start is None else start["wall_ms"],
            end_ms=None if end is None else end["wall_ms"],
            censor_at_ms=cutoff if status == "right_censored" else None,
            event_observed=status in {"complete", "observed_boundary"}, upstream_requirement=upstream,
            evidence=[row["_evidence"] for row in (start, end) if row is not None],
            scope="descriptive common-host stage boundary; missing dependencies are retained, never zero"))

    covered = set()
    selected_ids = {row["operation_id"] for row in cohort}
    for identity, cert in sorted(checkpoints.items()):
        body = cert.body
        source, parent = body["chain"], body["destination_chain"]
        if not selected_ids.intersection(body["operation_ids"]):
            continue
        for original in selected_ids.intersection(body["operation_ids"]):
            covered.add((original, source, parent))
        source_event = exports.get(identity)
        accepts = admissions[(identity, "accept_checkpoint")]
        accept = accepts[0] if accepts else None
        any_anchor = min((row for (cp, _), row in anchors.items() if cp == identity),
            key=lambda row: row["wall_ms"], default=None)
        anchor = any_anchor if accept is None else anchors.get((identity, accept["node"]))
        receipt_admissions = admissions[(identity, "parent_receipt")]
        receipt_admission = receipt_admissions[0] if receipt_admissions else None
        receipt = (min((row for (cp, _), row in receipts.items() if cp == identity),
            key=lambda row: row["wall_ms"], default=None) if receipt_admission is None
            else receipts.get((identity, receipt_admission["node"])))
        # Export presence is itself a QC-linked observed boundary, not an
        # artificial duration measured from an unknown construction start.
        add(identity, "source_export", source, source_event, source_event, upstream="QC-linked queued export observation")
        add(identity, "forward_edge", source, source_event, accept, upstream="source_export")
        add(identity, "parent_anchor", parent, accept, anchor, upstream="parent durable admission on the same admitting node")
        add(identity, "receipt_discovery", source, any_anchor, receipt_admission, upstream="any QC-linked parent anchor")
        add(identity, "receipt_order", source, receipt_admission, receipt, upstream="source receipt admission on the same admitting node")
    for operation in cohort:
        source = operation["source_chain"]
        visited = set()
        while source in verified["parents"]:
            _require(source not in visited, "cyclic dependency topology")
            visited.add(source)
            parent = verified["parents"][source]
            if (operation["operation_id"], source, parent) not in covered:
                for component in ("source_export", "forward_edge", "parent_anchor", "receipt_discovery", "receipt_order"):
                    result.append(dict(checkpoint_digest=None, operation_id=operation["operation_id"],
                        source_chain=source, parent_chain=parent, chain=parent if component == "parent_anchor" else source,
                        component=component, status="not_started_upstream", duration_ms=None, start_ms=None, end_ms=None,
                        censor_at_ms=None, event_observed=False, upstream_requirement="no matching checkpoint observed for this original/edge",
                        evidence=[], scope="all-offered dependency coverage; not a zero-duration component sample"))
            source = parent
    return result


def extract_finality(directory, *, cohort_filter="all"):
    """Extract all/postdecision originals without modifying any input bytes.

    New cases use ``cohort_tags``; old cases select postdecision work by its
    predeclared planned issue offset.  ``all_original_endpoints`` always retains
    the full offered denominator, even when the requested summary excludes warmup.
    """
    _require(cohort_filter in {"all", "postdecision"}, "known cohort filter")
    directory = Path(directory)
    case = json.loads((directory / "case.json").read_text())
    cutoff = _number(case["administratively_observed_until_ms"], "administrative cutoff")
    origin = _number(case["offered_start_ms"], "offered origin")
    item = case.get("prespecified_item", case.get("trace_plan", {}))
    decision = origin + _number(item.get("decision_offset_ms", case.get("decision_offset_ms", 0)), "planned decision offset")
    horizon = _number(case.get("deadline_ms", item.get("deadline_ms", 8000)), "restricted endpoint horizon")
    _require(horizon > 0, "positive endpoint horizon")
    all_cohort = case["cohort"]
    identities = [row["operation_id"] for row in all_cohort]
    _require(len(identities) == len(set(identities)), "distinct offered originals")
    tags = case.get("cohort_tags", {})
    _require(set(tags) <= set(identities) and set(tags.values()) <= {"warmup", "postdecision"}, "cohort tag identities/values")
    cohort = [row for row in all_cohort if cohort_filter == "all" or
        (tags.get(row["operation_id"]) == "postdecision" if row["operation_id"] in tags else row["issued_ms"] >= decision)]
    verified = _load_histories(directory, case)
    events, event_hashes, coverage = _events(directory, case, cutoff, verified)
    linked, orders, role_coverage = _link_finalizations(events, verified)
    coverage.update(role_coverage)
    earliest = {}
    cohort_by_id = {row["operation_id"]: row for row in all_cohort}
    for item in linked:
        if item["row"]["role"] != "authorized_active_member":
            continue
        event, record = item["event"], item["record"]
        for identity, operation in record["originals"].items():
            if identity not in cohort_by_id:
                continue
            _require(operation == cohort_by_id[identity], "QC original differs from exact offered operation")
            earliest.setdefault((event["chain"], identity), dict(observed_at_ms=event["wall_ms"],
                observing_node=event["node"], certificate_digest=item["row"]["certificate_digest"],
                epoch=item["row"]["epoch"], configuration=item["row"]["configuration"], evidence=[event["_evidence"]]))
    polls = {}
    for event in case.get("service_observations", []):
        chain, node, identity = event["chain"], event["observing_node"], event["operation_id"]
        _require(verified["nodes"].get(node) == chain and identity in cohort_by_id, "poll admitted observer/original")
        if node != chain + "/v01":
            coverage["non_fixed_observer_polls_excluded"] += 1
            continue
        at = _number(event["observed_at_ms"], "fixed observer poll time")
        _require(at <= cutoff, "fixed observer poll after cutoff")
        sequence = event.get("verified_sequence_upper_bound")
        _require(type(sequence) is int and 1 <= sequence <= len(verified["own"][node]), "poll outside observer's retained prefix")
        record = verified["records"][(chain, sequence)]
        _require(record["certificate"].digest == event.get("observed_head")
            and record["originals"].get(identity) == cohort_by_id[identity], "poll head/original differs from verified prefix")
        key = chain, identity
        row = dict(observed_at_ms=at, observing_node=node, certificate_digest=record["certificate"].digest,
            epoch=record["authority"].epoch, configuration=record["authority"].digest,
            evidence=[dict(path="case.json", sha256=_sha(directory / "case.json"), poll_operation_id=identity, poll_chain=chain)])
        if key not in polls or at < polls[key]["observed_at_ms"]:
            polls[key] = row
    endpoints = []
    for operation in all_cohort:
        chain, visited = operation["source_chain"], set()
        while True:
            _require(chain in verified["configs"] and chain not in visited, "offered source reaches pinned acyclic hierarchy")
            visited.add(chain)
            for endpoint, index in (("active_committee_qc", earliest), ("fixed_remote_v01_poll", polls)):
                row = _operation_endpoint(operation, chain, endpoint, index.get((chain, operation["operation_id"])), cutoff, horizon)
                row["cohort"] = tags.get(operation["operation_id"], "postdecision" if operation["issued_ms"] >= decision else "warmup")
                endpoints.append(row)
            if chain not in verified["parents"]:
                break
            chain = verified["parents"][chain]
    selected_ids = {row["operation_id"] for row in cohort}
    dependencies = _dependency_rows(case, verified, events, linked, cutoff, all_cohort)
    coverage.update("dependency_" + row["status"] for row in dependencies)
    hashes = dict(verified["hashes"], **event_hashes)
    hashes["case.json"] = _sha(directory / "case.json")
    _require(all(_sha(directory / name) == expected for name, expected in hashes.items()), "input bytes changed during extraction")
    return dict(schema="stage6b/qc-linked-finality/v2", trace_id=case["trace_id"], cohort_filter=cohort_filter,
        all_offered_count=len(all_cohort), selected_offered_count=len(cohort), cutoff_ms=cutoff, decision_ms=decision,
        all_original_endpoints=endpoints,
        original_endpoints=[row for row in endpoints if row["operation_id"] in selected_ids],
        order_observations=orders, dependency_coverage=dependencies,
        coverage=dict(coverage), source_sha256=hashes, materialization=verified["materialization"],
        original_journals_and_sidecars_unchanged=True,
        limitations=["Recorded wall-clock times are unsigned; earliest retained QC observation is not exact physical commit time",
            "One valid ORDER QC already attests its signing quorum; replica observations are not votes or independent trials",
            "Only observations by that ORDER's authorized active committee enter the active-QC endpoint; learner/retired sync is separately classified",
            "Fixed v01 remote-reader visibility is retained separately, including retired-replica catch-up after switching",
            "Certificate/application replay does not replace the independent stopped-prefix stable-vote/attestation audit",
            "No component duration is invented when a dependency or start boundary is missing; receipt work may overlap forward work"])
