"""Independent stopped-prefix audit for censored Stage 5 service runs.

Unlike the functional-case auditors, lagging replicas and unfinished requests
are valid outcomes. Every retained prefix is replayed with its own durable
dependency interleaving. No votes, search, keys, or network actions are issued.
"""
from __future__ import annotations

from collections import defaultdict
from hashlib import sha256
import json
from pathlib import Path
import sqlite3

from abobft.common import Certificate, Configuration, ProtocolRejected, digest, verify_certificate
from abobft.continuity import ContinuityLedger, EpochHistory, checkpoint_content
from abobft.stage2.application import Stage2Adapter
from abobft.stage2.evidence import _nested_certificates, _single_vote, audit_commit_proof
from abobft.stage2.wire import verify_message
from abobft.stage4.audit import audit_search_result, _forecast, _check_forecast, _equal, _number
from abobft.validation import LedgerValidator
from .metrics import evaluate_run


def _require(condition, explanation):
    if not condition:
        raise ProtocolRejected("stage-five saved prefix: " + explanation)


def audit_case(case, directory):
    """Replay saved actual QCs and recompute all-offered service endpoints."""
    try:
        return _audit_case(case, Path(directory))
    except (KeyError, TypeError, ValueError, AttributeError, IndexError, sqlite3.Error) as exc:
        if isinstance(exc, ProtocolRejected):
            raise
        raise ProtocolRejected("stage-five saved prefix: malformed retained input") from exc


def _audit_case(case, directory):
    configs, nodes, config_hashes = {}, {}, {}
    registry = None
    for path in sorted(directory.glob("*.config.json")):
        raw = path.read_bytes()
        config = json.loads(raw)
        chain = config["genesis"]["chain"]
        _require(chain not in configs, "duplicate chain configuration")
        configs[chain] = config
        if registry is None:
            registry = config["registry"]
        _require(config["registry"] == registry, "registry differs between chains")
        for node in config["addresses"]:
            _require(node not in nodes and node in registry, "ambiguous process identity")
            nodes[node] = chain
        config_hashes[path.name] = sha256(raw).hexdigest()
    _require(bool(configs) and set(registry) == set(nodes), "complete pinned process roster")
    roots = {chain: config["genesis"] for chain, config in configs.items()}
    initials = {chain: config["initial_state"] for chain, config in configs.items()}
    parents = next(iter(configs.values())).get("parents", {})
    for config in configs.values():
        _require(config["genesis_by_chain"] == roots and config["initial_states"] == initials
                 and config.get("parents", {}) == parents, "dependency roots/topology differ")
    public = case.get("public_registry")
    _require(public is None or public == registry, "declared public registry differs")

    union, own_states, raw_journals, adapters, positions = {}, {}, {}, {}, {}
    snapshots, journal_hashes = {}, {}
    def remember(row):
        cert = Certificate.from_dict(row["certificate"])
        chain = row["chain"]
        _require(chain in configs and cert.body["chain"] == chain, "public record chain")
        key = (chain, cert.body["sequence"])
        previous = union.get(key)
        _require(previous is None or Certificate.from_dict(previous["certificate"]).digest == cert.digest,
                 "different certified contents at one chain position")
        union.setdefault(key, {"chain": chain, "sequence": cert.body["sequence"], "certificate": cert.to_dict()})

    for node, chain in sorted(nodes.items()):
        path = directory/node.replace("/", "_")/"replica.sqlite"
        _require(path.is_file(), "missing stopped process journal")
        journal_hashes[node] = sha256(path.read_bytes()).hexdigest()
        with sqlite3.connect(path.resolve().as_uri()+"?mode=ro", uri=True) as db:
            db.execute("BEGIN")
            _require(db.execute("PRAGMA quick_check").fetchone() == ("ok",), "SQLite integrity")
            identity = json.loads(db.execute("SELECT value FROM metadata WHERE key='identity'").fetchone()[0])
            config = configs[chain]
            _require(identity.get("node") == node and identity.get("registry") == registry
                     and identity.get("genesis") == Configuration.from_dict(roots[chain]).digest
                     and identity.get("initial_state") == digest(initials[chain])
                     and set(identity.get("participants", [])) == set(config["addresses"])
                     and identity.get("validity_policy") == {"ledger": bool(config.get("ledger")), "parents": parents},
                     "journal trust identity")
            state = json.loads(db.execute("SELECT value FROM state WHERE id=1").fetchone()[0])
            events = db.execute("SELECT own_sequence,records FROM stage2_proof_events ORDER BY id").fetchall()
            adapter = Stage2Adapter(Configuration.from_dict(roots[chain]), registry, initials[chain],
                ledger=config.get("ledger", False), parents=parents, admitted_nodes=tuple(config["addresses"]))
            own = state["history"]
            _require(isinstance(own, list), "own finalized prefix")
            index, previous_sequence = 0, -1
            local_positions = {}
            def save_position():
                machine = adapter.machine
                local_positions[adapter.sequence] = {"active": adapter.active,
                    "ready": machine.ready_content() if machine.pending_transition else None,
                    "state": machine.application_state}
            def restore_dependencies():
                nonlocal index, previous_sequence
                while index < len(events):
                    sequence, encoded = events[index]
                    _require(type(sequence) is int and 0 <= sequence <= len(own)
                             and previous_sequence <= sequence, "dependency journal position")
                    if sequence > adapter.sequence:
                        return
                    records = json.loads(encoded)
                    _require(isinstance(records, list) and len(records) <= 4096, "dependency batch bounds")
                    adapter.install_proof_orders(records, roots, initials)
                    for row in records:
                        remember(row)
                    previous_sequence = sequence
                    index += 1
            save_position()
            for record in own:
                restore_dependencies()
                adapter.apply_order(Certificate.from_dict(record))
                remember({"chain": chain, "certificate": record})
                save_position()
            restore_dependencies()
            _require(index == len(events), "unavailable own position in dependency journal")
            _require(adapter.export_state()["orders"] == own, "own replayed certificates differ")
            outbound = db.execute("SELECT recipient,message FROM outbound ORDER BY id").fetchall()
            attestations = db.execute("SELECT purpose,body,vote,own_sequence FROM stage2_attestations ORDER BY id").fetchall()
            raw_journals[node] = {"outbound": outbound, "attestations": attestations}
            own_states[node], adapters[node], positions[node] = state, adapter, local_positions
            snapshots[node] = {"chain": chain, "sequence": adapter.sequence, "log_head": adapter.log_head,
                "configuration": adapter.active.digest, "phase": adapter.machine.phase,
                "application_state_digest": digest(adapter.machine.application_state),
                "original_operations": len(adapter.machine.application_state.get("operations", {})),
                "database_bytes": path.stat().st_size}

    # Replay the union independently of each process's arrival order. This
    # requires authentic contiguous chain prefixes, not equal replica progress.
    histories = {}
    for chain in configs:
        histories[chain] = EpochHistory(Configuration.from_dict(roots[chain]), registry,
            application_state=initials[chain], application_validator=LedgerValidator(chain, histories, parents)
            if configs[chain].get("ledger") else None)
    remaining, chronology, authorized, configurations = dict(union), [], {}, {}
    while remaining:
        progressed = False
        for chain, history in histories.items():
            key = (chain, history.sequence+1)
            row = remaining.get(key)
            if row is None:
                continue
            cert = Certificate.from_dict(row["certificate"])
            before = history.active
            try:
                history.apply_order(cert)
            except ProtocolRejected:
                continue
            authorized[key] = before
            configurations[before.digest] = before
            command = cert.body["command"]
            if command.get("type") == "PREPARE":
                candidate = Configuration.from_dict(command["candidate"])
                _require(set(candidate.members) <= set(configs[chain]["addresses"]), "incoming member outside admission")
                configurations[candidate.digest] = candidate
            chronology.append(row)
            del remaining[key]
            progressed = True
        _require(progressed, "retained certified union has no valid causal replay")
    for history in histories.values():
        configurations[history.active.digest] = history.active

    stable_votes, attestations, checked_proofs = defaultdict(dict), defaultdict(dict), set()
    outbound_count = commit_proofs = attestation_count = 0
    for node, raw in raw_journals.items():
        chain = nodes[node]
        for recipient, encoded in raw["outbound"]:
            outbound_count += 1
            _require(recipient in configs[chain]["addresses"] and recipient != node, "outbound recipient")
            message = json.loads(encoded)
            body = verify_message(message, registry)
            _require(message["sender"] == node, "outbound sender differs from process")
            if message["kind"] != "ORDER_VOTE":
                continue
            _require(set(body) == {"order", "vote", "commit_qc"}, "stable vote envelope")
            order = body["order"]
            config = configurations.get(order["configuration"])
            _require(config is not None and config.chain == chain and node in config.members, "stable vote authority")
            vote = _single_vote("ORDER", order, body["vote"], registry)
            _require(vote.node == node, "stable vote signer differs from process")
            proof_id = digest(body["commit_qc"])
            if proof_id not in checked_proofs:
                audit_commit_proof(body["commit_qc"], config, registry, order)
                checked_proofs.add(proof_id); commit_proofs += 1
            stable_votes[digest({"purpose": "ORDER", "body": order})][node] = vote.signature
        for purpose, encoded_body, encoded_vote, sequence in raw["attestations"]:
            _require(purpose in {"READY", "CHECKPOINT"} and sequence in positions[node], "attestation purpose/position")
            body, vote = json.loads(encoded_body), json.loads(encoded_vote)
            parsed = _single_vote(purpose, body, vote, registry)
            _require(parsed.node == node and body["chain"] == chain, "attestation process/chain")
            position = positions[node][sequence]
            if purpose == "READY":
                _require(body == position["ready"] and node in configurations[body["configuration"]].members,
                         "READY differs from actual incoming prepared snapshot")
            else:
                config = position["active"]
                _require(node in config.members and body["configuration"] == config.digest, "checkpoint attestation authority")
                wanted = checkpoint_content(adapters[node].history, body["source_order"],
                    body["destination_chain"], body["previous_checkpoint"])
                _require(body == wanted and parents.get(chain) == body["destination_chain"], "checkpoint exact source/parent")
                source = adapters[node].history.apply_record(body["source_order"])
                _require(source["certificate"]["body"]["sequence"] <= sequence, "checkpoint precedes own source finality")
                _require(ContinuityLedger(chain, position["state"]).export_head(body["destination_chain"]) == body["previous_checkpoint"],
                         "checkpoint attestation durable predecessor")
            attestations[(purpose, digest(body))][node] = parsed.signature
            attestation_count += 1
    for row in chronology:
        cert = Certificate.from_dict(row["certificate"])
        recorded = stable_votes[cert.digest]
        config = authorized[(row["chain"], row["sequence"])]
        _require(len(recorded) >= config.quorum, "actual ORDER lacks independently journaled quorum")
        for vote in cert.signatures:
            _require(recorded.get(vote.node) == vote.signature, "actual ORDER signer lacks own stable vote")
    for cert in _nested_certificates(chronology):
        if cert.purpose not in {"READY", "CHECKPOINT"}:
            continue
        _require(cert.body["configuration"] in configurations, "nested attestation configuration")
        verify_certificate(cert, configurations[cert.body["configuration"]], registry, cert.purpose)
        recorded = attestations[(cert.purpose, digest(cert.body))]
        for vote in cert.signatures:
            _require(recorded.get(vote.node) == vote.signature, "nested READY/checkpoint vote absent from signer journal")

    cohort = {operation["operation_id"]: operation for operation in case["cohort"]}
    if "trace_plan" in case:
        plan = case["trace_plan"]
        _require(case.get("trace_id") == digest(plan) and plan.get("seed") == case.get("seed")
                 and plan.get("case") == case.get("case"), "shared trace plan identity")
        _require(isinstance(plan.get("issues"), list) and len(plan["issues"]) == len(case["cohort"]),
                 "offered cohort size differs from planned issues")
        for operation, issue in zip(case["cohort"], plan["issues"]):
            _require(operation["issued_ms"] == case["offered_start_ms"]+issue["offset_ms"]
                     and operation["kind"] == issue["kind"], "original differs from planned issue offset/kind")
        _require(case["observation_end_ms"] == case["offered_start_ms"]+plan["offered_window_ms"]
                 and case["drain_end_ms"] == case["observation_end_ms"]+plan["drain_ms"]
                 and case["deadline_ms"] == plan["deadline_ms"], "declared windows differ from frozen trace")
    for history in histories.values():
        for identity, operation in history.machine.application_state.get("operations", {}).items():
            _require(cohort.get(identity) == operation, "certified service work outside exact offered cohort")
    poll_count = 0
    for event in case["service_observations"]:
        chain, node = event["chain"], event["observing_node"]
        _require(nodes.get(node) == chain, "poll observer outside chain admission")
        sequence = event["verified_sequence_upper_bound"]
        _require(type(sequence) is int and (chain, sequence) in union, "poll has no actual certified prefix")
        _require(sequence <= adapters[node].sequence, "poll observer stopped before its claimed persistent prefix")
        cert = Certificate.from_dict(union[(chain, sequence)]["certificate"])
        _require(cert.digest == event["observed_head"], "poll head differs from saved certificate")
        identity = event["operation_id"]
        _require(identity in cohort, "poll outside offered cohort")
        # The first APPLY at or before this upper-bound prefix must carry the
        # identical signed original, not only a plausible operation identifier.
        candidates = [row for row in chronology if row["chain"] == chain and row["sequence"] <= sequence
                      and row["certificate"]["body"]["command"].get("type") == "APPLY"]
        state = candidates[-1]["certificate"]["body"]["command"]["state"] if candidates else initials[chain]
        _require(state.get("operations", {}).get(identity) == cohort[identity], "poll original absent from certified prefix")
        _require("upper bound" in event.get("interpretation", ""), "poll timestamp misrepresented as exact commit time")
        poll_count += 1
    metrics = evaluate_run(case["cohort"], case["service_observations"],
        **{key: case[key] for key in ("offered_start_ms", "observation_end_ms", "drain_end_ms", "deadline_ms")})
    incomplete = case.get("completed") is False
    if "administratively_observed_until_ms" in case:
        observed_until = _number(case["administratively_observed_until_ms"], "actual administrative observation cutoff")
        _require(observed_until <= case["drain_end_ms"]
                 and all(event["observed_at_ms"] <= observed_until for event in case["service_observations"]),
                 "poll exceeds actual administrative observation interval")
    if incomplete:
        # A failed execution is not twelve seconds of measured follow-up merely
        # because twelve seconds were planned. Keep its evidence and denominator
        # without publishing invented fixed-window latency/survival estimates.
        metrics = None
    for key in ("metrics", "endpoints"):
        if key in case:
            _require(case[key] == metrics, "saved endpoint calculation differs from raw all-offered cohort")
    controller = _audit_controller(directory, configurations, union)
    return {"completed": True, "scope": "independent_stopped_signed_prefix_and_endpoint_audit_not_consensus_proof",
        "replica_journals": len(nodes), "chains": len(histories), "actual_finalized_orders": len(chronology),
        "replayed_order_instances": sum(len(state["history"]) for state in own_states.values()),
        "independently_checked_commit_proofs": commit_proofs, "outbound_rows": outbound_count,
        "individually_checked_ready_checkpoint_attestations": attestation_count,
        "service_observations_verified": poll_count, "unfinished_cohort_permitted": True,
        "all_offered_count": len(cohort), "metrics": metrics, "controller": controller,
        "workflow_completed": not incomplete,
        "fixed_window_endpoints_withheld_for_failed_execution": incomplete,
        "replicas": snapshots, "configuration_sha256": config_hashes, "journal_sha256": journal_hashes,
        "final_chain_heads": {chain: history.log_head for chain, history in histories.items()}}


def _audit_controller(directory, configurations, union):
    """Retain attribution checks without pretending unfinished decisions resolved."""
    path = directory/"controller"/"controller.sqlite"
    if not path.is_file():
        return {"present": False}
    public = json.loads((path.parent/"public.config.json").read_text())
    actual = {}
    for row in union.values():
        command = row["certificate"]["body"]["command"]
        if command.get("type") in {"PREPARE", "ACTIVATE", "ABORT"}:
            actual[(row["chain"], command["transition_id"], command["type"])] = command
    summaries = []
    with sqlite3.connect(path.resolve().as_uri()+"?mode=ro", uri=True) as db:
        _require(db.execute("PRAGMA quick_check").fetchone() == ("ok",), "controller SQLite integrity")
        metadata = dict(db.execute("SELECT key,value FROM stage4_metadata"))
        _require(metadata.get("configuration") == digest(public), "controller pinned public configuration")
        evidence = db.execute("SELECT id,chain,sequence,certificate FROM stage4_evidence ORDER BY id").fetchall()
        histories = {}
        for chain, genesis in public["genesis_by_chain"].items():
            histories[chain] = EpochHistory(Configuration.from_dict(genesis), public["registry"],
                application_state=public["initial_states"][chain],
                application_validator=LedgerValidator(chain, histories, public["parents"]))
        def context():
            return {chain: {"chain": chain, "configuration": history.active.digest,
                            "sequence": history.sequence, "log_head": history.log_head}
                    for chain, history in histories.items()}
        contexts = {0: context()}
        for identity, chain, sequence, encoded in evidence:
            cert = Certificate.from_dict(json.loads(encoded))
            _require((chain, sequence) in union and Certificate.from_dict(union[(chain, sequence)]["certificate"]).digest == cert.digest,
                     "controller evidence absent from actual signed union")
            histories[chain].apply_order(cert)
            contexts[identity] = context()
        rows = db.execute("SELECT id,chain,active,snapshot,policy,search,acceptance,transition_id,status,created_ms,updated_ms FROM stage4_decisions ORDER BY id").fetchall()
        for identity, chain, encoded_active, encoded_snapshot, encoded_policy, encoded_search, encoded_acceptance, transition, status, created, updated in rows:
            active, snapshot, policy, search, acceptance = map(json.loads,
                (encoded_active, encoded_snapshot, encoded_policy, encoded_search, encoded_acceptance))
            config = Configuration.from_dict(active)
            _require(config.digest in configurations and config.chain == chain, "controller decision unknown active ancestry")
            summary = audit_search_result(search, snapshot, config, policy,
                require_forecast_accounting=public.get("stage4", {}).get("require_forecast_accounting", False))
            _number(created, "controller creation time")
            _number(updated, "controller update time")
            _require(updated >= created, "controller timestamps regress")
            certified = search.get("certified_context")
            _require(isinstance(certified, dict) and type(certified.get("evidence_id")) is int
                     and certified["evidence_id"] in contexts, "decision certified boundary absent")
            boundary = certified["evidence_id"]
            _require(certified == {**contexts[boundary][chain], "evidence_id": boundary}
                     and certified["configuration"] == config.digest, "decision differs from its certified prefix boundary")
            expected_seed = int(public.get("stage4", {}).get("seed", 2026103104))+1009*sum(
                item["sequence"] for item in contexts[boundary].values())
            _require(search.get("seed") == expected_seed, "decision seed differs from common prefix schedule")
            _require(transition == digest({"controller": digest(public), "chain": chain,
                "active": config.digest, "candidate": search["candidate"], "decision_ms": created}),
                "decision transition identity")
            _require(type(acceptance.get("accept")) is bool, "acceptance decision type")
            if acceptance.get("retained_forecast") is not None:
                candidate = Configuration.from_dict(search["candidate"])
                cpu = search.get("invocation_cpu_ms", search["cpu_ms"])
                before = _forecast(snapshot, config, config.members, config.leader, policy, cpu_ms=cpu)
                after = _forecast(snapshot, config, candidate.members, candidate.leader, policy,
                                  switching=True, cpu_ms=cpu)
                _check_forecast(acceptance["retained_forecast"], before)
                _check_forecast(acceptance["candidate_forecast"], after)
                margin = before["score_ms"]-after["score_ms"]
                required = max(policy.get("min_gain_ms", 1), policy.get("min_relative_gain", .01)*before["score_ms"])
                _equal(acceptance["forecast_margin_ms"], margin, "acceptance improvement margin")
                _equal(acceptance["required_margin_ms"], required, "acceptance hysteresis threshold")
                _require(acceptance["accept"] == (margin > required), "acceptance differs from shared gain threshold")
            _require(status in {"retained", "rejected", "planned", "preparing", "activating", "aborting",
                                "activated", "aborted", "superseded"}, "controller decision lifecycle")
            if status in {"retained", "rejected"}:
                _require(acceptance["accept"] is False, "retained decision records accepted transition")
            if status in {"planned", "preparing", "activating", "aborting", "activated", "aborted"}:
                _require(acceptance.get("accept") is True, "transition lacks advisory acceptance")
            prepare = actual.get((chain, transition, "PREPARE"))
            if prepare is not None:
                _require(prepare["candidate"] == search["candidate"], "actual preparation differs from paid selected candidate")
            if status in {"activated", "aborted"}:
                _require(prepare is not None, "resolved controller decision lacks actual PREPARE")
                resolution = "ACTIVATE" if status == "activated" else "ABORT"
                _require((chain, transition, resolution) in actual, "resolved controller decision lacks certified outcome")
                opposite = "ABORT" if resolution == "ACTIVATE" else "ACTIVATE"
                _require((chain, transition, opposite) not in actual, "opposite transition resolutions")
            summaries.append({"decision_id": identity, "chain": chain, "status": status, **summary})
        cycles = db.execute("SELECT cpu_ms,wall_ms FROM stage4_cycles ORDER BY id").fetchall()
        for cpu, wall in cycles:
            _number(cpu, "controller cycle CPU")
            _number(wall, "controller cycle elapsed")
        admission_count = 0
        tables = {row[0] for row in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        if "stage5_scheduler" in tables:
            scheduler = db.execute("SELECT singleton,next_chain FROM stage5_scheduler").fetchall()
            _require(len(scheduler) == 1 and scheduler[0][0] == 1
                     and type(scheduler[0][1]) is int and 0 <= scheduler[0][1] < len(histories),
                     "persistent fair scheduler position")
            _require(not db.execute("SELECT chain FROM stage4_decisions WHERE status IN ('planned','preparing','activating','aborting') "
                                    "GROUP BY chain HAVING COUNT(*)>1").fetchall(),
                     "multiple unresolved decisions for one chain")
        maximum = public.get("stage4", {}).get("max_decisions")
        if maximum is not None:
            _require(type(maximum) is int and maximum > 0 and len(rows) <= maximum, "global declared decision ceiling")
        if "stage5_admission_events" in tables:
            pinned_policy = public.get("stage5", {}).get("reference_policy", "continuity")
            _require(pinned_policy in {"continuity", "drain_before_prepare"}, "transition reference policy")
            for chain, sequence, policy_name, allowed, encoded_debt, created in db.execute(
                    "SELECT chain,sequence,policy,allowed,debt,created_ms FROM stage5_admission_events ORDER BY id"):
                _require(chain in histories and type(sequence) is int and 0 <= sequence <= histories[chain].sequence,
                         "transition-admission certified position")
                _number(created, "transition admission time")
                state = public["initial_states"][chain]
                for position in range(1, sequence+1):
                    command = union[(chain, position)]["certificate"]["body"]["command"]
                    if command.get("type") == "APPLY":
                        state = command["state"]
                parent = public["parents"].get(chain)
                expected_debt = [] if parent is None else ContinuityLedger(chain, state).unacknowledged_operation_ids(parent)
                _require(json.loads(encoded_debt) == expected_debt and policy_name == pinned_policy
                         and type(allowed) is int and allowed == int(pinned_policy == "continuity" or not expected_debt),
                         "transition-admission policy differs from certified original debt")
                admission_count += 1
    return {"present": True, "decisions": summaries,
        "paid_evaluations": sum(row["evaluations"] for row in summaries),
        "family_donation_calls": sum(row["family_donation_calls"] for row in summaries),
        "effective_family_transfers": sum(row["effective_retained_family_transfers"] for row in summaries),
        "search_cpu_ms": sum(row["measured_cpu_ms"] for row in summaries),
        "inclusive_cycle_cpu_ms": sum(row[0] for row in cycles),
        "inclusive_cycle_wall_ms": sum(row[1] for row in cycles),
        "verified_transition_admission_events": admission_count,
        "scope": "paid_trace_forecast_and_certified_resolution_attribution; unfinished decisions remain unfinished"}
