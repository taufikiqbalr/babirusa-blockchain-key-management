"""Public, measured observations for an advisory committee controller.

An RPC response is an observation, not evidence of honesty or a certified active
configuration. The controller must obtain its configuration from replayed ORDERs.
Rolling probe outcomes are telemetry; no candidate fitness values are retained.
"""
from __future__ import annotations

import asyncio
from collections import defaultdict, deque
import math
from statistics import median
import time

from abobft.common import Configuration, ProtocolRejected, canonical
from abobft.continuity import ContinuityLedger


def _positive(value, label, *, zero=False):
    if (type(value) not in (int, float) or not math.isfinite(value)
            or value < 0 or (not zero and value == 0)):
        raise ValueError(f"invalid {label}")
    return float(value)


class PublicMonitor:
    def __init__(self, config, rpc, *, clock=time.monotonic, wall_clock=time.time):
        self.config = config
        self.rpc = rpc
        self.clock, self.wall_clock = clock, wall_clock
        self.addresses = config.get("addresses_by_chain", {})
        if (not isinstance(self.addresses, dict) or not self.addresses
                or any(not isinstance(chain, str) or not isinstance(nodes, dict) or not nodes
                       for chain, nodes in self.addresses.items())):
            raise ValueError("monitor requires nonempty addresses_by_chain")
        self.domains = config.get("domains", {})
        self.parents = config.get("parents", {})
        self.genesis = {
            chain: (value if isinstance(value, Configuration) else Configuration.from_dict(value))
            for chain, value in config.get("genesis_by_chain", {}).items()
        }
        if set(self.addresses) - set(self.genesis):
            raise ValueError("monitor requires every chain's pinned genesis")
        window = config.get("monitor_window", 8)
        parallel = config.get("monitor_max_parallel", 16)
        if type(window) is not int or window < 1 or type(parallel) is not int or parallel < 1:
            raise ValueError("invalid monitor observation limits")
        self.timeout = _positive(config.get("monitor_timeout_seconds", 1.5), "monitor timeout")
        self.probe_op = config.get("monitor_probe_op", "probe")
        if self.probe_op not in {"probe", "status"}:
            raise ValueError("invalid public probe operation")
        self.window = window
        self.semaphore = asyncio.Semaphore(parallel)
        self.outcomes = defaultdict(lambda: deque(maxlen=window))
        self.seen = defaultdict(set)
        self.counters = {"rpc_requests": 0, "rpc_failures": 0,
                         "request_json_bytes": 0, "response_json_bytes": 0,
                         "collect_cpu_ms": 0.0, "collect_wall_ms": 0.0}

    async def _request(self, node, request):
        async with self.semaphore:
            started = self.clock()
            self.counters["rpc_requests"] += 1
            self.counters["request_json_bytes"] += len(canonical(request))
            try:
                result = await asyncio.wait_for(self.rpc(node, request), self.timeout)
                self.counters["response_json_bytes"] += len(canonical(result))
                return result, max(0.0, 1000 * (self.clock() - started)), None
            except Exception as exc:
                self.counters["rpc_failures"] += 1
                return None, max(0.0, 1000 * (self.clock() - started)), type(exc).__name__

    async def _probe(self, chain, node):
        result, elapsed, error = await self._request(node, {"op": self.probe_op})
        if isinstance(result, dict) and isinstance(result.get("status"), dict):
            result = result["status"]
        valid = (error is None and isinstance(result, dict) and result.get("chain") == chain
                 and type(result.get("sequence")) is int and result["sequence"] >= 0
                 and type(result.get("epoch")) is int and result["epoch"] >= 0
                 and type(result.get("active")) is bool
                 and isinstance(result.get("configuration"), str) and bool(result["configuration"])
                 and isinstance(result.get("leader"), str) and bool(result["leader"]))
        if not valid and error is None:
            error = "MalformedPublicStatus"
        self.outcomes[node].append(bool(valid))
        # Public management fields are deliberately selected: researcher fault
        # injection settings, hidden schedules, and future workload are excluded.
        status = ({key: result.get(key) for key in (
            "chain", "epoch", "sequence", "configuration", "leader", "active",
            "phase", "application_height", "pending", "prepared")}
            if valid else None)
        return {"node": node, "domain": str(self.domains.get(node, node)),
                "available": bool(valid), "rtt_ms": elapsed,
                "failure_rate": 1.0 - sum(self.outcomes[node]) / len(self.outcomes[node]),
                "observations": len(self.outcomes[node]), "error": error, "status": status}

    async def _read_ledger(self, chain, observations):
        # Never add replicated operation counts. Take one current reachable
        # replica's ledger; other public observations remain available to audit.
        ordered = sorted((item for item in observations if item["available"]),
                         key=lambda item: (-item["status"]["sequence"], item["node"]))
        errors = []
        for item in ordered:
            state, _, error = await self._request(item["node"], {"op": "ledger"})
            if error is None:
                try:
                    if not isinstance(state, dict):
                        raise ProtocolRejected("public ledger response must be an object")
                    ledger = ContinuityLedger(chain, state)
                    if any(not isinstance(operation, dict) for operation in state["operations"].values()):
                        raise ProtocolRejected("public original records must be objects")
                    parent = self.parents.get(chain)
                    if parent:
                        ledger.unacknowledged_operation_ids(parent)
                    canonical(state)
                    return state, ledger, item["node"], errors
                except (ProtocolRejected, ValueError, TypeError, KeyError) as exc:
                    error = type(exc).__name__
            errors.append({"node": item["node"], "error": error})
        return None, None, None, errors

    async def collect(self, chain):
        if chain not in self.addresses:
            raise ValueError("unknown monitored chain")
        started, cpu_started = self.clock(), time.process_time()
        nodes = await asyncio.gather(*(self._probe(chain, node) for node in sorted(self.addresses[chain])))
        state, ledger, selected, errors = await self._read_ledger(chain, nodes)
        parent_chain = self.parents.get(chain)
        parent = {"chain": parent_chain, "available": True, "rtt_ms": 0.0,
                  "pending_originals": 0, "observed_active_responders": 0,
                  "required_quorum": 0, "scope": "no parent configured"}
        parent_nodes = []
        if parent_chain is not None:
            if parent_chain not in self.addresses:
                raise ValueError("configured parent has no public addresses")
            parent_nodes = await asyncio.gather(*(
                self._probe(parent_chain, node) for node in sorted(self.addresses[parent_chain])))
            quorum = self.genesis[parent_chain].quorum
            active_groups = defaultdict(list)
            for item in parent_nodes:
                if item["available"] and item["status"]["active"]:
                    active_groups[(item["status"]["epoch"], item["status"]["configuration"])].append(item)
            # Replies from different epochs/configurations cannot collectively
            # count as a reachable voting quorum even at this advisory level.
            group = max(active_groups, key=lambda key: (len(active_groups[key]), key[0], str(key[1])),
                        default=None)
            active = active_groups[group] if group is not None else []
            # This is an observed RPC quorum, not a claim that these respondents
            # will vote honestly, deliver a checkpoint, or share a network view.
            parent = {"chain": parent_chain, "available": len(active) >= quorum,
                      "rtt_ms": median(item["rtt_ms"] for item in active) if active else self.timeout*1000,
                      "pending_originals": 0, "pending_originals_known": False,
                      "observed_active_responders": len(active),
                      "observed_configuration": None if group is None else group[1],
                      "observed_epoch": None if group is None else group[0],
                      "required_quorum": quorum, "scope": "observed active probe responders only"}
            pstate, pledger, pnode, perrors = await self._read_ledger(parent_chain, parent_nodes)
            if pledger is not None:
                grandparent = self.parents.get(parent_chain)
                parent["pending_originals"] = (len(pledger.unacknowledged_operation_ids(grandparent))
                                               if grandparent else 0)
                parent["pending_originals_known"] = True
                parent["state_bytes"] = len(canonical(pstate))
                parent["ledger_node"] = pnode
            parent["ledger_errors"] = perrors
        now_ms = 1000 * self.wall_clock()
        operations = {} if state is None else state["operations"]
        self.seen[chain].update(operations)
        own_owed = (ledger.unacknowledged_operation_ids(parent_chain)
                    if ledger is not None and parent_chain else [])
        demand_records = {identity: operations[identity] for identity in own_owed}
        incoming = set()
        incoming_known = True
        child_observations = {}
        # A parent has real outstanding work before that work appears in its
        # own finalized ledger. Observe direct children, rather than inventing
        # future arrivals or treating global/no-parent work as always zero.
        for child in sorted(c for c, parent_name in self.parents.items() if parent_name == chain):
            if child not in self.addresses:
                incoming_known = False
                child_observations[child] = {"ledger_available": False,
                    "error": "child has no configured public addresses"}
                continue
            observations = await asyncio.gather(*(
                self._probe(child, node) for node in sorted(self.addresses[child])))
            child_state, child_ledger, child_node, child_errors = await self._read_ledger(child, observations)
            diagnostic = {"ledger_available": child_ledger is not None, "ledger_node": child_node,
                          "ledger_errors": child_errors,
                          "reachable_responders": sum(item["available"] for item in observations)}
            child_observations[child] = diagnostic
            if child_ledger is None:
                incoming_known = False
                diagnostic["incoming_originals_known"] = False
                continue
            child_owed = child_ledger.unacknowledged_operation_ids(chain)
            missing = sorted(set(child_owed) - set(operations))
            conflicts = []
            for identity in missing:
                original = child_state["operations"][identity]
                if identity in demand_records and demand_records[identity] != original:
                    conflicts.append(identity)
                    incoming_known = False
                    continue
                incoming.add(identity)
                demand_records[identity] = original
            diagnostic.update(incoming_originals_known=not bool(conflicts),
                              unacknowledged_originals=len(child_owed),
                              observed_missing_originals=len(missing),
                              conflicting_original_ids=conflicts)
        owed = set(own_owed) | incoming
        ages = []
        future_timestamps = 0
        invalid_timestamps = 0
        for identity in sorted(owed):
            issued = demand_records[identity].get("issued_ms")
            if type(issued) not in (int, float) or not math.isfinite(issued):
                invalid_timestamps += 1
                ages.append(0.0)
                continue
            future_timestamps += int(issued > now_ms)
            ages.append(max(0.0, now_ms-issued))
        self.counters["collect_cpu_ms"] += 1000*(time.process_time()-cpu_started)
        self.counters["collect_wall_ms"] += max(0.0, 1000*(self.clock()-started))
        return {"chain": chain, "observed_at_ms": now_ms, "nodes": nodes, "parent": parent,
                "parent_nodes": parent_nodes, "pending_originals": len(owed),
                "own_pending_originals": len(own_owed),
                "incoming_pending_originals": len(incoming),
                "incoming_pending_originals_known": incoming_known,
                "pending_originals_known": ledger is not None and incoming_known,
                "incoming_children": child_observations,
                "offered_operations": len(self.seen[chain]), "oldest_age_ms": max(ages, default=0.0),
                "pending_operation_ids": sorted(owed), "pending_ages_ms": ages,
                "invalid_owner_timestamps": invalid_timestamps,
                "state_bytes": 0 if state is None else len(canonical(state)),
                "ledger_available": state is not None, "ledger_node": selected,
                "ledger_errors": errors, "future_owner_timestamps": future_timestamps,
                "telemetry_source": {
                    "availability": "actual public probe completion; not validator honesty",
                    "rtt": "actual end-to-end management RPC time; not pairwise link latency",
                    "failure_rate": f"last {self.window} completed public probe outcomes per node",
                    "offered_operations": "unique finalized originals seen in one public ledger; not offered load",
                    "pending_originals": "unique own outgoing debt plus direct-child unacknowledged originals absent own ledger; observed lower bound when pending_originals_known is false",
                    "age": "signed owner issued_ms against wall clock; owner clocks not trusted",
                    "state_bytes": "canonical JSON of one observed ledger; excludes archive and replication",
                    "network_bytes": "canonical management JSON payload bytes; excludes framing/TCP overhead",
                    "configuration": "public status is advisory; certified history required for decisions"},
                "monitor_cumulative": dict(self.counters)}
