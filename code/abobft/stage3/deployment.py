"""Separate-process stage-three development network; public reproducibility keys."""
from __future__ import annotations

import asyncio
import json
import time

from abobft.stage2.deployment import LocalDeployment as Stage2Deployment


class LocalDeployment(Stage2Deployment):
    def __init__(self, directory, *, chains=("local-0", "regional-0", "global-0"),
                 seed=2026103003, ledger=True, settings=None):
        super().__init__(directory, chains=chains, seed=seed, ledger=ledger)
        for chain in self.chains:
            path = self.directory / (chain + ".config.json")
            config = json.loads(path.read_text())
            config["addresses_by_chain"] = {c: {n: self.addresses[n] for n in nodes}
                                             for c, nodes in self.nodes.items()}
            config["global_addresses"] = self.addresses
            config["stage3"] = {"retry_interval_seconds": .12, "catchup_interval_seconds": .10,
                "max_timeout_seconds": 3, "relay_interval_seconds": .15,
                "relay_retry_min_seconds": .12, "relay_retry_max_seconds": .8,
                "relay_max_outstanding": 4, "intent_queue_limit": 128, **(settings or {})}
            path.write_text(json.dumps(config, indent=2) + "\n")
        for command in self.commands.values():
            command[2] = "abobft.stage3.node"

    async def wait_operations(self, chain, identities, *, nodes=None, timeout=45):
        identities = set(identities)
        nodes = tuple(nodes or self.nodes[chain][:4])
        deadline = time.monotonic() + timeout
        last = {}
        while time.monotonic() < deadline:
            complete = True
            for node in nodes:
                snapshot = await self.rpc(node, {"op": "ledger"}, timeout=8)
                state = snapshot
                last[node] = len(state.get("operations", {}))
                if not identities <= set(state.get("operations", {})):
                    complete = False
            if complete:
                return snapshot
            await asyncio.sleep(.10)
        raise TimeoutError(f"original operations did not reach {chain}: {last}")

    async def policy(self, nodes, blocked=(), delay_seconds=0):
        await asyncio.gather(*(self.rpc(node, {"op": "network_policy", "blocked": list(blocked),
                                  "delay_seconds": delay_seconds}) for node in nodes))
