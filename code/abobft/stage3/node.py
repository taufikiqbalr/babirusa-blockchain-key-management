"""Run one persistent stage-three replica with exactly one own signing key."""
from __future__ import annotations

import argparse
import asyncio
import contextlib
import json
import os
from pathlib import Path
import signal

from abobft.common import Configuration, ProtocolRejected
from abobft.stage2.application import Stage2Adapter
from abobft.stage2.node import ProofJournal, load_own_private_key
from abobft.stage2.voting import Replica
from .evidence import EvidenceBook
from .intents import IntentService
from .relay import RelayService
from .runtime import Stage3Runtime


def build_runtime(config, node_id, private_key_path, db_path):
    registry = config["registry"]
    if node_id not in registry:
        raise ProtocolRejected("node is absent from admission registry")
    key = load_own_private_key(private_key_path, registry[node_id])
    adapter = Stage2Adapter(Configuration.from_dict(config["genesis"]), registry,
        config.get("initial_state"), ledger=config.get("ledger", True),
        parents=config.get("parents"), admitted_nodes=tuple(config["addresses"]))
    roots, initial = config["genesis_by_chain"], config["initial_states"]
    journal = ProofJournal(db_path, roots, initial)
    try:
        replica = Replica(node_id, key, registry, adapter, db_path,
            before_replay=journal.before_replay, participants=tuple(config["addresses"]))
        journal.finish_replay()
    except BaseException:
        journal.close()
        raise
    book = EvidenceBook(adapter, replica, journal, roots, initial)
    runtime = Stage3Runtime(node_id, key, replica, adapter, config["addresses"],
        timeout_seconds=config.get("timeout_seconds", .6),
        transport_options=config.get("transport", {}), proof_journal=journal,
        stage3_settings=config.get("stage3", {}), evidence_book=book,
        global_addresses=config.get("global_addresses", config["addresses"]))
    runtime.intents = IntentService(runtime, config)
    if config.get("ledger", True):
        runtime.relay = RelayService(runtime, config)
    return runtime


async def run_node(config_path, node_id, private_key_path, db_path):
    runtime = build_runtime(json.loads(Path(config_path).read_text()), node_id, private_key_path, db_path)
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        with contextlib.suppress(NotImplementedError):
            loop.add_signal_handler(sig, runtime.stop_event.set)
    try:
        await runtime.start()
        print(json.dumps({"ready": True, "stage": 3, "node": node_id, "pid": os.getpid(),
                          "endpoint": runtime.transport.endpoint}), flush=True)
        await runtime.stop_event.wait()
        if runtime.fatal_error:
            raise RuntimeError(runtime.fatal_error)
    finally:
        await runtime.close()


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("config", "node-id", "private-key", "db"):
        parser.add_argument("--" + name, required=True)
    args = parser.parse_args(argv)
    asyncio.run(run_node(args.config, args.node_id, args.private_key, args.db))


if __name__ == "__main__":
    main()
