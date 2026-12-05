"""Fresh receipt-frontier hints and separately scoped child CPU evidence."""
import argparse
import asyncio
from functools import partial
import json
from pathlib import Path
import sys
from types import FunctionType

from abobft.common import ProtocolRejected
from abobft.stage6j import node as base
from abobft.stage6k.intents import BatchIntentService
from abobft.stage6o import node as previous
from abobft.stage6o.voting import DigestVoteReplica
from abobft.stage6l.proofs import PREFIX_SCHEMA
from .proofs import P_LADDER_SCHEMA
from .relay import FrontierLadderRelayService
from .runtime import FrontierLadderRuntime


def settings(config):
    previous.settings(config)
    values = config.get("stage6p", {})
    if not isinstance(values, dict) or type(values.get("receipt_frontier_ladder", False)) is not bool:
        raise ProtocolRejected("stage6p receipt_frontier_ladder must be explicitly boolean")
    return values


def _factory_settings(config):
    settings(config)
    return config.get("stage6j", {})


def snapshot(runtime):
    result = previous.snapshot(runtime)
    result["schema"] = "stage6p/upstream-diagnostics/v1"
    counters = {"runtime:" + key: value for key, value in runtime.recovery_counters.items()
                if key.startswith("receipt_frontier_")}
    counters.update({"relay:" + key: value for key, value in runtime.relay.counters.items()
                     if key.startswith("receipt_frontier_")})
    result["receipt_frontier"] = dict(
        settings=dict(receipt_frontier_ladder=runtime.receipt_frontier_ladder),
        wire_schema=P_LADDER_SCHEMA if runtime.receipt_frontier_ladder else PREFIX_SCHEMA,
        counters=counters,
        scope="unsigned postcutoff hint and code-path diagnostics; not finality, CPU attribution or within-window delivery")
    return result


def install_diagnostics(runtime):
    installer = FunctionType(previous.install_diagnostics.__code__, dict(
        previous.install_diagnostics.__globals__, snapshot=snapshot),
        previous.install_diagnostics.__name__, previous.install_diagnostics.__defaults__,
        previous.install_diagnostics.__closure__)
    return installer(runtime)


def build_runtime(config, node_id, private_key_path, db_path):
    values = settings(config)
    factory = FunctionType(base.build_runtime.__code__, dict(
        base.build_runtime.__globals__, settings=_factory_settings,
        HistoryWorkRuntime=partial(FrontierLadderRuntime,
            receipt_suffix=config.get("stage6l", {}).get("receipt_suffix", False),
            request_suffix=config.get("stage6m", {}).get("request_suffix", False),
            receipt_frontier_ladder=values.get("receipt_frontier_ladder", False)),
        PipelineIntentService=BatchIntentService, PipelineRelayService=FrontierLadderRelayService,
        ScopedReceiveReplica=partial(DigestVoteReplica,
            digest_votes=config.get("stage6o", {}).get("digest_votes", False)),
        install_diagnostics=install_diagnostics), base.build_runtime.__name__,
        base.build_runtime.__defaults__, base.build_runtime.__closure__)
    return factory(config, node_id, private_key_path, db_path)


async def run_node(config_path, node_id, private_key_path, db_path):
    runner = FunctionType(previous.run_node.__code__, dict(
        previous.run_node.__globals__, build_runtime=build_runtime), previous.run_node.__name__,
        previous.run_node.__defaults__, previous.run_node.__closure__)
    await runner(config_path, node_id, private_key_path, db_path)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for field in ("config", "node-id", "private-key", "db"):
        parser.add_argument("--" + field, required=True)
    parser.add_argument("--worker", action="store_true", help=argparse.SUPPRESS)
    args = parser.parse_args()
    config = json.loads(Path(args.config).read_text())
    settings(config)
    if args.worker:
        asyncio.run(run_node(args.config, args.node_id, args.private_key, args.db))
        return
    from .supervisor import supervise_worker
    argv = [sys.executable, "-m", "abobft.stage6p.node", "--config", args.config,
            "--node-id", args.node_id, "--private-key", args.private_key, "--db", args.db, "--worker"]
    code = supervise_worker(argv, max_restarts=config.get("stage6h", {}).get("native_restart_limit", 0),
        event_path=Path(args.db).with_name("native_supervision.jsonl"), shutdown_grace_seconds=20)
    raise SystemExit(code)


if __name__ == "__main__":
    main()
