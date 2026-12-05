"""Same signed voting engine with opt-in authenticated workflow scheduling."""
import argparse
import asyncio
import json
from pathlib import Path
import sys
from types import FunctionType

from abobft.common import ProtocolRejected
from abobft.stage6j import node as previous
from .batches import BATCH_SCHEMA, MAX_BATCH_STEPS
from .intents import BatchIntentService
from .relay import AncestryRelayService


def settings(config):
    previous.settings(config)
    values = config.get("stage6k", {})
    if not isinstance(values, dict) or any(type(values.get(flag, False)) is not bool
            for flag in ("batch_intents", "ancestry_first_debt")):
        raise ProtocolRejected("stage6k workflow settings must be explicitly boolean")
    cap = values.get("batch_max_steps", 4)
    if type(cap) is not int or not 2 <= cap <= MAX_BATCH_STEPS:
        raise ProtocolRejected("batch_max_steps must be an integer in [2, 8]")
    return values


def _factory_settings(config):
    settings(config)
    return config.get("stage6j", {})


def snapshot(runtime):
    result = previous.snapshot(runtime)
    result["schema"] = "stage6k/upstream-diagnostics/v1"
    result["workflow"] = dict(
        settings=dict(batch_intents=runtime.intents.batch_intents,
            ancestry_first_debt=runtime.relay.ancestry_first_debt if runtime.relay is not None else False,
            batch_max_steps=runtime.intents.batch_max_steps),
        intent_counters={k: v for k, v in runtime.intents.counters.items() if k.startswith("batch_")},
        ledger_batch_schema=BATCH_SCHEMA,
        scope="unsigned postcutoff workflow counts; not CPU attribution or finalized operations")
    return result


def install_diagnostics(runtime):
    installer = FunctionType(previous.install_diagnostics.__code__, dict(
        previous.install_diagnostics.__globals__, snapshot=snapshot),
        previous.install_diagnostics.__name__, previous.install_diagnostics.__defaults__,
        previous.install_diagnostics.__closure__)
    return installer(runtime)


def build_runtime(config, node_id, private_key_path, db_path):
    factory = FunctionType(previous.build_runtime.__code__, dict(
        previous.build_runtime.__globals__, settings=_factory_settings,
        PipelineIntentService=BatchIntentService, PipelineRelayService=AncestryRelayService,
        install_diagnostics=install_diagnostics), previous.build_runtime.__name__,
        previous.build_runtime.__defaults__, previous.build_runtime.__closure__)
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
    from abobft.stage6h.supervisor import supervise_worker
    argv = [sys.executable, "-m", "abobft.stage6k.node", "--config", args.config,
            "--node-id", args.node_id, "--private-key", args.private_key, "--db", args.db, "--worker"]
    code = supervise_worker(argv, max_restarts=config.get("stage6h", {}).get("native_restart_limit", 0),
        event_path=Path(args.db).with_name("native_supervision.jsonl"), shutdown_grace_seconds=20)
    raise SystemExit(code)


if __name__ == "__main__":
    main()
