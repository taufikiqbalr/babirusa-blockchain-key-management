"""Opt-in upstream scheduling on the unchanged signed BFT engine."""
from __future__ import annotations

import argparse
import asyncio
import faulthandler
from functools import partial
import json
from pathlib import Path
import sys
from types import FunctionType

from abobft.common import ProtocolRejected
from abobft.stage3.node import build_runtime as stage3_build
from abobft.stage5b.instrumented_node import run_node as original_node
from abobft.stage6f import node as stage6f_node
from .diagnostics import snapshot
from .intents import PipelineIntentService
from .relay import PipelineRelayService


def settings(config):
    values = config.get("stage6h", {})
    if (not isinstance(values, dict) or any(type(values.get(flag, False)) is not bool
            for flag in ("pipelined_exports", "pipeline_scheduler"))):
        raise ProtocolRejected("stage6h scheduling settings must be explicitly boolean")
    limit = values.get("native_restart_limit", 0)
    if type(limit) is not int or not 0 <= limit <= 2:
        raise ProtocolRejected("native_restart_limit must be an integer in [0, 2]")
    return values


def install_diagnostics(runtime):
    installer = FunctionType(stage6f_node.install_diagnostics.__code__, dict(
        stage6f_node.install_diagnostics.__globals__, snapshot=snapshot),
        stage6f_node.install_diagnostics.__name__, stage6f_node.install_diagnostics.__defaults__,
        stage6f_node.install_diagnostics.__closure__)
    return installer(runtime)


def build_runtime(config, node_id, private_key_path, db_path):
    values = settings(config)
    receipt = config.get("stage6g", {})
    if not isinstance(receipt, dict) or type(receipt.get("compact_receipts", False)) is not bool:
        raise ProtocolRejected("stage6g compact_receipts setting must be explicitly boolean")
    builder = FunctionType(stage3_build.__code__, dict(stage3_build.__globals__,
        IntentService=partial(PipelineIntentService, compact_receipts=receipt.get("compact_receipts", False)),
        RelayService=PipelineRelayService), stage3_build.__name__, stage3_build.__defaults__,
        stage3_build.__closure__)
    factory = FunctionType(stage6f_node.build_runtime.__code__, dict(
        stage6f_node.build_runtime.__globals__, original_build=builder,
        install_diagnostics=install_diagnostics), stage6f_node.build_runtime.__name__,
        stage6f_node.build_runtime.__defaults__, stage6f_node.build_runtime.__closure__)
    runtime = factory(config, node_id, private_key_path, db_path)
    runtime.native_restart_limit = values.get("native_restart_limit", 0)
    return runtime


async def run_node(config_path, node_id, private_key_path, db_path):
    faulthandler.enable(all_threads=True)
    runner = FunctionType(original_node.__code__, dict(original_node.__globals__,
        build_runtime=build_runtime), original_node.__name__, original_node.__defaults__,
        original_node.__closure__)
    await runner(config_path, node_id, private_key_path, db_path)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for field in ("config", "node-id", "private-key", "db"):
        parser.add_argument("--" + field, required=True)
    parser.add_argument("--worker", action="store_true", help=argparse.SUPPRESS)
    args = parser.parse_args()
    config = json.loads(Path(args.config).read_text())
    values = settings(config)
    if args.worker:
        asyncio.run(run_node(args.config, args.node_id, args.private_key, args.db))
        return
    from .supervisor import supervise_worker
    argv = [sys.executable, "-m", "abobft.stage6h.node", "--config", args.config,
            "--node-id", args.node_id, "--private-key", args.private_key, "--db", args.db, "--worker"]
    code = supervise_worker(argv, max_restarts=values.get("native_restart_limit", 0),
        event_path=Path(args.db).with_name("native_supervision.jsonl"), shutdown_grace_seconds=20)
    raise SystemExit(code)


if __name__ == "__main__":
    main()
