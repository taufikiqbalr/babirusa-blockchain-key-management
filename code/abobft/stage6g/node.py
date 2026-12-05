"""Versioned compact-receipt proposal factory; ordinary BFT handlers retained."""
from __future__ import annotations

import argparse
import asyncio
from functools import partial
from types import FunctionType

from abobft.common import ProtocolRejected
from abobft.stage3.node import build_runtime as stage3_build
from abobft.stage5b.instrumented_node import run_node as original_node
from abobft.stage6f import node as stage6f_node
from .diagnostics import snapshot
from .intents import CompactIntentService


def install_diagnostics(runtime):
    installer = FunctionType(stage6f_node.install_diagnostics.__code__, dict(
        stage6f_node.install_diagnostics.__globals__, snapshot=snapshot),
        stage6f_node.install_diagnostics.__name__, stage6f_node.install_diagnostics.__defaults__,
        stage6f_node.install_diagnostics.__closure__)
    return installer(runtime)


def build_runtime(config, node_id, private_key_path, db_path):
    settings = config.get("stage6g", {})
    if not isinstance(settings, dict) or type(settings.get("compact_receipts", False)) is not bool:
        raise ProtocolRejected("stage6g compact_receipts setting must be explicitly boolean")
    proposal_factory = partial(CompactIntentService, compact_receipts=settings.get("compact_receipts", False))
    builder = FunctionType(stage3_build.__code__, dict(stage3_build.__globals__, IntentService=proposal_factory),
        stage3_build.__name__, stage3_build.__defaults__, stage3_build.__closure__)
    factory = FunctionType(stage6f_node.build_runtime.__code__, dict(
        stage6f_node.build_runtime.__globals__, original_build=builder,
        install_diagnostics=install_diagnostics), stage6f_node.build_runtime.__name__,
        stage6f_node.build_runtime.__defaults__, stage6f_node.build_runtime.__closure__)
    return factory(config, node_id, private_key_path, db_path)


async def run_node(config_path, node_id, private_key_path, db_path):
    runner = FunctionType(original_node.__code__, dict(original_node.__globals__,
        build_runtime=build_runtime), original_node.__name__, original_node.__defaults__,
        original_node.__closure__)
    await runner(config_path, node_id, private_key_path, db_path)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for field in ("config", "node-id", "private-key", "db"):
        parser.add_argument("--" + field, required=True)
    arguments = parser.parse_args()
    asyncio.run(run_node(arguments.config, arguments.node_id, arguments.private_key, arguments.db))
