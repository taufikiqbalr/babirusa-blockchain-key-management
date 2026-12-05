"""Existing compact signed engine with opt-in postcutoff service diagnostics.

The original instrumented node and compact-runtime factory remain unchanged.
Only an explicitly requested status response is extended. Ordinary status,
probe, message, intent and receipt handlers retain their existing behavior.
"""
from __future__ import annotations

import argparse
import asyncio
from functools import partial
from types import FunctionType

from abobft.common import ProtocolRejected
from abobft.stage3.node import build_runtime as original_build
from abobft.stage5b.instrumented_node import run_node as original_node
from abobft.stage5c.node import build_runtime as compact_build
from .diagnostics import snapshot


def install_diagnostics(runtime):
    base_dispatch = runtime.dispatch

    async def dispatch(request):
        if request.get("op") == "status" and "include_stage3_diagnostics" in request:
            enabled = request["include_stage3_diagnostics"]
            if type(enabled) is not bool:
                raise ProtocolRejected("include_stage3_diagnostics must be explicitly boolean")
            result = await base_dispatch(request)
            if enabled:
                async with runtime.lock:
                    result["runtime"]["stage3_diagnostics"] = snapshot(runtime)
            return result
        return await base_dispatch(request)

    runtime.dispatch = dispatch
    runtime.transport.handler = dispatch
    return runtime


def build_runtime(config, node_id, private_key_path, db_path):
    settings = config.get("stage6f", {})
    if not isinstance(settings, dict):
        raise ProtocolRejected("stage6f settings must be an object")
    flags = {name: settings.get(name, False) for name in (
        "active_voting_only", "arm_idle_pending_timeout")}
    if any(type(value) is not bool for value in flags.values()):
        raise ProtocolRejected("stage6f mechanism settings must be explicitly boolean")
    from .progress import ProgressRuntime
    from .routing import RoutingReplica
    stage3_builder = FunctionType(original_build.__code__, dict(original_build.__globals__,
        Replica=partial(RoutingReplica, active_voting_only=flags["active_voting_only"]),
        Stage3Runtime=partial(ProgressRuntime,
            arm_idle_pending_timeout=flags["arm_idle_pending_timeout"])),
        original_build.__name__, original_build.__defaults__, original_build.__closure__)
    compact_builder = FunctionType(compact_build.__code__, dict(compact_build.__globals__,
        original_build=stage3_builder), compact_build.__name__, compact_build.__defaults__,
        compact_build.__closure__)
    return install_diagnostics(compact_builder(config, node_id, private_key_path, db_path))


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
