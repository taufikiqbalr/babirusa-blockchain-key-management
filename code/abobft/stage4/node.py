"""Stage-three voting/relay process with observation and commit-proof recovery.

The probe exposes ordinary status, without network-policy fault settings. The
declared research delay affects both outbound consensus traffic and this probe
reply; the monitor measures elapsed time and never reads the configured delay.
The additive recovery service exposes original signed commit proofs so active
voters can make their own stable ORDER votes even after a view timeout. Core
voting validation, checkpoint validation and epoch transitions are unchanged.
"""
from __future__ import annotations

import argparse
import asyncio
import contextlib
import json
from pathlib import Path
import signal

from abobft.stage3.node import build_runtime
from abobft.common import ProtocolRejected
from .assistance import CommitAssistance
from .transport import CurrentPositionTransport, replica_position


async def run_node(config_path, node_id, private_key_path, db_path):
    config = json.loads(Path(config_path).read_text())
    runtime = build_runtime(config, node_id, private_key_path, db_path)
    runtime.transport = CurrentPositionTransport(node_id, runtime.transport.addresses,
        runtime.dispatch, current_position=lambda: replica_position(runtime.replica),
        **config.get("transport", {}))
    assistance = CommitAssistance(runtime)
    base_dispatch = runtime.dispatch
    ready_enabled = True

    async def dispatch(request):
        nonlocal ready_enabled
        if request.get("op") == "commit_evidence":
            return await assistance.dispatch(request)
        if request.get("op") == "ready_policy":
            if type(request.get("enabled")) is not bool:
                raise ProtocolRejected("invalid research readiness policy")
            ready_enabled = request["enabled"]
            return {"enabled": ready_enabled, "scope": "trusted localhost fault injection"}
        if request.get("op") == "ready" and not ready_enabled:
            raise ProtocolRejected("readiness response omitted by research fault policy")
        if request.get("op") == "probe":
            delay = runtime.transport.delay_seconds
            if delay:
                await asyncio.sleep(delay)
            result = await base_dispatch({**request, "op": "status"})
            # Fault controls are not a source of telemetry or future knowledge.
            result["runtime"].pop("research_network_policy", None)
            result["runtime"]["stage"] = 4
            result["runtime"]["commit_assistance"] = assistance.snapshot()
            return result
        result = await base_dispatch(request)
        if request.get("op") == "status":
            result["runtime"]["stage"] = 4
            result["runtime"]["commit_assistance"] = assistance.snapshot()
        return result

    runtime.dispatch = dispatch
    runtime.transport.handler = dispatch
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        with contextlib.suppress(NotImplementedError):
            loop.add_signal_handler(sig, runtime.stop_event.set)
    try:
        await runtime.start()
        await assistance.start()
        print(json.dumps({"ready": True, "stage": 4, "node": node_id}), flush=True)
        await runtime.stop_event.wait()
        if runtime.fatal_error:
            raise RuntimeError(runtime.fatal_error)
    finally:
        await assistance.close()
        await runtime.close()


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("config", "node-id", "private-key", "db"):
        parser.add_argument("--" + name, required=True)
    args = parser.parse_args(argv)
    asyncio.run(run_node(args.config, args.node_id, args.private_key, args.db))


if __name__ == "__main__":
    main()
