"""Single-node factory for opt-in scoped dependency import on the signed engine."""
import argparse
import asyncio
from functools import partial
import json
from pathlib import Path
import sys
from types import FunctionType

from abobft.common import ProtocolRejected
from abobft.stage3.node import build_runtime as stage3_build
from abobft.stage6h import node as previous
from abobft.stage6h.diagnostics import snapshot as previous_snapshot
from .application import AtomicProofAdapter


def settings(config):
    previous.settings(config)
    values = config.get("stage6i", {})
    if not isinstance(values, dict) or type(values.get("atomic_proof_import", False)) is not bool:
        raise ProtocolRejected("stage6i atomic_proof_import must be explicitly boolean")
    return values


def snapshot(runtime):
    result = previous_snapshot(runtime)
    result["schema"] = "stage6i/upstream-diagnostics/v1"
    result["atomic_import"] = dict(
        atomic_proof_import=runtime.adapter.atomic_proof_import,
        counters=dict(runtime.adapter.atomic_import_counters),
        scope="unsigned postcutoff speculative-import counts; not CPU attribution or finality")
    return result


def install_diagnostics(runtime):
    # Previous installer delegates to the unchanged final-status-only wrapper.
    installer = FunctionType(previous.install_diagnostics.__code__, dict(
        previous.install_diagnostics.__globals__, snapshot=snapshot),
        previous.install_diagnostics.__name__, previous.install_diagnostics.__defaults__,
        previous.install_diagnostics.__closure__)
    return installer(runtime)


def build_runtime(config, node_id, private_key_path, db_path):
    values = settings(config)
    builder = FunctionType(stage3_build.__code__, dict(stage3_build.__globals__,
        Stage2Adapter=partial(AtomicProofAdapter, atomic_proof_import=values.get("atomic_proof_import", False))),
        stage3_build.__name__, stage3_build.__defaults__, stage3_build.__closure__)
    factory = FunctionType(previous.build_runtime.__code__, dict(
        previous.build_runtime.__globals__, stage3_build=builder, install_diagnostics=install_diagnostics),
        previous.build_runtime.__name__, previous.build_runtime.__defaults__, previous.build_runtime.__closure__)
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
    argv = [sys.executable, "-m", "abobft.stage6i.node", "--config", args.config,
            "--node-id", args.node_id, "--private-key", args.private_key, "--db", args.db, "--worker"]
    code = supervise_worker(argv, max_restarts=config.get("stage6h", {}).get("native_restart_limit", 0),
        event_path=Path(args.db).with_name("native_supervision.jsonl"), shutdown_grace_seconds=20)
    raise SystemExit(code)


if __name__ == "__main__":
    main()
