"""Unchanged signed BFT engine with independent queued-work controls."""
import argparse
import asyncio
import faulthandler
from functools import partial
import json
from pathlib import Path
import sys
from types import FunctionType

from abobft.common import ProtocolRejected
from abobft.stage6j import node as base
from abobft.stage6o.voting import DigestVoteReplica
from abobft.stage6p.runtime import FrontierLadderRuntime
from abobft.stage6q import node as previous
from abobft.stage6q.application import AnchorTrialAdapter
from abobft.stage6q.intents import AdministrativeIntentService
from .native_context import unavailable, write_context
from .relay import QueuedWorkRelayService


def settings(config):
    previous.settings(config)
    values = config.get("stage6r", {})
    if not isinstance(values, dict) or any(type(values.get(flag, False)) is not bool
            for flag in ("queued_export_gate", "queued_receipt_gate", "native_context")):
        raise ProtocolRejected("stage6r gates and native context must be explicitly boolean")
    if values.get("queued_export_gate", False) and config.get("stage6h", {}).get("pipelined_exports", False):
        raise ProtocolRejected("the H pipeline already owns queued-export gating; use the R export gate only in the serial lane")
    return values


def _factory_settings(config):
    settings(config)
    return config.get("stage6j", {})


def snapshot(runtime):
    result = previous.snapshot(runtime)
    result["schema"] = "stage6r/upstream-diagnostics/v1"
    relay = runtime.relay
    result["relay_work"] = dict(
        settings=dict(queued_export_gate=relay.queued_export_gate if relay else False,
                      queued_receipt_gate=relay.queued_receipt_gate if relay else False),
        counters={name: value for name, value in relay.counters.items()
                  if name.startswith("queued_work_")} if relay else {},
        scope="unsigned postcutoff gate engagement; not finalized effects, CPU savings or within-window delivery")
    result["native_context"] = dict(runtime.native_context)
    return result


def install_diagnostics(runtime):
    installer = FunctionType(previous.install_diagnostics.__code__, dict(
        previous.install_diagnostics.__globals__, snapshot=snapshot),
        previous.install_diagnostics.__name__, previous.install_diagnostics.__defaults__,
        previous.install_diagnostics.__closure__)
    installer.__kwdefaults__ = dict(previous.install_diagnostics.__kwdefaults__ or {})
    return installer(runtime)


def build_runtime(config, node_id, private_key_path, db_path):
    values = settings(config)
    factory = FunctionType(base.build_runtime.__code__, dict(
        base.build_runtime.__globals__, settings=_factory_settings,
        AtomicProofAdapter=partial(AnchorTrialAdapter,
            anchor_trial_guard=config.get("stage6q", {}).get("anchor_trial_guard", False)),
        HistoryWorkRuntime=partial(FrontierLadderRuntime,
            receipt_suffix=config.get("stage6l", {}).get("receipt_suffix", False),
            request_suffix=config.get("stage6m", {}).get("request_suffix", False),
            receipt_frontier_ladder=config.get("stage6p", {}).get("receipt_frontier_ladder", False)),
        PipelineIntentService=AdministrativeIntentService, PipelineRelayService=QueuedWorkRelayService,
        ScopedReceiveReplica=partial(DigestVoteReplica,
            digest_votes=config.get("stage6o", {}).get("digest_votes", False)),
        install_diagnostics=install_diagnostics), base.build_runtime.__name__,
        base.build_runtime.__defaults__, base.build_runtime.__closure__)
    factory.__kwdefaults__ = dict(base.build_runtime.__kwdefaults__ or {})
    runtime = factory(config, node_id, private_key_path, db_path)
    runtime.native_context = unavailable(values.get("native_context", False), "not_captured_by_build_only")
    return runtime


async def run_node(config_path, node_id, private_key_path, db_path):
    values = settings(json.loads(Path(config_path).read_text()))
    faulthandler.enable(all_threads=True)
    context = write_context(node_id, db_path) if values.get("native_context", False) else unavailable(False)

    def configured_factory(config, identity, private, db):
        runtime = build_runtime(config, identity, private, db)
        runtime.native_context = context
        return runtime

    runner = FunctionType(previous.run_node.__code__, dict(
        previous.run_node.__globals__, build_runtime=configured_factory), previous.run_node.__name__,
        previous.run_node.__defaults__, previous.run_node.__closure__)
    runner.__kwdefaults__ = dict(previous.run_node.__kwdefaults__ or {})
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
    from abobft.stage6p.supervisor import supervise_worker
    argv = [sys.executable, "-m", "abobft.stage6r.node", "--config", args.config,
            "--node-id", args.node_id, "--private-key", args.private_key, "--db", args.db, "--worker"]
    code = supervise_worker(argv, max_restarts=config.get("stage6h", {}).get("native_restart_limit", 0),
        event_path=Path(args.db).with_name("native_supervision.jsonl"), shutdown_grace_seconds=20)
    raise SystemExit(code)


if __name__ == "__main__":
    main()
