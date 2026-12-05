"""Optional digest-phase routing; retain R worker and provenance behavior."""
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
from abobft.stage6r import node as legacy
from .voting import DigestRoutingReplica
from abobft.stage6p.runtime import FrontierLadderRuntime
from abobft.stage6q import node as previous
from abobft.stage6q.application import AnchorTrialAdapter
from abobft.stage6q.intents import AdministrativeIntentService
from abobft.stage6r.native_context import unavailable, write_context
from abobft.stage6r.relay import QueuedWorkRelayService


def settings(config):
    legacy.settings(config)
    values = config.get("stage6s", {})
    if (not isinstance(values, dict)
            or type(values.get("digest_phase_routing", False)) is not bool):
        raise ProtocolRejected("stage6s digest_phase_routing must be explicitly boolean")
    if values.get("digest_phase_routing", False) and not (
            config.get("stage6o", {}).get("digest_votes", False)
            and config.get("stage6f", {}).get("active_voting_only", False)):
        raise ProtocolRejected("digest phase routing requires digest votes and active voting routing")
    return values


def _factory_settings(config):
    settings(config)
    return config.get("stage6j", {})


def snapshot(runtime):
    result = legacy.snapshot(runtime)
    result["schema"] = "stage6s/upstream-diagnostics/v1"
    replica = runtime.replica
    result["digest_routing"] = dict(
        settings=dict(digest_phase_routing=replica.digest_phase_routing,
                      active_voting_only=replica.active_voting_only,
                      digest_votes=replica.digest_votes),
        counters=dict(replica.digest_routing_counters),
        scope="unsigned postcutoff omitted output-envelope requests; not wire delivery, acceptance, finality, CPU savings or within-window service")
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
        ScopedReceiveReplica=partial(DigestRoutingReplica,
            digest_votes=config.get("stage6o", {}).get("digest_votes", False),
            digest_phase_routing=values.get("digest_phase_routing", False)),
        install_diagnostics=install_diagnostics), base.build_runtime.__name__,
        base.build_runtime.__defaults__, base.build_runtime.__closure__)
    factory.__kwdefaults__ = dict(base.build_runtime.__kwdefaults__ or {})
    runtime = factory(config, node_id, private_key_path, db_path)
    runtime.native_context = unavailable(config.get("stage6r", {}).get("native_context", False), "not_captured_by_build_only")
    return runtime


async def run_node(config_path, node_id, private_key_path, db_path):
    config = json.loads(Path(config_path).read_text())
    settings(config)
    values = config.get("stage6r", {})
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
    argv = [sys.executable, "-m", "abobft.stage6s.node", "--config", args.config,
            "--node-id", args.node_id, "--private-key", args.private_key, "--db", args.db, "--worker"]
    code = supervise_worker(argv, max_restarts=config.get("stage6h", {}).get("native_restart_limit", 0),
        event_path=Path(args.db).with_name("native_supervision.jsonl"), shutdown_grace_seconds=20)
    raise SystemExit(code)


if __name__ == "__main__":
    main()
