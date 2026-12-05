"""Ordinary digest-vote BFT with independently controlled application work."""
import argparse
import asyncio
from functools import partial
import json
from pathlib import Path
import sys
from types import FunctionType

from abobft.common import ProtocolRejected
from abobft.stage6j import node as base
from abobft.stage6o.voting import DigestVoteReplica
from abobft.stage6p import node as previous
from abobft.stage6p.relay import FrontierLadderRelayService
from abobft.stage6p.runtime import FrontierLadderRuntime
from .application import AnchorTrialAdapter
from .intents import AdministrativeIntentService


def settings(config):
    previous.settings(config)
    values = config.get("stage6q", {})
    if not isinstance(values, dict) or any(type(values.get(flag, False)) is not bool
            for flag in ("anchor_trial_guard", "admin_batch")):
        raise ProtocolRejected("stage6q validation and administrative flags must be explicitly boolean")
    if values.get("admin_batch", False) and config.get("stage6k", {}).get("batch_intents", False):
        raise ProtocolRejected("administrative and general batch policies must be evaluated separately")
    return values


def _factory_settings(config):
    settings(config)
    return config.get("stage6j", {})


def snapshot(runtime):
    result = previous.snapshot(runtime)
    result["schema"] = "stage6q/upstream-diagnostics/v1"
    result["validation_batch"] = dict(
        settings=dict(anchor_trial_guard=runtime.adapter.anchor_trial_guard,
                      admin_batch=runtime.intents.admin_batch),
        validation_counters=dict(runtime.adapter.anchor_trial_counters),
        intent_counters={key: value for key, value in runtime.intents.counters.items()
                         if key.startswith("admin_batch_")},
        recent_admin_selections=list(runtime.intents.admin_batch_selections),
        scope="unsigned postcutoff code-path diagnostics; not finality, CPU attribution or within-window delivery")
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
            anchor_trial_guard=values.get("anchor_trial_guard", False)),
        HistoryWorkRuntime=partial(FrontierLadderRuntime,
            receipt_suffix=config.get("stage6l", {}).get("receipt_suffix", False),
            request_suffix=config.get("stage6m", {}).get("request_suffix", False),
            receipt_frontier_ladder=config.get("stage6p", {}).get("receipt_frontier_ladder", False)),
        PipelineIntentService=AdministrativeIntentService,
        PipelineRelayService=FrontierLadderRelayService,
        ScopedReceiveReplica=partial(DigestVoteReplica,
            digest_votes=config.get("stage6o", {}).get("digest_votes", False)),
        install_diagnostics=install_diagnostics), base.build_runtime.__name__,
        base.build_runtime.__defaults__, base.build_runtime.__closure__)
    factory.__kwdefaults__ = dict(base.build_runtime.__kwdefaults__ or {})
    return factory(config, node_id, private_key_path, db_path)


async def run_node(config_path, node_id, private_key_path, db_path):
    runner = FunctionType(previous.run_node.__code__, dict(
        previous.run_node.__globals__, build_runtime=build_runtime), previous.run_node.__name__,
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
    argv = [sys.executable, "-m", "abobft.stage6q.node", "--config", args.config,
            "--node-id", args.node_id, "--private-key", args.private_key, "--db", args.db, "--worker"]
    code = supervise_worker(argv, max_restarts=config.get("stage6h", {}).get("native_restart_limit", 0),
        event_path=Path(args.db).with_name("native_supervision.jsonl"), shutdown_grace_seconds=20)
    raise SystemExit(code)


if __name__ == "__main__":
    main()
