"""Pinned full-value or digest PBFT phase votes with unchanged stable ORDERs."""
import argparse
import asyncio
from functools import partial
import json
from pathlib import Path
import sys
from types import FunctionType

from abobft.common import ProtocolRejected
from abobft.stage6j import node as base
from abobft.stage6n import node as previous
from abobft.stage6k.intents import BatchIntentService
from abobft.stage6m.relay import NegotiatedRelayService
from abobft.stage6m.runtime import NegotiatedRuntime
from .voting import DigestVoteReplica


def settings(config):
    previous.settings(config)
    values = config.get("stage6o", {})
    if not isinstance(values, dict) or type(values.get("digest_votes", False)) is not bool:
        raise ProtocolRejected("stage6o digest_votes must be explicitly boolean")
    return values


def _factory_settings(config):
    settings(config)
    return config.get("stage6j", {})


def snapshot(runtime):
    result = previous.snapshot(runtime)
    result["schema"] = "stage6o/upstream-diagnostics/v1"
    row = runtime.replica.store.connection.execute(
        "SELECT value FROM metadata WHERE key='identity'").fetchone()
    identity = {} if row is None else json.loads(row[0])
    result["digest_voting"] = dict(
        settings=dict(digest_votes=runtime.replica.digest_votes),
        wire_schema=runtime.replica.phase_vote_schema,
        journal_identity_pinned=identity.get("phase_vote_schema") == runtime.replica.phase_vote_schema,
        counters=dict(runtime.replica.digest_vote_counters),
        scope="unsigned postcutoff mode and code-path diagnostics; not finality, CPU attribution or within-window delivery")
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
        HistoryWorkRuntime=partial(NegotiatedRuntime,
            receipt_suffix=config.get("stage6l", {}).get("receipt_suffix", False),
            request_suffix=config.get("stage6m", {}).get("request_suffix", False)),
        PipelineIntentService=BatchIntentService, PipelineRelayService=NegotiatedRelayService,
        ScopedReceiveReplica=partial(DigestVoteReplica, digest_votes=values.get("digest_votes", False)),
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
    from abobft.stage6h.supervisor import supervise_worker
    argv = [sys.executable, "-m", "abobft.stage6o.node", "--config", args.config,
            "--node-id", args.node_id, "--private-key", args.private_key, "--db", args.db, "--worker"]
    code = supervise_worker(argv, max_restarts=config.get("stage6h", {}).get("native_restart_limit", 0),
        event_path=Path(args.db).with_name("native_supervision.jsonl"), shutdown_grace_seconds=20)
    raise SystemExit(code)


if __name__ == "__main__":
    main()
