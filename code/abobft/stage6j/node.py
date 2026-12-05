"""Versioned worker with optional receive rollback and evidence-page ownership."""
import argparse
import asyncio
from functools import partial
import json
from pathlib import Path
import sys
from types import FunctionType

from abobft.common import ProtocolRejected
from abobft.stage3.node import build_runtime as stage3_build
from abobft.stage5c.node import build_runtime as compact_build
from abobft.stage6h import node as previous
from abobft.stage6h.intents import PipelineIntentService
from abobft.stage6h.relay import PipelineRelayService
from abobft.stage6i.application import AtomicProofAdapter
from abobft.stage6i.node import settings as prior_settings, snapshot as prior_snapshot
from .evidence import PagedEvidenceBook
from .runtime import HistoryWorkRuntime
from .voting import ScopedReceiveReplica


def settings(config):
    prior_settings(config)
    values = config.get("stage6j", {})
    if not isinstance(values, dict) or any(type(values.get(flag, False)) is not bool
            for flag in ("scoped_receive", "paged_evidence")):
        raise ProtocolRejected("stage6j history settings must be explicitly boolean")
    flags = config.get("stage6f", {})
    if not isinstance(flags, dict) or any(type(flags.get(flag, False)) is not bool
            for flag in ("active_voting_only", "arm_idle_pending_timeout")):
        raise ProtocolRejected("stage6f mechanism settings must be explicitly boolean")
    compact = config.get("stage5c", {})
    if not isinstance(compact, dict) or type(compact.get("compact_runtime", False)) is not bool:
        raise ProtocolRejected("compact_runtime must be explicitly boolean")
    receipt = config.get("stage6g", {})
    if not isinstance(receipt, dict) or type(receipt.get("compact_receipts", False)) is not bool:
        raise ProtocolRejected("stage6g compact_receipts setting must be explicitly boolean")
    return values


def snapshot(runtime):
    result = prior_snapshot(runtime)
    result["schema"] = "stage6j/upstream-diagnostics/v1"
    result["history_work"] = dict(
        settings=dict(scoped_receive=runtime.replica.scoped_receive,
                      paged_evidence=runtime.evidence_book.paged_evidence),
        receive_counters=dict(runtime.replica.receive_counters),
        page_counters=dict(runtime.evidence_book.page_counters),
        scope="unsigned postcutoff code-path counts; not finality or CPU attribution")
    return result


def install_diagnostics(runtime):
    installer = FunctionType(previous.install_diagnostics.__code__, dict(
        previous.install_diagnostics.__globals__, snapshot=snapshot),
        previous.install_diagnostics.__name__, previous.install_diagnostics.__defaults__,
        previous.install_diagnostics.__closure__)
    return installer(runtime)


def build_runtime(config, node_id, private_key_path, db_path):
    values = settings(config)
    f = config.get("stage6f", {})
    builder = FunctionType(stage3_build.__code__, dict(stage3_build.__globals__,
        Stage2Adapter=partial(AtomicProofAdapter,
            atomic_proof_import=config.get("stage6i", {}).get("atomic_proof_import", False)),
        Replica=partial(ScopedReceiveReplica, scoped_receive=values.get("scoped_receive", False),
            active_voting_only=f.get("active_voting_only", False)),
        Stage3Runtime=partial(HistoryWorkRuntime,
            arm_idle_pending_timeout=f.get("arm_idle_pending_timeout", False)),
        EvidenceBook=partial(PagedEvidenceBook, paged_evidence=values.get("paged_evidence", False)),
        IntentService=partial(PipelineIntentService,
            compact_receipts=config.get("stage6g", {}).get("compact_receipts", False)),
        RelayService=PipelineRelayService), stage3_build.__name__, stage3_build.__defaults__,
        stage3_build.__closure__)
    compact_factory = FunctionType(compact_build.__code__, dict(compact_build.__globals__,
        original_build=builder), compact_build.__name__, compact_build.__defaults__,
        compact_build.__closure__)
    runtime = compact_factory(config, node_id, private_key_path, db_path)
    runtime.native_restart_limit = config.get("stage6h", {}).get("native_restart_limit", 0)
    return install_diagnostics(runtime)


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
    argv = [sys.executable, "-m", "abobft.stage6j.node", "--config", args.config,
            "--node-id", args.node_id, "--private-key", args.private_key, "--db", args.db, "--worker"]
    code = supervise_worker(argv, max_restarts=config.get("stage6h", {}).get("native_restart_limit", 0),
        event_path=Path(args.db).with_name("native_supervision.jsonl"), shutdown_grace_seconds=20)
    raise SystemExit(code)


if __name__ == "__main__":
    main()
