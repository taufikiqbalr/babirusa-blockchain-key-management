"""Unchanged signed voting with optional atomic completed-slot archival."""
from __future__ import annotations

import argparse
import asyncio
from types import FunctionType

from abobft.common import ProtocolRejected
from abobft.stage3.node import build_runtime as original_build
from abobft.stage5b.instrumented_node import run_node as original_node


def build_runtime(config,node_id,private_key_path,db_path):
    settings=config.get('stage5c',{})
    enabled=settings.get('compact_runtime',False)
    if type(enabled) is not bool:
        raise ProtocolRejected('compact_runtime must be explicitly boolean')
    runtime=original_build(config,node_id,private_key_path,db_path)
    if enabled:
        from .compaction import install_compaction
        install_compaction(runtime.replica)
    return runtime


async def run_node(config_path,node_id,private_key_path,db_path):
    # Only the factory binding differs. Protocol handlers, telemetry, fault
    # controls and shutdown stay the same for both kernel experiment arms.
    runner=FunctionType(original_node.__code__,dict(original_node.__globals__,
        build_runtime=build_runtime),original_node.__name__,original_node.__defaults__,
        original_node.__closure__)
    await runner(config_path,node_id,private_key_path,db_path)


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    for field in ('config','node-id','private-key','db'):
        parser.add_argument('--'+field,required=True)
    args=parser.parse_args()
    asyncio.run(run_node(args.config,args.node_id,args.private_key,args.db))
