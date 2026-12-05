"""Retain all outputs of the declared three-tier development workflow."""
import asyncio
import json
from pathlib import Path

from abobft.stage2.scenarios import hierarchical_workflow


async def main():
    root=Path("results/stage2_hierarchy_development_001")
    result=await hierarchical_workflow(root)
    (root/"receipt.json").write_text(json.dumps(result,indent=2)+"\n")
    print(json.dumps({k:v for k,v in result.items() if k not in {"statuses","orders","histories","public_registry"}},indent=2))


asyncio.run(main())
