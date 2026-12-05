import asyncio
import json
from pathlib import Path

from abobft.stage2.scenarios import fault_workflow,optimizer_workflow


async def main():
    root=Path("results/stage2_recovery_development_001")
    root.mkdir(exist_ok=False)
    for name,function in (("faults",fault_workflow),("optimizer",optimizer_workflow)):
        result=await function(root/name)
        (root/(name+".json")).write_text(json.dumps(result,indent=2)+"\n")
        print(json.dumps(dict(case=name,completed=result["completed"],orders=result["finalized_orders"])))


asyncio.run(main())
