"""Development-only integration check; writes new output directory only."""
import asyncio
import json
import sys
from pathlib import Path

from abobft.keys import KeyOwner
from abobft.stage3.deployment import LocalDeployment


async def run(directory):
    d = LocalDeployment(directory)
    try:
        await d.start()
        owner = KeyOwner(2026103003, "local-0", 0)
        operation = owner.operation("stage3-register", 0)
        ack = await d.rpc(d.nodes["local-0"][0], {"op": "key_update", "operations": [operation]})
        print("admission", ack, flush=True)
        for chain in d.chains:
            await d.wait_operations(chain, [operation["operation_id"]], timeout=90)
            print("visible", chain, flush=True)
        for chain in d.chains:
            print(chain, await d.rpc(d.nodes[chain][0], {"op": "relay_status"}), flush=True)
        return {"completed": True}
    finally:
        await d.close()


if __name__ == "__main__":
    target = Path(sys.argv[1])
    result = asyncio.run(run(target))
    (target / "smoke_result.json").write_text(json.dumps(result, indent=2) + "\n")
