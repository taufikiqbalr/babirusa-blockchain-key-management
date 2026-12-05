"""Development real-process exercise; functional evidence, not a speed test."""
import asyncio
import json
from pathlib import Path

from abobft.common import Certificate,Configuration,Vote,canonical,verify_certificate
from abobft.stage2.deployment import LocalDeployment


async def main():
    directory=Path("results/stage2_smoke_001")
    deployment=LocalDeployment(directory)
    chain="local-0"
    nodes=deployment.nodes[chain]
    try:
        await deployment.start()
        first=await deployment.submit(chain,dict(type="APPLY",state={"value":1}),nodes=nodes)
        await deployment.stop_node(nodes[0],crash=True)
        second=await deployment.submit(chain,dict(type="APPLY",state={"value":2}),
            node=nodes[1],nodes=nodes[1:4],sequence=2)
        await deployment.start([nodes[0]])
        await deployment.rpc(nodes[0],dict(op="sync",source=nodes[1]))
        await deployment.wait_order(chain,2,nodes=nodes)
        old=deployment.genesis[chain]
        new=Configuration(chain,1,nodes[4:8],nodes[4],old.digest)
        prepare=await deployment.submit(chain,dict(type="PREPARE",candidate=new.to_dict(),transition_id="network-transition"),nodes=nodes)
        replies=[await deployment.rpc(node,{"op":"ready"}) for node in new.members]
        assert all(reply["body"]==replies[0]["body"] for reply in replies)
        ready=Certificate("READY",canonical(replies[0]["body"]).decode(),
            tuple(Vote(**reply["vote"]) for reply in replies))
        verify_certificate(ready,new,deployment.registry,purpose="READY")
        activation=await deployment.submit(chain,dict(type="ACTIVATE",transition_id="network-transition",ready=ready.to_dict()),nodes=nodes)
        final=await deployment.submit(chain,dict(type="APPLY",state={"value":3}),node=nodes[4],nodes=nodes)
        statuses={node:await deployment.rpc(node,{"op":"status"}) for node in nodes}
        result=dict(completed=True,orders=deployment.events,statuses=statuses,
                    scope="real_process_TCP_functional_development_not_performance")
        (directory/"receipt.json").write_text(json.dumps(result,indent=2)+"\n")
        print(json.dumps(dict(completed=True,replicas=len(nodes),orders=len(deployment.events))))
    finally:
        await deployment.close()


asyncio.run(main())
