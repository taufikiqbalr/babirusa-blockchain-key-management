"""Isolated localhost replica processes for functional research validation.

The driver generates public reproducibility keys and passes each process one
private key file. It submits requests and observes public finalized evidence;
it does not issue voting certificates or manufacture consensus outcomes.
"""
from __future__ import annotations

import asyncio
import json
import os
from pathlib import Path
import socket
import subprocess
import sys
import time

from cryptography.hazmat.primitives import serialization

from ..common import Configuration, canonical, fixture_keys, public_registry
from ..continuity import ContinuityLedger
from .tcp import rpc_call


class LocalDeployment:
    def __init__(self,directory,*,chains=("local-0",),seed=2026103001,ledger=False):
        self.directory=Path(directory)
        self.directory.mkdir(parents=True,exist_ok=False)
        self.chains=tuple(chains)
        self.nodes={c:tuple(f"{c}/v{i:02}" for i in range(8)) for c in self.chains}
        self.keys=fixture_keys(tuple(n for ns in self.nodes.values() for n in ns),seed)
        self.registry=public_registry(self.keys)
        self.genesis={c:Configuration(c,0,ns[:4],ns[0]) for c,ns in self.nodes.items()}
        self.initial_states={c:ContinuityLedger(c).snapshot() if ledger else {} for c in self.chains}
        self.parents={"local-0":"regional-0","regional-0":"global-0"} if len(self.chains)>1 else {}
        self.processes={}
        self.logs={}
        self.addresses={}
        self.commands={}
        self.events=[]
        self.proof_records=[]
        reserved=[]
        for node in self.keys:
            sock=socket.socket(socket.AF_INET,socket.SOCK_STREAM)
            sock.bind(("127.0.0.1",0))
            self.addresses[node]={"host":"127.0.0.1","port":sock.getsockname()[1]}
            reserved.append(sock)
        try:
            for chain,nodes in self.nodes.items():
                config=dict(genesis=self.genesis[chain].to_dict(),registry=self.registry,
                    initial_state=self.initial_states[chain],ledger=ledger,parents=self.parents,
                    genesis_by_chain={c:g.to_dict() for c,g in self.genesis.items()},initial_states=self.initial_states,
                    addresses={n:self.addresses[n] for n in nodes},timeout_seconds=0.6,
                    transport=dict(max_frame_bytes=8*1024*1024,queue_limit=4096,
                        request_timeout=1.5,retry_attempts=4))
                path=self.directory/(chain+".config.json")
                path.write_text(json.dumps(config,indent=2)+"\n")
                for node in nodes:
                    folder=self.directory/node.replace("/","_")
                    folder.mkdir()
                    keyfile=folder/"private_fixture_key.hex"
                    raw=self.keys[node].private_bytes(serialization.Encoding.Raw,
                        serialization.PrivateFormat.Raw,serialization.NoEncryption())
                    keyfile.write_text(raw.hex()+"\n")
                    keyfile.chmod(0o600)
                    self.commands[node]=[sys.executable,"-m","abobft.stage2.node","--config",str(path),
                        "--node-id",node,"--private-key",str(keyfile),"--db",str(folder/"replica.sqlite")]
        finally:
            for sock in reserved: sock.close()

    async def start(self,nodes=None):
        nodes=tuple(self.commands) if nodes is None else tuple(nodes)
        for node in nodes:
            if node in self.processes and self.processes[node].poll() is None:
                continue
            folder=self.directory/node.replace("/","_")
            stdout=(folder/"stdout.log").open("ab")
            stderr=(folder/"stderr.log").open("ab")
            self.logs[node]=(stdout,stderr)
            env=dict(os.environ,PYTHONDONTWRITEBYTECODE="1",OPENBLAS_NUM_THREADS="1",OMP_NUM_THREADS="1")
            root=Path(__file__).resolve().parents[3]
            env["PYTHONPATH"]=str(root/"src")+os.pathsep+env.get("PYTHONPATH","")
            self.processes[node]=subprocess.Popen(self.commands[node],stdout=stdout,stderr=stderr,env=env,cwd=root)
        await self.wait_ready(nodes)

    async def wait_ready(self,nodes,timeout=15):
        deadline=time.monotonic()+timeout
        pending=set(nodes)
        while pending and time.monotonic()<deadline:
            for node in list(pending):
                process=self.processes[node]
                if process.poll() is not None:
                    raise RuntimeError(f"replica {node} exited {process.returncode}; inspect {self.directory}")
                try:
                    await self.rpc(node,{"op":"status"},timeout=0.3)
                    pending.remove(node)
                except (OSError,ConnectionError,TimeoutError):
                    pass
            if pending: await asyncio.sleep(.025)
        if pending: raise TimeoutError(f"replicas failed to start: {sorted(pending)}")

    async def rpc(self,node,request,timeout=3):
        return await rpc_call(self.addresses[node],request,timeout=timeout,max_frame_bytes=8*1024*1024)

    async def stop_node(self,node,*,crash=False):
        process=self.processes.get(node)
        if process is None or process.poll() is not None:
            return
        if crash:
            process.kill()
        else:
            try: await self.rpc(node,{"op":"stop"},timeout=.5)
            except (OSError,ConnectionError,TimeoutError): process.terminate()
        await asyncio.to_thread(process.wait,5)
        for stream in self.logs.pop(node,()): stream.close()

    async def close(self):
        for node in list(self.processes):
            try: await self.stop_node(node)
            except (Exception,BaseException) as exc:
                process=self.processes[node]
                if process.poll() is None:
                    process.kill()
                    await asyncio.to_thread(process.wait,5)

    async def history(self,node):
        result=await self.rpc(node,{"op":"history"})
        # Runtime exports public stable ORDER certificates only.
        return result["orders"] if isinstance(result,dict) and "orders" in result else result

    async def wait_order(self,chain,sequence,*,nodes=None,timeout=15):
        nodes=tuple(nodes or self.nodes[chain][:4])
        deadline=time.monotonic()+timeout
        last={}
        while time.monotonic()<deadline:
            histories=[]
            for node in nodes:
                if self.processes.get(node) is None or self.processes[node].poll() is not None:
                    continue
                records=await self.history(node)
                last[node]=len(records)
                if len(records)>=sequence:
                    histories.append(records[sequence-1])
            if len(histories)==len(nodes):
                from ..common import Certificate
                values={Certificate.from_dict(row).digest for row in histories}
                if len(values)!=1: raise RuntimeError("conflicting network-finalized histories")
                return Certificate.from_dict(histories[0])
            await asyncio.sleep(.025)
        raise TimeoutError(f"no common order at {chain}/{sequence}: {last}")

    async def submit(self,chain,command,*,node=None,sequence=None,nodes=None,timeout=15):
        node=node or self.nodes[chain][0]
        if sequence is None:
            sequence=len(await self.history(node))+1
        await self.rpc(node,{"op":"submit","command":command})
        certificate=await self.wait_order(chain,sequence,nodes=nodes,timeout=timeout)
        self.proof_records.append(dict(chain=chain,certificate=certificate.to_dict()))
        self.events.append(dict(chain=chain,sequence=sequence,certificate=certificate.to_dict()))
        return certificate

    async def publish_proofs(self,nodes=None):
        for node in tuple(nodes or self.commands):
            if node in self.processes and self.processes[node].poll() is None:
                await self.rpc(node,{"op":"dependency_proofs","records":self.proof_records},timeout=5)
