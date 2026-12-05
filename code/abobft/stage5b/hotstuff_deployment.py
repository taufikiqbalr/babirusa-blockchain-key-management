"""Four actual Basic HotStuff processes with independent private key files."""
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
from ..stage2.tcp import rpc_call


class HotStuffDeployment:
    def __init__(self, directory, *, seed=2026110301, members=4, chain="benchmark-0", timing=None):
        self.directory = Path(directory)
        self.directory.mkdir(parents=True, exist_ok=False)
        self.nodes = tuple(f"{chain}/v{i:02}" for i in range(members))
        self.configuration = Configuration(chain, 0, self.nodes, self.nodes[0])
        self.keys = fixture_keys(self.nodes, seed)
        self.registry = public_registry(self.keys)
        self.addresses, self.commands, self.processes, self.logs = {}, {}, {}, {}
        reserved = []
        for node in self.nodes:
            sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            sock.bind(("127.0.0.1", 0))
            self.addresses[node] = dict(host="127.0.0.1", port=sock.getsockname()[1])
            reserved.append(sock)
        try:
            config = dict(configuration=self.configuration.to_dict(), registry=self.registry,
                addresses=self.addresses, **(timing or {}))
            path = self.directory/"configuration.json"
            path.write_text(json.dumps(config, indent=2)+"\n")
            for node in self.nodes:
                folder = self.directory/node.replace("/", "_")
                folder.mkdir()
                keyfile = folder/"private_fixture_key.hex"
                keyfile.write_text(self.keys[node].private_bytes(serialization.Encoding.Raw,
                    serialization.PrivateFormat.Raw, serialization.NoEncryption()).hex()+"\n")
                keyfile.chmod(0o600)
                self.commands[node] = [sys.executable, "-m", "abobft.stage5b.hotstuff_node",
                    "--config", str(path), "--node-id", node, "--private-key", str(keyfile),
                    "--db", str(folder/"replica.sqlite")]
        finally:
            for sock in reserved: sock.close()

    async def rpc(self, node, request, *, timeout=3):
        return await rpc_call(self.addresses[node], request, timeout=timeout, max_frame_bytes=8*1024*1024)

    async def start(self, nodes=None):
        nodes = self.nodes if nodes is None else tuple(nodes)
        for node in nodes:
            if node in self.processes and self.processes[node].poll() is None: continue
            folder = self.directory/node.replace("/", "_")
            streams = ((folder/"stdout.log").open("ab"), (folder/"stderr.log").open("ab"))
            self.logs[node] = streams
            env = dict(os.environ, PYTHONDONTWRITEBYTECODE="1", OPENBLAS_NUM_THREADS="1", OMP_NUM_THREADS="1")
            root = Path(__file__).resolve().parents[3]
            env["PYTHONPATH"] = str(root/"src")+os.pathsep+env.get("PYTHONPATH", "")
            self.processes[node] = subprocess.Popen(self.commands[node], stdout=streams[0], stderr=streams[1], cwd=root, env=env)
        deadline = time.monotonic()+15
        pending = set(nodes)
        while pending and time.monotonic() < deadline:
            for node in list(pending):
                if self.processes[node].poll() is not None:
                    raise RuntimeError(f"HotStuff process {node} exited; inspect {self.directory}")
                try:
                    await self.rpc(node, dict(op="status"), timeout=.3)
                    pending.remove(node)
                except (OSError, ConnectionError, TimeoutError): pass
            if pending: await asyncio.sleep(.025)
        if pending: raise TimeoutError(f"HotStuff processes not ready: {pending}")

    async def stop_node(self, node, *, crash=False):
        process = self.processes.get(node)
        if process is None or process.poll() is not None: return
        if crash: process.kill()
        else:
            try: await self.rpc(node, dict(op="stop"), timeout=.5)
            except (OSError, ConnectionError, TimeoutError): process.terminate()
        try: await asyncio.to_thread(process.wait, 5)
        except subprocess.TimeoutExpired:
            process.kill(); await asyncio.to_thread(process.wait, 5)
        for stream in self.logs.pop(node, ()): stream.close()

    async def close(self):
        await asyncio.gather(*(self.stop_node(n) for n in self.nodes))

    async def history(self, node): return await self.rpc(node, dict(op="history"))

    async def submit(self, command, *, node=None):
        # One admission plus authenticated request relay; no driver-issued votes.
        return await self.rpc(node or self.nodes[0], dict(op="submit", command=command))

    async def wait_committed(self, command_id, *, nodes=None, timeout=15):
        nodes = self.nodes if nodes is None else tuple(nodes)
        deadline, last = time.monotonic()+timeout, {}
        while time.monotonic() < deadline:
            found = []
            for node in nodes:
                if self.processes[node].poll() is not None: continue
                history = await self.history(node)
                last[node] = [c["command_id"] for c in history["commands"]]
                match = next((c for c in history["commands"] if c["command_id"] == command_id), None)
                if match: found.append(match)
            if len(found) == len(nodes):
                if len({canonical(c) for c in found}) != 1: raise RuntimeError("conflicting committed commands")
                return found[0]
            await asyncio.sleep(.05)
        raise TimeoutError(f"HotStuff command {command_id} not common: {last}")
