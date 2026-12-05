"""Stage-four process fixtures with a separate zero-private-key coordinator."""
from __future__ import annotations

import asyncio
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys

from abobft.stage3.deployment import LocalDeployment as Stage3Deployment


class LocalDeployment(Stage3Deployment):
    def __init__(self, directory, *, seed=2026103104, method="babirusa", controller_settings=None):
        super().__init__(directory, seed=seed, settings={"max_resends_per_cycle": 8})
        for command in self.commands.values():
            command[2] = "abobft.stage4.node"
        self.controller_process = None
        self.controller_streams = ()
        self.controller_directory = self.directory / "controller"
        self.controller_directory.mkdir()
        config = {"registry": self.registry,
            "genesis_by_chain": {c: g.to_dict() for c, g in self.genesis.items()},
            "initial_states": self.initial_states, "parents": self.parents,
            "global_addresses": self.addresses,
            "addresses_by_chain": {c: {n: self.addresses[n] for n in ns} for c, ns in self.nodes.items()},
            "domains": {n: i % 4 for ns in self.nodes.values() for i, n in enumerate(ns)},
            "stage4": {"method": method, "seed": seed, "fixed_budget": 40,
                "require_forecast_accounting": True,
                "minimum_residence_ms": 60000, "decision_interval_ms": 1200,
                "initial_genesis_residence_waiver": True,
                "rpc_timeout_seconds": .35, "probe_timeout_seconds": .35,
                "readiness_timeout_ms": 15000, "min_gain_ms": 1,
                "min_relative_gain": .01, "poll_seconds": .08, **(controller_settings or {})}}
        (self.controller_directory / "public.config.json").write_text(json.dumps(config, indent=2) + "\n")

    async def start_controller(self):
        if self.controller_process is not None and self.controller_process.poll() is None:
            raise RuntimeError("controller is already running")
        stdout = (self.controller_directory / "stdout.log").open("ab")
        stderr = (self.controller_directory / "stderr.log").open("ab")
        self.controller_streams = (stdout, stderr)
        root = Path(__file__).resolve().parents[3]
        env = dict(os.environ, PYTHONDONTWRITEBYTECODE="1", OPENBLAS_NUM_THREADS="1", OMP_NUM_THREADS="1")
        env["PYTHONPATH"] = str(root / "src") + os.pathsep + env.get("PYTHONPATH", "")
        self.controller_process = subprocess.Popen([sys.executable, "-m", "abobft.stage4.controller",
            "--config", str(self.controller_directory / "public.config.json"),
            "--db", str(self.controller_directory / "controller.sqlite")], cwd=root, env=env, stdout=stdout, stderr=stderr)
        for _ in range(100):
            if self.controller_process.poll() is not None:
                raise RuntimeError("controller failed to start; inspect its retained stderr")
            path = self.controller_directory / "controller.sqlite"
            if path.exists():
                try:
                    with sqlite3.connect(path) as db:
                        if db.execute("SELECT COUNT(*) FROM stage4_metadata").fetchone()[0]:
                            return
                except sqlite3.Error:
                    pass
            await asyncio.sleep(.02)
        raise TimeoutError("controller did not initialize its durable journal")

    async def stop_controller(self, *, crash=False):
        p = self.controller_process
        if p is not None and p.poll() is None:
            if crash:
                p.kill()
            else:
                p.terminate()
            try:
                await asyncio.to_thread(p.wait, 5)
            except subprocess.TimeoutExpired:
                p.kill()
                await asyncio.to_thread(p.wait, 5)
        for stream in self.controller_streams:
            stream.close()
        self.controller_streams = ()

    async def close(self):
        await self.stop_controller()
        await super().close()
