"""Existing timing observer, with versioned postcutoff receipt diagnostics only."""
from __future__ import annotations

from types import FunctionType

from abobft.stage6 import pilot_v2


OBSERVER_REVISION = "stage6g/v1_existing_final_status_receipt_diagnostics"
NODE_MODULE = "abobft.stage6g.node"
FINAL_STATUS_TIMEOUT_SECONDS = 3


def diagnostic_deployment(base, item):
    if (type(item.get("final_status_timeout_seconds")) not in (int, float)
            or item["final_status_timeout_seconds"] != FINAL_STATUS_TIMEOUT_SECONDS):
        raise ValueError("Stage6g diagnostics require the unchanged unique final status timeout of 3 seconds")

    class DiagnosticDeployment(base):
        def __init__(self, directory, *, seed, trace_id):
            super().__init__(directory, seed=seed, trace_id=trace_id)
            for command in self.commands.values():
                if command[2] != "abobft.stage5c.node":
                    raise ValueError("Stage6g diagnostics require the existing compact signed node")
                command[2] = NODE_MODULE

        async def rpc(self, node, request, timeout=3):
            if request == {"op": "status"} and timeout == FINAL_STATUS_TIMEOUT_SECONDS:
                request = {**request, "include_stage3_diagnostics": True}
            return await super().rpc(node, request, timeout=timeout)

    return DiagnosticDeployment


async def run_diagnostic_case(directory, item, *, deployment_class=None):
    if item.get("observer_revision") != OBSERVER_REVISION:
        raise ValueError("Stage6g diagnostic observer must be declared before execution")
    base = pilot_v2.CalibrationDeployment if deployment_class is None else deployment_class
    runner = FunctionType(pilot_v2.run_pilot_case.__code__, dict(
        pilot_v2.run_pilot_case.__globals__, CalibrationDeployment=diagnostic_deployment(base, item),
        OBSERVER_REVISION=OBSERVER_REVISION), pilot_v2.run_pilot_case.__name__,
        pilot_v2.run_pilot_case.__defaults__, pilot_v2.run_pilot_case.__closure__)
    return await runner(directory, item)
