"""Same observation schedule, extended final status for isolated Q factors."""
from types import FunctionType

from abobft.stage6p import observer as previous

OBSERVER_REVISION = "stage6q/v1_existing_final_status_validation_batch_diagnostics"
NODE_MODULE = "abobft.stage6q.node"
FINAL_STATUS_TIMEOUT_SECONDS = previous.FINAL_STATUS_TIMEOUT_SECONDS


def diagnostic_deployment(base, item):
    factory = FunctionType(previous.diagnostic_deployment.__code__, dict(
        previous.diagnostic_deployment.__globals__, NODE_MODULE=NODE_MODULE),
        previous.diagnostic_deployment.__name__, previous.diagnostic_deployment.__defaults__,
        previous.diagnostic_deployment.__closure__)
    factory.__kwdefaults__ = dict(previous.diagnostic_deployment.__kwdefaults__ or {})
    return factory(base, item)


async def run_diagnostic_case(directory, item, *, deployment_class=None):
    runner = FunctionType(previous.run_diagnostic_case.__code__, dict(
        previous.run_diagnostic_case.__globals__, OBSERVER_REVISION=OBSERVER_REVISION,
        diagnostic_deployment=diagnostic_deployment), previous.run_diagnostic_case.__name__,
        previous.run_diagnostic_case.__defaults__, previous.run_diagnostic_case.__closure__)
    runner.__kwdefaults__ = dict(previous.run_diagnostic_case.__kwdefaults__ or {})
    return await runner(directory, item, deployment_class=deployment_class)
