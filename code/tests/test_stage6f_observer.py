"""Additional final diagnostics use existing RPCs after the existing cutoff."""
import ast
import asyncio
from copy import deepcopy
import inspect
from pathlib import Path

import pytest

from abobft.stage6 import pilot_v2
from abobft.stage6f import observer


class StubDeployment:
    def __init__(self, directory, *, seed, trace_id):
        self.calls = []
        self.commands = {"local-0/v00": ["python", "-m", "abobft.stage5c.node"]}

    async def rpc(self, node, request, timeout=3):
        self.calls.append((node, deepcopy(request), timeout))
        return {"actual": "existing RPC response"}


def test_only_existing_final_status_request_gets_diagnostics():
    cls = observer.diagnostic_deployment(StubDeployment, {"final_status_timeout_seconds": 3})
    deployment = cls("unused", seed=1, trace_id="declared")
    assert deployment.commands["local-0/v00"][2] == observer.NODE_MODULE
    calls = [({"op": "status"}, .3), ({"op": "status"}, .8), ({"op": "probe"}, .6),
             ({"op": "ledger"}, .8), ({"op": "key_update", "operations": []}, 3),
             ({"op": "status"}, 3)]
    for request, timeout in calls:
        original = deepcopy(request)
        result = asyncio.run(deployment.rpc("node", request, timeout=timeout))
        assert request == original and result == {"actual": "existing RPC response"}
    assert len(deployment.calls) == len(calls)
    for actual, (request, timeout) in zip(deployment.calls[:-1], calls[:-1]):
        assert actual == ("node", request, timeout)
    assert deployment.calls[-1] == ("node", {"op": "status", "include_stage3_diagnostics": True}, 3)


@pytest.mark.parametrize("timeout", [None, False, True, .8, 2, "3", float("nan")])
def test_timeout_marker_must_be_explicit_unchanged_unique_final_timeout(timeout):
    with pytest.raises(ValueError, match="unique final status timeout"):
        observer.diagnostic_deployment(StubDeployment, {"final_status_timeout_seconds": timeout})


def test_declared_node_must_be_the_existing_compact_signed_engine():
    class UnexpectedNode(StubDeployment):
        def __init__(self, *args, **kwargs):
            super().__init__(*args, **kwargs)
            self.commands["local-0/v00"][2] = "different.engine"
    cls = observer.diagnostic_deployment(UnexpectedNode, {"final_status_timeout_seconds": 3})
    with pytest.raises(ValueError, match="existing compact signed node"):
        cls("unused", seed=1, trace_id="declared")


def test_unchanged_pilot_has_exactly_periodic_and_final_status_calls_with_distinct_timeouts():
    tree = ast.parse(inspect.getsource(pilot_v2.run_pilot_case))
    status_calls = []
    for call in ast.walk(tree):
        if not isinstance(call, ast.Call) or not isinstance(call.func, ast.Attribute) or call.func.attr != "rpc":
            continue
        if len(call.args) < 2 or not isinstance(call.args[1], ast.Dict):
            continue
        values = call.args[1]
        if [ast.literal_eval(key) for key in values.keys] != ["op"]:
            continue
        if ast.literal_eval(values.values[0]) == "status":
            status_calls.append(next(keyword.value for keyword in call.keywords if keyword.arg == "timeout"))
    assert len(status_calls) == 2
    assert sorted(ast.unparse(value) for value in status_calls) == ["0.8", "item['final_status_timeout_seconds']"]
    source = inspect.getsource(pilot_v2.run_pilot_case)
    assert source.index("actual_stop=time.time()*1000") < source.index(
        'statuses[node]=await d.rpc(node,{"op":"status"},timeout=item["final_status_timeout_seconds"])')


def test_observer_is_declared_and_worker_local_without_global_pilot_mutation(monkeypatch):
    captured = {}
    original_deployment = pilot_v2.CalibrationDeployment
    original_revision = pilot_v2.OBSERVER_REVISION

    async def miniature_original(directory, item):
        deployment = CalibrationDeployment(directory, seed=item["seed"], trace_id=item["trace_id"])
        await deployment.rpc("node", {"op": "status"}, timeout=.8)
        result = await deployment.rpc("node", {"op": "status"}, timeout=item["final_status_timeout_seconds"])
        captured["calls"] = deployment.calls
        return {"observer_version": OBSERVER_REVISION, "response": result}

    monkeypatch.setattr(pilot_v2, "run_pilot_case", miniature_original)
    item = dict(observer_revision=observer.OBSERVER_REVISION, seed=1, trace_id="declared",
                final_status_timeout_seconds=3)
    result = asyncio.run(observer.run_diagnostic_case(Path("unused"), item, deployment_class=StubDeployment))
    assert result["observer_version"] == observer.OBSERVER_REVISION
    assert captured["calls"] == [("node", {"op": "status"}, .8),
        ("node", {"op": "status", "include_stage3_diagnostics": True}, 3)]
    assert pilot_v2.CalibrationDeployment is original_deployment
    assert pilot_v2.OBSERVER_REVISION == original_revision


def test_undeclared_diagnostic_observer_rejected_before_deployment():
    with pytest.raises(ValueError, match="declared before execution"):
        asyncio.run(observer.run_diagnostic_case("unused", {
            "observer_revision": pilot_v2.OBSERVER_REVISION}, deployment_class=StubDeployment))
