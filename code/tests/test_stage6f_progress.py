"""Signed real-replica timer regressions with deterministic local clock steps."""
import asyncio
from collections import deque
from types import SimpleNamespace

import pytest

from abobft.common import Configuration, fixture_keys, public_registry
from abobft.stage2.application import Stage2Adapter
from abobft.stage2.voting import Replica
from abobft.stage2.wire import verify_message
from abobft.stage6f.progress import ProgressRuntime


@pytest.fixture
def cluster(monkeypatch):
    clock = SimpleNamespace(now=100., monotonic=lambda: clock.now)
    monkeypatch.setattr("abobft.stage3.runtime.time", clock)
    monkeypatch.setattr("abobft.stage6f.progress.time", clock)
    names = tuple(f"n{i}" for i in range(4))
    keys = fixture_keys(names, seed=2026136101)
    registry = public_registry(keys)
    genesis = Configuration("local", 0, names, "n0")
    runtimes = {}

    def build(enabled):
        for name in names:
            adapter = Stage2Adapter(genesis, registry)
            replica = Replica(name, keys[name], registry, adapter, ":memory:")
            runtime = ProgressRuntime(name, keys[name], replica, adapter,
                {node: ["127.0.0.1", 0] for node in names}, timeout_seconds=.6,
                stage3_settings={"max_timeout_seconds": 2.},
                arm_idle_pending_timeout=enabled)
            runtime.captured = []
            runtime.transport.send_many = runtime.captured.extend
            runtime._observe_progress()
            runtimes[name] = runtime
        return runtimes

    yield clock, build, registry
    for runtime in runtimes.values():
        runtime.replica.close()


def pump(runtimes, messages, hold=()):
    queue, held = deque(messages), []
    count = 0
    while queue:
        peer, message = queue.popleft()
        if message["kind"] in hold:
            held.append((peer, message))
            continue
        runtime = runtimes[peer]
        queue.extend(runtime.replica.receive(message))
        runtime._observe_progress()
        count += 1
        assert count < 10000
    return held


def timer_tick(runtime, clock, now, monkeypatch):
    async def one_sleep(_):
        clock.now = now
        runtime.stop_event.set()
    monkeypatch.setattr("abobft.stage3.runtime.asyncio", SimpleNamespace(sleep=one_sleep))
    runtime.stop_event.clear()
    asyncio.run(runtime._timer())


@pytest.mark.parametrize("enabled,expected_view", [(False, 1), (True, 0)])
def test_new_signed_request_after_long_idle_has_its_own_timeout(cluster, monkeypatch,
                                                              enabled, expected_view):
    clock, build, registry = cluster
    runtime = build(enabled)["n0"]
    clock.now = 160.
    command = {"type": "APPLY", "state": {"counter": 1}}
    runtime.replica.propose(command)
    runtime._observe_progress()
    timer_tick(runtime, clock, 160.01, monkeypatch)
    assert runtime.replica.status()["view"] == expected_view
    assert runtime.adapter.sequence == 0
    assert runtime.replica.status()["pending"]
    assert runtime.timeout_count == expected_view
    for _, message in runtime.captured:
        verify_message(message, registry)


def test_repeated_requests_and_preparation_cannot_extend_deadline(cluster, monkeypatch):
    clock, build, registry = cluster
    runtimes = build(True)
    runtime = runtimes["n0"]
    clock.now = 160.
    command = {"type": "APPLY", "state": {"counter": 1}}
    initial = runtime.replica.propose(command)
    runtime._observe_progress()
    deadline = runtime._deadline
    for index in range(12):
        clock.now = 160.01 + index * .01
        runtime.replica.propose(command)
        runtime._observe_progress()
        assert runtime._deadline == deadline
    pump(runtimes, initial, hold={"COMMIT"})
    assert runtime.replica.status()["prepared"]
    assert runtime._deadline == deadline
    assert runtime.recovery_counters["idle_position_deadlines_armed"] == 1
    timer_tick(runtime, clock, deadline + .001, monkeypatch)
    assert runtime.timeout_count == 1 and runtime.replica.status()["view"] == 1
    assert runtime._deadline == pytest.approx(clock.now + 1.2)
    assert runtime.recovery_counters["idle_position_deadlines_armed"] == 1
    assert any(message["kind"] == "VIEW_CHANGE" for _, message in runtime.captured)
    for _, message in runtime.captured:
        verify_message(message, registry)


def test_next_finalized_position_can_arm_once_after_another_long_idle(cluster):
    clock, build, registry = cluster
    runtimes = build(True)
    runtime = runtimes["n0"]
    for index, now in enumerate((160., 300.), 1):
        clock.now = now
        output = runtime.replica.propose({"type": "APPLY", "state": {"counter": index}})
        runtime._observe_progress()
        assert runtime._deadline == pytest.approx(now + .6)
        pump(runtimes, output)
        assert all(item.adapter.sequence == index for item in runtimes.values())
        assert all(item.replica.status()["view"] == 0 for item in runtimes.values())
        assert runtime.recovery_counters["idle_position_deadlines_armed"] == index
        for peer, message in output:
            verify_message(message, registry)


@pytest.mark.parametrize("value", [None, 0, 1, "true", [], {}])
def test_timer_policy_requires_a_boolean_before_constructing_storage(value):
    with pytest.raises(ValueError, match="must be boolean"):
        ProgressRuntime(arm_idle_pending_timeout=value)
