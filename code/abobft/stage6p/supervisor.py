"""Bounded containment with separately scoped reaped-child CPU diagnostics.

Restarting a process is an availability mechanism, not a fix for its native
fault. The child reopens the same ordinary certified journal and signing key.
Unexpected native exits remain explicit even if a later child exits cleanly.
Control flow and outer lifetime schema are preserved from Stage6h. Resource
snapshots are additive diagnostics, never a native-cause or prevention claim.
"""
from __future__ import annotations

import hashlib
import json
import math
import os
from pathlib import Path
import resource
import signal
import subprocess
import threading
import time
import uuid


SCHEMA = "stage6h/native-supervision/v1"
NATIVE_FAILURE_SIGNALS = frozenset(int(getattr(signal, name)) for name in
    ("SIGSEGV", "SIGBUS", "SIGABRT", "SIGILL", "SIGFPE") if hasattr(signal, name))


CHILD_RESOURCE_SCHEMA = "stage6p/reaped-child-cpu/v1"
CHILD_RESOURCE_SCOPE = ("RUSAGE_CHILDREN cumulative reaped-child CPU delta in this dedicated "
    "sequential one-child supervisor; includes worker initialization, final tail and native-exit "
    "CPU; excludes own supervisor CPU; do not add to overlapping worker observation intervals")


def _reaped_children_cpu_snapshot():
    """Failure to measure resources must not change child/restart semantics."""
    try:
        usage = resource.getrusage(resource.RUSAGE_CHILDREN)
        values = dict(user_cpu_ms=float(usage.ru_utime) * 1000,
                      system_cpu_ms=float(usage.ru_stime) * 1000)
        if any(not math.isfinite(v) or v < 0 for v in values.values()):
            return dict(available=False, reason="nonfinite_or_negative_cumulative_cpu",
                        user_cpu_ms=None, system_cpu_ms=None)
        return dict(available=True, reason=None, **values)
    except (OSError, ValueError, TypeError, OverflowError, AttributeError) as exc:
        return dict(available=False, reason="resource_snapshot_" + type(exc).__name__,
                    user_cpu_ms=None, system_cpu_ms=None)


def _child_cpu_delta(before, after):
    result = dict(schema=CHILD_RESOURCE_SCHEMA, available=False, user_cpu_ms=None,
                  system_cpu_ms=None, total_cpu_ms=None, reason=None,
                  before=before, after=after, scope=CHILD_RESOURCE_SCOPE)
    if before.get("available") is not True or after.get("available") is not True:
        result["reason"] = "before_or_after_snapshot_unavailable"
        return result
    fields = ("user_cpu_ms", "system_cpu_ms")
    if any(type(snapshot.get(key)) not in (int, float)
           or not math.isfinite(snapshot[key]) or snapshot[key] < 0
           for snapshot in (before, after) for key in fields):
        result["reason"] = "invalid_cumulative_cpu"
        return result
    delta = {key: after[key] - before[key] for key in fields}
    if any(value < 0 for value in delta.values()):
        result["reason"] = "cumulative_cpu_decreased"
        return result
    total = sum(delta.values())
    if not math.isfinite(total):
        result["reason"] = "nonfinite_cpu_delta"
        return result
    result.update(available=True, reason=None, total_cpu_ms=total, **delta)
    return result


def validate_native_restart_limit(value=0):
    if type(value) is not int or not 0 <= value <= 2:
        raise ValueError("native restart limit must be an integer in [0, 2]")
    return value


def supervise_worker(argv, *, max_restarts, event_path, shutdown_grace_seconds=30):
    """Run one owned child at a time; return its actual final return code.

    SIGTERM/INT requests are forwarded and joined; they never trigger restart.
    Only a bounded set of native fault signals permits automatic restart. A
    normal nonzero exit is returned immediately. All child output is inherited.
    The caller must retain child_exit events when assessing a research case.
    """
    limit = validate_native_restart_limit(max_restarts)
    if (not isinstance(argv, (list, tuple)) or not argv
            or any(not isinstance(part, str) or not part for part in argv)):
        raise ValueError("supervised argv must be a nonempty sequence of strings")
    if (type(shutdown_grace_seconds) not in (int, float)
            or not math.isfinite(shutdown_grace_seconds) or not 0 < shutdown_grace_seconds <= 120):
        raise ValueError("supervised shutdown grace must be finite and in (0, 120]")
    if threading.current_thread() is not threading.main_thread():
        raise ValueError("native supervisor must run in the main thread")
    path = Path(event_path)
    path.parent.mkdir(parents=True, exist_ok=True)
    stream = path.open("a", encoding="utf-8", buffering=1)
    supervision_id = uuid.uuid4().hex
    generation = 0
    child = None
    requested_signal = None
    old_handlers = {}
    argv_hash = hashlib.sha256(json.dumps(list(argv), separators=(",", ":")).encode()).hexdigest()

    def event(kind, **fields):
        if kind == "supervisor_exit":
            fields["supervisor_maxrss_kib"] = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
        stream.write(json.dumps(dict(schema=SCHEMA, kind=kind, wall_ms=time.time() * 1000,
            supervisor_pid=os.getpid(), supervision_id=supervision_id, generation=generation,
            supervisor_cpu_ms=time.process_time() * 1000,
            supervisor_resource_scope="own supervisor process only; excludes child workers",
            **fields), sort_keys=True, allow_nan=False) + "\n")
        stream.flush()

    def request_stop(signum, _frame):
        nonlocal requested_signal
        # Keep the signal handler free of stream I/O and subprocess wait locks.
        if requested_signal is None:
            requested_signal = int(signum)

    try:
        for signum in (signal.SIGTERM, signal.SIGINT):
            old_handlers[signum] = signal.signal(signum, request_stop)
        while True:
            if requested_signal is not None:
                event("stop_requested", stop_signal=requested_signal, child_pid=None)
                event("supervisor_exit", returncode=0, intentional_stop_requested=True,
                      restarts_used=generation)
                return 0
            environment = dict(os.environ, PYTHONFAULTHANDLER="1")
            child_resources_before = _reaped_children_cpu_snapshot()
            try:
                child = subprocess.Popen(list(argv), env=environment)
            except BaseException as exc:
                event("child_spawn_error", error_type=type(exc).__name__)
                raise
            event("child_start", child_pid=child.pid, argv_sha256=argv_hash,
                  faulthandler_enabled=True, max_restarts=limit,
                  child_resources_before=child_resources_before, child_resource_scope=CHILD_RESOURCE_SCOPE)
            stop_logged = False
            stop_deadline = None
            forced_kill = False
            while child.poll() is None:
                if requested_signal is not None and not stop_logged:
                    event("stop_requested", stop_signal=requested_signal, child_pid=child.pid)
                    stop_logged = True
                    stop_deadline = time.monotonic() + shutdown_grace_seconds
                    try:
                        child.send_signal(requested_signal)
                    except ProcessLookupError:
                        pass
                if stop_deadline is not None and time.monotonic() >= stop_deadline and not forced_kill:
                    forced_kill = True
                    event("forced_kill", child_pid=child.pid, stop_signal=requested_signal)
                    try:
                        child.kill()
                    except ProcessLookupError:
                        pass
                try:
                    child.wait(timeout=0.05)
                except subprocess.TimeoutExpired:
                    pass
            returncode = child.wait()  # Reap exactly this owned child before any restart.
            child_resources_after = _reaped_children_cpu_snapshot()
            child_resources = _child_cpu_delta(child_resources_before, child_resources_after)
            termination_signal = -returncode if returncode < 0 else None
            native_signal = termination_signal if termination_signal in NATIVE_FAILURE_SIGNALS else None
            native = native_signal is not None
            intentional = requested_signal is not None
            expected_shutdown = intentional and (returncode == 0 or
                termination_signal == requested_signal or forced_kill)
            event("child_exit", child_pid=child.pid, returncode=returncode,
                  termination_signal=termination_signal, native_signal=native_signal,
                  native_exit=native, unexpected_native_exit=native,
                  intentional_stop_requested=intentional, expected_shutdown=expected_shutdown,
                  forced_kill=forced_kill, child_resources=child_resources)
            child = None
            if native and not intentional and generation < limit:
                event("restart_scheduled", next_generation=generation + 1,
                      native_signal=native_signal, returncode=returncode)
                generation += 1
                continue
            event("supervisor_exit", returncode=returncode,
                  intentional_stop_requested=intentional, restarts_used=generation)
            return returncode
    finally:
        # Journal or parent exceptions must not orphan an owned worker.
        if child is not None and child.poll() is None:
            try:
                child.terminate()
                try:
                    child.wait(timeout=shutdown_grace_seconds)
                except subprocess.TimeoutExpired:
                    child.kill()
                    child.wait()
            except ProcessLookupError:
                child.wait()
        for signum, handler in old_handlers.items():
            signal.signal(signum, handler)
        stream.close()
