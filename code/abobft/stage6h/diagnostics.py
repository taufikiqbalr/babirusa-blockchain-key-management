"""Unsigned postcutoff scheduling observations, never certificate authority."""
import faulthandler

from abobft.stage6g.diagnostics import snapshot as previous_snapshot


def snapshot(runtime):
    result = previous_snapshot(runtime)
    result["schema"] = "stage6h/upstream-diagnostics/v1"
    relay = runtime.relay
    task = None if relay is None else getattr(relay, "_creation_task", None)
    result["pipeline"] = dict(
        pipelined_exports=bool(getattr(relay, "pipelined_exports", False)),
        pipeline_scheduler=bool(getattr(runtime.intents, "pipeline_scheduler", False)),
        creation_in_flight=task is not None and not task.done(),
        class_cursor=getattr(runtime.intents, "_class_cursor", None),
        fault_traceback_enabled=faulthandler.is_enabled(),
        scope="unsigned postcutoff scheduling state; not finality or causal timing evidence")
    result["pipeline_settings"] = {name: result["pipeline"][name]
        for name in ("pipelined_exports", "pipeline_scheduler")}
    result["native_settings"] = dict(native_restart_limit=runtime.native_restart_limit)
    return result
