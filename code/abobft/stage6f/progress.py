"""Arm a fresh recovery interval once when an idle BFT position receives work.

An elapsed idle deadline is not evidence that a newly admitted request stalled.
The existing timer, view-change protocol, finite timeout cap and progress rules
remain authoritative. Repeated requests and preparation do not postpone expiry.
"""
from __future__ import annotations

import time

from abobft.stage3.runtime import Stage3Runtime


class ProgressRuntime(Stage3Runtime):
    def __init__(self, *args, arm_idle_pending_timeout=False, **kwargs):
        if type(arm_idle_pending_timeout) is not bool:
            raise ValueError("arm_idle_pending_timeout must be boolean")
        self._arm_idle_pending_timeout = arm_idle_pending_timeout
        self._pending_armed_position = None
        super().__init__(*args, **kwargs)

    @property
    def arm_idle_pending_timeout(self):
        return self._arm_idle_pending_timeout

    def _observe_progress(self):
        state = super()._observe_progress()
        position = (state["configuration"], state["sequence"])
        if state.get("pending") and self._pending_armed_position != position:
            self._pending_armed_position = position
            if self.arm_idle_pending_timeout:
                self._deadline = time.monotonic() + self.effective_timeout(state["view"])
                self.recovery_counters["idle_position_deadlines_armed"] += 1
        return state
