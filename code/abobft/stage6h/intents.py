"""Fair scheduling of existing logical requests; no new application authority."""
from abobft.stage6g.intents import CompactIntentService


class PipelineIntentService(CompactIntentService):
    # A transient cursor schedules work only. Losing it cannot acknowledge an
    # operation or remove debt: the ordinary certified ledger remains authority.
    CLASSES = ("parent_receipt", "queue_export", "accept_checkpoint", "key_update",
               "checkpoint_refresh", "control")

    def __init__(self, runtime, config=None, **kwargs):
        settings = (config or {}).get("stage6h", {})
        if (not isinstance(settings, dict)
                or type(settings.get("pipeline_scheduler", False)) is not bool):
            raise ValueError("stage6h pipeline_scheduler must be explicitly boolean")
        self.pipeline_scheduler = settings.get("pipeline_scheduler", False)
        self._class_cursor = 0
        super().__init__(runtime, config, **kwargs)

    def _queued_rows(self, frozen):
        if not self.pipeline_scheduler or frozen:
            return super()._queued_rows(frozen)
        present = {kind for kind, in self.connection.execute(
            "SELECT DISTINCT kind FROM stage3_intents WHERE status='queued'")}
        for offset in range(len(self.CLASSES)):
            index = (self._class_cursor + offset) % len(self.CLASSES)
            preferred = self.CLASSES[index]
            if preferred not in present:
                continue
            self._class_cursor = (index + 1) % len(self.CLASSES)
            self.counters["scheduled_class:" + preferred] += 1
            # Preserve ordinary attempts/position order within a class. The
            # same sixteen-row bound, candidate validation, deferral, pending
            # slot barrier and certified completion logic remain in base tick.
            # Ready key rows become adjacent here and may use its existing
            # authenticated prefix batching across other logical request kinds.
            return self.connection.execute(
                "SELECT id,payload FROM stage3_intents WHERE status='queued' "
                "ORDER BY CASE WHEN kind=? THEN 0 ELSE 1 END,attempts,position LIMIT 16",
                (preferred,)).fetchall()
        return super()._queued_rows(frozen)
