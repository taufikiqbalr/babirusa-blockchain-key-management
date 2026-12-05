"""Bounded ready-administrative composition using the unchanged K verifier."""
from collections import deque
import json

from abobft.common import ProtocolRejected, digest
from abobft.continuity import ContinuityLedger
from abobft.stage6k.batches import BATCH_FIELD, candidate_batch
from abobft.stage6k.intents import BatchIntentService

MAX_ADMIN_BATCH_ROWS = 16


class AdministrativeIntentService(BatchIntentService):
    ADMINISTRATIVE = frozenset({'queue_export', 'accept_checkpoint', 'parent_receipt'})

    def __init__(self, runtime, config=None, **kwargs):
        values = (config or {}).get('stage6q', {})
        if (type(values) is not dict
                or type(values.get('admin_batch', False)) is not bool):
            raise ProtocolRejected('stage6q admin_batch must be explicitly boolean')
        self.admin_batch = values.get('admin_batch', False)
        general = (config or {}).get('stage6k', {})
        if self.admin_batch and type(general) is dict and general.get('batch_intents', False) is True:
            raise ProtocolRejected('administrative and general batching cannot both be enabled')
        # This is a bounded unsigned observation, never input to selection or
        # proof verification. The full command and signature results are absent.
        self.admin_batch_selections = deque(maxlen=16)
        super().__init__(runtime, config, **kwargs)

    def _prepare_candidate_prefix(self, rows, index, intent, command):
        if self.admin_batch and self.batch_intents:
            raise ProtocolRejected('administrative and general batching cannot both be enabled')
        first, ordinary = super()._prepare_candidate_prefix(rows, index, intent, command)
        if not self.admin_batch or first['kind'] not in self.ADMINISTRATIVE:
            return first, ordinary
        adapter = self.runtime.adapter
        ledger = ContinuityLedger(adapter.active.chain, adapter.machine.application_state)
        selected, selected_ids, result = [first], [rows[index][0]], ordinary
        # Keep the selected class/head and the ordinary sixteen-row scan bound.
        # Key work, refresh and transition controls remain hard boundaries.
        for identity, encoded in rows[index + 1:index + MAX_ADMIN_BATCH_ROWS]:
            if len(selected) >= self.batch_max_steps:
                break
            try:
                following = json.loads(encoded)
                if following.get('kind') not in self.ADMINISTRATIVE:
                    break
                self.counters['admin_batch_candidate_trials'] += 1
                state = candidate_batch(ledger, selected + [following], adapter.proofs, adapter.parents)
            except (ProtocolRejected, KeyError, TypeError, ValueError, IndexError, AttributeError):
                # Failed, ineffective or unavailable steps remain in the queue;
                # every accepted prefix is rebuilt and authenticated in full.
                self.counters['admin_batch_candidate_rejections'] += 1
                continue
            selected.append(following)
            selected_ids.append(identity)
            result = {'type': 'APPLY', 'state': state}
        if len(selected) > 1:
            count = len(result['state'][BATCH_FIELD]['steps'])
            self.counters['admin_batch_selected_commands'] += 1
            self.counters['admin_batch_selected_steps'] += count
            self.admin_batch_selections.append(dict(command_digest=digest(result),
                head_intent_id=selected_ids[0], intent_ids=selected_ids,
                kinds=[row['kind'] for row in selected], primitive_count=count))
        # Admission rows and source debt are untouched. Ordinary signed REQUEST,
        # proposal validation and finality determine when every effect completes.
        return first, result
