"""Sequential common-objective adapter for all historical selector engines.

Every engine holds the same Stage 6AD model module object. Only its evaluate
attribute is temporarily replaced, and finally restored. Search and audit must
both enter this context with the same declared configuration. No future trace,
legacy score calculation or extra model pass occurs in a paid adapted call.
"""
from contextlib import contextmanager
from copy import deepcopy
import threading

from abobft.common import ProtocolRejected
from abobft.stage6ad import model as shared_model
from . import service_model

SCHEMA = 'stage6ak/sequential-common-objective-adapter/v1'
_ORIGINAL_EVALUATE = shared_model.evaluate
_LOCK = threading.Lock()
_ACTIVE = False


@contextmanager
def context(config=None):
    """Install one shared objective for one isolated sequential search/audit."""
    global _ACTIVE
    checked = service_model.configuration() if config is None else service_model._config(config)
    if not _LOCK.acquire(blocking=False):
        raise ProtocolRejected('stage6ak adapter requires isolated non-nested sequential contexts')
    previous = shared_model.evaluate
    installed = False
    try:
        if previous is not _ORIGINAL_EVALUATE:
            raise ProtocolRejected('stage6ak unexpected pre-existing shared evaluator replacement')
        def evaluate(case,plan):
            return service_model.evaluate(case,plan,config=checked)
        shared_model.evaluate = evaluate
        installed = True
        _ACTIVE = True
        yield dict(schema=SCHEMA,configuration=deepcopy(checked),
            common_module='abobft.stage6ad.model',patched_attribute='evaluate',
            native_legacy_diagnostic_calls=0,sequential_only=True)
    finally:
        if installed:
            shared_model.evaluate = previous
        _ACTIVE = False
        _LOCK.release()


evaluation_context = context


def original_evaluate(case,plan):
    """Calculate old J only after native context restoration, for diagnostics."""
    if _ACTIVE:
        raise ProtocolRejected('stage6ak legacy diagnostics must run after native objective restoration')
    return _ORIGINAL_EVALUATE(case,plan)


def restored():
    return not _ACTIVE and shared_model.evaluate is _ORIGINAL_EVALUATE
