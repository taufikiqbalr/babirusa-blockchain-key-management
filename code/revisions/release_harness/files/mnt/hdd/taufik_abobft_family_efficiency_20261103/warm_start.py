"""Guarded sequential installed-incumbent binding for legacy selectors.

Only a module attribute is temporarily bound; source bytes are unchanged. The
same binding is used in paid audits. No fitness result is reused or supplied.
"""
from contextlib import contextmanager
from copy import deepcopy
import threading
from abobft.common import ProtocolRejected
from abobft.stage6ad import architecture

_ORIGINAL=architecture.initial_vector
_LOCK=threading.Lock()


@contextmanager
def context(case,vector):
    if not _LOCK.acquire(blocking=False):
        raise ProtocolRejected('Installed incumbent binding is isolated and nonnested')
    previous=architecture.initial_vector
    try:
        if previous is not _ORIGINAL:
            raise ProtocolRejected('Unexpected existing initial-vector binding')
        value=deepcopy(vector)
        architecture.decode(case,value)
        def initial(other):
            if other is not case:
                raise ProtocolRejected('Installed incumbent binding belongs to one public case')
            return deepcopy(value)
        architecture.initial_vector=initial
        yield
    finally:
        architecture.initial_vector=previous
        _LOCK.release()


def restored():
    return not _LOCK.locked() and architecture.initial_vector is _ORIGINAL
