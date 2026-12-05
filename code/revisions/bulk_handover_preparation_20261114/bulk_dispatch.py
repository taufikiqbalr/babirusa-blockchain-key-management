"""Exact serial binding of the unchanged G controller to two preparation paths.

Only the process-local paid_controller.forecast reference is temporarily bound.
The frozen source, family operators and physical replay harness are unchanged.
"""
from contextlib import contextmanager
import hashlib
import importlib
from pathlib import Path
import threading

HERE = Path(__file__).resolve().parent
G = HERE.parent / 'paid_architecture_arbitration_20261114'
F = HERE.parent / 'release_aware_drain_20261114'
E = HERE.parent / 'service_controller_20261114'
ARMS = {'original': dict(forecast='causal', policy='best_pilot'),
        'bulk': dict(forecast='causal', policy='best_pilot')}
_LOCK = threading.Lock()


def _module(name, path):
    value = importlib.import_module(name)
    if Path(value.__file__).resolve() != path.resolve():
        raise RuntimeError('Unexpected exact controller/forecast path: ' + name)
    return value


def _sha(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def resolve(variant):
    if variant not in ARMS:
        raise ValueError('Unknown controller arm: ' + str(variant))
    controller = _module('paid_controller', G / 'paid_controller.py')
    forecast = (_module('release_forecast', F / 'release_forecast.py') if variant == 'original'
                else _module('bulk_forecast', HERE / 'bulk_forecast.py'))
    for field in ('make_controller', 'audit_decision', 'configuration'):
        if not callable(getattr(controller, field, None)):
            raise TypeError('Incomplete controller API: ' + field)
    for field in ('configuration', 'metrics', 'prepare', 'prepare_candidates', 'choose'):
        if not callable(getattr(forecast, field, None)):
            raise TypeError('Incomplete forecast API: ' + field)
    return controller, forecast


def harness():
    return _module('observed_service', F / 'observed_service.py')


def receipt(variant):
    controller, forecast = resolve(variant)
    replay = harness()
    batch = _module('batch_handover', HERE / 'batch_handover.py')
    controller_path, forecast_path = Path(controller.__file__).resolve(), Path(forecast.__file__).resolve()
    return dict(schema='bulk-handover-preparation/controller-binding/v1', variant=variant,
        controller_path=str(controller_path), controller_sha256=_sha(controller_path),
        module_path=str(forecast_path), module_sha256=_sha(forecast_path),
        forecast=ARMS[variant]['forecast'], policy=ARMS[variant]['policy'],
        harness_path=str(Path(replay.__file__).resolve()), harness_sha256=_sha(replay.__file__),
        batch_path=str(Path(batch.__file__).resolve()), batch_sha256=_sha(batch.__file__),
        mechanism='frozen G best-pilot controller and F preparation' if variant == 'original'
                  else 'same G controller with exact H bulk transition preparation; unchanged F forecast mathematics')


@contextmanager
def context(variant):
    """Bind one forecast serially and restore its exact historical reference."""
    controller, forecast = resolve(variant)
    if not _LOCK.acquire(blocking=False):
        raise RuntimeError('Controller dispatch contexts are serial and nonnested')
    previous = controller.forecast
    try:
        frozen = _module('release_forecast', F / 'release_forecast.py')
        old_controller = _module('conditional_controller', E / 'conditional_controller.py')
        old_forecast = _module('causal_forecast', E / 'causal_forecast.py')
        if previous is not frozen or old_controller.forecast is not old_forecast:
            raise RuntimeError('Historical forecast was altered outside dispatch')
        binding = receipt(variant)
        controller.forecast = forecast
        yield dict(controller=controller, receipt=binding)
    finally:
        controller.forecast = previous
        _LOCK.release()
