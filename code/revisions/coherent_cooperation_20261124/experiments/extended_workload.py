"""Isolated duration admission extension; source-rate/lifecycle mathematics unchanged."""
from copy import deepcopy
import hashlib
import importlib.util
import math
from pathlib import Path
import sys

from abobft.common import digest
from abobft.stage6ad import architecture, simulation
import public_scenarios
import stress_scenarios as frozen

SOURCE=Path(frozen.__file__).resolve()
spec=importlib.util.spec_from_file_location('_coherent_extended_duration_sampler',SOURCE)
sampler=importlib.util.module_from_spec(spec)
sys.modules[spec.name]=sampler
spec.loader.exec_module(sampler)
# Only the isolated copy admits 120 seconds. The old module and files are intact.
sampler.DURATIONS_MS=(*frozen.DURATIONS_MS,120000.)


def duration_trace(base,cases,seed,duration_ms):
    trace=sampler.duration_trace(base,cases,seed,duration_ms)
    if duration_ms==120000.:
        trace.pop('trace_digest')
        trace['duration_extension']=dict(schema='coherent-cooperation/long-workload/v1',
            source_path=str(SOURCE),source_sha256=hashlib.sha256(SOURCE.read_bytes()).hexdigest(),
            offered_ms=120000.,epoch_count=4,epoch_interval_ms=30000.,
            change='Admit 120000 ms in isolated duration validator; unchanged arrival, lifecycle, phase and availability formulas.',
            prospective=True)
        trace['trace_digest']=digest(trace)
        simulation.validate_trace(base,trace)
    return trace


def make_inputs(seed,profile,site_count,load_multiplier,duration_ms=120000.):
    if duration_ms not in sampler.DURATIONS_MS or type(load_multiplier) not in (int,float) or not math.isfinite(load_multiplier) or load_multiplier<=0:
        raise ValueError('Declared positive finite load and admitted duration required')
    base,cases=public_scenarios.public_cases(seed,profile,site_count)
    epochs=tuple(duration_ms*i/4 for i in range(4))
    for case in [base,*cases]:
        for site in case['sites']:
            site['rate_per_s']*=float(load_multiplier)
        architecture._case_check(case)
    for i,case in enumerate(cases):
        case['announced_request_ms']=epochs[i]
    trace=duration_trace(base,cases,seed+frozen.FUTURE_SEED_OFFSET,duration_ms)
    return dict(base=base,cases=cases,epochs=epochs),{'ordinary':trace}
