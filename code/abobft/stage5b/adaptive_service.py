"""Matched measured/legacy advisory policies on one unchanged instrumented engine.

The saved calibration harness is reused with a separately bound deployment
class. Its global module is never modified. Both arms share that exact fixed
workload, observation, fault, shutdown and original-operation accounting code.
"""
from __future__ import annotations
import asyncio
import json
import os
from pathlib import Path
import random
import sqlite3
import subprocess
import sys
import types

from abobft.common import digest
from .calibration_service import InstrumentedDeployment, run_calibration_case


def adaptive_service_plan(profile_id):
    arms=[(model,method) for model in ('legacy','measured') for method in ('retain','greedy','local','babirusa')]
    random.Random(2026110799).shuffle(arms)
    runs=[]
    for index,seed in enumerate((2026110701,2026110702)):
        order=arms[index*4:]+arms[:index*4]
        for model,method in order:
            runs.append(dict(index=len(runs),seed=seed,case='view_recovery',split='adaptive_development',
                trace_id=f'stage5b-adaptive-{seed}-view_recovery',policy_model=model,method=method,
                delay_seconds=.001,issues=[dict(offset_ms=0,kind='register'),dict(offset_ms=3000,kind='rotate'),dict(offset_ms=6000,kind='revoke')],
                offered_window_ms=10000,drain_ms=14000,deadline_ms=8000,
                fault='one crashed primary/chain at1000ms, restore6500ms',intervention=None))
    return dict(schema='stage5b/adaptive-service-plan/v1',runs=runs,run_count=len(runs),profile_id=profile_id,
        policies=['legacy','measured'],selectors=['retain','greedy','local','babirusa'],seed_blocks=2,
        primary_endpoint='all-offered global visibility within8000ms of planned issue',
        secondary=['global observed fraction at24000ms','cappedglobalfollowup','paidCPU','certified handovers'],
        scientific_gate=dict(minimum_mean_timely_fraction_gain_over_both_cheap_controls=.10,
            positive_each_seed=True,no_lower_global_observation_fraction=True),
        source_engine='unchangedStage4PBFT-inspiredwithsameinstrumentation',
        limits=['Newdevelopment, notconfirmation','Onefixedsyntheticfaultschedule/twooptimizerseedtrials',
            'NoHotStuffhierarchyorBFTenginecontrastinthesearms','Bothmodelscollectsamepubliccompletepathinformation'])


async def run_adaptive_case(directory,item,profile):
    instances=[]
    class Deployment(InstrumentedDeployment):
        def __init__(self,directory,*,seed,trace_id):
            super().__init__(directory,seed=seed,trace_id=trace_id)
            instances.append(self)
            self.health_before_shutdown=None
            path=self.controller_directory/'public.config.json'
            config=json.loads(path.read_text())
            config['stage4'].update(method=item['method'],max_decisions=128,
                minimum_residence_ms=10000,decision_interval_ms=2500,readiness_timeout_ms=10000,
                horizon_ms=8000,deadline_ms=8000)
            config['stage5b']=dict(policy_model=item['policy_model'],measured_profile=profile,
                profile_id=profile['profile_id'],estimator='measured_constant',trace_id=trace_id)
            path.write_text(json.dumps(config,indent=2)+'\n')

        async def start(self,nodes=None):
            await super().start(nodes)
            if nodes is None:
                await self.start_controller()

        async def start_controller(self):
            if self.controller_process is not None and self.controller_process.poll() is None:
                raise RuntimeError('controller already running')
            self.controller_streams=tuple((self.controller_directory/name).open('ab') for name in ('stdout.log','stderr.log'))
            root=Path(__file__).resolve().parents[3]
            env=dict(os.environ,PYTHONDONTWRITEBYTECODE='1',OPENBLAS_NUM_THREADS='1',OMP_NUM_THREADS='1',
                PYTHONPATH=str(root/'src')+os.pathsep+os.environ.get('PYTHONPATH',''))
            self.controller_process=subprocess.Popen([sys.executable,'-m','abobft.stage5b.adaptive_controller',
                '--config',str(self.controller_directory/'public.config.json'),
                '--db',str(self.controller_directory/'calibrated-controller.sqlite')],cwd=root,env=env,
                stdout=self.controller_streams[0],stderr=self.controller_streams[1])
            db_path=self.controller_directory/'calibrated-controller.sqlite'
            for _ in range(200):
                if self.controller_process.poll() is not None:
                    raise RuntimeError('adaptive controller exited during startup; preserve stderr')
                if db_path.exists():
                    try:
                        with sqlite3.connect(db_path) as db:
                            if db.execute('SELECT COUNT(*) FROM stage4_metadata').fetchone()[0]:return
                    except sqlite3.Error:pass
                await asyncio.sleep(.02)
            raise TimeoutError('adaptive controller initialization deadline')

        async def close(self):
            self.health_before_shutdown=self.controller_process is not None and self.controller_process.poll() is None
            await super().close()

    # A separate function namespace changes only the deployment factory. The
    # frozen harness code and original module bindings remain unchanged.
    namespace=dict(run_calibration_case.__globals__,InstrumentedDeployment=Deployment)
    run=types.FunctionType(run_calibration_case.__code__,namespace,
        name='matched_adaptive_harness',argdefs=run_calibration_case.__defaults__)
    result=await run(directory,item)
    path=Path(directory)/'case.json'
    raw=path.read_bytes()
    (Path(directory)/'base_harness_case.json').write_bytes(raw)
    result.update(schema='stage5b/adaptive-service-case/v1',policy_model=item['policy_model'],method=item['method'],
        profile_id=profile['profile_id'],source_harness_code_digest=digest(run_calibration_case.__code__.co_code.hex()),
        base_harness_case_digest=digest(json.loads(raw)),
        scope='matchedadvisorypolicystudy; samePBFT-inspiredengine andsameinstrumentation')
    # A process may have died while observation continued. That is a failed arm,
    # never an ordinary selector result. Capture before graceful stop separately.
    result['controller_alive_before_shutdown']=bool(instances and instances[0].health_before_shutdown)
    if not result['controller_alive_before_shutdown']:
        result['runtime_errors'].append(dict(type='ControllerHealthUnverified',error='controller exited before graceful shutdown'))
        result['completed']=False
        result['metrics']=None
    path.write_text(json.dumps(result,indent=2,sort_keys=True)+'\n')
    return result
