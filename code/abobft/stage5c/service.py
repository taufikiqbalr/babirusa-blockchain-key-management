"""Fresh matched live evidence for execution, search and kernel changes."""
from __future__ import annotations

from copy import deepcopy
import asyncio
import json
import os
from pathlib import Path
import random
import sqlite3
import subprocess
import sys
import time
from types import FunctionType

from abobft.common import digest
from abobft.stage5b.calibration_service import InstrumentedDeployment,run_calibration_case


ARMS=(
    ('old_bab_original','old','babirusa','original'),
    ('old_bab_compact','old','babirusa','compact'),
    ('prepared_bab_original','prepared_only','babirusa','original'),
    ('guarded_bab_original','structural','babirusa','original'),
    ('guarded_bab_compact','structural','babirusa','compact'),
    ('guarded_greedy_compact','structural','greedy','compact'),
    ('guarded_local_compact','structural','local','compact'),
    ('retain_compact','structural','retain','compact'),
    ('retain_original','structural','retain','original'),
)


async def stop_controller_process(process,streams,*,crash=False,grace_seconds=30):
    """Common post-cutoff shutdown allowance; never extends service follow-up."""
    started=time.time()*1000
    signalled=process is not None and process.poll() is None
    forced=False
    if signalled:
        process.kill() if crash else process.terminate()
        try:
            await asyncio.to_thread(process.wait,grace_seconds)
        except subprocess.TimeoutExpired:
            forced=True
            process.kill()
            await asyncio.to_thread(process.wait,5)
    for stream in streams:stream.close()
    return dict(started_ms=started,finished_ms=time.time()*1000,
        grace_seconds=grace_seconds,signal_sent=signalled,
        requested_crash=crash,forced_kill=forced,
        returncode=None if process is None else process.returncode,
        scope='shutdown only; original administrative visibility cutoff remains fixed')


def service_plan(profile_id):
    runs=[]
    for index,seed in enumerate((2026111601,2026111602)):
        arms=list(ARMS)
        random.Random(2026111699+index).shuffle(arms)
        for arm,controller,method,kernel in arms:
            runs.append(dict(index=len(runs),seed=seed,case='view_recovery',
                split='stage5c_development',trace_id=f'stage5c-service-{seed}-view_recovery',
                arm=arm,controller=controller,method=method,kernel=kernel,
                delay_seconds=.001,issues=[dict(offset_ms=0,kind='register'),
                    dict(offset_ms=3000,kind='rotate'),dict(offset_ms=6000,kind='revoke')],
                offered_window_ms=10000,drain_ms=14000,deadline_ms=8000,
                fault='same physical genesis v00 in each chain: crash1000ms/restore6500ms; not rematched after selection',
                intervention=None))
    return dict(schema='stage5c/service-plan/v1',profile_id=profile_id,runs=runs,
        run_count=len(runs),seed_blocks=2,arms=[a[0] for a in ARMS],
        controller_shutdown_grace_seconds=30,
        hypotheses=['completed-slot archival reduces repeated voting-state serialization and durable write work',
            'prepared scalar forecasts reduce same-objective computation',
            'shared no-benefit invocation guard prevents searches which the frozen gain model must reject'],
        primary_endpoint='all-offered global first-poll visibility within8000ms of planned issue',
        secondary=['all-offered global visibility by24000ms','cappedglobalfollowup',
            'recorded_completed_controller_cycle_CPU','paidcandidatecalls','certifiedepochs','observed_replica_CPU_lower_bound','observed_diskwrite_bytes_lower_bound'],
        main_system_contrast=['guarded_bab_compact','old_bab_original'],
        kernel_contrasts=[['old_bab_compact','old_bab_original'],['retain_compact','retain_original']],
        selector_contrasts=[['guarded_bab_compact','guarded_greedy_compact'],
            ['guarded_bab_compact','guarded_local_compact'],['guarded_bab_compact','retain_compact']],
        scientific_gate=dict(minimum_mean_timely_fraction_advantage=.10,
            positive_each_seed=True,no_lower_observation_fraction=True),
        limits=['two new development seed blocks, one fixed synthetic fault schedule; not confirmation',
            'shared kernel and controller effects must not be attributed to Babirusa alone',
            'old measured profile/uncertainty math retained, not refitted after outcomes',
            'historical profile is a fixed engineering prior after kernel changes; new-kernel prediction accuracy is not calibrated here',
            'no new quorum, consensus-safety proof or complete second-engine hierarchy claim',
            'replica process resource telemetry omits SIGKILLed first lifetimes; resource totals are observed lower bounds',
            'recorded controller-cycle CPU excludes initialization, loop overhead and any unfinished shutdown cycle',
            'signed certificates authenticate order/content, not unsigned observer timing'])


async def run_case(directory,item,profile):
    instances=[]
    class Deployment(InstrumentedDeployment):
        def __init__(self,directory,*,seed,trace_id):
            super().__init__(directory,seed=seed,trace_id=trace_id)
            instances.append(self)
            self.health_before_shutdown=None
            self.controller_returncode=None
            self.replica_returncodes={}
            self.controller_shutdown_receipt=None
            for chain in self.chains:
                p=self.directory/(chain+'.config.json');config=json.loads(p.read_text())
                config['stage5c']=dict(compact_runtime=item['kernel']=='compact')
                p.write_text(json.dumps(config,indent=2)+'\n')
            for command in self.commands.values():command[2]='abobft.stage5c.node'
            path=self.controller_directory/'public.config.json';config=json.loads(path.read_text())
            config['stage4'].update(method=item['method'],max_decisions=128,
                minimum_residence_ms=10000,decision_interval_ms=2500,readiness_timeout_ms=10000,
                horizon_ms=8000,deadline_ms=8000)
            config['stage5b']=dict(policy_model='measured',measured_profile=profile,
                profile_id=profile['profile_id'],estimator='measured_constant',trace_id=trace_id)
            config['stage5c']=dict(method=item['method'],guard_mode=item['controller'],
                measured_profile=profile,profile_id=profile['profile_id'],estimator='measured_constant',
                trace_id=trace_id,max_runtime_seconds=120)
            path.write_text(json.dumps(config,indent=2)+'\n')

        async def start(self,nodes=None):
            await super().start(nodes)
            if nodes is None:await self.start_controller()

        async def start_controller(self):
            self.controller_streams=tuple((self.controller_directory/n).open('ab') for n in ('stdout.log','stderr.log'))
            root=Path(__file__).resolve().parents[3]
            env=dict(os.environ,PYTHONDONTWRITEBYTECODE='1',OPENBLAS_NUM_THREADS='1',OMP_NUM_THREADS='1',
                PYTHONPATH=str(root/'src')+os.pathsep+os.environ.get('PYTHONPATH',''))
            module=('abobft.stage5b.adaptive_controller' if item['controller']=='old' else 'abobft.stage5c.controller')
            dbname='calibrated-controller.sqlite' if item['controller']=='old' else 'cooperative-controller.sqlite'
            self.controller_process=subprocess.Popen([sys.executable,'-m',module,'--config',
                str(self.controller_directory/'public.config.json'),'--db',str(self.controller_directory/dbname)],
                cwd=root,env=env,stdout=self.controller_streams[0],stderr=self.controller_streams[1])
            for _ in range(200):
                if self.controller_process.poll() is not None:raise RuntimeError('controller exited at startup; stderr retained')
                p=self.controller_directory/dbname
                if p.exists():
                    try:
                        with sqlite3.connect(p) as db:
                            if db.execute('SELECT COUNT(*) FROM stage4_metadata').fetchone()[0]:return
                    except sqlite3.Error:pass
                await asyncio.sleep(.02)
            raise TimeoutError('controller initialization deadline')

        async def close(self):
            self.health_before_shutdown=self.controller_process is not None and self.controller_process.poll() is None
            await super().close()
            self.controller_returncode=(self.controller_process.returncode if self.controller_process is not None else None)
            self.replica_returncodes={node:process.returncode for node,process in self.processes.items()}

        async def stop_controller(self,*,crash=False):
            receipt=await stop_controller_process(self.controller_process,self.controller_streams,
                crash=crash,grace_seconds=30)
            self.controller_streams=()
            if receipt['signal_sent'] or self.controller_shutdown_receipt is None:
                self.controller_shutdown_receipt=receipt

    runner=FunctionType(run_calibration_case.__code__,dict(run_calibration_case.__globals__,
        InstrumentedDeployment=Deployment),run_calibration_case.__name__,run_calibration_case.__defaults__)
    result=await runner(directory,item)
    path=Path(directory)/'case.json';raw=path.read_bytes()
    (Path(directory)/'base_harness_case.json').write_bytes(raw)
    result.update(schema='stage5c/service-case/v1',arm=item['arm'],controller=item['controller'],
        method=item['method'],kernel=item['kernel'],profile_id=profile['profile_id'],
        controller_alive_before_shutdown=bool(instances and instances[0].health_before_shutdown),
        controller_returncode=instances[0].controller_returncode if instances else None,
        controller_graceful_shutdown=bool(instances and instances[0].controller_returncode==0),
        replica_returncodes=instances[0].replica_returncodes if instances else {},
        controller_shutdown=instances[0].controller_shutdown_receipt if instances else None,
        base_harness_case_digest=digest(json.loads(raw)),
        scope='fresh matched development; model, selector and completed-slot archival factors explicit')
    if not result['controller_alive_before_shutdown']:
        result['runtime_errors'].append(dict(type='ControllerExited',error='not alive before graceful stop'))
        result['completed']=False;result['metrics']=None
    if not result['controller_graceful_shutdown']:
        result['runtime_errors'].append(dict(type='ControllerShutdownIncomplete',
            error='nonzero or absent final controller exit; retained trace is not accepted as complete'))
        result['completed']=False;result['metrics']=None
    path.write_text(json.dumps(result,indent=2,sort_keys=True)+'\n')
    return result
