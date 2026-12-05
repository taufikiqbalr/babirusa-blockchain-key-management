"""Fresh actual-process timing experiments with declared measurement boundaries."""
from __future__ import annotations

import asyncio
import json
from pathlib import Path
import shutil
import time

from abobft.common import Certificate, Configuration, ProtocolRejected, Vote, canonical, digest, verify_certificate
from abobft.keys import KeyOwner
from abobft.stage2.tcp import RPCRejected
from abobft.stage5.controller import Stage5Controller
from abobft.stage5.metrics import evaluate_run
from abobft.stage5.service import Deployment as BaseDeployment


class InstrumentedDeployment(BaseDeployment):
    def __init__(self, directory, *, seed, trace_id):
        super().__init__(directory, seed=seed, method='retain', reference_policy='continuity')
        for chain in self.chains:
            path = self.directory/(chain+'.config.json')
            config = json.loads(path.read_text())
            config['stage5b'] = dict(trace_id=trace_id, observational_instrumentation=True)
            path.write_text(json.dumps(config, indent=2)+'\n')
        for command in self.commands.values():
            command[2] = 'abobft.stage5b.instrumented_node'


def calibration_plan():
    rows = []
    for split, seeds, delays in (
            ('training', range(2026110501,2026110510), (0.,.001,.002)),
            ('validation', range(2026110510,2026110516), (.0005,.0015))):
        kinds = ('pipeline', 'handover', 'view_recovery')
        for index, seed in enumerate(seeds):
            case = kinds[index % 3]
            delay = delays[index // 3]
            rows.append(dict(index=len(rows), seed=seed, split=split, case=case,
                trace_id=f'stage5b-calibration-{seed}-{case}', delay_seconds=delay,
                issues=[dict(offset_ms=0,kind='register')] if case=='handover' else [
                    dict(offset_ms=0,kind='register'), dict(offset_ms=3000,kind='rotate'), dict(offset_ms=6000,kind='revoke')],
                offered_window_ms=10000, drain_ms=14000, deadline_ms=8000,
                fault='one crashed primary/chain at1000ms, restore6500ms' if case=='view_recovery' else None,
                intervention='prescribed same-membership leader changes, local then regional then global, from3000ms' if case=='handover' else None))
    return dict(schema='stage5b/calibration-plan/v1', runs=rows, training_runs=9, validation_runs=6,
        split_frozen_before_outcomes=True, selectors_compared=False,
        clock='same host wall for cross-process observations; process monotonic for local durations',
        limitations=['Synthetic timing development, not confirmation', 'No label or future schedule enters a predictor',
            'Forced handovers identify measured stages, not optimized selector superiority',
            'Censored full-path records are retained, never fitted as completed durations'])


async def prescribed_transition(controller, chain, record):
    """Request a predetermined transition; every QC comes from actual voters."""
    await controller.refresh()
    history = controller.evidence.histories[chain]
    active = history.active
    candidate = Configuration(chain, active.epoch+1, active.members,
        active.members[(active.members.index(active.leader)+1)%len(active.members)], active.digest)
    transition = digest(dict(trace=record['trace_id'],chain=chain,candidate=candidate.to_dict()))
    result = dict(chain=chain, transition_id=transition, active=active.to_dict(), candidate=candidate.to_dict(),
                  prepare_submitted_ms=time.time()*1000)
    await controller._submit_control(history, dict(type='PREPARE', candidate=candidate.to_dict(), transition_id=transition))
    deadline = time.monotonic()+15
    while history.machine.phase == 'ACTIVE':
        if time.monotonic()>deadline:
            raise TimeoutError('prescribed PREPARE not observed')
        await asyncio.sleep(.05)
        await controller.refresh()
    if history.machine.pending_transition['transition_id'] != transition:
        raise ProtocolRejected('unexpected transition in prescribed experiment')
    result['prepare_observed_ms'] = time.time()*1000
    body = history.machine.ready_content()
    while True:
        votes = []
        for peer in candidate.members:
            try:
                response = await controller.call(peer, {'op':'ready'})
                if response.get('body')==body and response.get('vote',{}).get('node')==peer:
                    votes.append(Vote(**response['vote']))
            except (OSError,ConnectionError,TimeoutError,RPCRejected):
                pass
        ready = Certificate('READY',canonical(body).decode(),tuple(votes))
        try:
            verify_certificate(ready,candidate,controller.config['registry'],'READY')
            break
        except ProtocolRejected:
            if time.monotonic()>deadline:
                raise TimeoutError('prescribed exact READY quorum not observed')
            await asyncio.sleep(.05)
            await controller.refresh()
    result['ready_observed_ms'] = time.time()*1000
    result['ready'] = ready.to_dict()
    result['activate_submitted_ms'] = time.time()*1000
    await controller._submit_control(history, dict(type='ACTIVATE',transition_id=transition,ready=ready.to_dict()))
    while history.active.digest != candidate.digest:
        if time.monotonic()>deadline:
            raise TimeoutError('prescribed ACTIVATE not observed')
        await asyncio.sleep(.05)
        await controller.refresh()
    result['activate_observed_ms'] = time.time()*1000
    result['scope'] = 'same_host_wall_duration; public observed boundaries, not authenticated commit timestamps'
    return result


async def run_calibration_case(directory, item):
    if shutil.disk_usage(Path(directory).parent).free < 1024**3:
        raise RuntimeError('insufficient SSD capacity for new live case; previous evidence retained')
    deployment = InstrumentedDeployment(directory,seed=item['seed'],trace_id=item['trace_id'])
    events, observations, statuses, transitions, cohort, errors, public_samples = [], [], {}, [], [], [], []
    stop = asyncio.Event(); tasks = []; observer = None; sampler = None; origin = None; controller = None
    seen = set(); start = time.monotonic()
    def event(kind, **fields):
        row=dict(kind=kind,wall_ms=time.time()*1000,monotonic_ns=time.monotonic_ns(),**fields)
        events.append(row)
        return row
    async def until(when):
        await asyncio.sleep(max(0,(when-time.time()*1000)/1000))
    async def poll():
        clock_start=(time.time(),time.monotonic())
        while not stop.is_set():
            if abs((time.time()-clock_start[0])-(time.monotonic()-clock_start[1]))>.1:
                raise RuntimeError('wall-clock discontinuity exceeds100ms')
            if shutil.disk_usage(deployment.directory).free < 384*1024**2:
                raise RuntimeError('active SSD storage safety cutoff; retain unfinished data')
            for chain in deployment.chains:
                node=deployment.nodes[chain][1]
                try:
                    ledger=await deployment.rpc(node,{'op':'ledger'},timeout=1)
                    status=await deployment.rpc(node,{'op':'status'},timeout=1)
                    for identity, op in ledger['operations'].items():
                        if (chain,identity) not in seen:
                            seen.add((chain,identity))
                            observations.append(dict(chain=chain,tier=chain.split('-')[0],operation_id=identity,
                                operation_digest=digest(op),issued_ms=op['issued_ms'],observed_at_ms=time.time()*1000,
                                observing_node=node,verified_sequence_upper_bound=status['sequence'],observed_head=status['log_head'],
                                interpretation='first poll is an upper bound on certified visibility'))
                except (OSError,ConnectionError,TimeoutError,RPCRejected) as exc:
                    event('poll_unavailable',node=node,error=str(exc)[:256])
            await asyncio.sleep(.12)
    async def offer(op):
        await until(op['issued_ms']); event('dispatch',operation_id=op['operation_id'],planned_ms=op['issued_ms'])
        try:
            reply=await deployment.rpc(deployment.nodes['local-0'][1],{'op':'key_update','operations':[op]},timeout=3)
            event('admission_response',operation_id=op['operation_id'],reply=reply)
        except (OSError,ConnectionError,TimeoutError,RPCRejected) as exc:
            event('admission_failure',operation_id=op['operation_id'],error=str(exc)[:256])
    async def sample_path():
        async def probe(node):
            started=time.monotonic()
            try:
                raw=await deployment.rpc(node,{'op':'probe'},timeout=.4)
                return dict(node=node,available=True,rtt_ms=(time.monotonic()-started)*1000,
                    status={key:raw.get(key) for key in ('chain','epoch','configuration','view','leader','sequence','active','pending')})
            except (OSError,ConnectionError,TimeoutError,RPCRejected):
                return dict(node=node,available=False,rtt_ms=(time.monotonic()-started)*1000,status=None)
        while not stop.is_set():
            for chain,nodes in deployment.nodes.items():
                node_rows=await asyncio.gather(*(probe(node) for node in nodes))
                node=nodes[1]
                try:
                    state=await deployment.rpc(node,{'op':'ledger'},timeout=.8)
                    public_samples.append(dict(chain=chain,observed_at_ms=time.time()*1000,nodes=node_rows,
                        state_bytes=len(canonical(state)),observed_operation_ids=sorted(state['operations']),
                        pending_exports=[dict(checkpoint_digest=key,destination_chain=value['destination_chain'],
                            operation_ids=value['checkpoint']['body']['operation_ids']) for key,value in state['pending_exports'].items()],
                        receipt_ids=sorted(state['receipts']),scope='public management probes and one ledger; no hidden fault settings'))
                except (OSError,ConnectionError,TimeoutError,RPCRejected):
                    event('sample_ledger_unavailable',chain=chain)
            await asyncio.sleep(.8)
    async def intervene():
        if item['case']=='handover':
            await until(origin+3000)
            for chain in ('local-0','regional-0','global-0'):
                transitions.append(await prescribed_transition(controller,chain,item))
        elif item['case']=='view_recovery':
            await until(origin+1000)
            primaries=[deployment.nodes[chain][0] for chain in deployment.chains]
            event('crash_started',nodes=primaries)
            await asyncio.gather(*(deployment.stop_node(node,crash=True) for node in primaries))
            event('crash_finished',nodes=primaries)
            await until(origin+6500)
            await deployment.start(primaries)
            event('primaries_restored',nodes=primaries)
    try:
        await deployment.start()
        if item['delay_seconds']:
            await deployment.policy(deployment.commands,delay_seconds=item['delay_seconds'])
        config=json.loads((deployment.controller_directory/'public.config.json').read_text())
        controller=Stage5Controller(config,deployment.controller_directory/'prescribed-driver.sqlite')
        origin=time.time()*1000+400
        owner=KeyOwner(item['seed'],'local-0',0)
        cohort=[owner.operation(f"stage5b-{item['seed']}-{entry['kind']}",origin+entry['offset_ms'],entry['kind'])
                for entry in item['issues']]
        observer=asyncio.create_task(poll())
        sampler=asyncio.create_task(sample_path())
        tasks=[asyncio.create_task(offer(op)) for op in cohort]+[asyncio.create_task(intervene())]
        cutoff=origin+item['offered_window_ms']+item['drain_ms']
        while time.time()*1000<cutoff:
            if observer.done():
                await observer
            if sampler.done():
                await sampler
            for task in tasks:
                if task.done() and not task.cancelled() and task.exception():
                    raise task.exception()
            await asyncio.sleep(.1)
    except Exception as exc:
        errors.append(dict(type=type(exc).__name__,error=str(exc)[:1024]))
    finally:
        actual_stop=time.time()*1000;stop.set()
        for task in tasks:
            if not task.done():
                errors.append(dict(type='ScheduledTaskIncomplete',error='unfinished at observed stop'))
                task.cancel()
        if tasks: await asyncio.gather(*tasks,return_exceptions=True)
        if observer is not None:
            try: await observer
            except Exception as exc: errors.append(dict(type=type(exc).__name__,error=str(exc)[:512]))
        if sampler is not None:
            try: await sampler
            except Exception as exc: errors.append(dict(type=type(exc).__name__,error=str(exc)[:512]))
        for node,p in deployment.processes.items():
            if p.poll() is not None:
                errors.append(dict(type='UnexpectedReplicaExit',error=node))
                continue
            try:
                statuses[node]=await deployment.rpc(node,{'op':'status'},timeout=1)
                if statuses[node].get('runtime',{}).get('background_errors'):
                    errors.append(dict(type='RuntimeBackgroundError',error=node))
            except (OSError,ConnectionError,TimeoutError,RPCRejected) as exc:
                errors.append(dict(type='FinalStatusUnavailable',error=node+':'+str(exc)[:256]))
        if controller is not None: controller.close()
        await deployment.close()
    cutoff=None if origin is None else origin+item['offered_window_ms']+item['drain_ms']
    completed=not errors and cutoff is not None and actual_stop>=cutoff
    observations=[row for row in observations if row['observed_at_ms']<=min(actual_stop,cutoff or actual_stop)]
    metrics=None if not completed else evaluate_run(cohort,observations,offered_start_ms=origin,
        observation_end_ms=origin+item['offered_window_ms'],drain_end_ms=cutoff,deadline_ms=item['deadline_ms'])
    result=dict(schema='stage5b/instrumented-calibration-case/v1',seed=item['seed'],case=item['case'],split=item['split'],
        trace_id=item['trace_id'],prespecified_item=item,cohort=cohort,service_observations=observations,
        offered_start_ms=origin,observation_end_ms=None if origin is None else origin+item['offered_window_ms'],
        drain_end_ms=cutoff,deadline_ms=item['deadline_ms'],completed=completed,runtime_errors=errors,
        administratively_observed_until_ms=min(actual_stop,cutoff or actual_stop),events=events,
        prescribed_transitions=transitions,public_samples=public_samples,statuses=statuses,public_registry=deployment.registry,metrics=metrics,
        elapsed_seconds=time.monotonic()-start,all_processes_stopped=all(p.poll() is not None for p in deployment.processes.values()),
        engine='unchanged_stage4_pbft_inspired_with_observational_hooks',
        scope='timing calibration development; no optimization or comparative service superiority')
    (Path(directory)/'case.json').write_text(json.dumps(result,indent=2,sort_keys=True)+'\n')
    return result
