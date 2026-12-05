"""Additive observational instrumentation; never voting or application authority.

Durations use one process's monotonic clock. Cross-process derivations must
explicitly assume this experiment's common host clock. JSONL observations are
flushed, not fsync'ed, and may be incomplete after a crash. All arms pay the
same instrumentation; no record supplies a certificate or affects admission.
"""
from __future__ import annotations

from collections import Counter
from contextvars import ContextVar
import json
from pathlib import Path
import resource
import time

from abobft.common import Certificate, canonical, digest


class Recorder:
    def __init__(self, path, *, node, chain, trace_id):
        self.path = Path(path)
        self.stream = self.path.open('a', buffering=1)
        self.node, self.chain, self.trace_id = node, chain, trace_id
        self.index = 0
        self.overhead_cpu_ms = 0.
        self.write('process_start', clock_scope='monotonic durations; common-host wall observations are unsigned')

    def write(self, kind, **fields):
        cpu = time.process_time()
        row = dict(schema='stage5b/observation/v1', event_id=f'{self.node}:{time.time_ns()}:{self.index}',
            trace_id=self.trace_id, node=self.node, chain=self.chain,
            engine='pbft-inspired-ed25519', kind=kind, wall_ms=time.time()*1000,
            monotonic_ns=time.monotonic_ns(), process_cpu_ms=time.process_time()*1000, **fields)
        self.index += 1
        self.stream.write(json.dumps(row, sort_keys=True, allow_nan=False, separators=(',', ':'))+'\n')
        self.overhead_cpu_ms += 1000*(time.process_time()-cpu)
        return row

    def close(self, **fields):
        usage = resource.getrusage(resource.RUSAGE_SELF)
        fields['recorder_cpu_ms'] = self.overhead_cpu_ms
        self.write('process_stop',
            maxrss_kib=usage.ru_maxrss, input_blocks=usage.ru_inblock,
            output_blocks=usage.ru_oublock, **fields)
        self.stream.close()


class RuntimeTelemetry:
    def __init__(self, runtime, path, trace_id):
        self.runtime = runtime
        self.recorder = Recorder(path, node=runtime.node_id, chain=runtime.adapter.active.chain, trace_id=trace_id)
        self.starts, self.counts, self.cpu, self.wall = {}, Counter(), Counter(), Counter()
        self.admissions = set()
        self.collecting = ContextVar('checkpoint_collection', default=None)
        self.checkpoint_attempts = 0
        self._install()

    def _install(self):
        runtime, recorder = self.runtime, self.recorder
        original_core = runtime._core_call

        def core(method, *args):
            name = getattr(method, '__qualname__', str(type(method)))
            before = runtime.adapter.sequence
            status = runtime.replica.status()
            start, cpu = time.monotonic_ns(), time.process_time()
            command = None
            if getattr(method, '__name__', '') == 'propose' and args and isinstance(args[0], dict):
                command = args[0]
            elif getattr(method, '__name__', '') == 'receive' and args and isinstance(args[0], dict):
                message = args[0]
                if message.get('kind') == 'PREPREPARE':
                    command = message.get('body', {}).get('value', {}).get('command')
            try:
                result = original_core(method, *args)
            except BaseException:
                self.counts[name+'.failed'] += 1
                raise
            finally:
                self.counts[name] += 1
                self.cpu[name] += 1000*(time.process_time()-cpu)
                self.wall[name] += (time.monotonic_ns()-start)/1e6
            if isinstance(command, dict):
                identity = digest(command)
                if identity not in self.starts:
                    self.starts[identity] = start
                    recorder.write('proposal_observed', command_digest=identity,
                        command_type=command.get('type'), sequence=before+1,
                        operation_ids=sorted(command.get('state', {}).get('operations', {})),
                        view=status.get('view'), leader=status.get('leader'),
                        candidate_start_scope='first successful local propose/PREPREPARE processing',
                        first_proposal_ns=start)
            for certificate in runtime.replica.state['history'][before:runtime.adapter.sequence]:
                body = certificate['body']; cmd = body['command']; state = cmd.get('state', {})
                identity = digest(cmd)
                began = self.starts.get(identity)
                recorder.write('order_finalized', sequence=body['sequence'], epoch=body['epoch'],
                    configuration=body['configuration'], certificate_digest=Certificate.from_dict(certificate).digest,
                    command_digest=identity, command_type=cmd.get('type'),
                    transition_id=cmd.get('transition_id'), candidate=cmd.get('candidate'),
                    operation_ids=sorted(state.get('operations', {})),
                    export_ids=sorted(state.get('pending_exports', {})),
                    anchor_ids=sorted(state.get('anchors', {})), receipt_ids=sorted(state.get('receipts', {})),
                    state_bytes=len(canonical(runtime.adapter.machine.application_state)),
                    proposal_to_final_ms=None if began is None else (time.monotonic_ns()-began)/1e6,
                    view_before=status.get('view'), leader_before=status.get('leader'),
                    core_calls=dict(self.counts), core_cpu_ms=dict(self.cpu), core_wall_ms=dict(self.wall))
            return result

        runtime._core_call = core
        original_submit = runtime.intents.submit

        async def submit(intent):
            start = time.monotonic_ns()
            result = await original_submit(intent)
            identity = result['intent_id']
            cp = intent.get('checkpoint')
            cp_id = intent.get('checkpoint_digest') if cp is None else Certificate.from_dict(cp).digest
            if intent['kind']=='queue_export' and self.collecting.get() is not None:
                self.collecting.get().append(cp_id)
            if identity not in self.admissions:
                self.admissions.add(identity)
                recorder.write('intent_admitted', intent_id=identity, intent_kind=intent['kind'],
                    operation_ids=[x['operation_id'] for x in intent.get('operations', [])],
                    checkpoint_digest=cp_id,
                    transition_id=intent.get('command', {}).get('transition_id'),
                    admission_ms=(time.monotonic_ns()-start)/1e6,
                    queue_depth=max(0,runtime.intents.connection.execute("SELECT COUNT(*) FROM stage3_intents WHERE status='queued'").fetchone()[0]-1),
                    state_bytes=len(canonical(runtime.adapter.machine.application_state)),
                    durable_status=result.get('status'))
            return result

        runtime.intents.submit = submit
        original_peer = runtime.call_peer

        async def call_peer(peer, request):
            start, cpu = time.monotonic_ns(), time.process_time()
            op = request.get('op'); success = False; result = None
            try:
                result = await original_peer(peer, request)
                success = True
                return result
            finally:
                if op in {'relay_checkpoint', 'checkpoint_vote'}:
                    recorder.write('peer_attempt', peer=peer, operation=op, success=success,
                        elapsed_ms=(time.monotonic_ns()-start)/1e6,
                        cpu_ms=1000*(time.process_time()-cpu),
                        request_bytes=len(canonical(request)),
                        response_bytes=0 if result is None else len(canonical(result)),
                        checkpoint_digest=Certificate.from_dict(request['checkpoint']).digest if 'checkpoint' in request else None,
                        pending=None if not isinstance(result, dict) else result.get('pending'))

        runtime.call_peer = call_peer
        if runtime.relay is not None:
            original_create = runtime.relay._create_export

            async def create_export():
                count = runtime.relay.counters['queue_export_intents']
                start = time.monotonic_ns()
                collected = []
                token = self.collecting.set(collected)
                try:
                    await original_create()
                finally:
                    self.collecting.reset(token)
                if runtime.relay.counters['queue_export_intents'] > count:
                    recorder.write('checkpoint_collection', elapsed_ms=(time.monotonic_ns()-start)/1e6,
                        checkpoint_digests=collected,state_bytes=len(canonical(runtime.adapter.machine.application_state)),
                        scope='monotonic_duration', boundary='create-export entry through verified QC and durable queue intent; excludes queue order')
            runtime.relay._create_export = create_export

    def snapshot(self):
        return dict(core_calls=dict(self.counts), core_cpu_ms=dict(self.cpu),
            core_wall_ms=dict(self.wall), recorder_cpu_ms=self.recorder.overhead_cpu_ms,
            unsigned_observations=True)

    def close(self):
        self.recorder.close(**self.snapshot())
