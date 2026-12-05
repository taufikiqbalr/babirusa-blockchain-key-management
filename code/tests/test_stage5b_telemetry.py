"""Instrumentation must observe authentic decisions without changing them."""
import asyncio
from collections import deque
import json

from abobft.common import Certificate
from abobft.stage2.deployment import LocalDeployment
from abobft.stage3.node import build_runtime
from abobft.stage5b.calibration_service import calibration_plan
from abobft.stage5b.telemetry import Recorder, RuntimeTelemetry


def test_predeclared_calibration_split_and_interventions():
    plan=calibration_plan()
    train=[row for row in plan['runs'] if row['split']=='training']
    test=[row for row in plan['runs'] if row['split']=='validation']
    assert len(train)==9 and len(test)==6
    assert not {row['trace_id'] for row in train}&{row['trace_id'] for row in test}
    for kind in ('pipeline','handover','view_recovery'):
        assert sum(row['case']==kind for row in train)==3
        assert sum(row['case']==kind for row in test)==2
    assert all(max(item['offset_ms']+row['deadline_ms'] for item in row['issues']) <= row['offered_window_ms']+row['drain_ms'] for row in plan['runs'])
    assert calibration_plan()==plan


def test_recorder_shutdown_preserves_scopes_without_duplicate_keywords(tmp_path):
    path=tmp_path/'observations.jsonl'
    rec=Recorder(path,node='n1',chain='local',trace_id='development-only')
    rec.write('measurement',duration_ms=2.5)
    rec.close(recorder_cpu_ms=0,unsigned_observations=True)
    rows=[json.loads(line) for line in path.read_text().splitlines()]
    assert [row['kind'] for row in rows]==['process_start','measurement','process_stop']
    assert rows[-1]['recorder_cpu_ms']>=0
    assert len({row['event_id'] for row in rows})==3


def _decide(directory, instrument):
    deployment=LocalDeployment(directory,seed=883,ledger=False)
    config_path=directory/'local-0.config.json'
    config=json.loads(config_path.read_text())
    runtimes={}
    telemetry={}
    for node in deployment.nodes['local-0'][:4]:
        folder=directory/node.replace('/','_')
        runtime=build_runtime(config,node,folder/'private_fixture_key.hex',folder/'replica.sqlite')
        runtimes[node]=runtime
        if instrument:
            telemetry[node]=RuntimeTelemetry(runtime,folder/'observations.jsonl','development-only')
    first=next(iter(runtimes.values()))
    command={'type':'APPLY','state':{'counter':1}}
    queue=deque(first._core_call(first.replica.propose,command))
    while queue:
        recipient,message=queue.popleft()
        if recipient in runtimes:
            runtime=runtimes[recipient]
            queue.extend(runtime._core_call(runtime.replica.receive,message))
    histories={node:runtime.replica.history() for node,runtime in runtimes.items()}
    assert all(len(rows)==1 for rows in histories.values())
    for node,runtime in runtimes.items():
        asyncio.run(runtime.close())
        if instrument:
            telemetry[node].close()
    return histories


def test_observations_leave_exact_votes_and_order_certificates_unchanged(tmp_path):
    plain=_decide(tmp_path/'plain',False)
    observed=_decide(tmp_path/'observed',True)
    assert observed==plain
    for node,orders in observed.items():
        path=tmp_path/'observed'/node.replace('/','_')/'observations.jsonl'
        rows=[json.loads(line) for line in path.read_text().splitlines()]
        final=[row for row in rows if row['kind']=='order_finalized']
        assert len(final)==1
        assert final[0]['certificate_digest']==Certificate.from_dict(orders[0]).digest
        assert final[0]['proposal_to_final_ms'] is not None
        assert final[0]['proposal_to_final_ms']>=0
        assert 'private_fixture_key' not in path.read_text()
