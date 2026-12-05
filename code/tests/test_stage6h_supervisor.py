"""Real child faults and bounded restart/stop behavior, not native-root-cause proof."""
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import time

import pytest

from abobft.stage6h.supervisor import SCHEMA, supervise_worker, validate_native_restart_limit


def events(path):
    return [json.loads(line) for line in Path(path).read_text().splitlines()]


def fault_code(counter, *, always=False):
    return f'''import os,signal,resource,sqlite3
resource.setrlimit(resource.RLIMIT_CORE,(0,0))
assert os.environ.get('PYTHONFAULTHANDLER')=='1'
with sqlite3.connect({str(counter)!r}) as db:
 db.execute('CREATE TABLE IF NOT EXISTS counter(value INTEGER)')
 old=db.execute('SELECT value FROM counter').fetchone()
 value=1 if old is None else old[0]+1
 db.execute('DELETE FROM counter')
 db.execute('INSERT INTO counter VALUES(?)',(value,))
if {always!r} or value==1:os.kill(os.getpid(),signal.SIGSEGV)
'''


@pytest.mark.parametrize('bad', [-1, 3, True, False, '1', 1.0, None])
def test_restart_limit_rejects_invalid_or_coercible_values(bad):
    with pytest.raises(ValueError):
        validate_native_restart_limit(bad)


def test_real_sigsegv_restart_uses_same_durable_counter_and_retains_the_fault(tmp_path):
    path = tmp_path / 'supervision.jsonl'
    original = {s: signal.getsignal(s) for s in (signal.SIGTERM, signal.SIGINT)}
    rc = supervise_worker([sys.executable, '-c', fault_code(tmp_path/'counter.sqlite')],
        max_restarts=1, event_path=path)
    assert rc == 0
    rows = events(path)
    starts = [r for r in rows if r['kind'] == 'child_start']
    exits = [r for r in rows if r['kind'] == 'child_exit']
    assert len(starts) == len(exits) == 2
    assert len({r['child_pid'] for r in starts}) == 2
    assert exits[0]['returncode'] == -signal.SIGSEGV
    assert exits[0]['native_signal'] == signal.SIGSEGV and exits[0]['unexpected_native_exit']
    assert not exits[0]['expected_shutdown'] and not exits[0]['intentional_stop_requested']
    assert exits[1]['returncode'] == 0 and exits[1]['native_signal'] is None
    assert rows[-1]['kind'] == 'supervisor_exit' and rows[-1]['returncode'] == 0
    assert rows[-1]['supervisor_maxrss_kib'] >= 0
    assert all(r['supervisor_cpu_ms'] >= 0 for r in rows)
    assert all(r['supervisor_resource_scope'] == 'own supervisor process only; excludes child workers'
               for r in rows)
    assert all(r['schema'] == SCHEMA for r in rows)
    assert {s: signal.getsignal(s) for s in original} == original
    import sqlite3
    with sqlite3.connect(tmp_path/'counter.sqlite') as db:
        assert db.execute('SELECT value FROM counter').fetchone()[0] == 2
    for row in starts:
        with pytest.raises(ProcessLookupError):
            os.kill(row['child_pid'], 0)


@pytest.mark.parametrize('limit', [0, 2])
def test_native_restart_bound_is_exact_and_final_native_return_is_preserved(tmp_path, limit):
    path = tmp_path / 'events.jsonl'
    rc = supervise_worker([sys.executable, '-c', fault_code(tmp_path/'counter.sqlite', always=True)],
        max_restarts=limit, event_path=path)
    assert rc == -signal.SIGSEGV
    rows = events(path)
    exits = [r for r in rows if r['kind'] == 'child_exit']
    assert len(exits) == limit+1 and all(r['native_signal'] == signal.SIGSEGV for r in exits)
    assert sum(r['kind'] == 'restart_scheduled' for r in rows) == limit
    assert rows[-1]['restarts_used'] == limit


def test_normal_failure_never_restarts_and_existing_audit_log_is_retained(tmp_path):
    path = tmp_path/'events.jsonl'
    path.write_text('{"kind":"earlier_event"}\n')
    assert supervise_worker([sys.executable, '-c', 'raise SystemExit(7)'],
        max_restarts=2, event_path=path) == 7
    rows = events(path)
    assert rows[0] == {'kind':'earlier_event'}
    assert sum(r['kind'] == 'child_start' for r in rows) == 1
    assert not any(r['kind'] == 'restart_scheduled' for r in rows)
    exit_row = next(r for r in rows if r['kind'] == 'child_exit')
    assert exit_row['native_signal'] is None and not exit_row['unexpected_native_exit']


def wait_for(path, process):
    deadline = time.monotonic()+5
    while time.monotonic() < deadline:
        if Path(path).exists():
            return
        if process.poll() is not None:
            raise AssertionError('supervisor exited before child became ready')
        time.sleep(.01)
    raise AssertionError('child readiness timeout')


def outer_supervisor(tmp_path, child_code, *, grace=1):
    event_path=tmp_path/'events.jsonl'
    program = f'''import sys
from abobft.stage6h.supervisor import supervise_worker
raise SystemExit(supervise_worker([sys.executable,'-c',{child_code!r}],max_restarts=2,event_path={str(event_path)!r},shutdown_grace_seconds={grace!r}))
'''
    return subprocess.Popen([sys.executable,'-c',program],stdout=subprocess.PIPE,stderr=subprocess.PIPE),event_path


@pytest.mark.parametrize('stop_signal', [signal.SIGTERM, signal.SIGINT])
def test_intentional_stop_is_forwarded_and_joined_without_restart(tmp_path, stop_signal):
    ready=tmp_path/'ready'
    stopped=tmp_path/'stopped'
    code=f'''import signal,time,sys
from pathlib import Path
def stop(sig,frame):
 Path({str(stopped)!r}).write_text(str(sig))
 raise SystemExit(0)
signal.signal(signal.SIGTERM,stop)
signal.signal(signal.SIGINT,stop)
Path({str(ready)!r}).write_text('ready')
while True:time.sleep(.01)
'''
    process,path=outer_supervisor(tmp_path,code)
    try:
        wait_for(ready,process)
        process.send_signal(stop_signal)
        process.communicate(timeout=5)
        assert process.returncode==0 and stopped.read_text()==str(stop_signal)
        rows=events(path)
        assert sum(r['kind']=='child_start' for r in rows)==1
        assert not any(r['kind']=='restart_scheduled' for r in rows)
        exit_row=next(r for r in rows if r['kind']=='child_exit')
        assert exit_row['expected_shutdown'] and exit_row['intentional_stop_requested']
        assert exit_row['returncode']==0 and not exit_row['forced_kill']
        with pytest.raises(ProcessLookupError):os.kill(exit_row['child_pid'],0)
    finally:
        if process.poll() is None:
            process.terminate()
            process.communicate(timeout=5)


def test_unresponsive_child_is_killed_after_grace_and_reaped_without_restart(tmp_path):
    ready=tmp_path/'ready'
    code=f'''import signal,time
from pathlib import Path
signal.signal(signal.SIGTERM,signal.SIG_IGN)
signal.signal(signal.SIGINT,signal.SIG_IGN)
Path({str(ready)!r}).write_text('ready')
while True:time.sleep(.01)
'''
    process,path=outer_supervisor(tmp_path,code,grace=.05)
    try:
        wait_for(ready,process)
        process.terminate()
        process.communicate(timeout=5)
        rows=events(path)
        assert sum(r['kind']=='forced_kill' for r in rows)==1
        assert not any(r['kind']=='restart_scheduled' for r in rows)
        exit_row=next(r for r in rows if r['kind']=='child_exit')
        assert exit_row['returncode']==-signal.SIGKILL and exit_row['forced_kill']
        assert exit_row['native_signal'] is None
        with pytest.raises(ProcessLookupError):os.kill(exit_row['child_pid'],0)
    finally:
        if process.poll() is None:
            process.kill();process.communicate(timeout=5)


def test_restart_replays_an_actual_pbft_finalized_prefix_without_changing_it(tmp_path):
    from test_stage2_voting import cluster,pump
    replicas,_,_,config=cluster(tmp_path)
    try:
        pump(replicas,replicas['n0'].propose({'type':'APPLY','state':{'certified':1}}))
        expected=replicas['n0'].history()
    finally:
        for replica in replicas.values():replica.close()
    marker=tmp_path/'lifetimes.jsonl'
    code=f'''import os,signal,resource,json
from pathlib import Path
from abobft.common import Configuration,fixture_keys,public_registry
from abobft.stage2.application import Stage2Adapter
from abobft.stage2.voting import Replica
resource.setrlimit(resource.RLIMIT_CORE,(0,0))
keys=fixture_keys(tuple('n'+str(i) for i in range(4)))
registry=public_registry(keys)
genesis=Configuration.from_dict({config.to_dict()!r})
replica=Replica('n0',keys['n0'],registry,Stage2Adapter(genesis,registry),{str(tmp_path/'n0.sqlite')!r})
assert replica.history()=={expected!r}
assert replica.adapter.sequence==1 and replica.adapter.machine.application_state=={{'certified':1}}
path=Path({str(marker)!r})
previous=path.read_text().splitlines() if path.exists() else []
with path.open('a') as stream:
 stream.write(json.dumps({{'sequence':replica.adapter.sequence,'head':replica.adapter.log_head}})+'\\n')
 stream.flush();os.fsync(stream.fileno())
if not previous:os.kill(os.getpid(),signal.SIGSEGV)
replica.close()
'''
    rc=supervise_worker([sys.executable,'-c',code],max_restarts=1,event_path=tmp_path/'supervision.jsonl')
    assert rc==0
    records=events(marker)
    assert len(records)==2 and records[0]==records[1] and records[0]['sequence']==1
    assert sum(r['kind']=='child_exit' and r.get('native_signal')==signal.SIGSEGV
               for r in events(tmp_path/'supervision.jsonl'))==1
