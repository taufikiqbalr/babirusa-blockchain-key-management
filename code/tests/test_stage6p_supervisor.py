"""Actual reaped-child CPU, native-fault retention and unavailable diagnostics."""
import json
import math
from pathlib import Path
import signal
import subprocess
import sys
from types import SimpleNamespace

import pytest

from abobft.stage6p import supervisor as measured


def records(path):
    return [json.loads(line) for line in path.read_text().splitlines()]


def child_program(tmp_path, *, fault_first=False, exit_code=0):
    program=tmp_path/'child.py'
    program.write_text('''import json,os,resource,signal,time
from pathlib import Path
resource.setrlimit(resource.RLIMIT_CORE,(0,0))
base=Path(__file__).parent
count=base/'generation.txt'
generation=int(count.read_text()) if count.exists() else 0
count.write_text(str(generation+1))
started=time.process_time()
while time.process_time()-started<.055:pass
(base/('cpu_'+str(generation)+'.json')).write_text(json.dumps(dict(cpu_ms=time.process_time()*1000)))
tail=time.process_time()
while time.process_time()-tail<.025:pass
'''+('if generation==0:os.kill(os.getpid(),signal.SIGSEGV)\n' if fault_first else '')+f'raise SystemExit({exit_code})\n')
    return [sys.executable,str(program)]


def assert_resources(rows,tmp_path):
    starts={row['generation']:row for row in rows if row['kind']=='child_start'}
    exits=[row for row in rows if row['kind']=='child_exit']
    for row in exits:
        usage=row['child_resources'];start=starts[row['generation']]
        assert usage['schema']==measured.CHILD_RESOURCE_SCHEMA and usage['available'] is True
        assert usage['reason'] is None and usage['before']==start['child_resources_before']
        assert math.isclose(usage['total_cpu_ms'],usage['user_cpu_ms']+usage['system_cpu_ms'])
        assert usage['total_cpu_ms']>=json.loads((tmp_path/f"cpu_{row['generation']}.json").read_text())['cpu_ms']+20.
        assert usage['before']['available'] and usage['after']['available']
        assert 'do not add to overlapping' in usage['scope']
        assert 'supervisor_cpu_ms' in row and row['supervisor_resource_scope']=='own supervisor process only; excludes child workers'
    return exits


def test_clean_owned_child_includes_initialization_and_tail_cpu(tmp_path):
    path=tmp_path/'events.jsonl'
    result=measured.supervise_worker(child_program(tmp_path),max_restarts=1,event_path=path)
    rows=records(path);exits=assert_resources(rows,tmp_path)
    assert result==0 and len(exits)==1 and exits[0]['returncode']==0
    assert not exits[0]['unexpected_native_exit'] and rows[-1]['restarts_used']==0


def test_native_exit_cpu_survives_exact_one_restart_without_double_counting(tmp_path):
    path=tmp_path/'events.jsonl'
    result=measured.supervise_worker(child_program(tmp_path,fault_first=True),max_restarts=1,event_path=path)
    rows=records(path);exits=assert_resources(rows,tmp_path)
    assert result==0 and len(exits)==2
    assert exits[0]['returncode']==-signal.SIGSEGV and exits[0]['unexpected_native_exit'] is True
    assert exits[1]['returncode']==0 and exits[1]['unexpected_native_exit'] is False
    assert exits[0]['child_resources']['after']==exits[1]['child_resources']['before']
    assert sum(row['kind']=='restart_scheduled' for row in rows)==1
    assert rows[-1]['restarts_used']==1
    # Summing generation deltas equals the cumulative interval, rather than
    # charging first-generation CPU again in the replacement's measurement.
    total=sum(r['child_resources']['total_cpu_ms'] for r in exits)
    first,last=exits[0]['child_resources']['before'],exits[-1]['child_resources']['after']
    assert math.isclose(total,sum(last[k]-first[k] for k in ('user_cpu_ms','system_cpu_ms')))


def test_non_native_error_does_not_restart_or_lose_actual_return_code(tmp_path):
    path=tmp_path/'events.jsonl'
    result=measured.supervise_worker(child_program(tmp_path,exit_code=7),max_restarts=2,event_path=path)
    rows=records(path);exits=assert_resources(rows,tmp_path)
    assert result==7 and len(exits)==1 and exits[0]['returncode']==7
    assert not any(r['kind']=='restart_scheduled' for r in rows)


def test_native_limit_zero_preserves_negative_signal_and_measures_failed_lifetime(tmp_path):
    path=tmp_path/'events.jsonl'
    result=measured.supervise_worker(child_program(tmp_path,fault_first=True),max_restarts=0,event_path=path)
    rows=records(path);exits=assert_resources(rows,tmp_path)
    assert result==-signal.SIGSEGV and len(exits)==1
    assert rows[-1]['returncode']==-signal.SIGSEGV and exits[0]['unexpected_native_exit'] is True


@pytest.mark.parametrize('which',['before','after','both'])
def test_unavailable_snapshots_are_unknown_without_changing_clean_execution(tmp_path,monkeypatch,which):
    actual=measured._reaped_children_cpu_snapshot;calls=[]
    def snapshot():
        index=len(calls);calls.append(index)
        if which=='both' or which=='before' and index==0 or which=='after' and index==1:
            return dict(available=False,reason='synthetic_unavailable',user_cpu_ms=None,system_cpu_ms=None)
        return actual()
    monkeypatch.setattr(measured,'_reaped_children_cpu_snapshot',snapshot)
    path=tmp_path/'events.jsonl'
    assert measured.supervise_worker(child_program(tmp_path),max_restarts=1,event_path=path)==0
    exits=[r for r in records(path) if r['kind']=='child_exit'];assert len(exits)==1 and len(calls)==2
    usage=exits[0]['child_resources']
    assert usage['available'] is False and usage['reason']=='before_or_after_snapshot_unavailable'
    assert all(usage[key] is None for key in ('user_cpu_ms','system_cpu_ms','total_cpu_ms'))


@pytest.mark.parametrize('bad',[float('nan'),float('inf'),-1.])
def test_snapshot_rejects_invalid_resource_values(monkeypatch,bad):
    monkeypatch.setattr(measured.resource,'getrusage',lambda _kind:SimpleNamespace(ru_utime=bad,ru_stime=0))
    value=measured._reaped_children_cpu_snapshot()
    assert value['available'] is False and value['user_cpu_ms'] is None and value['system_cpu_ms'] is None
    json.dumps(value,allow_nan=False)


def test_getrusage_failure_is_recorded_as_unknown(monkeypatch):
    def unavailable(_kind):raise OSError('synthetic unsupported accounting')
    monkeypatch.setattr(measured.resource,'getrusage',unavailable)
    assert measured._reaped_children_cpu_snapshot()==dict(available=False,reason='resource_snapshot_OSError',user_cpu_ms=None,system_cpu_ms=None)


@pytest.mark.parametrize('before,after,reason',[
    ((10.,5.),(9.,6.),'cumulative_cpu_decreased'),
    ((10.,5.),(11.,4.),'cumulative_cpu_decreased'),
    ((True,5.),(11.,6.),'invalid_cumulative_cpu'),
    ((10.,5.),(float('inf'),6.),'invalid_cumulative_cpu')])
def test_invalid_or_nonmonotonic_deltas_remain_unknown(before,after,reason):
    wrap=lambda pair:dict(available=True,user_cpu_ms=pair[0],system_cpu_ms=pair[1])
    value=measured._child_cpu_delta(wrap(before),wrap(after))
    assert value['available'] is False and value['total_cpu_ms'] is None and value['reason']==reason


def test_genuinely_zero_cpu_is_measured_zero_not_missing():
    snapshot=dict(available=True,reason=None,user_cpu_ms=1.,system_cpu_ms=2.)
    value=measured._child_cpu_delta(snapshot,snapshot)
    assert value['available'] is True and value['total_cpu_ms']==0. and value['reason'] is None


@pytest.mark.parametrize('ignore_stop',[False,True])
def test_requested_shutdown_or_forced_kill_keeps_lifetime_cpu_and_no_restart(tmp_path,ignore_stop):
    import os,time
    ready=tmp_path/'ready';program=tmp_path/'stop_child.py';events=tmp_path/'events.jsonl'
    program.write_text("import signal,time\nfrom pathlib import Path\n"+
        ("signal.signal(signal.SIGTERM,signal.SIG_IGN)\n" if ignore_stop else
         "signal.signal(signal.SIGTERM,lambda *_:exit(0))\n")+
        "start=time.process_time()\nwhile time.process_time()-start<.04:pass\n"+
        f"Path({str(ready)!r}).write_text('ready')\n"+
        "while True:time.sleep(.01)\n")
    launcher=tmp_path/'supervise.py'
    launcher.write_text("from abobft.stage6p.supervisor import supervise_worker\n"+
        f"raise SystemExit(supervise_worker({[sys.executable,str(program)]!r},max_restarts=1,event_path={str(events)!r},shutdown_grace_seconds=.1))\n")
    process=subprocess.Popen([sys.executable,str(launcher)])
    try:
        deadline=time.monotonic()+5
        while not ready.exists() and process.poll() is None and time.monotonic()<deadline:time.sleep(.01)
        assert ready.exists(),'owned test child never became ready'
        process.send_signal(signal.SIGTERM)
        process.wait(timeout=5)
    finally:
        if process.poll() is None:process.kill();process.wait()
    rows=records(events);exits=[r for r in rows if r['kind']=='child_exit']
    assert len(exits)==1 and exits[0]['intentional_stop_requested'] and exits[0]['expected_shutdown']
    assert exits[0]['child_resources']['available'] and exits[0]['child_resources']['total_cpu_ms']>=40
    assert not exits[0]['unexpected_native_exit'] and not any(r['kind']=='restart_scheduled' for r in rows)
    assert exits[0]['forced_kill'] is ignore_stop
    assert exits[0]['returncode']==(-signal.SIGKILL if ignore_stop else 0)
