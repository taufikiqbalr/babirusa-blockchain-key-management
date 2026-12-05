"""Fixed physical traces and complete improvement/control matrix."""
from collections import Counter
import asyncio
import subprocess
from abobft.stage5c.service import ARMS,service_plan,stop_controller_process


def test_plan_has_every_predeclared_arm_and_same_physical_trace_each_seed():
    plan=service_plan('profile')
    assert plan['run_count']==18
    assert plan['controller_shutdown_grace_seconds']==30
    assert Counter(r['arm'] for r in plan['runs'])=={a[0]:2 for a in ARMS}
    assert len({(r['seed'],r['arm']) for r in plan['runs']})==18
    for seed in (2026111601,2026111602):
        group=[r for r in plan['runs'] if r['seed']==seed]
        for key in ('trace_id','issues','fault','offered_window_ms','drain_ms','deadline_ms','delay_seconds'):
            assert all(r[key]==group[0][key] for r in group)
        assert all(e['offset_ms']+r['deadline_ms']<=r['offered_window_ms']+r['drain_ms'] for r in group for e in r['issues'])


def test_plan_declares_shared_kernel_and_selector_contrasts_separately():
    plan=service_plan('a')
    assert plan['selector_contrasts'][0]==['guarded_bab_compact','guarded_greedy_compact']
    assert plan['kernel_contrasts'][1]==['retain_compact','retain_original']
    assert plan['runs']==service_plan('b')['runs']


def test_controller_shutdown_allows_slow_flush_without_forced_kill():
    class Process:
        returncode=None
        def poll(self):return self.returncode
        def terminate(self):self.terminated=True
        def kill(self):raise AssertionError('graceful flush must not be killed')
        def wait(self,timeout):
            assert timeout==30
            self.returncode=0
    process=Process()
    result=asyncio.run(stop_controller_process(process,()))
    assert process.terminated and result['returncode']==0 and not result['forced_kill']


def test_controller_shutdown_records_forced_kill_and_nonzero_exit():
    class Process:
        returncode=None
        def poll(self):return self.returncode
        def terminate(self):pass
        def kill(self):self.returncode=-9
        def wait(self,timeout):
            if timeout==30:raise subprocess.TimeoutExpired('controller',timeout)
            assert timeout==5
    result=asyncio.run(stop_controller_process(Process(),()))
    assert result['forced_kill'] and result['returncode']==-9
