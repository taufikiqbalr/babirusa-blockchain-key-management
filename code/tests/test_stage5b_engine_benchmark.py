"""Outcome-free planning, censoring and restart-safe resource accounting."""
from collections import Counter
from copy import deepcopy
from pathlib import Path
import json
import pytest

from abobft.common import ProtocolRejected
from abobft.stage5b.engine_benchmark import (benchmark_plan,workload,metrics,ProcessAccounting,
    normalized_commands,PBFTDeployment,transport_accounting)


def test_plan_balances_every_seed_case_and_engine_without_outcomes():
    plan=benchmark_plan()
    assert len(plan['runs'])==12
    counts=Counter((r['seed'],r['case']) for r in plan['runs'])
    assert len(counts)==6 and set(counts.values())=={2}
    assert len({r['run_id'] for r in plan['runs']})==12
    assert plan['members']==4 and plan['observers']==0
    assert not plan.get('capacity_claim',False)
    assert 'current-primary role' in plan['fault_match']
    assert benchmark_plan()==plan


def test_same_workload_has_exact_ids_and_fixed_payload_sizes():
    plan=benchmark_plan()
    first=workload(2026110601,plan);second=workload(2026110601,plan)
    assert first==second and len(first)==12
    assert len({r['command_id'] for r in first})==12
    assert all(len(r['payload'].encode())==256 for r in first)
    assert workload(2026110602,plan)!=first


def test_metrics_keep_unfinished_offered_and_separate_unissued():
    commands=[dict(issued_ms=100.,first_poll_ms=150.),dict(issued_ms=200.,first_poll_ms=None),
              dict(issued_ms=None,first_poll_ms=None)]
    result=metrics(commands,start_ms=100.,end_ms=1200.,planned_count=3,deadline_ms=500.)
    assert result['offered_commands']==2 and result['planned_but_unissued']==1
    assert result['observed_completed']==1 and result['offered_right_censored']==1
    assert result['observed_timely_fraction_all_offered']==.5
    assert result['mean_capped_follow_up_ms_all_offered']==525.
    assert result['all_offered_survival']['right_censored']==1
    assert result['all_offered_survival']['p95_ms'] is None
    assert result['completed_only_median_ms']==50.
    assert result['capacity_claim'] is False


def test_metrics_do_not_promote_censoring_to_late_completion():
    result=metrics([dict(issued_ms=100.,first_poll_ms=None)],start_ms=100.,end_ms=200.,planned_count=1,deadline_ms=500.)
    assert result['deadlines_not_matured']==1
    assert result['observed_timely_fraction_all_offered']==0.
    assert result['all_offered_survival']['median_ms'] is None
    with pytest.raises(ProtocolRejected):
        metrics([dict(issued_ms=200.,first_poll_ms=100.)],start_ms=0.,end_ms=300.,planned_count=1,deadline_ms=500.)


def test_cpu_accounting_uses_process_identity_and_includes_restart_startup(monkeypatch):
    import abobft.stage5b.engine_benchmark as module
    class Process:
        def __init__(self,pid):self.pid=pid
        def poll(self):return None
    counters={11:dict(pid=11,start_ticks=100,cpu_ticks=10)}
    monkeypatch.setattr(module,'cpu_ticks',lambda pid:counters[pid])
    accounting=ProcessAccounting();processes={'n0':Process(11)}
    accounting.sample(processes,baseline=True)
    counters[11]['cpu_ticks']=15;accounting.sample(processes)
    counters[12]=dict(pid=12,start_ticks=200,cpu_ticks=4);processes['n0']=Process(12)
    accounting.sample(processes)
    assert accounting.result()['process_cpu_ms']==pytest.approx(9000/accounting.hz)
    assert accounting.result()['measured_process_instances']==2


def test_transport_sums_same_counter_fields_and_does_not_subtract_across_restart():
    snapshots=[dict(label='before_workload',pids={'n0':11},statuses={'n0':dict(transport=dict(counters=dict(tx_bytes=100,rx_bytes=50,tx_frames=2,rx_frames=1)))}),
        dict(label='before_primary_crash',pids={'n0':11},statuses={'n0':dict(transport=dict(counters=dict(tx_bytes=150,rx_bytes=70,tx_frames=4,rx_frames=3)))}),
        dict(label='after_workload',pids={'n0':12},statuses={'n0':dict(transport=dict(counters=dict(tx_bytes=10,rx_bytes=5,tx_frames=1,rx_frames=1)))})]
    result=transport_accounting(snapshots)
    assert result['tx_bytes']==60 and result['rx_bytes']==25
    assert result['tx_frames']==3 and result['rx_frames']==3
    assert result['observer_and_control_rpc_included']
    assert not result['physical_tcp_ip_overhead_included']


def test_pbft_deployment_has_exactly_four_active_processes_and_matching_crypto(tmp_path):
    d=PBFTDeployment(tmp_path/'pbft',seed=2026110601)
    config=json.loads((d.directory/'benchmark-0.config.json').read_text())
    assert len(d.nodes)==4 and len(d.commands)==4
    assert config['ledger'] is False and not config['parents']
    assert config['genesis']['members']==list(d.nodes)
    assert config['transport']['request_timeout']==.35
    assert config['stage3']['max_timeout_seconds']==3.
    assert all('abobft.stage4.node' in cmd for cmd in d.commands.values())
    for node in d.nodes:
        folder=d.directory/node.replace('/','_')
        assert len(bytes.fromhex((folder/'private_fixture_key.hex').read_text().strip()))==32
    assert not d.processes


@pytest.mark.parametrize('engine',['pbft_inspired','basic_hotstuff'])
def test_actual_static_adapter_orders_and_audits_two_commands(tmp_path,engine):
    import asyncio
    from abobft.stage5b.engine_benchmark import run_case
    async def run():
        plan=benchmark_plan();plan['command_count']=2;plan['maximum_follow_up_ms']=4000.
        item=dict(seed=2026110691,case='stable',engine=engine,run_id='independent-functional-smoke-'+engine)
        result=await run_case(tmp_path/engine,item,plan)
        assert result['execution_completed'],result['errors']
        assert result['all_processes_stopped']
        assert result['audit']['passed']
        assert result['measurement']['offered_commands']==2
        assert result['measurement']['observed_completed']==2
        assert result['measurement']['planned_but_unissued']==0
        assert result['replica_processes']==4
        assert result['cpu']['measured_process_instances']==4
        assert result['replica_transport']['tx_bytes']>0
        assert result['command_ordering_only'] and not result['capacity_claim']
        assert len({row['command']['command_id'] for row in result['commands']})==2
    asyncio.run(run())
