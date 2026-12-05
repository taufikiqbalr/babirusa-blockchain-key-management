from copy import deepcopy
from pathlib import Path
import asyncio
import importlib.util
from types import SimpleNamespace

import pytest

from abobft.common import Configuration, ProtocolRejected
from abobft.stage4 import selection
from abobft.stage6.telemetry_v2 import SCHEMA
from abobft.stage6d.assessment import assess_snapshot
from abobft.stage6d.service import _transition_after_baseline


def context():
    active=Configuration('global-0',0,tuple(f'global-0/v{i:02}' for i in range(4)),
        'global-0/v00','')
    rounds=[]
    for index in range(3):
        begin=1000.0+200*index
        rows=[]
        for number in range(8):
            node=f'global-0/v{number:02}'
            status=dict(node=node,chain=active.chain,epoch=0,configuration=active.digest,
                sequence=2,view=0,leader=active.leader,active=node in active.members,pending=False)
            rows.append(dict(node=node,started_ms=begin+1,observed_at_ms=begin+100,
                available=True,rtt_ms=10+number if number<4 else 1+number/10,
                status=status,error=None))
        rounds.append(dict(index=index,started_ms=begin,observed_at_ms=begin+110,nodes=rows))
    snapshot=dict(schema=SCHEMA,chain=active.chain,active_configuration=active.to_dict(),
        started_ms=999.0,observed_at_ms=1600.0,rounds=rounds,
        ledger_metadata=dict(source_node=active.leader,started_ms=1520.0,observed_at_ms=1550.0,
            state_bytes=1000,operations_count=2,pending_exports_count=0,anchors_count=1,receipts_count=0),
        ledger_error=None)
    return active,snapshot


@pytest.mark.parametrize('method',['retain','greedy','local','babirusa'])
def test_paid_public_selection_replays_every_proxy_and_has_no_installation_authority(method):
    active,snapshot=context()
    before=deepcopy(snapshot)
    result=assess_snapshot(snapshot,active,method=method,budget=40,seed=2026133998,
        at_ms=1700,max_age_ms=1000)
    assert snapshot==before and result['installed'] is False
    assert result['paid_calls']==result['result']['evaluations']>0
    assert result['total_forecast_calls']==result['paid_calls']+result['report_calls']
    assert result['report_calls']==1
    assert result['model_snapshot']['pending_originals_known'] is False
    assert result['model_snapshot']['parent']['chain'] is None
    assert result['cpu_charged_proxy_ms']==result['selected_forecast']['score_ms']+result['external_cpu_ms']
    for row,value in zip(result['result']['evaluation_log'],result['paid_forecasts']):
        expected=selection.forecast(result['model_snapshot'],active,tuple(row['members']),row['leader'],
            result['policy'],switching=(tuple(row['members']),row['leader'])!=(active.members,active.leader))
        assert value==expected and row['score']==expected['score_ms']
    if method=='retain':
        assert result['candidate'] is None and result['paid_calls']==1
    else:
        candidate=Configuration.from_dict(result['candidate'])
        assert candidate.previous==active.digest and candidate.epoch==1


@pytest.mark.parametrize('failure',['stale','changed_authority','partial_candidate','missing_ledger'])
def test_unsupported_context_fails_without_fabricating_unavailable_node_scores(failure):
    active,snapshot=context()
    age=1000
    if failure=='stale':age=10
    elif failure=='changed_authority':active=Configuration(active.chain,1,active.members,active.leader,active.digest)
    elif failure=='partial_candidate':
        snapshot['rounds'][0]['nodes'][7].update(available=False,rtt_ms=None,status=None,error='timeout')
    elif failure=='missing_ledger':snapshot['ledger_metadata']=None
    with pytest.raises(ProtocolRejected):
        assess_snapshot(snapshot,active,method='babirusa',budget=40,seed=2026133998,at_ms=1700,max_age_ms=age)


def test_unrelated_next_epoch_cannot_start_prescribed_transition():
    active,_=context()
    candidate=Configuration(active.chain,1,active.members,active.leader,'a'*64)
    controller=SimpleNamespace(evidence=SimpleNamespace(histories={'global-0':SimpleNamespace(active=active)}))
    with pytest.raises(ProtocolRejected,match='does not extend'):
        asyncio.run(_transition_after_baseline(controller,'wrong',{},timeout_ms=20,
            snapshot={},max_age_ms=1000,candidate=candidate))


@pytest.fixture
def runner():
    path=Path(__file__).resolve().parents[1]/'scripts/run_stage6d_service.py'
    import sys
    sys.path.insert(0,str(path.parent))
    spec=importlib.util.spec_from_file_location('stage6d_service_runner_test',path)
    module=importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_service_plan_keeps_runtime_pairs_and_selector_diagnostic_distinct(runner):
    plan=runner.make_plan()
    assert len(plan['runs'])==plan['run_count']==9
    primary=[row for row in plan['runs'] if row['scenario']=='matched_progress']
    assert len(primary)==4 and len({r['seed'] for r in primary})==2
    for seed in {r['seed'] for r in primary}:
        pair=[r for r in primary if r['seed']==seed]
        assert {r['revision'] for r in pair}=={'baseline','revised'}
        assert pair[0]['issues']==pair[1]['issues']
        assert all(r['offered_window_ms']+r['drain_ms']==25000 for r in pair)
    selectors=[r for r in plan['runs'] if r['scenario']=='selector_diagnostic']
    assert {r['selector_method'] for r in selectors}=={'retain','greedy','local','babirusa'}
    assert all(r['revision']=='revised' and r['selector_budget']==40 for r in selectors)
    assert all(r['observer_revision']=='stage6d/v1_paid_selector_diagnostic' for r in selectors)


def test_worker_adapter_selects_exact_frozen_source_and_restores_common_loop(runner,monkeypatch,tmp_path):
    command,env=runner.worker_command(tmp_path,tmp_path/'item.json',tmp_path/'active')
    assert command[1]==str(Path(runner.__file__).resolve())
    assert env['PYTHONPATH']==str(tmp_path/'src')
    before=runner.common.run_worker
    def reject(args,plan):
        assert runner.common.run_worker is runner.run_worker
        raise RuntimeError('preserved technical failure')
    monkeypatch.setattr(runner.common,'execute',reject)
    with pytest.raises(RuntimeError,match='preserved'):
        runner.execute(None,None)
    assert runner.common.run_worker is before


def test_wrapper_preserves_common_receipt_and_records_actual_paid_invocations(runner,monkeypatch,tmp_path):
    import json
    common_receipt=dict(runs=[dict(name='case')],optimizer_executed=False,completed=True)
    def completed(args,plan):
        (args.output/'case').mkdir()
        (args.output/'case/case.json').write_text(json.dumps(dict(selector_assessments=[
            dict(method='babirusa',invoked=True)])))
        (args.output/'receipt.json').write_text(json.dumps(common_receipt))
    monkeypatch.setattr(runner.common,'execute',completed)
    runner.execute(SimpleNamespace(output=tmp_path),{})
    assert json.loads((tmp_path/'common_loop_receipt.json').read_text())==common_receipt
    wrapped=json.loads((tmp_path/'receipt.json').read_text())
    assert wrapped['optimizer_executed'] and wrapped['paid_selector_invocations']==1
    assert wrapped['common_loop_receipt_sha256']==runner.common.file_hash(tmp_path/'common_loop_receipt.json')


@pytest.fixture
def reporter():
    path=Path(__file__).resolve().parents[1]/'scripts/report_stage6d_service.py'
    spec=importlib.util.spec_from_file_location('stage6d_service_report_test',path)
    module=importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def selector_case(method='babirusa'):
    active,snapshot=context()
    assessment=assess_snapshot(snapshot,active,method=method,budget=40,seed=2026133998,
        at_ms=1700,max_age_ms=1000)
    item=dict(index=0,seed=2026123998,revision='revised',arm=method,
        scenario='selector_diagnostic',selector_method=method)
    name=f"00_{item['seed']}_revised_{method}"
    case=dict(selector_assessments=[assessment],decision_feature_at_ms=1700,
        public_samples=[snapshot],prescribed_transitions=[])
    return dict(runs=[item]),{name:case}


def test_service_report_replays_native_trace_and_keeps_selected_uninstalled_proposal(reporter):
    plan,cases=selector_case()
    rows=reporter.selector_table(plan,cases)
    assert len(rows)==1 and rows[0]['all_paid_forecasts_replayed']
    assert rows[0]['paid_calls']==40 and rows[0]['selected_changed'] is True
    assert rows[0]['certified_switch'] is False


def test_missing_selector_invocation_is_unidentified_not_zero_cost(reporter):
    plan,_=selector_case()
    row=reporter.selector_table(plan,{})[0]
    assert row['invoked'] is None and row['paid_calls'] is None
    assert row['external_cpu_ms'] is None and row['cpu_charged_proxy_ms'] is None


def test_service_report_rejects_fabricated_proxy_and_changed_selection_context(reporter):
    plan,cases=selector_case()
    case=next(iter(cases.values()))
    original=deepcopy(case)
    case['selector_assessments'][0]['paid_forecasts'][0]['score_ms']+=1
    with pytest.raises(AssertionError):reporter.selector_table(plan,cases)
    cases[next(iter(cases))]=original
    original['decision_feature_at_ms']+=1
    with pytest.raises(AssertionError):reporter.selector_table(plan,cases)


def test_postcutoff_raw_completion_does_not_override_certified_transition_audit(reporter):
    plan,cases=selector_case()
    name,case=next(iter(cases.items()))
    case['administratively_observed_until_ms']=2000
    case['prescribed_transitions']=[dict(completed=True,activate_observed_ms=2100,
        candidate=case['selector_assessments'][0]['candidate'])]
    executed=[dict(name=name,transition=dict(attempted=True,certified=False,event_observed=False))]
    assert reporter.selector_table(plan,cases,executed)[0]['certified_switch'] is False
