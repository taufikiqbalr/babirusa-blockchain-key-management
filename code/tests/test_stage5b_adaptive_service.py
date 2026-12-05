"""The new policy experiment changes neither the old harness nor its cohorts."""
from collections import Counter
from copy import deepcopy
import importlib.util
from pathlib import Path

import pytest

from abobft.stage5b.adaptive_service import adaptive_service_plan


def test_frozen_factorial_has_complete_shared_fault_and_original_traces():
    plan=adaptive_service_plan('profile-identity')
    assert len(plan['runs'])==16
    assert len({(r['seed'],r['policy_model'],r['method']) for r in plan['runs']})==16
    assert Counter(r['policy_model'] for r in plan['runs'])=={'legacy':8,'measured':8}
    for seed in {r['seed'] for r in plan['runs']}:
        group=[r for r in plan['runs'] if r['seed']==seed]
        assert len({r['trace_id'] for r in group})==1
        fields=('case','delay_seconds','issues','offered_window_ms','drain_ms','deadline_ms','fault')
        assert all(all(row[key]==group[0][key] for key in fields) for row in group)
        assert all(entry['offset_ms']+row['deadline_ms']<=row['offered_window_ms']+row['drain_ms'] for row in group for entry in row['issues'])


def test_plan_order_is_outcome_free_and_never_reuses_stage5_trace_ids():
    first=adaptive_service_plan('p1')
    second=adaptive_service_plan('p2')
    assert first['runs']==second['runs']
    assert first['profile_id']!=second['profile_id']
    assert all(r['seed'] in (2026110701,2026110702) for r in first['runs'])


def test_runner_rejects_selected_cells_and_changed_workloads():
    script=Path(__file__).resolve().parents[1]/'scripts/run_stage5b_adaptive_service.py'
    spec=importlib.util.spec_from_file_location('stage5b_service_runner',script)
    module=importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    complete=adaptive_service_plan('fixed-profile')
    module.validate_plan(complete,'fixed-profile')
    subset=deepcopy(complete)
    subset['runs'].pop()
    subset['run_count']=len(subset['runs'])
    with pytest.raises(ValueError,match='complete predeclared'):
        module.validate_plan(subset,'fixed-profile')
    changed=deepcopy(complete)
    changed['runs'][0]['issues'][0]['offset_ms']=100
    with pytest.raises(ValueError,match='complete predeclared'):
        module.validate_plan(changed,'fixed-profile')
