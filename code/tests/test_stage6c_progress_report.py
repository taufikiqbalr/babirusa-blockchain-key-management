"""Report incomplete follow-up without substituting fabricated caps or zeros."""
import importlib.util
import json
from pathlib import Path

import pytest


@pytest.fixture
def report_module():
    path = Path(__file__).resolve().parents[1]/"scripts/report_stage6c_progress.py"
    spec = importlib.util.spec_from_file_location("stage6c_progress_report_contract", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def endpoint(*, observed, duration, mature, after=False, cost=None):
    return dict(event_observed=observed, duration_ms=duration, horizon_ms=8000,
                mature_followup=mature, planned_after_stop=after, restricted_cost_ms=cost)


def test_missing_or_unexposed_followup_keeps_cost_unidentified(report_module):
    rows = [endpoint(observed=True,duration=300,mature=True,cost=300),
            endpoint(observed=False,duration=None,mature=False,after=True,cost=None)]
    summary=report_module.summarize(rows,planned=2,dispatched=1,acknowledged=0)
    assert summary["h8_mean_ms"] is None and summary["unidentified_cost"] == 1
    assert summary["planned_after_stop"] == 1 and summary["mature_censored"] == 0
    assert summary["timely"] == summary["observed"] == summary["dispatched"] == 1
    assert summary["admission_acknowledged"] == 0


def test_late_observation_and_mature_censor_have_same_cap_but_distinct_outcomes(report_module):
    rows = [endpoint(observed=True,duration=10000,mature=True,cost=8000),
            endpoint(observed=False,duration=11000,mature=True,cost=8000)]
    summary=report_module.summarize(rows,planned=2,dispatched=2,acknowledged=2)
    assert summary["h8_mean_ms"] == 8000
    assert summary["timely"] == 0 and summary["late_observed"] == summary["mature_censored"] == 1
    assert summary["observed"] == 1 and summary["unidentified_cost"] == 0
    missing=report_module.summarize(rows[:1],planned=2,dispatched=2,acknowledged=2)
    assert missing["h8_mean_ms"] is None and missing["unidentified_cost"] == 1


def test_worker_start_failure_and_unexecuted_arm_retain_planned_denominators(report_module,tmp_path,monkeypatch):
    root=tmp_path/"input";root.mkdir()
    runs=[]
    for index, revision in enumerate(("baseline","revised")):
        runs.append(dict(index=index,seed=123,revision=revision,scenario="matched_progress",
            pair_id="failed-worker-pair",arm="retain",issues=[dict(cohort="postdecision",kind=kind)
            for kind in ("register","rotate","revoke") for _ in range(3)]))
    name="00_123_baseline_retain"
    (root/"plan.json").write_text(json.dumps(dict(runs=runs,run_count=2)))
    (root/"receipt.json").write_text(json.dumps(dict(completed=False,source_dependencies_unchanged=True,
        runs=[dict(name=name,completed=False,prefix_audit_passed=False,extraction_passed=False,
                   error="worker startup failed",transition=None)])))
    monkeypatch.setattr(report_module,"plots",lambda *args:None)
    out=tmp_path/"report"
    report_module.report(root,out)
    rows=json.loads((out/"arm_tier_kind_summaries.json").read_text())
    selected=[r for r in rows if r["tier"]=="global" and r["kind"]=="all"
              and r["endpoint"]=="active_committee_qc"]
    assert len(selected)==2
    for row in selected:
        assert row["planned"]==row["unidentified_cost"]==9
        assert row["endpoint_rows"]==row["dispatched"]==row["admission_acknowledged"]==0
        assert row["h8_mean_ms"] is None and row["archived_case_available"] is False
    assert selected[0]["executed"] and selected[0]["execution_error"]=="worker startup failed"
    assert selected[1]["executed"] is False
    pairs=json.loads((out/"paired_runtime_contrasts.json").read_text())
    assert all(r["restricted_cost_reduction_ms"] is None and r["complete_pair"] is False for r in pairs)
    assert "unidentified" in (out/"REPORT.md").read_text()
