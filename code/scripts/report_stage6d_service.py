#!/usr/bin/env python3
"""Report every planned Stage6c arm; incomplete follow-up remains unidentified."""
from __future__ import annotations

import argparse
import csv
from hashlib import sha256
import json
from pathlib import Path
import statistics

ENDPOINTS = ("active_committee_qc", "fixed_remote_v01_poll")
LABELS = ("Active-committee QC observation", "Fixed-v01 remote visibility")
TIERS = ("local", "regional", "global")
KINDS = ("register", "rotate", "revoke")


def load(path):
    return json.loads(Path(path).read_text())


def sha(path):
    result = sha256()
    with Path(path).open("rb") as stream:
        for block in iter(lambda: stream.read(1024*1024), b""):
            result.update(block)
    return result.hexdigest()


def save(path, value):
    Path(path).write_text(json.dumps(value, indent=2, sort_keys=True, allow_nan=False)+"\n")


def table(out, name, rows):
    save(out/(name+".json"), rows)
    fields = list(dict.fromkeys(k for row in rows for k in row))
    with (out/(name+".csv")).open("x", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=fields)
        writer.writeheader()
        for row in rows:
            writer.writerow({k: json.dumps(v, sort_keys=True) if isinstance(v, (dict, list)) else v
                             for k, v in row.items()})


def summarize(rows, *, planned, dispatched, acknowledged):
    costs = [row["restricted_cost_ms"] for row in rows]
    return dict(planned=planned, endpoint_rows=len(rows), dispatched=dispatched,
        admission_acknowledged=acknowledged,
        observed=sum(row["event_observed"] for row in rows),
        timely=sum(row["event_observed"] and row["duration_ms"] <= row["horizon_ms"] for row in rows),
        late_observed=sum(row["event_observed"] and row["duration_ms"] > row["horizon_ms"] for row in rows),
        mature_censored=sum(not row["event_observed"] and row["mature_followup"] for row in rows),
        planned_after_stop=sum(row["planned_after_stop"] for row in rows),
        unidentified_cost=planned-sum(value is not None for value in costs),
        h8_mean_ms=statistics.fmean(costs) if len(costs) == planned and all(value is not None for value in costs) else None)


def report(directory, output):
    directory, output = Path(directory), Path(output)
    plan = load(directory/"plan.json")
    receipt = load(directory/"receipt.json")
    assert receipt["source_dependencies_unchanged"], "source changed during experiment"
    output.mkdir(parents=True, exist_ok=False)
    input_hashes = {"plan.json": sha(directory/"plan.json"), "receipt.json": sha(directory/"receipt.json")}
    executed = {row["name"]: row for row in receipt["runs"]}
    summaries, originals, dependencies, usage, nested = [], [], [], [], []
    cases = {}
    for item in plan["runs"]:
        name = f"{item['index']:02d}_{item['seed']}_{item['revision']}_{item['arm']}"
        common = {k: item[k] for k in ("index", "seed", "revision", "scenario", "pair_id", "arm")}
        common["name"] = name
        primary = [entry for entry in item["issues"] if entry["cohort"] == "postdecision"]
        row = executed.get(name)
        measured, case = None, None
        case_file = directory/name/"case.json"
        if row is not None and row.get("case_sha256") is not None and case_file.is_file():
            closed = directory/name
            case = load(closed/"case.json")
            assert sha(closed/"case.json") == row["case_sha256"]
            assert case["prespecified_item"] == item, "saved case differs from its planned intervention"
            input_hashes[name+"/case.json"] = sha(closed/"case.json")
            cases[name] = case
            if row["extraction_passed"]:
                assert row["prefix_audit_passed"], "extracted endpoints require a valid signed-prefix audit"
                measured = load(closed/"finality_v2.json")
                assert measured["source_sha256"]["case.json"] == row["case_sha256"]
                assert measured["original_journals_and_sidecars_unchanged"]
                identities = {op["operation_id"] for op in case["cohort"]
                    if case["cohort_tags"].get(op["operation_id"]) == "postdecision"}
                endpoint_keys = [(r["operation_id"],r["tier"],r["endpoint"]) for r in measured["original_endpoints"]]
                assert len(endpoint_keys) == len(set(endpoint_keys)), "repeated original endpoint"
                assert set(endpoint_keys) == {(identity,tier,endpoint) for identity in identities
                    for tier in TIERS for endpoint in ENDPOINTS}, "incomplete original endpoint denominator"
                input_hashes[name+"/finality_v2.json"] = sha(closed/"finality_v2.json")
                originals += [dict(**common, **value) for value in measured["all_original_endpoints"]]
                dependencies += [dict(**common, **value) for value in measured["dependency_coverage"]]
            resource_file = closed/"resources.json"
            if resource_file.exists():
                input_hashes[name+"/resources.json"] = sha(resource_file)
                usage += [dict(**common, **value) for value in load(resource_file)]
            for node, status in case.get("statuses", {}).items():
                observations = status.get("runtime", {}).get("observations", {})
                for operation, value in observations.get("core_cpu_ms", {}).items():
                    nested.append(dict(**common, node=node, tier=node.split("-")[0], operation=operation,
                        named_cpu_ms=value, calls=observations.get("core_calls", {}).get(operation),
                        scope="nested named counters at postcutoff status; not additive process CPU or a within-window total"))
        events = [] if case is None else case.get("events", [])
        dispatched = {e["operation_id"] for e in events if e["kind"] == "dispatch"}
        acknowledged = {e["operation_id"] for e in events if e["kind"] == "admission_response"}
        offered = [] if case is None else [op for op in case["cohort"]
            if case["cohort_tags"].get(op["operation_id"]) == "postdecision"]
        for endpoint in ENDPOINTS:
            for tier in TIERS:
                for kind in ("all",)+KINDS:
                    selected = [] if measured is None else [r for r in measured["original_endpoints"]
                        if r["endpoint"] == endpoint and r["tier"] == tier and (kind == "all" or r["kind"] == kind)]
                    intended = [e for e in primary if kind == "all" or e["kind"] == kind]
                    identities = {op["operation_id"] for op in offered if kind == "all" or op["kind"] == kind}
                    summaries.append(dict(**common, endpoint=endpoint, tier=tier, kind=kind,
                        executed=row is not None, completed=False if row is None else row["completed"],
                        archived_case_available=case is not None, execution_error=None if row is None else row.get("error"),
                        prefix_audit_passed=False if row is None else row["prefix_audit_passed"],
                        certified_switch=False if row is None else (row.get("transition") or {}).get("certified", False),
                        **summarize(selected, planned=len(intended), dispatched=len(identities & dispatched),
                                    acknowledged=len(identities & acknowledged))))
    contrasts = []
    seeds = sorted({row["seed"] for row in plan["runs"] if row["scenario"] == "matched_progress"})
    for seed in seeds:
        for endpoint in ENDPOINTS:
            for tier in TIERS:
                selected = {r["revision"]: r for r in summaries if r["scenario"] == "matched_progress"
                    and r["seed"] == seed and r["endpoint"] == endpoint and r["tier"] == tier and r["kind"] == "all"}
                before, after = selected["baseline"], selected["revised"]
                a, b = before["h8_mean_ms"], after["h8_mean_ms"]
                contrasts.append(dict(seed=seed, endpoint=endpoint, tier=tier,
                    baseline_h8_mean_ms=a, revised_h8_mean_ms=b,
                    restricted_cost_reduction_ms=None if a is None or b is None else a-b,
                    baseline_timely=before["timely"], revised_timely=after["timely"],
                    baseline_observed=before["observed"], revised_observed=after["observed"],
                    primary_planned_each=before["planned"],
                    complete_pair=before["completed"] and after["completed"]))
    for name, rows in (("all_original_endpoints", originals), ("arm_tier_kind_summaries", summaries),
            ("paired_runtime_contrasts", contrasts), ("dependency_coverage", dependencies),
            ("process_resources", usage), ("nested_named_cpu", nested)):
        table(output, name, rows)
    selector_rows=selector_table(plan,cases,receipt['runs'])
    table(output,"paid_selector_assessments",selector_rows)
    plots(output, plan, cases, summaries, originals, contrasts, seeds)
    fmt = lambda value: "unidentified" if value is None else f"{value:.2f}"
    lines = ["# Stage 6d: common-runtime progress and separate paid-selector diagnostics", "",
        "This experiment compares a frozen common runtime with a repaired runtime. Optimizers run only in the separate one-block selector diagnostic; no learned gate, key cache or MARL runs. "
        "It does not establish Babirusa superiority or prove a new consensus protocol. Historical failures remain unchanged.", "",
        f"Phase: {plan.get('phase',1)}. Baseline: {plan.get('baseline_description','preserved pre-repair Stage 6b runtime')}. "
        "Results from successive development phases must not be pooled as independent validation blocks.", "",
        f"Administrative completion: {sum(r['completed'] for r in receipt['runs'])}/{plan['run_count']} planned arms. "
        f"Executed arms: {len(receipt['runs'])}. Entire campaign completed: {receipt['completed']}.", "",
        f"The primary comparison uses {plan['matched_pairs']} paired seeds, retained committees, 12 planned originals per run (three warmup and nine primary), "
        "a fixed 25-second cutoff and H8. Revision order is seeded before execution. All tiers, kind-specific results and planned denominators remain. "
        "The separate four-selector block and synchronized burst use a quieter warmup and are not pooled into this comparison.", "",
        "H8 means min(observed latency, 8 seconds), or the eight-second cap for a mature censored record. A cap is not completion. "
        "Missing or unexposed follow-up has unidentified cost. Admission acknowledgements are not finality, and an RPC timeout does not prove non-admission. "
        "QC and reader timestamps are unsigned upper-bound observations. Replicated copies and individual records are not independent experimental blocks.", "",
        "## Matched global service", "",
        "| Seed | Endpoint | Baseline H8 mean (ms) | Revised H8 mean (ms) | Reduction (ms) | Timely baseline/revised (of 9 each) | Observed baseline/revised | Complete pair |",
        "|---|---|---:|---:|---:|---|---|---|"]
    for row in contrasts:
        if row["tier"] == "global":
            label = LABELS[ENDPOINTS.index(row["endpoint"])]
            lines.append(f"| {row['seed']} | {label} | {fmt(row['baseline_h8_mean_ms'])} | {fmt(row['revised_h8_mean_ms'])} | "
                f"{fmt(row['restricted_cost_reduction_ms'])} | {row['baseline_timely']}/{row['revised_timely']} | "
                f"{row['baseline_observed']}/{row['revised_observed']} | {row['complete_pair']} |")
    lines += ["", "![Every matched global endpoint](paired_global_h8.png)", "",
        "[Vector PDF](paired_global_h8.pdf)", "", "![Timely service by operation and tier](timely_by_kind_and_tier.png)", "",
        "[Vector PDF](timely_by_kind_and_tier.pdf)", "", "![Global visibility over time](global_visibility_trajectories.png)", "",
        "[Vector PDF](global_visibility_trajectories.pdf)", "", "## Separate integration and concurrency checks", "",
        "| Scenario | Revision | Arm | Endpoint | Primary dispatched/planned | Timely | Late observed | Mature censored | Unidentified costs | Certified switch |",
        "|---|---|---|---|---|---:|---:|---:|---:|---|"]
    for row in summaries:
        if row["scenario"] != "matched_progress" and row["tier"] == "global" and row["kind"] == "all":
            lines.append(f"| {row['scenario']} | {row['revision']} | {row['arm']} | {LABELS[ENDPOINTS.index(row['endpoint'])]} | "
                f"{row['dispatched']}/{row['planned']} | {row['timely']} | {row['late_observed']} | {row['mature_censored']} | "
                f"{row['unidentified_cost']} | {row['certified_switch']} |")
    lines += selector_markdown(selector_rows)
    lines += ["", "## Interpretation and reproducibility", "",
        "These few shared-host synthetic pairs measure common runtime engineering changes, with possible host-load and execution-order effects. "
        "They do not establish general capacity, optimizer ranking, effects under Byzantine attacks, or superiority over another BFT engine. "
        "Full-register/rotate/revoke progression must be read from the kind/tier table; successful registration alone is not complete lifecycle service.", "",
        "Process CPU covers disjoint recorded process intervals; checkpoint-RPC JSON bytes are a network subset. Named method CPU counters may overlap "
        "and are collected at postcutoff status. They are listed separately and never summed into process CPU or latency.", "",
        "[Every planned arm/tier/kind summary](arm_tier_kind_summaries.csv) · [All extracted originals, including warmup](all_original_endpoints.csv) · "
        "[Every paired tier contrast](paired_runtime_contrasts.csv) · [Downstream dependencies](dependency_coverage.csv) · "
        "[Disjoint process resources](process_resources.csv) · [Separate named counters](nested_named_cpu.csv)", ""]
    (output/"REPORT.md").write_text("\n".join(lines))
    save(output/"receipt.json", dict(schema="stage6d/service-report/v1", input_sha256=input_hashes,
        renderer_sha256=sha(__file__), optimizer_executed=any(row["invoked"] is True for row in selector_rows), unknown_costs_preserved=True,
        output_sha256={p.name: sha(p) for p in sorted(output.iterdir()) if p.is_file()}))


def plots(output, plan, cases, summaries, originals, contrasts, seeds):
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    plt.rcParams.update({"font.size":9, "pdf.fonttype":42})
    colors = {"baseline":"#a45d14", "revised":"#176c9b"}
    def finish(fig, name):
        fig.tight_layout()
        for extension in ("png", "pdf"):
            fig.savefig(output/(name+"."+extension), dpi=180, bbox_inches="tight")
        plt.close(fig)
    fig, axes = plt.subplots(1,2, figsize=(11,4.6), sharey=True)
    for ax, endpoint, label in zip(axes, ENDPOINTS, LABELS):
        rows = [r for r in contrasts if r["tier"] == "global" and r["endpoint"] == endpoint]
        for revision, offset, marker in (("baseline",-.09,"o"),("revised",.09,"s")):
            for index, row in enumerate(rows):
                value = row[revision+"_h8_mean_ms"]
                if value is not None:
                    ax.scatter(index+offset, value/1000, c=colors[revision], marker=marker,
                        label=revision if index == 0 else None)
                    ax.annotate(f"{row[revision+'_timely']}/9", (index+offset,value/1000),
                        xytext=(0,7 if revision == "revised" else -14), textcoords="offset points", ha="center", fontsize=8)
                else:
                    ax.annotate("unidentified", (index+offset,.35), rotation=90, ha="center", color=colors[revision])
        ax.set(title=label, xticks=range(len(rows)), xticklabels=[str(r["seed"]) for r in rows],
            xlabel="Paired runtime block; labels show timely originals", ylim=(0,8.6))
        ax.tick_params(axis="x", rotation=20)
        ax.grid(axis="y", alpha=.25); ax.legend(frameon=False)
    axes[0].set_ylabel("Mean H8 restricted cost (s); 8 s is not completion")
    fig.suptitle("Common runtime comparison only; all planned primary records retained")
    finish(fig, "paired_global_h8")
    fig, axes = plt.subplots(2,3, figsize=(13,7), sharey=True)
    for row_index, endpoint in enumerate(ENDPOINTS):
        for col, tier in enumerate(TIERS):
            ax = axes[row_index,col]
            for revision, offset in (("baseline",-.19),("revised",.19)):
                values = [sum(r["timely"] for r in summaries if r["scenario"] == "matched_progress"
                    and r["revision"] == revision and r["endpoint"] == endpoint and r["tier"] == tier and r["kind"] == kind) for kind in KINDS]
                ax.bar([i+offset for i in range(3)], values, .36, color=colors[revision], label=revision)
                for i, value in enumerate(values):
                    ax.text(i+offset,value+.13,str(value),ha="center",fontsize=8)
            ax.set(title=f"{tier.title()}: {LABELS[row_index]}", xticks=range(3), xticklabels=KINDS, ylim=(0,len(seeds)*3+1))
            ax.grid(axis="y", alpha=.2)
    axes[0,0].legend(frameon=False)
    axes[0,0].set_ylabel("Timely primary originals")
    axes[1,0].set_ylabel("Timely primary originals")
    fig.suptitle(f"Planned denominator: {len(seeds)*3} records per kind and revision, nested in {len(seeds)} paired blocks; see unidentified costs in table")
    finish(fig,"timely_by_kind_and_tier")
    fig, axes = plt.subplots(len(seeds),2, figsize=(11,3.1*len(seeds)), sharex=True, sharey=True, squeeze=False)
    for index, seed in enumerate(seeds):
        for col, endpoint in enumerate(ENDPOINTS):
            ax = axes[index,col]
            for revision in ("baseline","revised"):
                item = next(r for r in plan["runs"] if r["scenario"] == "matched_progress" and r["seed"] == seed and r["revision"] == revision)
                name=f"{item['index']:02d}_{seed}_{revision}_{item['arm']}"
                case=cases.get(name)
                if case is None:
                    ax.text(.1,.85,f"{revision}: not executed",transform=ax.transAxes)
                    continue
                origin=case["offered_start_ms"]
                stop=(case["administratively_observed_until_ms"]-origin)/1000
                rows=[r for r in originals if r["name"]==name and r["cohort"]=="postdecision"
                    and r["tier"]=="global" and r["endpoint"]==endpoint and r["event_observed"]]
                times=sorted((r["visible_ms"]-origin)/1000 for r in rows)
                ax.step([0]+times+[stop], [0]+list(range(1,len(times)+1))+[len(times)],where="post",
                    color=colors[revision],label=revision)
                if not case["completed"]:
                    ax.axvline(stop,color=colors[revision],linestyle=":")
            ax.set(title=f"{seed}: {LABELS[col]}",ylim=(0,9.6),xlim=(0,25),ylabel="Primary originals observed",xlabel="Seconds from offered origin")
            ax.grid(alpha=.2); ax.legend(frameon=False)
    fig.suptitle("Global observations by fixed cutoff; late and censored outcomes remain distinct in tables")
    finish(fig,"global_visibility_trajectories")


def selector_table(plan,cases,execution_rows=()):
    """Replay every paid proxy outside measured execution; preserve unknowns."""
    from abobft.common import Configuration,digest
    from abobft.stage4.selection import forecast
    from abobft.stage6d.search import audit_trace
    result=[]
    executions={row['name']:row for row in execution_rows}
    for item in plan['runs']:
        if item['scenario']!='selector_diagnostic':
            continue
        name=f"{item['index']:02d}_{item['seed']}_{item['revision']}_{item['arm']}"
        case=cases.get(name)
        assessments=[] if case is None else case.get('selector_assessments',[])
        assert len(assessments)<=1
        assessment=assessments[0] if assessments else None
        row=dict(name=name,seed=item['seed'],method=item['selector_method'],
            invoked=None if assessment is None else assessment['invoked'],paid_calls=None,
            external_cpu_ms=None,cpu_charged_proxy_ms=None,selected_members=None,selected_leader=None,
            selected_changed=None,donation_calls=None,certified_switch=False,
            source_snapshot_digest=None,all_paid_forecasts_replayed=False)
        if assessment is not None and assessment['invoked']:
            active=Configuration.from_dict(assessment['active'])
            native=assessment['result']
            audit=audit_trace(native,assessment['model_snapshot']['nodes'],active,domain_cap=1)
            assert audit==assessment['structural_audit']
            assert assessment['method']==item['selector_method']==native['method']
            assert assessment['assessed_at_ms']==case['decision_feature_at_ms']
            assert assessment['snapshot_digest']==digest(case['public_samples'][0])
            forecasts=assessment['paid_forecasts']
            assert assessment['paid_calls']==native['evaluations']==len(forecasts)
            for paid,recorded in zip(native['evaluation_log'],forecasts):
                expected=forecast(assessment['model_snapshot'],active,tuple(paid['members']),paid['leader'],
                    assessment['policy'],switching=(tuple(paid['members']),paid['leader'])!=(active.members,active.leader))
                assert expected==recorded and abs(paid['score']-expected['score_ms'])<1e-8
            assert assessment['total_forecast_calls']==len(forecasts)+assessment['report_calls']
            if native['selected'] is not None:
                chosen=native['selected']
                expected=forecast(assessment['model_snapshot'],active,tuple(chosen['members']),chosen['leader'],
                    assessment['policy'],switching=(tuple(chosen['members']),chosen['leader'])!=(active.members,active.leader))
                assert expected==assessment['selected_forecast'] and assessment['report_calls']==1
                assert assessment['cpu_charged_proxy_ms']==expected['score_ms']+assessment['external_cpu_ms']
            else:
                assert assessment['report_calls']==0 and assessment['selected_forecast'] is None
            transitions=case.get('prescribed_transitions',[])
            assert len(transitions)<=1 and assessment['candidate']==native['candidate']
            for transition in transitions:
                assert transition['candidate']==native['candidate']
            row.update(paid_calls=len(forecasts),external_cpu_ms=assessment['external_cpu_ms'],
                cpu_charged_proxy_ms=assessment['cpu_charged_proxy_ms'],selected_members=native['members'],
                selected_leader=native['leader'],selected_changed=native['changed'],
                donation_calls=sum(r['operator']=='complementary_family_donation' for r in native['evaluation_log']),
                certified_switch=bool((executions.get(name,{}).get('transition') or {}).get('certified',False)),
                source_snapshot_digest=assessment['snapshot_digest'],all_paid_forecasts_replayed=True)
        result.append(row)
    return result


def selector_markdown(rows):
    lines=['','## Paid-selector invocation and proposal evidence','',
        'This is one prescribed integration block. Each arm measures its own public snapshot. The unchanged engineering proxy is uncalibrated; its selected candidate is a prescribed diagnostic intervention, not an adaptive gain-gate decision. All methods use the same runtime and authorized transition rules. Identical selected configurations provide no selector-mechanism contrast, regardless of small latency differences.','',
        '| Method | Invoked | Paid calls | Whole assessment CPU (ms) | Selected leader | Members | Certified switch |',
        '|---|---|---:|---:|---|---|---|']
    for row in rows:
        cpu='unidentified' if row['external_cpu_ms'] is None else f"{row['external_cpu_ms']:.3f}"
        lines.append(f"| {row['method']} | {row['invoked']} | {row['paid_calls']} | {cpu} | {row['selected_leader']} | {row['selected_members']} | {row['certified_switch']} |")
    lines+=['','[Every planned selector assessment, including missing or unsupported invocations](paid_selector_assessments.csv). Every paid proxy value is replayed after stopped execution; audit CPU is not added to measured search CPU. Transition and end-to-end service costs remain in their own actual observed endpoints.','']
    return lines


if __name__ == "__main__":
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input",type=Path,required=True)
    parser.add_argument("--output",type=Path,required=True)
    args=parser.parse_args()
    report(args.input,args.output)
