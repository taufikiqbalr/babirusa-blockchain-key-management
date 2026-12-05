#!/usr/bin/env python3
"""Report all planned relay policies without imputing unobserved follow-up."""
from __future__ import annotations

import argparse
import json
from pathlib import Path

from report_stage6c_progress import ENDPOINTS, KINDS, LABELS, TIERS, load, save, sha, summarize, table


def report(directory, output):
    directory, output = Path(directory), Path(output)
    plan, receipt = load(directory / 'plan.json'), load(directory / 'receipt.json')
    assert plan['same_runtime_for_all_arms'] and plan['reference_policy'] == 'empty_first'
    assert receipt['source_dependencies_unchanged'] and not receipt['optimizer_executed']
    assert receipt['plan_sha256'] == sha(directory / 'plan.json'), 'execution receipt names a different declared plan'
    output.mkdir(parents=True, exist_ok=False)
    inputs = {name: sha(directory / name) for name in ('plan.json', 'receipt.json')}
    executions = {r['name']: r for r in receipt['runs']}
    summaries, originals, dependencies, resources, named, cases, configurations = [], [], [], [], [], {}, []
    for item in plan['runs']:
        name = f"{item['index']:02d}_{item['seed']}_{item['revision']}_{item['arm']}"
        metadata = {k: item[k] for k in ('index', 'seed', 'revision', 'scenario', 'pair_id', 'arm')}
        metadata['name'] = name
        execution, case, measured = executions.get(name), None, None
        closed = directory / name
        if execution is not None and execution.get('case_sha256') is not None and (closed / 'case.json').is_file():
            case = load(closed / 'case.json')
            assert sha(closed / 'case.json') == execution['case_sha256']
            assert case['prespecified_item'] == item and not case['prescribed_transitions']
            cases[name] = case
            inputs[name + '/case.json'] = sha(closed / 'case.json')
            worker = load(closed / 'worker_receipt.json')
            inputs[name + '/worker_receipt.json'] = sha(closed / 'worker_receipt.json')
            assert worker['relay_settings'] == item['relay_settings'] and worker['relay_policy'] == item['arm']
            assert worker['committee_action'] == 'retain' and not worker['optimizer_executed']
            assert {r['chain'] for r in worker['deployment_configs']} == {'local-0', 'regional-0', 'global-0'}
            for config in worker['deployment_configs']:
                relative = config['chain'] + '.config.json'
                path = closed / relative
                assert sha(path) == config['sha256'], 'assigned configuration changed after worker startup'
                actual = load(path)['stage3']
                assert actual == config['stage3_settings']
                assert all(type(actual[k]) is bool and actual[k] == value for k, value in item['relay_settings'].items())
                inputs[name + '/' + relative] = sha(path)
                configurations.append(dict(**metadata, chain=config['chain'], config_sha256=config['sha256'],
                    relay_settings=item['relay_settings'], worker_config_unchanged=True))
            if execution['extraction_passed']:
                assert execution['prefix_audit_passed']
                measured = load(closed / 'finality_v2.json')
                inputs[name + '/finality_v2.json'] = sha(closed / 'finality_v2.json')
                assert measured['source_sha256']['case.json'] == execution['case_sha256']
                assert measured['original_journals_and_sidecars_unchanged']
                ids = {r['operation_id'] for r in case['cohort'] if case['cohort_tags'][r['operation_id']] == 'postdecision'}
                keys = [(r['operation_id'], r['tier'], r['endpoint']) for r in measured['original_endpoints']]
                assert len(keys) == len(set(keys)) and set(keys) == {(oid, tier, ep) for oid in ids for tier in TIERS for ep in ENDPOINTS}
                originals.extend(dict(**metadata, **r) for r in measured['all_original_endpoints'])
                dependencies.extend(dict(**metadata, **r) for r in measured['dependency_coverage'])
            if (closed / 'resources.json').is_file():
                inputs[name + '/resources.json'] = sha(closed / 'resources.json')
                resources.extend(dict(**metadata, **r) for r in load(closed / 'resources.json'))
            for node, status in case.get('statuses', {}).items():
                telemetry = status.get('runtime', {}).get('observations', {})
                for operation, value in telemetry.get('core_cpu_ms', {}).items():
                    named.append(dict(**metadata, node=node, tier=node.split('-')[0], operation=operation,
                        named_cpu_ms=value, calls=telemetry.get('core_calls', {}).get(operation),
                        scope='overlapping named counters at postcutoff status; not additive process CPU or within-window totals'))
        events = [] if case is None else case['events']
        dispatched = {e['operation_id'] for e in events if e['kind'] == 'dispatch'}
        acknowledged = {e['operation_id'] for e in events if e['kind'] == 'admission_response'}
        offered = [] if case is None else [r for r in case['cohort'] if case['cohort_tags'][r['operation_id']] == 'postdecision']
        primary = [r for r in item['issues'] if r['cohort'] == 'postdecision']
        for ep in ENDPOINTS:
            for tier in TIERS:
                for kind in ('all',) + KINDS:
                    rows = [] if measured is None else [r for r in measured['original_endpoints'] if r['tier'] == tier
                        and r['endpoint'] == ep and (kind == 'all' or r['kind'] == kind)]
                    intended = [r for r in primary if kind == 'all' or r['kind'] == kind]
                    ids = {r['operation_id'] for r in offered if kind == 'all' or r['kind'] == kind}
                    summaries.append(dict(**metadata, endpoint=ep, tier=tier, kind=kind,
                        executed=execution is not None, completed=False if execution is None else execution['completed'],
                        archived_case_available=case is not None,
                        execution_error=None if execution is None else execution.get('error'),
                        prefix_audit_passed=False if execution is None else execution['prefix_audit_passed'],
                        **summarize(rows, planned=len(intended), dispatched=len(ids & dispatched), acknowledged=len(ids & acknowledged))))
    contrasts = policy_contrasts(plan, summaries)
    aggregate = policy_aggregate(plan, summaries)
    for name, rows in (('all_original_endpoints', originals), ('arm_tier_kind_summaries', summaries),
                      ('policy_contrasts', contrasts), ('policy_aggregate', aggregate), ('process_resources', resources),
                      ('nested_named_cpu', named), ('assigned_configurations', configurations), ('dependency_coverage', dependencies)):
        table(output, name, rows)
    plots(output, plan, summaries, aggregate)
    fmt = lambda v: 'unidentified' if v is None else f'{v:.2f}'
    lines = ['# Stage 6e: same-runtime relay-policy comparison', '',
        f"Administrative completion: {sum(r['completed'] for r in receipt['runs'])}/{plan['run_count']} planned arms; "
        f"executed {len(receipt['runs'])}; entire campaign completed: {receipt['completed']}.", '',
        'Four explicitly assigned relay policies use the identical runtime and retained committees. The predeclared primary reference is empty_first. '
        'Each of three fresh seeded blocks has four policy arms, twelve planned originals per arm (three warmup and nine primary), '
        'a 25-second cutoff and eight-second per-original deadline. No optimizer runs in this study.', '',
        'The full_all arm attaches every proof, empty_first is the historical Stage 6d request policy, coldaware_first_full sends a full proof '
        'on the first durable delivery attempt. duplex_empty_first freshly verifies the exact parent receipt before and after processing its attachments. '
        'Historical attachments may remain unprocessed only when they exactly match ORDERs already present in the verified durable history. '
        'Advancing own-chain and foreign-chain ORDERs are always preserved and passed to the ordinary evidence installer. '
        'Uncertain, malformed or differently signed historical attachments use the full legacy import path. '
        'This is not signature-result caching or wholesale history omission; certificate and application checks remain authoritative.', '',
        'H8 is min(observed latency, 8 seconds), or the eight-second cap for a mature censored record. A cap is not completion. '
        'Missing or unexposed follow-up has unidentified cost. Admission acknowledgements are not finality. Both timestamp endpoints '
        'are unsigned observation upper bounds. These synthetic shared-host blocks do not establish capacity or optimizer superiority.', '',
        '| Policy | Endpoint | Primary planned | Dispatched | Timely | Observed | Unidentified costs | Global H8 mean (ms) |',
        '|---|---|---:|---:|---:|---:|---:|---:|']
    for row in aggregate:
        if row['tier'] == 'global' and row['kind'] == 'all':
            lines.append(f"| {row['arm']} | {LABELS[ENDPOINTS.index(row['endpoint'])]} | {row['planned']} | {row['dispatched']} | "
                f"{row['timely']} | {row['observed']} | {row['unidentified_cost']} | {fmt(row['h8_mean_ms'])} |")
    lines += ['', 'Counts are pooled descriptively within each predeclared policy. There are three independent assigned blocks, '
        'not 27 independent records or replicated validators. Every seed-specific comparison and negative outcome remains in the tables.', '',
        '![All block-specific global H8 costs](global_h8_by_block.png)', '', '[Vector PDF](global_h8_by_block.pdf)', '',
        '![Timely lifecycle records at every tier](timely_lifecycles.png)', '', '[Vector PDF](timely_lifecycles.pdf)', '',
        '| Seed | Alternative | Endpoint | Reference H8 (ms) | Alternative H8 (ms) | Reduction (ms) | Timely ref./alt. | Complete block pair |',
        '|---|---|---|---:|---:|---:|---|---|']
    for row in contrasts:
        if row['tier'] == 'global':
            lines.append(f"| {row['seed']} | {row['alternative_policy']} | {LABELS[ENDPOINTS.index(row['endpoint'])]} | "
                f"{fmt(row['reference_h8_mean_ms'])} | {fmt(row['alternative_h8_mean_ms'])} | {fmt(row['restricted_cost_reduction_ms'])} | "
                f"{row['reference_timely']}/{row['alternative_timely']} | {row['complete_pair']} |")
    lines += ['', 'Process CPU covers disjoint recorded process intervals. Checkpoint RPC JSON byte counts are a network subset. '
        'Named CPU counters may overlap and are collected after the cutoff; they are retained separately and never summed into process CPU.', '',
        '[All originals including warmup](all_original_endpoints.csv) · [Every planned arm/tier/lifecycle](arm_tier_kind_summaries.csv) · '
        '[Every predeclared reference contrast](policy_contrasts.csv) · [Descriptive policy aggregates](policy_aggregate.csv) · '
        '[Process resources](process_resources.csv) · [Separate named counters](nested_named_cpu.csv) · '
        '[Assigned configuration hashes](assigned_configurations.csv) · [Upstream dependency coverage](dependency_coverage.csv)', '']
    (output / 'REPORT.md').write_text('\n'.join(lines))
    save(output / 'receipt.json', dict(schema='stage6e/same-runtime-relay-policy-report/v1',
        input_sha256=inputs, renderer_sha256=sha(__file__), unknown_costs_preserved=True,
        optimizer_executed=False, reference_policy=plan['reference_policy'],
        output_sha256={p.name: sha(p) for p in sorted(output.iterdir()) if p.is_file()}))


def policy_contrasts(plan, summaries):
    reference = plan['reference_policy']
    result = []
    for seed in sorted({r['seed'] for r in plan['runs']}):
        for ep in ENDPOINTS:
            for tier in TIERS:
                rows = {r['arm']: r for r in summaries if r['seed'] == seed and r['endpoint'] == ep
                        and r['tier'] == tier and r['kind'] == 'all'}
                before = rows[reference]
                for policy in plan['policies']:
                    if policy == reference:
                        continue
                    after = rows[policy]
                    a, b = before['h8_mean_ms'], after['h8_mean_ms']
                    result.append(dict(seed=seed, endpoint=ep, tier=tier, reference_policy=reference,
                        alternative_policy=policy, reference_h8_mean_ms=a, alternative_h8_mean_ms=b,
                        restricted_cost_reduction_ms=None if a is None or b is None else a-b,
                        reference_timely=before['timely'], alternative_timely=after['timely'],
                        reference_observed=before['observed'], alternative_observed=after['observed'],
                        primary_planned_each=before['planned'], complete_pair=all(
                            r['completed'] and r['prefix_audit_passed'] and r['execution_error'] is None
                            and r['h8_mean_ms'] is not None for r in (before, after))))
    return result


def policy_aggregate(plan, summaries):
    result = []
    for policy in plan['policies']:
        for ep in ENDPOINTS:
            for tier in TIERS:
                for kind in ('all',) + KINDS:
                    rows = [r for r in summaries if (r['arm'], r['endpoint'], r['tier'], r['kind']) == (policy, ep, tier, kind)]
                    planned = sum(r['planned'] for r in rows)
                    identified = all(r['h8_mean_ms'] is not None for r in rows)
                    result.append(dict(arm=policy, endpoint=ep, tier=tier, kind=kind,
                        blocks=len(rows), completed_arms=sum(r['completed'] for r in rows),
                        **{key: sum(r[key] for r in rows) for key in ('planned', 'endpoint_rows', 'dispatched',
                            'admission_acknowledged', 'observed', 'timely', 'late_observed', 'mature_censored',
                            'planned_after_stop', 'unidentified_cost')},
                        h8_mean_ms=sum(r['h8_mean_ms'] * r['planned'] for r in rows) / planned if identified and planned else None))
    return result


def plots(output, plan, summaries, aggregate):
    import matplotlib
    matplotlib.use('Agg')
    import matplotlib.pyplot as plt
    policies, seeds = list(plan['policies']), sorted({r['seed'] for r in plan['runs']})
    colors = ['#475569', '#2563eb', '#c2410c', '#15803d']
    display = {'full_all': 'Full proof', 'empty_first': 'Empty first',
               'coldaware_first_full': 'Cold first', 'duplex_empty_first': 'Duplex'}

    def finish(fig, name):
        fig.tight_layout(rect=(0, 0, 1, .96))
        fig.savefig(output / (name + '.png'), dpi=200)
        fig.savefig(output / (name + '.pdf'))
        plt.close(fig)

    fig, axes = plt.subplots(len(seeds), 2, figsize=(12, 3.0 * len(seeds)), squeeze=False, sharey=True)
    for i, seed in enumerate(seeds):
        for col, ep in enumerate(ENDPOINTS):
            ax = axes[i, col]
            for index, policy in enumerate(policies):
                row = next(r for r in summaries if (r['seed'], r['arm'], r['endpoint'], r['tier'], r['kind'])
                           == (seed, policy, ep, 'global', 'all'))
                value = row['h8_mean_ms']
                if value is None:
                    ax.text(index, .3, 'unidentified', rotation=90, ha='center', color=colors[index])
                else:
                    ax.scatter(index, value / 1000, s=65, color=colors[index])
                    ax.annotate(f"{row['timely']}/{row['planned']} timely", (index, value / 1000),
                                xytext=(0, 10), textcoords='offset points', ha='center', fontsize=8)
            ax.set(title=f'{seed}: {LABELS[col]}', ylabel='Global H8 mean (seconds)',
                   xticks=range(len(policies)), xticklabels=[display[p] for p in policies], ylim=(0, 9.2), xlim=(-.5, len(policies) - .5))
            ax.tick_params(axis='x', labelrotation=16)
            ax.axhline(8, color='#94a3b8', linestyle=':', linewidth=1)
            ax.grid(axis='y', alpha=.2)
    fig.suptitle('Same runtime; complete 0–8 s restricted-cost scale; an 8 s cap does not mean completion')
    finish(fig, 'global_h8_by_block')
    fig, axes = plt.subplots(3, 2, figsize=(12, 9), squeeze=False, sharey=True)
    for row_index, tier in enumerate(TIERS):
        for col, ep in enumerate(ENDPOINTS):
            ax = axes[row_index, col]
            for j, policy in enumerate(policies):
                rows = [next(r for r in aggregate if (r['arm'], r['endpoint'], r['tier'], r['kind']) == (policy, ep, tier, kind)) for kind in KINDS]
                xs = [i + (j - 1.5) * .19 for i in range(3)]
                ax.bar(xs, [r['timely'] for r in rows], width=.18, color=colors[j], label=display[policy])
                for x, r in zip(xs, rows):
                    if r['unidentified_cost']:
                        ax.text(x, r['timely'] + .15, '?', ha='center')
            ax.set(title=f'{tier}: {LABELS[col]}', xticks=range(3), xticklabels=KINDS,
                   ylabel='Timely originals / 9 planned per kind', ylim=(0, 10.3))
            ax.grid(axis='y', alpha=.2)
            if row_index == 0 and col == 0:
                ax.legend(fontsize=8, frameon=False)
    fig.suptitle('Three blocks per policy; ? indicates unidentified follow-up; all planned records retained')
    finish(fig, 'timely_lifecycles')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--input', type=Path, required=True)
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    report(args.input, args.output)


if __name__ == '__main__':
    main()
