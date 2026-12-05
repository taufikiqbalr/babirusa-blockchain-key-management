#!/usr/bin/env python3
"""Report the complete 2x2 workflow comparison, native failures and missing diagnostics."""
from __future__ import annotations

import argparse
from hashlib import sha256
import json
import math
from pathlib import Path

from report_stage6c_progress import ENDPOINTS, KINDS, LABELS, TIERS, load, save, sha, summarize, table
from run_stage6k_service import POLICIES, COMPARISONS


def report(directory, output, *, diagnostic_fixture=False):
    directory, output = Path(directory), Path(output)
    plan, receipt = load(directory / 'plan.json'), load(directory / 'receipt.json')
    assert plan['same_runtime_for_all_arms'] and plan['reference_policy'] == 'workflow_legacy'
    assert plan['policies'] == POLICIES and plan['comparisons'] == [dict(row) for row in COMPARISONS]
    assert plan['run_count'] == len(plan['runs']) == 12
    assert len({(r['seed'], r['arm']) for r in plan['runs']}) == 12
    if diagnostic_fixture:
        assert plan.get('diagnostic_fixture') is True and plan.get('comparative_campaign') is False
        assert plan.get('all_comparative_estimates_withheld') is True
        assert {r['seed'] for r in plan['runs']} == {2026132501, 2026132502, 2026132503}
        assert len(receipt['runs']) == 1
        executed = receipt['runs'][0]
        actual = next(r for r in plan['runs'] if r['seed'] == 2026132501 and r['arm'] == 'workflow_combined')
        actual_name = f"{actual['index']:02d}_{actual['seed']}_{actual['revision']}_{actual['arm']}"
        assert executed['name'] == actual_name
        expected_unrun = {f"{r['index']:02d}_{r['seed']}_{r['revision']}_{r['arm']}" for r in plan['runs']} - {actual_name}
        assert len(expected_unrun) == 11 and set(plan['explicitly_unrun_assignments']) == expected_unrun
        assert receipt.get('diagnostic_fixture') is True and receipt.get('comparative_campaign') is False
    else:
        assert not plan.get('diagnostic_fixture', False), 'diagnostic fixture requires explicit isolated mode'
        assert {r['seed'] for r in plan['runs']} == {2026132001, 2026132002, 2026132003}
    assert receipt['source_dependencies_unchanged'] and not receipt['optimizer_executed']
    assert receipt['plan_sha256'] == sha(directory / 'plan.json'), 'execution receipt names a different declared plan'
    output.mkdir(parents=True, exist_ok=False)
    inputs = {name: sha(directory / name) for name in ('plan.json', 'receipt.json')}
    executions = {r['name']: r for r in receipt['runs']}
    summaries, originals, dependencies, resources, named, cases, configurations, diagnostics = [], [], [], [], [], {}, [], []
    native_rows, statuses, finalized_batches = [], [], []
    for item in plan['runs']:
        name = f"{item['index']:02d}_{item['seed']}_{item['revision']}_{item['arm']}"
        metadata = {k: item[k] for k in ('index', 'seed', 'revision', 'scenario', 'pair_id', 'arm')}
        metadata['name'] = name
        metadata['compact_receipts'] = item['compact_receipts']
        metadata['pipeline_settings'] = item['pipeline_settings']
        metadata['atomic_settings'] = item['atomic_settings']
        metadata['history_settings'] = item['history_settings']
        metadata['workflow_settings'] = item['workflow_settings']
        execution, case, measured = executions.get(name), None, None
        closed = directory / name
        if execution is not None and execution.get('case_sha256') is not None and (closed / 'case.json').is_file():
            case = load(closed / 'case.json')
            assert sha(closed / 'case.json') == execution['case_sha256']
            assert case['prespecified_item'] == item and not case['prescribed_transitions']
            assert case['observer_version'] == plan['observer_revision']
            cases[name] = case
            inputs[name + '/case.json'] = sha(closed / 'case.json')
            worker = load(closed / 'worker_receipt.json')
            inputs[name + '/worker_receipt.json'] = sha(closed / 'worker_receipt.json')
            assert worker['native_exit_audit'] == case['native_exit_audit']
            assert worker['fault_handler_environment'] == '1'
            native_rows.extend(check_native_audit(closed, metadata, worker, case, inputs))
            assert worker['relay_settings'] == item['relay_settings']
            assert type(worker['compact_receipts']) is bool and worker['compact_receipts'] == item['compact_receipts']
            assert worker['pipeline_settings'] == item['pipeline_settings']
            assert worker['atomic_settings'] == item['atomic_settings']
            assert worker['history_settings'] == item['history_settings']
            assert worker['workflow_settings'] == item['workflow_settings']
            assert worker['native_settings'] == item['native_settings']
            assert worker['mechanism_settings'] == item['mechanism_settings'] and worker['service_policy'] == item['arm']
            assert worker['observer_revision'] == plan['observer_revision']
            assert worker['runtime_id'] == item['runtime_id'] and worker['node_module'] == 'abobft.stage6k.node'
            assert worker['node_module_sha256'] == plan['source_manifests']['revised']['src/abobft/stage6k/node.py']
            assert worker['observer_sha256'] == plan['source_manifests']['revised']['src/abobft/stage6k/observer.py']
            assert len(worker['node_commands']) == 24
            assert worker['committee_action'] == 'retain' and not worker['optimizer_executed']
            assert {r['chain'] for r in worker['deployment_configs']} == {'local-0', 'regional-0', 'global-0'}
            for config in worker['deployment_configs']:
                relative = config['chain'] + '.config.json'
                path = closed / relative
                assert sha(path) == config['sha256'], 'assigned configuration changed after worker startup'
                actual = load(path)['stage3']
                assert actual == config['stage3_settings']
                mechanisms = load(path)['stage6f']
                assert mechanisms == config['stage6f_settings'] == item['mechanism_settings']
                assert all(type(v) is bool for v in mechanisms.values())
                representation = load(path)['stage6g']
                assert representation == config['stage6g_settings'] == {'compact_receipts': item['compact_receipts']}
                assert type(representation['compact_receipts']) is bool
                pipeline = load(path)['stage6h']
                assert pipeline == config['stage6h_settings'] == dict(**item['pipeline_settings'], **item['native_settings'])
                assert all(type(pipeline[k]) is bool for k in item['pipeline_settings'])
                assert type(pipeline['native_restart_limit']) is int and pipeline['native_restart_limit'] == 1
                atomic = load(path)['stage6i']
                assert atomic == config['stage6i_settings'] == item['atomic_settings']
                assert type(atomic['atomic_proof_import']) is bool
                history = load(path)['stage6j']
                assert history == config['stage6j_settings'] == item['history_settings']
                assert all(type(v) is bool for v in history.values())
                workflow = load(path)['stage6k']
                assert workflow == config['stage6k_settings'] == item['workflow_settings']
                assert all(type(workflow[k]) is bool for k in ('batch_intents','ancestry_first_debt'))
                assert type(workflow['batch_max_steps']) is int and workflow['batch_max_steps'] == 4
                assert load(path)['stage5c']['compact_runtime'] is True
                expected_nodes = set(load(path)['addresses'])
                assert expected_nodes <= set(worker['node_commands'])
                for node in expected_nodes:
                    argv = worker['node_commands'][node]
                    assert argv[1:3] == ['-m', 'abobft.stage6k.node']
                    assert argv[argv.index('--node-id') + 1] == node
                    assert Path(argv[argv.index('--config') + 1]).name == relative
                assert all(type(actual[k]) is bool and actual[k] == value for k, value in item['relay_settings'].items())
                inputs[name + '/' + relative] = sha(path)
                configurations.append(dict(**metadata, chain=config['chain'], config_sha256=config['sha256'],
                    relay_settings=item['relay_settings'], mechanism_settings=item['mechanism_settings'],
                    node_module=worker['node_module'], worker_config_unchanged=True))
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
                resources.extend(dict(**metadata, **r,
                    native_exit_cpu_coverage_unknown=(not worker['native_exit_audit']['complete'] or worker['native_exit_audit']['unexpected_native_exit_count'] > 0),
                    worker_lifetime_cpu_scope='only recorded child intervals; lifetime CPU not established after native exit')
                    for r in load(closed / 'resources.json'))
            for node, status in case.get('statuses', {}).items():
                telemetry = status.get('runtime', {}).get('observations', {})
                for operation, value in telemetry.get('core_cpu_ms', {}).items():
                    named.append(dict(**metadata, node=node, tier=node.split('-')[0], operation=operation,
                        named_cpu_ms=value, calls=telemetry.get('core_calls', {}).get(operation),
                        scope='overlapping named counters at postcutoff status; not additive process CPU or within-window totals'))
        native = None if case is None else case.get('native_exit_audit')
        status_complete = execution is not None and execution['completed'] and execution['prefix_audit_passed'] and execution['extraction_passed'] and execution.get('error') is None
        statuses.append(dict(**metadata, executed=execution is not None,
            completed=status_complete,
            status=('not executed' if execution is None else 'completed' if status_complete else
                    'native failure' if native is not None and native['unexpected_native_exit_count'] else 'technical failure'),
            unexpected_native_exit_count=None if native is None else native['unexpected_native_exit_count'],
            error=None if execution is None else execution.get('error')))
        finalized_batches.extend(finalized_workflow_batches(closed, metadata, item, case, execution, inputs, measured))
        diagnostics.extend(diagnostic_rows(metadata, case, item))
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
    factorial = factorial_contrasts(plan, summaries)
    if diagnostic_fixture:
        contrasts, aggregate, factorial = withhold_comparative_estimates(contrasts, aggregate, factorial)
    representation_summary = receipt_diagnostic_aggregate(plan, diagnostics)
    supervisor_rows = supervisor_resources(plan, native_rows)
    native_coverage = native_assignment_coverage(plan, native_rows)
    for name, rows in (('all_original_endpoints', originals), ('arm_tier_kind_summaries', summaries),
                      ('policy_contrasts', contrasts), ('policy_aggregate', aggregate), ('factorial_contrasts', factorial),
                      ('finalized_workflow_batches', finalized_batches), ('process_resources', resources),
                      ('nested_named_cpu', named), ('assigned_configurations', configurations), ('dependency_coverage', dependencies),
                      ('postcutoff_diagnostics', diagnostics),
                      ('receipt_representation_summary', representation_summary),
                      ('assignment_status', statuses), ('native_supervision', native_rows),
                      ('supervisor_resources', supervisor_rows), ('native_assignment_coverage', native_coverage)):
        table(output, name, rows)
    if diagnostic_fixture:
        diagnostic_status_plot(output, plan, statuses)
    else:
        plots(output, plan, summaries, aggregate, statuses)
    fmt = lambda v: 'unidentified' if v is None else f'{v:.2f}'
    lines = ['# Stage 6k: 2x2 administrative batching and causal debt scheduling', '',
        f"Run completed: {sum(r['completed'] for r in receipt['runs'])}/{plan['run_count']} planned arms; "
        f"executed {len(receipt['runs'])}; entire campaign completed: {receipt['completed']}.", '',
        'Four policies form a predeclared 2x2 comparison: workflow_legacy, batch_only, ancestry_only and workflow_combined. '
        'The primary joint comparison is workflow_combined versus workflow_legacy: global revocation delivery and all-original global H8. '
        'All four matched factor strata and the joint comparison remain alongside the descriptive interaction in all three fresh blocks. '
        'Every arm uses one common revised node, retained committees, identical old relay defaults, twelve planned originals '
        '(three warmup and nine primary), a 25-second cutoff and an eight-second per-original deadline. No optimizer runs.', '',
        'All four arms use the same strongest fair-only Stage6h baseline: fair intent scheduling, ordinary serial relay creation, compact receipt proposal generation, fresh idle deadlines and all-participant voting. Atomic proof import is disabled in every arm. Scoped receive and evidence-page changes are disabled in every arm. The batch_intents flag enables a bounded versioned composition of valid primitives (maximum four steps); ancestry_first_debt enables causal retry readiness and appends new retry turns behind older debt. Every arm uses the same upgraded validity code. Ordinary signatures, rollback, durable evidence, authoritative checkpoint ancestry and exact source-receipt barriers remain. Queue admission remains unfinalized. Native process containment permits at most one restart in every arm, while any unexpected native exit makes the comparative case incomplete even if recovery succeeds. Native crash cause remains unresolved. Quorum thresholds, signature checks, durable locks, epoch transitions '
        'and exact certified source-receipt barriers remain unchanged.', '',
        'The versioned batching schema requires a homogeneous validator/auditor upgrade. Its ACCEPT step explicitly binds a previously finalized source-export ORDER. The preserved historical single-ACCEPT path retains its existing validity rule and does not include that new batch witness requirement. This experiment does not establish a new consensus quorum protocol or general Byzantine cross-layer liveness.', '',
        'The versioned observer extends only the inherited final status RPCs after the existing cutoff. All four arms pay the same '
        'instrumentation. Diagnostics are unsigned snapshots taken after cutoff, cannot establish within-window completion and '
        'are never treated as finalized key or receipt evidence. Missing snapshots/counters are unknown, not zero.', '',
        'H8 is min(observed latency, 8 seconds), or the eight-second cap for a mature censored record. A cap is not completion. '
        'Missing or unexposed follow-up has unidentified cost. Admission acknowledgements are not finality. Both timestamp endpoints '
        'are unsigned observation upper bounds. These synthetic shared-host blocks do not establish capacity or optimizer superiority.', '',
        '| Policy | Endpoint | Primary planned | Dispatched | Timely | Observed | Unidentified costs | Global H8 mean (ms) |',
        '|---|---|---:|---:|---:|---:|---:|---:|']
    for row in aggregate:
        if row['tier'] == 'global' and row['kind'] == 'all':
            lines.append(f"| {row['arm']} | {LABELS[ENDPOINTS.index(row['endpoint'])]} | {row['planned']} | {row['dispatched']} | "
                f"{row['timely']} | {row['observed']} | {row['unidentified_cost']} | {fmt(row['h8_mean_ms'])} |")
    lines += ['', '| Policy | Endpoint | Global revocations planned | Observed | Timely | Unidentified costs |',
        '|---|---|---:|---:|---:|---:|']
    for row in aggregate:
        if row['tier'] == 'global' and row['kind'] == 'revoke':
            lines.append(f"| {row['arm']} | {LABELS[ENDPOINTS.index(row['endpoint'])]} | {row['planned']} | {row['observed']} | {row['timely']} | {row['unidentified_cost']} |")
    lines += ['', 'Counts are pooled descriptively within each predeclared policy. There are three independent assigned blocks, '
        'not 27 independent records or replicated validators. Every seed-specific comparison and negative outcome remains in the tables.', '',
        '![Every planned assignment and failures](assignment_status.png)', '', '[Vector status PDF](assignment_status.pdf)', '',
        '![All block-specific global H8 costs with failed-case markers](global_h8_by_block.png)', '', '[Vector PDF](global_h8_by_block.pdf)', '',
        '![Timely lifecycle records at every tier](timely_lifecycles.png)', '', '[Vector PDF](timely_lifecycles.pdf)', '',
        '| Seed | Reference | Alternative | Contrast | Endpoint | Reference H8 (ms) | Alternative H8 (ms) | Reduction (ms) | Timely ref./alt. | Complete block pair |',
        '|---|---|---|---|---|---:|---:|---:|---|---|']
    for row in contrasts:
        if row['tier'] == 'global' and row['kind'] == 'all':
            lines.append(f"| {row['seed']} | {row['reference_policy']} | {row['alternative_policy']} | {row['contrast_role']} | {LABELS[ENDPOINTS.index(row['endpoint'])]} | "
                f"{fmt(row['reference_h8_mean_ms'])} | {fmt(row['alternative_h8_mean_ms'])} | {fmt(row['restricted_cost_reduction_ms'])} | "
                f"{row['reference_timely']}/{row['alternative_timely']} | {row['complete_pair']} |")
    lines += ['', 'Process CPU covers disjoint recorded process intervals. Checkpoint RPC JSON byte counts are a network subset. '
        'Named CPU counters may overlap and are collected after the cutoff; they are retained separately and never summed into process CPU.', '',
        '[All originals including warmup](all_original_endpoints.csv) · [Every planned arm/tier/lifecycle](arm_tier_kind_summaries.csv) · '
        '[All five predeclared contrasts](policy_contrasts.csv) · [Descriptive policy aggregates](policy_aggregate.csv) · '
        '[All 288 planned native-worker assignments](native_assignment_coverage.csv) · [Separate supervisor parent CPU](supervisor_resources.csv) · [Native supervision and raw exit records](native_supervision.csv) · [Assignment status](assignment_status.csv) · [Process resources](process_resources.csv) · [Separate named counters](nested_named_cpu.csv) · '
        '[Assigned configuration hashes](assigned_configurations.csv) · [Upstream dependency coverage](dependency_coverage.csv) · '
        '[Postcutoff diagnostics including missing snapshots](postcutoff_diagnostics.csv) · '
        '[Actual postcutoff representation counts and bytes](receipt_representation_summary.csv) · [Distinct finalized workflow batch positions](finalized_workflow_batches.csv)', '',
        'Finalized batch counts use fresh protected-copy replay of the signed ORDER union, counted once per chain position through shutdown. A newly added or canonically changed witness counts once; an ordinary later APPLY preserving that witness is not another batch. Step-kind counts and witness bytes therefore report certified operator engagement, not per-replica duplicates, within-window causal gains or CPU savings. Missing or unaudited case prefixes remain unknown.', '',
        'Any unexpected native signal exit fails its comparative case even if containment later restarts it successfully. Original pilot outcomes and every supervisor journal remain bound. Lifetime CPU after a native exit is unknown; recorded child process intervals are not whole-lifetime CPU. The separate supervisor table retains the guardian parent process CPU at its final event, without adding it to child intervals or overlapping method counters; missing final events remain unidentified. '
        'Postcutoff receipt counts sum replica copies of current ledger entries; they are not distinct finalized operations. Ledger bytes describe current state at different progress and do not establish CPU or latency gains. Missing measurements remain unknown. '
        'The three paired fresh blocks are the replications. Interaction is (ancestry_only - workflow_combined) - (workflow_legacy - batch_only) on H8 costs; positive values indicate a larger batching reduction when ancestry scheduling is enabled. It is descriptive, not a significance claim. Earlier Stage6h, Stage6i and Stage6j global revocations remained 0/9 in every arm; those unsuccessful outcomes remain preserved; no refit, reused performance block, significance or deployment-capacity claim is introduced.', '']
    if diagnostic_fixture:
        lines = ['# Development diagnostic fixture: all comparative estimates withheld', '',
            'One functional-only case at seed 2026132501 includes extra pre-cutoff signed-history polling and a predeclared injected native exit. The other 11 assignments are explicitly unrun. This fixture exercises the real archive/report path; it is not a performance campaign, replacement trial or optimizer comparison. All policy, paired and factorial estimates are withheld. Original cutoff evidence, certified batch execution, native failures and missing assignments remain.', '',
            'The injected native exit remains a failure for comparative purposes even if its worker recovered and the separate eventual-delivery check passed. Annotated case completed=False and metrics=None are preserved. Child lifetime CPU after a native exit remains unknown. No optimizer runs.', '',
            '![One functional case and eleven explicitly unrun assignments](assignment_status.png)', '',
            '[Assignment status](assignment_status.csv) · [Original fixed-cutoff endpoint evidence](all_original_endpoints.csv) · [All planned native-worker assignments](native_assignment_coverage.csv) · [Raw native journals](native_supervision.csv) · [Separate supervisor CPU](supervisor_resources.csv) · [Distinct finalized batch positions](finalized_workflow_batches.csv) · [Assigned configuration hashes](assigned_configurations.csv)', '',
            'Finalized batches are counted from fresh protected-copy replay of authenticated distinct chain positions through shutdown. Only a newly added or canonically changed batch witness counts; ordinary later APPLYs carrying the same witness are excluded. These counts establish operator engagement, not within-window causal gains. Missing prefixes remain unknown.', '',
            'Per-original observations retain the original 25-second cutoff and H8 deadlines. The separate functional drain and extra observation schedule do not enter comparative estimates. All policy, paired and interaction tables have their estimates explicitly withheld. Postcutoff unsigned diagnostic counters and current ledger bytes do not establish within-window delivery or CPU savings. The native crash cause remains unresolved.', '']
    (output / 'REPORT.md').write_text('\n'.join(lines))
    save(output / 'receipt.json', dict(schema='stage6k/workflow-factorial-report/v1',
        input_sha256=inputs, renderer_sha256=sha(__file__), unknown_costs_preserved=True,
        optimizer_executed=False, diagnostic_fixture=diagnostic_fixture, all_comparative_estimates_withheld=diagnostic_fixture, reference_policy=plan['reference_policy'],
        primary_alternative=plan.get('primary_alternative', 'workflow_combined'), diagnostics_scope='postcutoff unsigned; missing is unknown',
        output_sha256={p.name: sha(p) for p in sorted(output.iterdir()) if p.is_file()}))


def withhold_comparative_estimates(contrasts, aggregate, factorial):
    """Diagnostic fixtures expose execution evidence, never policy effects."""
    contrast_keys = ('reference_h8_mean_ms','alternative_h8_mean_ms','restricted_cost_reduction_ms',
        'reference_timely','alternative_timely','reference_observed','alternative_observed',
        'observed_count_change','timely_count_change')
    contrasts = [dict(row, **{key:None for key in contrast_keys}, complete_pair=False,
                      estimate_withheld=True) for row in contrasts]
    aggregate = [dict(row, **{key:None for key in row if key not in
        {'arm','endpoint','tier','kind','blocks','planned','completed_arms'}}, estimate_withheld=True)
        for row in aggregate]
    factorial = [dict(row, **{key:None for key in row if key.endswith('_ms')},
                      all_costs_identified=False, all_arms_audited=False, estimate_withheld=True)
                 for row in factorial]
    return contrasts, aggregate, factorial


def diagnostic_status_plot(output, plan, statuses):
    """Only assignment status is plotted in the isolated functional fixture."""
    import matplotlib
    matplotlib.use('Agg')
    import matplotlib.pyplot as plt
    from matplotlib.patches import Rectangle
    policies=list(plan['policies']);seeds=sorted({r['seed'] for r in plan['runs']})
    fig,ax=plt.subplots(figsize=(12,4.6))
    ax.set_xlim(-.5,len(seeds)-.5);ax.set_ylim(len(policies)-.5,-.5)
    for i,policy in enumerate(policies):
        for j,seed in enumerate(seeds):
            row=next(r for r in statuses if r['arm']==policy and r['seed']==seed)
            color='#e5e7eb' if not row['executed'] else '#fee2e2'
            ax.add_patch(Rectangle((j-.49,i-.48),.98,.96,facecolor=color,edgecolor='white'))
            ax.text(j,i,row['status'],ha='center',va='center')
    ax.set_xticks(range(len(seeds)),[str(seed) for seed in seeds]);ax.xaxis.tick_top()
    ax.set_yticks(range(len(policies)),policies);ax.tick_params(length=0)
    for spine in ax.spines.values():spine.set_visible(False)
    fig.suptitle('Development fixture only: one functional case, eleven unrun assignments; all comparative estimates withheld')
    fig.tight_layout(rect=(0,0,1,.93))
    fig.savefig(output/'assignment_status.png',dpi=200);fig.savefig(output/'assignment_status.pdf');plt.close(fig)


def _canonical(value):
    return json.dumps(value, sort_keys=True, separators=(',', ':'), allow_nan=False).encode()


def derive_workflow_batches(metadata, item, orders, initial_states=None):
    """Count witness transitions in an already authenticated signed union.

    ``orders is None`` means no certified prefix is available, never zero work.
    The loader below supplies one record per chain/position, independent of the
    number of retained replica copies. Ordinary APPLYs carry a witness forward.
    """
    result = []
    for chain in ('local-0', 'regional-0', 'global-0'):
        base = dict(**metadata, chain=chain, assigned_batch_max_steps=item['workflow_settings']['batch_max_steps'],
                    scope='distinct certified chain positions through shutdown; no within-window timing or CPU attribution')
        if orders is None:
            result.append(dict(**base, certified_prefix_available=False, finalized_batch_positions=None,
                batch_position_sequences=None, primitive_steps=None, primitive_step_kinds=None,
                total_apply_positions=None, carried_witness_apply_positions=None,
                witness_bytes_sum=None, maximum_witness_bytes=None, maximum_batch_steps=None,
                assigned_generation_cap_respected=None))
            continue
        rows = sorted((row['certificate'] for row in orders if row['chain'] == chain),
                      key=lambda raw: raw['body']['sequence'])
        assert len({raw['body']['sequence'] for raw in rows}) == len(rows)
        assert all(raw['body']['chain'] == chain and raw['body']['sequence'] == index
                   for index, raw in enumerate(rows, 1))
        previous = None if initial_states is None else initial_states[chain].get('batch_witness')
        sequences, sizes, steps, kinds, applies, carried = [], [], [], {}, 0, 0
        for certificate in rows:
            body = certificate['body']; command = body['command']
            if command.get('type') != 'APPLY':
                continue
            applies += 1
            witness = command['state'].get('batch_witness')
            if _canonical(witness) == _canonical(previous):
                carried += witness is not None
                continue
            if witness is not None:
                assert witness['schema'] == 'abobft-ledger-batch/v1'
                assert isinstance(witness['steps'], list) and 2 <= len(witness['steps']) <= 8
                size = len(_canonical(witness)); assert size <= 16384
                sequences.append(body['sequence']); sizes.append(size); steps.append(len(witness['steps']))
                for primitive in witness['steps']:
                    key = primitive['kind']; kinds[key] = kinds.get(key, 0) + 1
            previous = witness
        result.append(dict(**base, certified_prefix_available=True, finalized_batch_positions=len(sequences),
            batch_position_sequences=sequences, primitive_steps=sum(steps), primitive_step_kinds=kinds,
            total_apply_positions=applies, carried_witness_apply_positions=carried,
            witness_bytes_sum=sum(sizes), maximum_witness_bytes=max(sizes, default=0),
            maximum_batch_steps=max(steps, default=0),
            assigned_generation_cap_respected=all(value <= item['workflow_settings']['batch_max_steps'] for value in steps)))
    return result


def finalized_workflow_batches(closed, metadata, item, case, execution, inputs, measured):
    """Freshly replay on materialized copies; never open original SQLite files."""
    if (case is None or execution is None or not execution.get('prefix_audit_passed')
            or not execution.get('extraction_passed')):
        return derive_workflow_batches(metadata, item, None)
    from abobft.stage6.finality_v2 import _load_histories
    audit_path = closed / 'prefix_audit.json'
    audit = load(audit_path)
    assert audit['completed'] and audit['original_journals_unchanged']
    inputs[metadata['name'] + '/prefix_audit.json'] = sha(audit_path)
    verified = _load_histories(closed, case)
    assert verified['raw_journals_unchanged']
    for name, expected in verified['hashes'].items():
        assert sha(closed / name) == expected
        assert measured['source_sha256'][name] == expected, 'batch prefix differs from original endpoint evidence'
        inputs[metadata['name'] + '/' + name] = expected
    orders = [dict(chain=chain, certificate=record['certificate'].to_dict())
              for (chain, sequence), record in sorted(verified['records'].items())]
    initials = {chain: config['initial_state'] for chain, config in verified['configs'].items()}
    return derive_workflow_batches(metadata, item, orders, initials)


def check_native_audit(closed, metadata, worker, case, inputs):
    audit = worker['native_exit_audit']
    assert audit['planned_nodes'] == 24 and len(audit['journals']) == 24
    assert len({r['node'] for r in audit['journals']}) == 24
    before = closed / Path(worker['original_pilot_case']['path']).name
    assert sha(before) == worker['original_pilot_case']['sha256']
    inputs[metadata['name'] + '/' + before.name] = sha(before)
    if not audit['comparison_acceptable']:
        assert not case['completed']
    rows = []
    unexpected = []
    for row in audit['journals']:
        path = closed / row['node'].replace('/', '_') / 'native_supervision.jsonl'
        if row['sha256'] is not None:
            assert sha(path) == row['sha256']
            inputs[metadata['name'] + '/' + str(path.relative_to(closed))] = sha(path)
        if row['events'] is not None:
            events = [json.loads(line) for line in path.read_text().splitlines() if line]
            assert events == row['events']
            expected_argv = sha256(json.dumps(worker['node_commands'][row['node']]+['--worker'], separators=(',', ':')).encode()).hexdigest()
            assert row['expected_child_argv_sha256'] == expected_argv
            assert all(e['kind'] != 'child_start' or e['argv_sha256'] == expected_argv for e in events)
            inputs[metadata['name'] + '/' + str(path.relative_to(closed))] = sha(path)
            for e in events:
                if e['kind'] == 'child_exit' and (e['unexpected_native_exit'] or e['native_signal'] is not None or e['native_exit']):
                    unexpected.append(dict(node=row['node'], **e))
        rows.append(dict(**metadata, **row,
            scope='closed supervisor journal; all generations retained; a successful restart does not erase native failure'))
    assert unexpected == audit['unexpected_native_exits']
    assert len(unexpected) == audit['unexpected_native_exit_count']
    assert audit['comparison_acceptable'] == (audit['complete'] and not unexpected)
    return rows


def native_assignment_coverage(plan, native_rows):
    """All assigned nodes retain unknown lifetime coverage when not executed."""
    found = {(r['index'], r['node']): r for r in native_rows}
    result = []
    for item in plan['runs']:
        for chain in ('local-0', 'regional-0', 'global-0'):
            for number in range(8):
                node = f'{chain}/v{number:02d}'
                row = found.get((item['index'], node))
                events = None if row is None else row['events']
                recorded = row is not None and row['recorded']
                exits = [] if events is None else [e for e in events if e.get('kind') == 'child_exit']
                observed_faults = sum(e.get('unexpected_native_exit') is True or e.get('native_signal') is not None
                                      or e.get('native_exit') is True for e in exits)
                result.append(dict(index=item['index'], seed=item['seed'], arm=item['arm'], node=node,
                    journal_available=row is not None, complete_lifetime_coverage=recorded,
                    child_generations=None if not recorded else row['child_starts'],
                    unexpected_native_exit_count=observed_faults if recorded else None,
                    observed_native_exit_lower_bound=observed_faults if events is not None else None,
                    scope='planned assignment; absent or incomplete supervision is unknown, not zero; raw journals retained separately'))
    return result


def supervisor_resources(plan, native_rows):
    """Keep guardian parent CPU separate from child and overlapping method counters."""
    found = {(r['index'], r['node']): r for r in native_rows}
    result = []
    for item in plan['runs']:
        for chain in ('local-0', 'regional-0', 'global-0'):
            for n in range(8):
                node = f'{chain}/v{n:02d}'
                row = found.get((item['index'], node))
                events = None if row is None else row['events']
                final = events[-1] if events and events[-1].get('kind') == 'supervisor_exit' else None
                cpu = None if final is None else final.get('supervisor_cpu_ms')
                known = type(cpu) in (int,float) and math.isfinite(cpu) and cpu >= 0
                result.append(dict(index=item['index'], seed=item['seed'], arm=item['arm'], node=node,
                    final_supervisor_event_recorded=final is not None,
                    supervisor_parent_cpu_ms=cpu if known else None,
                    supervisor_cpu_identified=known,
                    supervisor_maxrss_kib=None if final is None else final.get('supervisor_maxrss_kib'),
                    scope='parent process_time at final supervisor_exit only; excludes subsequent tail; child CPU and named method counters kept separate'))
    return result


def _contrast_row(seed, ep, tier, kind, before, after, reference, alternative, primary=False):
    a, b = before['h8_mean_ms'], after['h8_mean_ms']
    return dict(seed=seed, endpoint=ep, tier=tier, kind=kind, reference_policy=reference,
        alternative_policy=alternative, primary_comparison=primary,
        reference_h8_mean_ms=a, alternative_h8_mean_ms=b,
        restricted_cost_reduction_ms=None if a is None or b is None else a-b,
        reference_timely=before['timely'], alternative_timely=after['timely'],
        reference_observed=before['observed'], alternative_observed=after['observed'],
        observed_count_change=after['observed']-before['observed'],
        timely_count_change=after['timely']-before['timely'],
        primary_planned_each=before['planned'], complete_pair=all(
            r['completed'] and r['prefix_audit_passed'] and r['execution_error'] is None
            and r['h8_mean_ms'] is not None for r in (before, after)))


def policy_contrasts(plan, summaries):
    """Retain all four same-other-factor strata and the joint contrast."""
    result = []
    for seed in sorted({r['seed'] for r in plan['runs']}):
        for ep in ENDPOINTS:
            for tier in TIERS:
                for kind in ('all',) + KINDS:
                    rows = {r['arm']: r for r in summaries if r['seed'] == seed and r['endpoint'] == ep
                            and r['tier'] == tier and r['kind'] == kind}
                    if not rows:
                        continue
                    for contrast in plan['comparisons']:
                        reference, alternative = contrast['reference'], contrast['alternative']
                        row = _contrast_row(seed, ep, tier, kind, rows[reference], rows[alternative],
                                            reference, alternative, contrast['primary'])
                        result.append(dict(**row, contrast_role=contrast['role']))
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


def diagnostic_rows(metadata, case, item):
    """Keep an explicit row for every planned node, even if status is missing."""
    result = []
    for chain in ('local-0', 'regional-0', 'global-0'):
        for number in range(8):
            node = f'{chain}/v{number:02d}'
            status = {} if case is None else case.get('statuses', {}).get(node, {})
            raw = status.get('runtime', {}).get('stage3_diagnostics')
            known = isinstance(raw, dict)
            if known:
                assert raw['schema'] == 'stage6k/upstream-diagnostics/v1'
                assert raw['node'] == node and raw['chain'] == chain
                assert raw['mechanisms'] == item['mechanism_settings']
                assert all(type(v) is bool for v in raw['mechanisms'].values())
                assert type(raw['collected_ms']) in (int, float) and math.isfinite(raw['collected_ms'])
                assert raw['collected_ms'] >= case['actual_stop_started_ms'], 'diagnostic predates observation shutdown'
                assert raw['pipeline_settings'] == item['pipeline_settings']
                assert all(type(v) is bool for v in raw['pipeline_settings'].values())
                assert raw['native_settings'] == item['native_settings']
                assert type(raw['native_settings']['native_restart_limit']) is int
                assert raw['pipeline']['fault_traceback_enabled'] is True
                atomic = raw['atomic_import']
                assert type(atomic['atomic_proof_import']) is bool
                assert {'atomic_proof_import': atomic['atomic_proof_import']} == item['atomic_settings']
                assert isinstance(atomic['counters'], dict)
                history = raw['history_work']
                assert history['settings'] == item['history_settings']
                assert all(type(v) is bool for v in history['settings'].values())
                assert isinstance(history['receive_counters'], dict) and isinstance(history['page_counters'], dict)
                assert isinstance(history['scope'], str)
                workflow = raw['workflow']
                assert workflow['settings'] == item['workflow_settings']
                assert all(type(workflow['settings'][k]) is bool for k in ('batch_intents','ancestry_first_debt'))
                assert type(workflow['settings']['batch_max_steps']) is int and workflow['settings']['batch_max_steps'] == 4
                assert isinstance(workflow['intent_counters'], dict) and isinstance(workflow['scope'], str)
                assert workflow['ledger_batch_schema'] == 'abobft-ledger-batch/v1'
                representation = raw['receipt_representation']
                assert type(representation['compact_generation']) is bool
                assert representation['compact_generation'] == item['compact_receipts']
                assert representation['reference_schema'] == 'abobft-parent-receipt/v2'
                for key in ('ledger_canonical_bytes', 'compact_receipts', 'legacy_receipts', 'other_receipts', 'embedded_parent_certificate_bytes'):
                    assert type(representation[key]) is int and representation[key] >= 0
            intents = raw.get('intents') if known else None
            relay = raw.get('relay') if known else None
            consensus = raw.get('consensus') if known else None
            representation = raw['receipt_representation'] if known else None
            result.append(dict(**metadata, node=node, tier=chain.split('-')[0],
                diagnostics_recorded=known, collected_ms=raw.get('collected_ms') if known else None,
                observation_stop_started_ms=None if case is None else case.get('actual_stop_started_ms'),
                declared_cutoff_ms=None if case is None else case.get('drain_end_ms'),
                collected_after_observation_stop=True if known else None,
                collected_after_declared_cutoff=(raw['collected_ms'] >= case['drain_end_ms']
                    if known and case.get('drain_end_ms') is not None else None),
                expected_mechanisms=item['mechanism_settings'],
                recorded_mechanisms=raw.get('mechanisms') if known else None,
                active=None if consensus is None else consensus.get('active'),
                sequence=None if consensus is None else consensus.get('sequence'),
                view=None if consensus is None else consensus.get('view'),
                pending=None if consensus is None else consensus.get('pending'),
                queued_total=None if intents is None else intents.get('queued_total'),
                queued_key_updates=None if intents is None else intents.get('queued_key_updates'),
                queued_checkpoint_work=None if intents is None else intents.get('queued_checkpoint_work'),
                queued_control=None if intents is None else intents.get('queued_control'),
                queued_by_kind=None if intents is None else intents.get('queued_by_kind'),
                intent_counters=None if intents is None else intents.get('counters'),
                relay_pending_exports=None if relay is None else relay.get('pending_exports'),
                relay_counters=None if relay is None else relay.get('counters'),
                routing_counters=raw.get('routing_counters') if known else None,
                expected_compact_generation=item['compact_receipts'],
                recorded_compact_generation=None if representation is None else representation['compact_generation'],
                expected_pipeline_settings=item['pipeline_settings'],
                recorded_pipeline_settings=raw.get('pipeline_settings') if known else None,
                expected_atomic_settings=item['atomic_settings'],
                recorded_atomic_import=raw.get('atomic_import') if known else None,
                expected_history_settings=item['history_settings'],
                recorded_history_work=raw.get('history_work') if known else None,
                expected_workflow_settings=item['workflow_settings'],
                recorded_workflow=raw.get('workflow') if known else None,
                recorded_native_settings=raw.get('native_settings') if known else None,
                raw_pipeline_diagnostics=raw.get('pipeline') if known else None,
                ledger_canonical_bytes=None if representation is None else representation['ledger_canonical_bytes'],
                compact_receipt_count=None if representation is None else representation['compact_receipts'],
                legacy_receipt_count=None if representation is None else representation['legacy_receipts'],
                other_receipt_count=None if representation is None else representation['other_receipts'],
                embedded_parent_certificate_bytes=None if representation is None else representation['embedded_parent_certificate_bytes'],
                raw_diagnostics=raw if known else None,
                scope='unsigned postcutoff status snapshot; absent is unknown, not zero; no finality inference'))
    return result


def receipt_diagnostic_aggregate(plan, diagnostics):
    """Current-state counts are replica copies, never unique outcomes or CPU savings."""
    result = []
    fields = ('ledger_canonical_bytes', 'compact_receipt_count', 'legacy_receipt_count',
              'other_receipt_count', 'embedded_parent_certificate_bytes')
    for arm in plan['policies']:
        for tier in TIERS:
            rows = [r for r in diagnostics if r['arm'] == arm and r['tier'] == tier]
            known = [r for r in rows if r['diagnostics_recorded']]
            all_known = len(known) == len(rows) and bool(rows)
            result.append(dict(arm=arm, tier=tier, planned_node_snapshots=len(rows),
                recorded_node_snapshots=len(known), missing_node_snapshots=len(rows)-len(known),
                active_recorded_nodes=sum(r['active'] is True for r in known),
                **{field+'_sum':sum(r[field] for r in known) if all_known else None for field in fields},
                ledger_canonical_bytes_mean=sum(r['ledger_canonical_bytes'] for r in known)/len(rows) if all_known else None,
                scope='unsigned postcutoff current states; sums include repeated replica copies; differing progress; no size-only timing inference'))
    return result




def factorial_contrasts(plan, summaries):
    """Batch/ancestry interaction; all four assigned cells retained."""
    result = []
    policies = ('workflow_legacy', 'batch_only', 'ancestry_only', 'workflow_combined')
    for seed in sorted({r['seed'] for r in plan['runs']}):
        for ep in ENDPOINTS:
            for tier in TIERS:
                for kind in ('all',) + KINDS:
                    rows = {r['arm']: r for r in summaries if r['seed'] == seed and r['endpoint'] == ep
                            and r['tier'] == tier and r['kind'] == kind}
                    if any(name not in rows for name in policies):
                        continue
                    costs = [rows[name]['h8_mean_ms'] for name in policies]
                    identified = all(value is not None for value in costs)
                    y00, y10, y01, y11 = costs
                    result.append(dict(seed=seed, endpoint=ep, tier=tier, kind=kind,
                        legacy_h8_mean_ms=y00, batch_h8_mean_ms=y10,
                        ancestry_h8_mean_ms=y01, combined_h8_mean_ms=y11,
                        batch_factor_cost_reduction_ms=((y00-y10)+(y01-y11))/2 if identified else None,
                        ancestry_factor_cost_reduction_ms=((y00-y01)+(y10-y11))/2 if identified else None,
                        combined_cost_reduction_ms=y00-y11 if identified else None,
                        interaction_cost_reduction_ms=(y01-y11)-(y00-y10) if identified else None,
                        all_costs_identified=identified,
                        all_arms_audited=all(rows[name]['completed'] and rows[name]['prefix_audit_passed']
                            and rows[name]['execution_error'] is None for name in policies),
                        scope='one descriptive assigned block per row; records and validators are not independent replications'))
    return result


def plots(output, plan, summaries, aggregate, statuses):
    import matplotlib
    matplotlib.use('Agg')
    import matplotlib.pyplot as plt
    policies, seeds = list(plan['policies']), sorted({r['seed'] for r in plan['runs']})
    colors = ['#475569', '#2563eb', '#c2410c', '#15803d']
    display = {'workflow_legacy': 'Legacy workflow', 'batch_only': 'Batched primitives', 'ancestry_only': 'Causal debt retry', 'workflow_combined': 'Batched + causal retry'}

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
                    status = next(r for r in statuses if r['seed'] == seed and r['arm'] == policy)
                    failed = not status['completed']
                    ax.scatter(index, value / 1000, s=85 if failed else 65, marker='X' if failed else 'o', color='#b91c1c' if failed else colors[index])
                    ax.annotate(f"{value/1000:.3f}s\n{row['timely']}/{row['planned']} timely" + ('\nFAILED' if failed else ''), (index, value / 1000),
                                xytext=(0, 10), textcoords='offset points', ha='center', fontsize=8)
            ax.set(title=f'{seed}: {LABELS[col]}', ylabel='Global H8 mean (seconds)',
                   xticks=range(len(policies)), xticklabels=[display[p] for p in policies], ylim=(0, 10.6), xlim=(-.5, len(policies) - .5))
            ax.tick_params(axis='x', labelrotation=16)
            ax.axhline(8, color='#94a3b8', linestyle=':', linewidth=1)
            ax.grid(axis='y', alpha=.2)
    fig.suptitle('Every assigned block; red X = failed case; unidentified is not zero; 8 s cap is not completion')
    finish(fig, 'global_h8_by_block')
    fig, axes = plt.subplots(3, 2, figsize=(12, 9), squeeze=False, sharey=True)
    for row_index, tier in enumerate(TIERS):
        for col, ep in enumerate(ENDPOINTS):
            ax = axes[row_index, col]
            for j, policy in enumerate(policies):
                rows = [next(r for r in aggregate if (r['arm'], r['endpoint'], r['tier'], r['kind']) == (policy, ep, tier, kind)) for kind in KINDS]
                width = min(.8/len(policies), .3)
                xs = [i + (j - (len(policies)-1)/2) * (width+.02) for i in range(3)]
                ax.bar(xs, [r['timely'] for r in rows], width=width, color=colors[j], label=display[policy])
                for x, r in zip(xs, rows):
                    if r['unidentified_cost']:
                        ax.text(x, r['timely'] + .15, '?', ha='center')
            ax.set(title=f'{tier}: {LABELS[col]}', xticks=range(3), xticklabels=KINDS,
                   ylabel='Timely originals / 9 planned per kind', ylim=(0, 10.3))
            ax.grid(axis='y', alpha=.2)
            if row_index == 0 and col == 0:
                ax.legend(fontsize=8, frameon=False)
    fig.suptitle('Three assigned blocks per policy; ? = missing follow-up; all original records retained')
    finish(fig, 'timely_lifecycles')

    from matplotlib.patches import Rectangle
    fig, ax = plt.subplots(figsize=(10, 4.4))
    ax.set_xlim(-.5, len(seeds)-.5); ax.set_ylim(len(policies)-.5, -.5)
    for i, policy in enumerate(policies):
        for j, seed in enumerate(seeds):
            status = next(r for r in statuses if r['seed'] == seed and r['arm'] == policy)
            value = status['status']
            color = '#dcfce7' if value == 'completed' else '#e5e7eb' if value == 'not executed' else '#fee2e2'
            ax.add_patch(Rectangle((j-.49,i-.48), .98,.96,facecolor=color,edgecolor='white'))
            ax.text(j,i,value,ha='center',va='center',fontsize=10)
    ax.set_xticks(range(len(seeds)),[str(x) for x in seeds]);ax.xaxis.tick_top()
    ax.set_yticks(range(len(policies)),[display[p] for p in policies]);ax.tick_params(length=0)
    for spine in ax.spines.values():spine.set_visible(False)
    fig.suptitle('Every predeclared assignment; any unexpected native exit remains a failed case')
    finish(fig,'assignment_status')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--input', type=Path, required=True)
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--diagnostic-fixture', action='store_true', help='Isolated one-case seed2026132501 development fixture; withhold comparative estimates')
    args = parser.parse_args()
    report(args.input, args.output, diagnostic_fixture=args.diagnostic_fixture)


if __name__ == '__main__':
    main()
