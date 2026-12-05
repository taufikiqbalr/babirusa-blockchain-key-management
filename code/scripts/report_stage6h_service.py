#!/usr/bin/env python3
"""Report every upstream 2x2 policy, original and missing postcutoff diagnostic."""
from __future__ import annotations

import argparse
import json
import math
from pathlib import Path

from report_stage6c_progress import ENDPOINTS, KINDS, LABELS, TIERS, load, save, sha, summarize, table


def report(directory, output):
    directory, output = Path(directory), Path(output)
    plan, receipt = load(directory / 'plan.json'), load(directory / 'receipt.json')
    assert plan['same_runtime_for_all_arms'] and plan['reference_policy'] == 'pipeline_legacy'
    assert receipt['source_dependencies_unchanged'] and not receipt['optimizer_executed']
    assert receipt['plan_sha256'] == sha(directory / 'plan.json'), 'execution receipt names a different declared plan'
    output.mkdir(parents=True, exist_ok=False)
    inputs = {name: sha(directory / name) for name in ('plan.json', 'receipt.json')}
    executions = {r['name']: r for r in receipt['runs']}
    summaries, originals, dependencies, resources, named, cases, configurations, diagnostics = [], [], [], [], [], {}, [], []
    native_rows, statuses = [], []
    for item in plan['runs']:
        name = f"{item['index']:02d}_{item['seed']}_{item['revision']}_{item['arm']}"
        metadata = {k: item[k] for k in ('index', 'seed', 'revision', 'scenario', 'pair_id', 'arm')}
        metadata['name'] = name
        metadata['compact_receipts'] = item['compact_receipts']
        metadata['pipeline_settings'] = item['pipeline_settings']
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
            assert worker['native_settings'] == item['native_settings']
            assert worker['mechanism_settings'] == item['mechanism_settings'] and worker['service_policy'] == item['arm']
            assert worker['observer_revision'] == plan['observer_revision']
            assert worker['runtime_id'] == item['runtime_id'] and worker['node_module'] == 'abobft.stage6h.node'
            assert worker['node_module_sha256'] == plan['source_manifests']['revised']['src/abobft/stage6h/node.py']
            assert worker['observer_sha256'] == plan['source_manifests']['revised']['src/abobft/stage6h/observer.py']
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
                assert load(path)['stage5c']['compact_runtime'] is True
                expected_nodes = set(load(path)['addresses'])
                assert expected_nodes <= set(worker['node_commands'])
                for node in expected_nodes:
                    argv = worker['node_commands'][node]
                    assert argv[1:3] == ['-m', 'abobft.stage6h.node']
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
    matched_scheduling = matched_scheduling_contrasts(plan, summaries)
    representation_summary = receipt_diagnostic_aggregate(plan, diagnostics)
    supervisor_rows = supervisor_resources(plan, native_rows)
    for name, rows in (('all_original_endpoints', originals), ('arm_tier_kind_summaries', summaries),
                      ('policy_contrasts', contrasts), ('policy_aggregate', aggregate), ('process_resources', resources),
                      ('nested_named_cpu', named), ('assigned_configurations', configurations), ('dependency_coverage', dependencies),
                      ('postcutoff_diagnostics', diagnostics), ('factorial_contrasts', factorial),
                      ('matched_scheduling_contrasts', matched_scheduling),
                      ('receipt_representation_summary', representation_summary),
                      ('assignment_status', statuses), ('native_supervision', native_rows),
                      ('supervisor_resources', supervisor_rows)):
        table(output, name, rows)
    plots(output, plan, summaries, aggregate, statuses)
    fmt = lambda v: 'unidentified' if v is None else f'{v:.2f}'
    lines = ['# Stage 6h: upstream lifecycle scheduling comparison', '',
        f"Administrative completion: {sum(r['completed'] for r in receipt['runs'])}/{plan['run_count']} planned arms; "
        f"executed {len(receipt['runs'])}; entire campaign completed: {receipt['completed']}.", '',
        'Four policies form a predeclared 2x2 comparison of pipelined relay creation/delivery and fair intent scheduling. '
        'The primary comparison is pipeline_combined versus pipeline_legacy: global revocation delivery and all-original global H8. Both individual controls and all three assigned blocks remain. '
        'Every arm uses one common revised node, retained committees, identical old relay defaults, twelve planned originals '
        '(three warmup and nine primary), a 25-second cutoff and an eight-second per-original deadline. No optimizer runs.', '',
        'Every arm uses compact receipt proposal generation, fresh idle deadlines and all-participant voting. Pipeline flags change scheduling of ordinary authenticated export/debt work and existing logical intents. Queue admission remains unfinalized. Native process containment permits at most one restart in every arm, while any unexpected native exit makes the comparative case incomplete even if recovery succeeds. Native crash cause remains unresolved. Quorum thresholds, signature checks, durable locks, epoch transitions '
        'and exact certified source-receipt barriers remain unchanged.', '',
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
        '| Seed | Alternative | Endpoint | Reference H8 (ms) | Alternative H8 (ms) | Reduction (ms) | Timely ref./alt. | Complete block pair |',
        '|---|---|---|---:|---:|---:|---|---|']
    for row in contrasts:
        if row['tier'] == 'global' and row['kind'] == 'all':
            lines.append(f"| {row['seed']} | {row['alternative_policy']} | {LABELS[ENDPOINTS.index(row['endpoint'])]} | "
                f"{fmt(row['reference_h8_mean_ms'])} | {fmt(row['alternative_h8_mean_ms'])} | {fmt(row['restricted_cost_reduction_ms'])} | "
                f"{row['reference_timely']}/{row['alternative_timely']} | {row['complete_pair']} |")
    lines += ['', 'Process CPU covers disjoint recorded process intervals. Checkpoint RPC JSON byte counts are a network subset. '
        'Named CPU counters may overlap and are collected after the cutoff; they are retained separately and never summed into process CPU.', '',
        '[All originals including warmup](all_original_endpoints.csv) · [Every planned arm/tier/lifecycle](arm_tier_kind_summaries.csv) · '
        '[Every predeclared reference contrast](policy_contrasts.csv) · [Descriptive policy aggregates](policy_aggregate.csv) · '
        '[Separate supervisor parent CPU](supervisor_resources.csv) · [Native supervision and raw exit records](native_supervision.csv) · [Assignment status](assignment_status.csv) · [Process resources](process_resources.csv) · [Separate named counters](nested_named_cpu.csv) · '
        '[Assigned configuration hashes](assigned_configurations.csv) · [Upstream dependency coverage](dependency_coverage.csv) · '
        '[Postcutoff diagnostics including missing snapshots](postcutoff_diagnostics.csv) · '
        '[All descriptive factorial contrasts](factorial_contrasts.csv) · '
        '[Both scheduling factors within matching controls](matched_scheduling_contrasts.csv) · '
        '[Actual postcutoff representation counts and bytes](receipt_representation_summary.csv)', '',
        'Any unexpected native signal exit fails its comparative case even if containment later restarts it successfully. Original pilot outcomes and every supervisor journal remain bound. Lifetime CPU after a native exit is unknown; recorded child process intervals are not whole-lifetime CPU. The separate supervisor table retains the guardian parent process CPU at its final event, without adding it to child intervals or overlapping method counters; missing final events remain unidentified. '
        'Postcutoff receipt counts sum replica copies of current ledger entries; they are not distinct finalized operations. Ledger bytes describe current state at different progress and do not establish CPU or latency gains. Missing measurements remain unknown. '
        'Factorial reductions average the two matching within-block factor contrasts. A positive reduction means lower capped cost. '
        'The interaction is (fair_only − pipeline_combined) − (pipeline_legacy − relay_only); positive values indicate a larger relay reduction '
        'when fair scheduling is enabled. These are descriptive comparisons from three blocks; no significance or deployment capacity is inferred.', '']
    (output / 'REPORT.md').write_text('\n'.join(lines))
    save(output / 'receipt.json', dict(schema='stage6h/pipeline-factorial-report/v1',
        input_sha256=inputs, renderer_sha256=sha(__file__), unknown_costs_preserved=True,
        optimizer_executed=False, reference_policy=plan['reference_policy'],
        primary_alternative=plan.get('primary_alternative', 'pipeline_combined'), diagnostics_scope='postcutoff unsigned; missing is unknown',
        output_sha256={p.name: sha(p) for p in sorted(output.iterdir()) if p.is_file()}))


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
    reference = plan['reference_policy']
    result = []
    for seed in sorted({r['seed'] for r in plan['runs']}):
        for ep in ENDPOINTS:
            for tier in TIERS:
                for kind in ('all',) + KINDS:
                    rows = {r['arm']: r for r in summaries if r['seed'] == seed and r['endpoint'] == ep
                            and r['tier'] == tier and r['kind'] == kind}
                    if not rows:
                        continue
                    before = rows[reference]
                    for policy in plan['policies']:
                        if policy != reference:
                            result.append(_contrast_row(seed, ep, tier, kind, before, rows[policy], reference,
                                policy, policy == plan.get('primary_alternative', 'pipeline_combined')))
    return result


def matched_scheduling_contrasts(plan, summaries):
    """Both factors within each matching control stratum, including all kinds."""
    result = []
    pairs = (('relay', False, 'pipeline_legacy', 'relay_only'),
             ('relay', True, 'fair_only', 'pipeline_combined'),
             ('fair', False, 'pipeline_legacy', 'fair_only'),
             ('fair', True, 'relay_only', 'pipeline_combined'))
    for seed in sorted({r['seed'] for r in plan['runs']}):
        for ep in ENDPOINTS:
            for tier in TIERS:
                for kind in ('all',) + KINDS:
                    rows = {r['arm']: r for r in summaries if r['seed'] == seed and r['endpoint'] == ep
                            and r['tier'] == tier and r['kind'] == kind}
                    for factor, other_enabled, reference, alternative in pairs:
                        if reference not in rows or alternative not in rows:
                            continue
                        result.append(dict(**_contrast_row(seed, ep, tier, kind, rows[reference], rows[alternative],
                            reference, alternative, False), factor=factor, other_factor_enabled=other_enabled))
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
                assert raw['schema'] == 'stage6h/upstream-diagnostics/v1'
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
    """Relay/fair-intent interaction; common native containment and compact format."""
    result = []
    policies = ('pipeline_legacy', 'relay_only', 'fair_only', 'pipeline_combined')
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
                        legacy_h8_mean_ms=y00, relay_h8_mean_ms=y10,
                        fair_h8_mean_ms=y01, combined_h8_mean_ms=y11,
                        relay_factor_cost_reduction_ms=((y00-y10)+(y01-y11))/2 if identified else None,
                        fair_factor_cost_reduction_ms=((y00-y01)+(y10-y11))/2 if identified else None,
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
    display = {'pipeline_legacy': 'Legacy pipeline', 'relay_only': 'Relay only',
               'fair_only': 'Fair only', 'pipeline_combined': 'Combined'}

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
    args = parser.parse_args()
    report(args.input, args.output)


if __name__ == '__main__':
    main()
