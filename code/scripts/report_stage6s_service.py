#!/usr/bin/env python3
"""Report matched digest-phase routing with every endpoint, loss and resource scope retained."""
from __future__ import annotations

import argparse
from hashlib import sha256
import json
import math
import random
from pathlib import Path

from report_stage6c_progress import ENDPOINTS, KINDS, LABELS, TIERS, load, save, sha, summarize, table
from run_stage6s_service import (POLICIES, COMPARISONS, COMMON_WORKFLOW, COMMON_HISTORY,
    COMMON_ATOMIC, COMMON_PIPELINE, COMMON_MECHANISMS, NATIVE_SETTINGS, RELAY_SETTINGS, OBSERVER, COMMON_PROOF, COMMON_REQUEST, COMMON_VOTE, COMMON_FRONTIER, COMMON_Q, COMMON_NATIVE_CONTEXT, COMMON_RELAY_GATES, audit_native_contexts)


def report(directory, output):
    directory, output = Path(directory), Path(output)
    plan, receipt = load(directory / 'plan.json'), load(directory / 'receipt.json')
    assert plan['schema']=='stage6s/digest-routing-plan/v1' and plan['phase']=='6s'
    assert plan['primary_alternative']=='digest_active'
    expected_order=[]
    for seed in (2026141001,2026141002,2026141003):
        arms=list(POLICIES);random.Random(seed+601).shuffle(arms);expected_order.extend((seed,arm) for arm in arms)
    assert [(r['seed'],r['arm']) for r in plan['runs']]==expected_order
    assert [r['index'] for r in plan['runs']]==list(range(9))
    assert plan['same_runtime_for_all_arms'] and plan['reference_policy'] == 'legacy_active'
    assert plan['policies'] == POLICIES and plan['comparisons'] == [dict(row) for row in COMPARISONS]
    assert plan['run_count'] == len(plan['runs']) == 9
    assert len({(r['seed'], r['arm']) for r in plan['runs']}) == 9
    assert {r['seed'] for r in plan['runs']} == {2026141001,2026141002,2026141003}
    assert {r['arm'] for r in plan['runs']} == set(POLICIES)
    assert plan['observer_revision'] == OBSERVER
    for item in plan['runs']:
        assert item['proof_settings'] == COMMON_PROOF
        assert item['request_settings'] == COMMON_REQUEST
        assert item['vote_settings'] == COMMON_VOTE
        assert item['frontier_settings'] == COMMON_FRONTIER
        assert item.get('q_settings') == COMMON_Q
        assert all(type(v) is bool for v in item['q_settings'].values())
        assert item['workflow_settings'] == COMMON_WORKFLOW
        assert all(type(item['workflow_settings'][key]) is type(value) for key,value in COMMON_WORKFLOW.items())
        assert all(type(v) is bool for v in item['frontier_settings'].values())
        assert all(type(v) is bool for v in item['vote_settings'].values())
        assert all(type(v) is bool for v in item['request_settings'].values())
        assert all(type(v) is bool for v in item['proof_settings'].values())
        for field, expected in (('history_settings',COMMON_HISTORY),
                ('atomic_settings',COMMON_ATOMIC),('pipeline_settings',COMMON_PIPELINE),
                ('relay_gate_settings',COMMON_RELAY_GATES),('native_context_settings',COMMON_NATIVE_CONTEXT),
                ('mechanism_settings',POLICIES[item['arm']]['mechanism_settings']),('routing_settings',POLICIES[item['arm']]['routing_settings']),('native_settings',NATIVE_SETTINGS),
                ('relay_settings',RELAY_SETTINGS)):
            assert item[field] == expected
            assert all(type(item[field][key]) is type(value) for key,value in expected.items())
        assert item['compact_receipts'] is True and item['committee_action'] == 'retain'
    assert receipt['source_dependencies_unchanged'] and not receipt['optimizer_executed']
    assert receipt['plan_sha256'] == sha(directory / 'plan.json'), 'execution receipt names a different declared plan'
    output.mkdir(parents=True, exist_ok=False)
    inputs = {name: sha(directory / name) for name in ('plan.json', 'receipt.json')}
    executions = {r['name']: r for r in receipt['runs']}
    summaries, originals, dependencies, resources, named, cases, configurations, diagnostics = [], [], [], [], [], {}, [], []
    native_rows, statuses, finalized_batches, phase_audits = [], [], [], []
    for item in plan['runs']:
        name = f"{item['index']:02d}_{item['seed']}_{item['revision']}_{item['arm']}"
        metadata = {k: item[k] for k in ('index', 'seed', 'revision', 'scenario', 'pair_id', 'arm')}
        metadata['name'] = name
        metadata['compact_receipts'] = item['compact_receipts']
        metadata['pipeline_settings'] = item['pipeline_settings']
        metadata['atomic_settings'] = item['atomic_settings']
        metadata['history_settings'] = item['history_settings']
        metadata['workflow_settings'] = item['workflow_settings']
        metadata['proof_settings'] = item['proof_settings']
        metadata['request_settings'] = item['request_settings']
        metadata['vote_settings'] = item['vote_settings']
        metadata['frontier_settings'] = item['frontier_settings']
        metadata['q_settings'] = item['q_settings']
        metadata['relay_gate_settings'] = item['relay_gate_settings']
        metadata['native_context_settings'] = item['native_context_settings']
        metadata['routing_settings'] = item['routing_settings']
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
            assert worker['proof_settings'] == item['proof_settings']
            assert worker['request_settings'] == item['request_settings']
            assert worker['vote_settings'] == item['vote_settings']
            assert worker['frontier_settings'] == item['frontier_settings']
            assert worker['q_settings'] == item['q_settings']
            assert worker['relay_gate_settings'] == item['relay_gate_settings']
            assert worker['native_context_settings'] == item['native_context_settings']
            assert worker['routing_settings'] == item['routing_settings']
            context=audit_native_contexts(closed,worker['native_exit_audit'],case)
            assert worker['native_context_audit'] == case['native_context_audit'] == context
            if not context['complete']:assert not case['completed']
            before=closed/Path(worker['pre_context_case']['path']).name
            assert sha(before)==worker['pre_context_case']['sha256']
            inputs[name+'/'+before.name]=sha(before)
            for generation in context['generations']:
                if generation['recorded']:
                    relative=generation['node'].replace('/','_')+'/'+generation['path']
                    inputs[name+'/'+relative]=generation['sha256']
            assert worker['native_settings'] == item['native_settings']
            assert worker['mechanism_settings'] == item['mechanism_settings'] and worker['service_policy'] == item['arm']
            assert worker['observer_revision'] == plan['observer_revision']
            assert worker['runtime_id'] == item['runtime_id'] and worker['node_module'] == 'abobft.stage6s.node'
            assert worker['node_module_sha256'] == plan['source_manifests']['revised']['src/abobft/stage6s/node.py']
            assert worker['observer_sha256'] == plan['source_manifests']['revised']['src/abobft/stage6s/observer.py']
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
                proof = load(path)['stage6l']
                assert proof == config['stage6l_settings'] == item['proof_settings']
                assert all(type(v) is bool for v in proof.values())
                request = load(path)['stage6m']
                assert request == config['stage6m_settings'] == item['request_settings']
                assert all(type(v) is bool for v in request.values())
                voting=load(path)['stage6o']
                assert voting == config['stage6o_settings'] == item['vote_settings']
                assert all(type(v) is bool for v in voting.values())
                frontier=load(path)['stage6p']
                assert frontier == config['stage6p_settings'] == item['frontier_settings']
                q=load(path)['stage6q']
                assert q == config['stage6q_settings'] == item['q_settings']
                assert all(type(v) is bool for v in q.values())
                r=load(path)['stage6r']
                assert r == config['stage6r_settings'] == dict(**item['relay_gate_settings'],**item['native_context_settings'])
                assert all(type(v) is bool for v in r.values())
                routing=load(path)['stage6s']
                assert routing == config['stage6s_settings'] == item['routing_settings']
                assert all(type(v) is bool for v in routing.values())
                assert all(type(v) is bool for v in frontier.values())
                assert load(path)['stage5c']['compact_runtime'] is True
                expected_nodes = set(load(path)['addresses'])
                assert expected_nodes <= set(worker['node_commands'])
                for node in expected_nodes:
                    argv = worker['node_commands'][node]
                    assert argv[1:3] == ['-m', 'abobft.stage6s.node']
                    assert argv[argv.index('--node-id') + 1] == node
                    assert Path(argv[argv.index('--config') + 1]).name == relative
                assert all(type(actual[k]) is bool and actual[k] == value for k, value in item['relay_settings'].items())
                inputs[name + '/' + relative] = sha(path)
                configurations.append(dict(**metadata, chain=config['chain'], config_sha256=config['sha256'],
                    relay_settings=item['relay_settings'], mechanism_settings=item['mechanism_settings'],
                    receipt_proof_on_demand=actual['relay_receipt_proof_on_demand'],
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
        phase_audit = None
        if execution is not None and execution.get('prefix_audit_passed'):
            audit_path = closed / 'prefix_audit.json'
            phase_audit = load(audit_path)
            inputs[name + '/prefix_audit.json'] = sha(audit_path)
        phase_audits.append(phase_vote_audit_row(metadata, item, phase_audit))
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
    representation_summary = receipt_diagnostic_aggregate(plan, diagnostics)
    supervisor_rows = supervisor_resources(plan, native_rows)
    child_resources = reaped_child_resources(plan, native_rows)
    native_coverage = native_assignment_coverage(plan, native_rows)
    for name, rows in (('all_original_endpoints', originals), ('arm_tier_kind_summaries', summaries),
                      ('policy_contrasts', contrasts), ('policy_aggregate', aggregate),
                      ('finalized_workflow_batches', finalized_batches), ('phase_vote_audits', phase_audits), ('process_resources', resources),
                      ('nested_named_cpu', named), ('assigned_configurations', configurations), ('dependency_coverage', dependencies),
                      ('postcutoff_diagnostics', diagnostics),
                      ('receipt_representation_summary', representation_summary),
                      ('assignment_status', statuses), ('native_supervision', native_rows),
                      ('supervisor_resources', supervisor_rows), ('reaped_child_resources', child_resources),
                      ('native_assignment_coverage', native_coverage)):
        table(output, name, rows)
    plots(output, plan, summaries, aggregate, statuses)
    fmt = lambda v: 'unidentified' if v is None else f'{v:.2f}'
    lines = ['# Stage6s: digest-phase routing compatibility on general batching', '',
        f"Run completed: {sum(r['completed'] for r in receipt['runs'])}/{plan['run_count']} planned arms; "
        f"executed {len(receipt['runs'])}; entire campaign completed: {receipt['completed']}.", '',
        'Three policies share general K batching in three fresh blocks: general_batch, legacy_active and digest_active. Digest_active versus legacy_active is primary; digest_active versus general_batch and legacy_active versus general_batch are secondary. All three contrasts are retained. The twelve signed originals, nine primary records, both endpoints, 25-second cutoff and eight-second horizon remain unchanged. No optimizer runs.', '',
        'All arms keep K general batching enabled at cap4, Q guard/admin disabled, P ladder disabled and receipt prefix skipping enabled, O digest votes and L/M suffixes enabled, H fair class scheduling, J history/atomic import disabled and retained committees. H pipelining and both R queued-work gates are disabled in every arm. Only the existing active-routing flag and its digest PREPARE/COMMIT compatibility vary.', '',
        'Digest routing omits eligible own PREPARE/COMMIT output to inactive observers before persistence and wire. Legacy active routing is the primary compatibility control; general batching is the inexpensive reference. ORDER_CERT delivery, all signature/quorum/application/epoch/ancestry/source-export/receipt barriers and active-validator votes remain unchanged. Inactive observers may lose transient commit-assistance opportunities. Unsigned omission counters establish engagement, not delivery, finality or saved CPU.', '',
        'Common native-context capture runs before journal replay/TCP startup, outside the original service timing. Actual generation files are passively bound after stop to node/PID/PPID, filename/start ticks and hashes. The parent journal does not independently record the tick value. Missing required capture coverage fails the comparative case and remains explicit. Public versions and loaded-file fingerprints are neither a stack/core nor native-fault attribution or prevention.', '',
        'The independent O phase audit checks all24 actual digest journal pins and genuine saved commit proofs including prepared evidence on protected copies. Signed batch-witness changes are counted once per certified chain position through shutdown, not as within-window causal gains.', '',
        'All policies pay the same instrumentation. Reaped-child CPU includes initialization, final tails and native-exit cost; it excludes supervisor CPU and must never be added to overlapping recorded worker intervals. Missing samples remain unknown. Native containment allows one restart, but any unexpected native exit fails a comparative case even after recovery. The original spontaneous crash remains unresolved.', '',
        'H8 is min(observed latency, 8 seconds), or the eight-second cap for a mature censored record. A cap is not completion. Missing follow-up has unidentified cost. Admission acknowledgement is not finality. Both timestamp endpoints are unsigned observation upper bounds. Three synthetic shared-host paired blocks do not establish significance, capacity, general Byzantine liveness or optimizer superiority.', '',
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
        '[All three predeclared contrasts](policy_contrasts.csv) · [Descriptive policy aggregates](policy_aggregate.csv) · '
        '[All 216 planned native-worker assignments](native_assignment_coverage.csv) · [Separate supervisor parent CPU](supervisor_resources.csv) · [Separate reaped-child CPU by generation](reaped_child_resources.csv) · [Native supervision and raw exit records](native_supervision.csv) · [Assignment status](assignment_status.csv) · [Process resources](process_resources.csv) · [Separate named counters](nested_named_cpu.csv) · '
        '[Assigned configuration hashes](assigned_configurations.csv) · [Upstream dependency coverage](dependency_coverage.csv) · '
        '[Postcutoff diagnostics including missing snapshots](postcutoff_diagnostics.csv) · '
        '[Actual postcutoff representation counts and bytes](receipt_representation_summary.csv) · [Distinct finalized workflow batch positions](finalized_workflow_batches.csv) · [Independent phase-QC and actual journal mode-pin audits](phase_vote_audits.csv)', '',
        'Finalized batch counts use fresh protected-copy replay of the signed ORDER union, counted once per chain position through shutdown. A newly added or canonically changed witness counts once; an ordinary later APPLY preserving that witness is not another batch. Step-kind counts and witness bytes therefore report certified operator engagement, not per-replica duplicates, within-window causal gains or CPU savings. Missing or unaudited case prefixes remain unknown.', '',
        'Any unexpected native signal exit fails its comparative case even if containment later restarts it successfully. Original pilot outcomes and every supervisor journal remain bound. Recorded child intervals remain incomplete after native exits. The separate reaped-child table retains available native-exit and restarted-generation costs without replacing failures or adding overlapping CPU measures. Unavailable reaped snapshots remain unknown. The separate supervisor table retains guardian parent CPU; missing final events remain unidentified. '
        'Postcutoff receipt counts sum replica copies of current ledger entries; they are not distinct finalized operations. Ledger bytes describe current state at different progress and do not establish CPU or latency gains. Missing measurements remain unknown. '
        'The three paired fresh blocks are the replications. Every positive and negative paired contrast remains descriptive. Earlier Stage6h, Stage6i, Stage6j, Stage6k and Stage6l global revocations remained 0/9 in every arm; those unsuccessful results remain preserved. This fresh campaign introduces no refit, reused performance block, significance or deployment-capacity claim.', '']
    (output / 'REPORT.md').write_text('\n'.join(lines))
    save(output / 'receipt.json', dict(schema='stage6s/digest-routing-report/v1',
        input_sha256=inputs, renderer_sha256=sha(__file__), unknown_costs_preserved=True,
        optimizer_executed=False, reference_policy=plan['reference_policy'],
        primary_alternative=plan.get('primary_alternative', 'digest_active'), diagnostics_scope='postcutoff unsigned; missing is unknown',
        output_sha256={p.name: sha(p) for p in sorted(output.iterdir()) if p.is_file()}))


def _canonical(value):
    return json.dumps(value, sort_keys=True, separators=(',', ':'), allow_nan=False).encode()


def phase_vote_audit_row(metadata, item, audit):
    """Expose independently checked saved QCs separately from unsigned counters."""
    enabled = item['vote_settings']['digest_votes']
    schema = 'abobft-digest-phase/v1' if enabled else 'abobft-full-phase/v1'
    result = dict(**metadata, assigned_digest_votes=enabled, expected_phase_vote_schema=schema,
        prefix_audit_available=audit is not None, phase_mode_pins_verified=None,
        phase_mode_pins_by_node=None, independently_checked_digest_commit_proofs=None,
        independently_checked_full_value_commit_proofs=None,
        scope='independently verified genuine saved phase QCs and journal pins on protected stopped copies; through shutdown, not within-window attribution')
    if audit is None:
        return result
    expected_pins = {f'{chain}/v{n:02d}':schema
                     for chain in ('local-0','regional-0','global-0') for n in range(8)}
    assert audit['completed'] and audit['original_journals_unchanged']
    assert audit['phase_vote_audit_schema'] == 'stage6o/phase-vote-prefix-audit/v1'
    assert audit['assigned_digest_votes'] is enabled and audit['phase_vote_schema'] == schema
    assert type(audit['phase_mode_pins_verified']) is int and audit['phase_mode_pins_verified'] == 24
    assert audit['phase_mode_pins_by_node'] == expected_pins
    fields = ('independently_checked_digest_commit_proofs','independently_checked_full_value_commit_proofs')
    assert all(type(audit[key]) is int and audit[key] >= 0 for key in fields)
    assert type(audit['independently_checked_commit_proofs']) is int
    assert sum(audit[key] for key in fields) == audit['independently_checked_commit_proofs']
    assert audit[fields[1] if enabled else fields[0]] == 0
    result.update({key:audit[key] for key in ('phase_mode_pins_verified','phase_mode_pins_by_node') + fields})
    return result


def derive_workflow_batches(metadata, item, orders, initial_states=None):
    """Count witness transitions in an already authenticated signed union.

    ``orders is None`` means no certified prefix is available, never zero work.
    The loader below supplies one record per chain/position, independent of the
    number of retained replica copies. Ordinary APPLYs carry a witness forward.
    """
    result = []
    for chain in ('local-0', 'regional-0', 'global-0'):
        base = dict(**metadata, chain=chain, assigned_batch_max_steps=item['workflow_settings']['batch_max_steps'],
                    assigned_batch_generation=('administrative' if item['q_settings']['admin_batch'] else 'general' if item['workflow_settings']['batch_intents'] else 'disabled'),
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


def reaped_child_resources(plan, native_rows):
    """Keep each reaped generation separate from overlapping worker intervals."""
    found = {(r['index'], r['node']): r for r in native_rows}
    result = []
    metric_keys = ('user_cpu_ms', 'system_cpu_ms', 'total_cpu_ms')
    scope = ('RUSAGE_CHILDREN cumulative reaped-child CPU delta in this dedicated '
        'sequential one-child supervisor; includes worker initialization, final tail and native-exit '
        'CPU; excludes own supervisor CPU; do not add to overlapping worker observation intervals')
    for item in plan['runs']:
        for chain in ('local-0', 'regional-0', 'global-0'):
            for number in range(8):
                node = f'{chain}/v{number:02d}'
                row = found.get((item['index'], node))
                events = [] if row is None else row.get('events') or []
                lifetimes = [e for e in events if e.get('kind') in {'child_start', 'child_exit'}]
                generations = sorted({e['generation'] for e in lifetimes}) or [None]
                for generation in generations:
                    exits = [e for e in lifetimes if e['kind'] == 'child_exit' and e['generation'] == generation]
                    assert len(exits) <= 1
                    event = exits[0] if exits else None
                    resource = None if event is None else event.get('child_resources')
                    available = False
                    reason = 'child_exit_unavailable' if event is None else 'child_exit_resources_not_recorded'
                    if resource is not None:
                        assert type(resource) is dict and resource['schema'] == 'stage6p/reaped-child-cpu/v1'
                        assert type(resource['available']) is bool and resource['scope'] == scope
                        available, reason = resource['available'], resource['reason']
                        if available:
                            assert reason is None
                            assert all(type(resource[key]) in (int, float) and math.isfinite(resource[key]) and resource[key] >= 0 for key in metric_keys)
                            assert math.isclose(resource['total_cpu_ms'], resource['user_cpu_ms'] + resource['system_cpu_ms'], rel_tol=1e-12, abs_tol=1e-9)
                            for boundary in ('before', 'after'):
                                sample = resource[boundary]
                                assert sample['available'] is True and sample['reason'] is None
                                assert all(type(sample[key]) in (int, float) and math.isfinite(sample[key]) and sample[key] >= 0 for key in metric_keys[:2])
                            for key in metric_keys[:2]:
                                delta = resource['after'][key] - resource['before'][key]
                                assert delta >= 0 and math.isclose(delta, resource[key], rel_tol=1e-12, abs_tol=1e-9)
                            starts = [e for e in lifetimes if e['kind'] == 'child_start' and e['generation'] == generation]
                            assert len(starts) == 1 and starts[0]['child_pid'] == event['child_pid']
                            assert starts[0]['child_resources_before'] == resource['before']
                        else:
                            assert type(reason) is str and all(resource[key] is None for key in metric_keys)
                    result.append(dict(index=item['index'], seed=item['seed'], arm=item['arm'], node=node,
                        generation=generation, child_exit_recorded=event is not None,
                        child_pid=None if event is None else event.get('child_pid'),
                        returncode=None if event is None else event['returncode'],
                        measurement_available=available, unavailable_reason=reason,
                        reaped_child_user_cpu_ms=resource['user_cpu_ms'] if available else None,
                        reaped_child_system_cpu_ms=resource['system_cpu_ms'] if available else None,
                        reaped_child_total_cpu_ms=resource['total_cpu_ms'] if available else None,
                        raw_child_resources=resource, scope=scope))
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
    """Retain the primary, inexpensive-control and strong-control contrasts."""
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
            validation_batch=raw.get('validation_batch') if known else None
            relay_work=raw.get('relay_work') if known else None
            native_context=raw.get('native_context') if known else None
            digest_routing=raw.get('digest_routing') if known else None
            transport = status.get('transport', {}).get('counters')
            transport_known = isinstance(transport, dict)
            if transport_known:
                assert all(type(v) is int and v >= 0 for v in transport.values())
            if known:
                assert raw['schema'] == 'stage6s/upstream-diagnostics/v1'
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
                proof = raw['proof_suffix']
                assert proof['settings'] == item['proof_settings']
                assert all(type(v) is bool for v in proof['settings'].values())
                assert isinstance(proof['counters'],dict) and isinstance(proof['scope'],str)
                request = raw['request_proof']
                assert request['settings'] == item['request_settings']
                assert all(type(v) is bool for v in request['settings'].values())
                assert isinstance(request['counters'],dict) and isinstance(request['scope'],str)
                voting=raw['digest_voting']
                assert voting['settings'] == item['vote_settings']
                assert all(type(v) is bool for v in voting['settings'].values())
                assert isinstance(voting['counters'],dict) and isinstance(voting['scope'],str)
                assert voting['wire_schema'] == ('abobft-digest-phase/v1' if item['vote_settings']['digest_votes'] else 'abobft-full-phase/v1')
                assert voting['journal_identity_pinned'] is True
                frontier=raw['receipt_frontier']
                assert frontier['settings']==item['frontier_settings'] and all(type(v) is bool for v in frontier['settings'].values())
                assert frontier['wire_schema']==('abobft-known-prefixes/v2' if item['frontier_settings']['receipt_frontier_ladder'] else 'abobft-known-prefixes/v1') and isinstance(frontier['scope'],str)
                assert isinstance(validation_batch,dict) and validation_batch['settings']==item['q_settings']
                assert all(type(v) is bool for v in validation_batch['settings'].values())
                assert isinstance(validation_batch['validation_counters'],dict) and isinstance(validation_batch['intent_counters'],dict)
                assert all(type(v) is int and v >= 0 for counters in
                    (validation_batch['validation_counters'],validation_batch['intent_counters']) for v in counters.values())
                assert isinstance(validation_batch['scope'],str)
                if 'recent_admin_selections' in validation_batch:
                    recent=validation_batch['recent_admin_selections']
                    assert type(recent) is list and len(recent) <= 16 and all(type(v) is dict for v in recent)
                assert type(relay_work) is dict and relay_work['settings']==item['relay_gate_settings']
                assert all(type(v) is bool for v in relay_work['settings'].values())
                assert type(relay_work['counters']) is dict and isinstance(relay_work['scope'],str)
                assert all(type(k) is str and k.startswith('queued_work_') and type(v) is int and v>=0 for k,v in relay_work['counters'].items())
                if not item['relay_gate_settings']['queued_export_gate'] or item['pipeline_settings']['pipelined_exports']:
                    assert relay_work['counters'].get('queued_work_export_rounds_avoided',0)==0
                if not item['relay_gate_settings']['queued_receipt_gate']:
                    assert relay_work['counters'].get('queued_work_receipt_deliveries_avoided',0)==0
                assert type(digest_routing) is dict
                expected_routing=dict(item['routing_settings'],active_voting_only=item['mechanism_settings']['active_voting_only'],digest_votes=item['vote_settings']['digest_votes'])
                assert digest_routing['settings']==expected_routing and all(type(v) is bool for v in digest_routing['settings'].values())
                assert type(digest_routing['counters']) is dict and isinstance(digest_routing['scope'],str)
                assert all(type(k) is str and type(v) is int and v>=0 for k,v in digest_routing['counters'].items())
                assert raw['routing_counters']==digest_routing['counters'], 'versioned routing counters must bind the ordinary replica snapshot'
                assert digest_routing['counters'].get('omitted_inactive_envelopes',0)>=sum(digest_routing['counters'].get('omitted_'+phase,0) for phase in ('PREPARE','COMMIT'))
                if not item['routing_settings']['digest_phase_routing']:
                    assert digest_routing['counters'].get('omitted_PREPARE',0)==digest_routing['counters'].get('omitted_COMMIT',0)==0
                if not item['mechanism_settings']['active_voting_only']:
                    assert digest_routing['counters'].get('omitted_inactive_envelopes',0)==0
                assert type(native_context) is dict and native_context['enabled']==item['native_context_settings']['native_context']
                assert type(native_context['enabled']) is bool and type(native_context['recorded']) is bool
                assert isinstance(native_context['scope'],str)
                if native_context['recorded']:
                    name=native_context['path'];digest=native_context['sha256']
                    assert type(name) is str and name and Path(name).name==name
                    assert type(digest) is str and len(digest)==64 and all(c in '0123456789abcdef' for c in digest)
                else:
                    assert native_context['path'] is None and native_context['sha256'] is None
                assert type(frontier['counters']) is dict and all(type(v) is int and v>=0 for v in frontier['counters'].values())
                assert all(k.startswith(('runtime:receipt_frontier_','relay:receipt_frontier_')) for k in frontier['counters'])
                assert frontier['counters'].get('relay:receipt_frontier_additional_verification_calls',0)>=frontier['counters'].get('relay:receipt_frontier_additional_omitted_records',0)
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
                expected_proof_settings=item['proof_settings'],
                recorded_proof_suffix=raw.get('proof_suffix') if known else None,
                expected_request_settings=item['request_settings'],
                recorded_request_proof=raw.get('request_proof') if known else None,
                expected_vote_settings=item['vote_settings'],
                recorded_digest_voting=raw.get('digest_voting') if known else None,
                expected_q_settings=item['q_settings'],
                recorded_validation_batch=validation_batch,
                expected_relay_gate_settings=item['relay_gate_settings'],
                recorded_relay_work=relay_work,
                expected_routing_settings=item['routing_settings'],
                recorded_digest_routing=digest_routing,
                expected_native_context_settings=item['native_context_settings'],
                recorded_native_context=native_context,
                expected_frontier_settings=item['frontier_settings'],
                recorded_receipt_frontier=raw.get('receipt_frontier') if known else None,
                transport_counters_recorded=transport_known,
                recorded_transport_counters=transport if transport_known else None,
                transport_scope='unsigned postcutoff application frame counters; sum sender TX only, never TX+RX; excludes physical framing and is not within-window or equal-progress traffic',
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




def plots(output, plan, summaries, aggregate, statuses):
    import matplotlib
    matplotlib.use('Agg')
    import matplotlib.pyplot as plt
    policies, seeds = list(plan['policies']), sorted({r['seed'] for r in plan['runs']})
    colors = ['#475569','#d97706','#2563eb','#7c3aed','#059669','#0891b2']
    display = {'general_batch':'General K batch','legacy_active':'Legacy active routing','digest_active':'Digest active routing'}
    tickdisplay={'general_batch':'General K\nbatch','legacy_active':'Legacy active\nrouting','digest_active':'Digest active\nrouting'}

    def finish(fig, name):
        fig.tight_layout(rect=(0, .065 if name=='timely_lifecycles' else 0, 1, .96))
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
                   xticks=range(len(policies)), xticklabels=[tickdisplay[p] for p in policies], ylim=(0, 10.6), xlim=(-.5, len(policies) - .5))
            ax.tick_params(axis='x', labelrotation=0)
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
                handles,labels=ax.get_legend_handles_labels()
                fig.legend(handles,labels,loc='lower center',ncol=6,fontsize=7.5,frameon=False,bbox_to_anchor=(.5,.01))
    fig.suptitle('Three assigned blocks per policy; ? = missing follow-up; all original records retained')
    finish(fig, 'timely_lifecycles')

    from matplotlib.patches import Rectangle
    fig, ax = plt.subplots(figsize=(10, 4.8))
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
    report(args.input,args.output)


if __name__ == '__main__':
    main()
