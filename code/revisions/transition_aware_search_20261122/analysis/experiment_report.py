"""Complete-case reporting after native timing and objective/service audits.

Statistical units are independent cases, not records, callbacks or workloads.
All methods and all directions are reported. No optimizer runs in this module.
"""
from collections import defaultdict
from pathlib import Path
import argparse
import csv
import importlib.util
import math
import statistics

import numpy as np
import experiment_study as study
from controller_study import read, save, sha

DISPLAY = {'babirusa': 'Babirusa', 'greedy': 'Greedy', 'matched_local': 'Matched local search',
    'ga': 'GA', 'pso': 'PSO', 'gwo': 'GWO', 'babirusa_steady': 'Babirusa: steady-state objective',
    'babirusa_no_donation': 'Babirusa: no donation'}
PRIMARY = ('greedy', 'matched_local', 'babirusa_steady')
SECONDARY = ('ga', 'pso', 'gwo', 'babirusa_no_donation')
METRICS = ('global_H8_ms', 'local_H8_ms', 'regional_H8_ms', 'revocation_H8_ms',
    'global_completion_fraction', 'global_timely_fraction', 'revocation_completion_fraction',
    'revocation_timely_fraction', 'measured_selection_wall_ms', 'measured_selection_cpu_ms',
    'drain_ms', 'charged_handover_ms', 'changed_installs', 'paid_calls', 'global_completion_rate_per_s',
    'offered', 'global_observed', 'global_timely', 'revocations_offered', 'optimizer_invocations')


def csv_file(path, rows):
    if not rows:
        return
    fields = list(dict.fromkeys(key for row in rows for key in row))
    with Path(path).open('x', newline='') as stream:
        writer = csv.DictWriter(stream, fieldnames=fields)
        writer.writeheader()
        writer.writerows(rows)


def mean(values):
    values = [value for value in values if value is not None]
    return statistics.mean(values) if values else None


def endpoint_checker():
    path = study.PRIOR.parent / 'analysis/service_report.py'
    spec = importlib.util.spec_from_file_location('archived_endpoint_checker', path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module.verify_metrics


def holm(values):
    """Adjusted p values in original order, including ties."""
    result = [None] * len(values)
    running = 0.
    for rank, index in enumerate(sorted(range(len(values)), key=lambda i: values[i])):
        running = max(running, min(1., (len(values) - rank) * values[index]))
        result[index] = running
    return result


def sign_flip(differences, seed, draws=99999):
    values = np.asarray(differences, dtype=float)
    if not len(values) or not np.isfinite(values).all():
        raise ValueError('Complete finite paired differences required')
    if np.all(values == 0):
        return 1.
    observed = abs(float(values.mean()))
    rng = np.random.default_rng(seed)
    exceed = 0
    remaining = draws
    while remaining:
        size = min(2048, remaining)
        signs = rng.integers(0, 2, (size, len(values)), dtype=np.int8) * 2 - 1
        randomized = np.abs((signs * values).mean(axis=1))
        exceed += int(np.count_nonzero(randomized >= observed - 1e-12))
        remaining -= size
    return (exceed + 1.) / (draws + 1.)


def bootstrap_indexes(rng, count, draws, strata=None):
    if strata is None:
        return rng.integers(0, count, (draws, count))
    if len(strata) != count:
        raise ValueError('One stratum per paired case required')
    groups = defaultdict(list)
    for index, stratum in enumerate(strata):
        groups[tuple(stratum)].append(index)
    return np.concatenate([rng.choice(indices, (draws, len(indices)), replace=True)
        for _, indices in sorted(groups.items())], axis=1)


def paired_interval(proposed, control, seed, draws=20000, strata=None):
    left, right = np.asarray(proposed, dtype=float), np.asarray(control, dtype=float)
    if len(left) != len(right) or not len(left) or not np.isfinite(left).all() or not np.isfinite(right).all():
        raise ValueError('Complete finite paired cases required')
    rng = np.random.default_rng(seed)
    absolute, relative = [], []
    for start in range(0, draws, 2048):
        indexes = bootstrap_indexes(rng, len(left), min(2048, draws-start), strata)
        means_left, means_right = left[indexes].mean(axis=1), right[indexes].mean(axis=1)
        absolute.extend(means_right-means_left)
        relative.extend(100. * (means_right-means_left)/means_right)
    return dict(reduction_ci_low_ms=float(np.quantile(absolute, .025)),
        reduction_ci_high_ms=float(np.quantile(absolute, .975)),
        reduction_ci_low_pct=float(np.quantile(relative, .025)),
        reduction_ci_high_pct=float(np.quantile(relative, .975)))


def load_complete(output):
    output = Path(output).resolve()
    plan = study.verify_plan(output)
    terminal, audit = read(output / 'terminal.json'), read(output / 'audit.json')
    if not (terminal['all_native_calls_stopped'] and terminal['scientific_complete'] and audit['valid']):
        raise RuntimeError('Complete native timing and audit required')
    if terminal['completed'] != len(plan['runs']) or terminal['unknown'] or audit['episodes'] != len(plan['runs']):
        raise RuntimeError('Incomplete assignment coverage')
    by_index = {row['index']: row for row in audit['runs']}
    if len(by_index) != len(plan['runs']) or not all(row['valid'] and row['exact_saved_clock_service_replay'] for row in by_index.values()):
        raise RuntimeError('Incomplete saved-clock audit')
    verify_metrics = endpoint_checker()
    episodes, callbacks, operator_rows, architecture_rows, epoch_rows, raw_hashes = [], [], [], [], [], {}
    record_count = 0
    for assignment, status in zip(plan['runs'], terminal['runs'], strict=True):
        if status['assignment'] != assignment or status['status'] != 'completed' or sha(status['path']) != status['sha256']:
            raise RuntimeError('Changed native assignment/output')
        raw = read(status['path'])
        if raw['assignment'] != assignment:
            raise RuntimeError('Raw assignment changed')
        raw_hashes[status['path']] = status['sha256']
        outcome, block = raw['outcome'], plan['blocks'][assignment['block']]
        record_count += verify_metrics(outcome)
        row = {key: assignment[key] for key in ('index', 'block', 'arm', 'method', 'variant', 'workload', 'allowance')}
        row.update({key: block[key] for key in ('profile', 'site_count', 'duration_ms', 'replicate')})
        metrics = outcome['metrics']
        for key in ('global_H8_ms', 'local_H8_ms', 'regional_H8_ms', 'revocation_H8_ms',
                'measured_selection_wall_ms', 'measured_selection_cpu_ms', 'drain_ms', 'charged_handover_ms',
                'changed_installs', 'offered', 'global_observed', 'global_timely', 'revocations_offered'):
            row[key] = metrics[key]
        row.update(global_completion_fraction=metrics['global_observed']/metrics['offered'],
            global_timely_fraction=metrics['global_timely']/metrics['offered'],
            revocation_completion_fraction=metrics['revocations_observed']/metrics['revocations_offered'],
            revocation_timely_fraction=metrics['revocations_timely']/metrics['revocations_offered'],
            global_completion_rate_per_s=metrics['global_observed'] / (outcome['cutoff_ms'] / 1000.),
            paid_calls=sum(j['result']['native_audit']['total_paid_calls'] for j in outcome['controller_decisions']),
            optimizer_invocations=sum(j['result']['native_audit']['engine_result'] is not None for j in outcome['controller_decisions']))
        episodes.append(row)
        audit_decisions = by_index[assignment['index']]['decisions']
        if len(audit_decisions) != len(outcome['controller_decisions']) or not all(item['valid'] for item in audit_decisions):
            raise RuntimeError('Incomplete paid objective audit')
        for journal in outcome['controller_decisions']:
            native, result = journal['result']['native_audit'], journal['result']
            gate = native['final_gate']
            transition = next(item for item in outcome['transition_episodes'] if item['epoch'] == journal['epoch'])
            info = {key: row[key] for key in ('index', 'block', 'arm', 'method', 'variant', 'workload', 'allowance', 'profile', 'site_count', 'duration_ms')}
            info.update(epoch=journal['epoch'], action=result['action'], search_mode=native['selected_mode'],
                installation_mode=native['selection_provenance']['installation_mode'], wall_ms=journal['wall_ms'],
                cpu_ms=journal['cpu_ms'], pilot_calls=native['pilot_calls'], engine_calls=native['engine_calls'],
                paid_calls=native['total_paid_calls'], evaluation_ceiling=assignment['budget'],
                engine_stop_reason=native['engine_result'].get('stop_reason') if native['engine_result'] else native['engine_skip_reason'],
                predicted_drain_ms=gate['predicted_drain_ms'], actual_drain_ms=transition.get('drain_ms'),
                handover_ms=transition.get('charged_handover_ms'), installed=transition.get('installed', False),
                engine_invoked=native['engine_result'] is not None, candidate_source=gate['chosen_row']['ledger_source'])
            callbacks.append(info)
            selected = result['candidate_plan']
            architecture_rows.append(dict(**info, local_shards=selected['S'], regional_chains=selected['R'],
                global_committee=selected['global_chain']['n'],
                local_committee_mean=mean([chain['n'] for chain in selected['local_chains']]),
                regional_committee_mean=mean([chain['n'] for chain in selected['regional_chains']])))
            engine = native['engine_result']
            if engine is not None:
                best = None
                for candidate in engine['evaluation_log']:
                    score = candidate['score'] if candidate['feasible'] else None
                    gain = max(0., best-score) if best is not None and score is not None else 0.
                    if score is not None:
                        best = score if best is None else min(best, score)
                    operator_rows.append(dict(index=row['index'], block=row['block'], arm=row['arm'],
                        allowance=row['allowance'], workload=row['workload'], epoch=journal['epoch'],
                        call_id=candidate['call_id'], operator=candidate['operator'], feasible=candidate['feasible'],
                        incumbent_gain=gain, objective_cpu_ms=candidate['objective_cpu_ms'], score=score,
                        best_score=best, family_id=candidate.get('family_id')))
        public = read(block['public_path'])
        for summary in study.stress_scenarios.issue_epoch_summaries(outcome, public['epochs'], block['duration_ms']):
            epoch_rows.append(dict(block=row['block'], arm=row['arm'], allowance=row['allowance'], workload=row['workload'],
                duration_ms=row['duration_ms'], epoch=summary['epoch'], offered=summary['offered'],
                global_H8_ms=summary['tier_summaries']['global']['H8_ms'],
                revocation_H8_ms=summary['revocations']['H8_ms']))
    return plan, episodes, callbacks, operator_rows, architecture_rows, epoch_rows, dict(
        raw_sha256=raw_hashes, independently_recomputed_record_outcomes=record_count,
        plan_sha256=sha(output/'plan.json'), audit_sha256=sha(output/'audit.json'),
        terminal_sha256=sha(output/'terminal.json'), report_source_sha256=sha(__file__))


def aggregate_cases(episodes):
    groups = defaultdict(list)
    for row in episodes:
        groups[row['block'], row['arm'], row['allowance']].append(row)
    result = []
    for (block, arm, allowance), rows in sorted(groups.items()):
        if len(rows) != 2 or {row['workload'] for row in rows} != set(study.WORKLOADS):
            raise RuntimeError('Complete paired workloads required')
        result.append(dict(block=block, arm=arm, allowance=allowance,
            **{key: rows[0][key] for key in ('profile', 'site_count', 'duration_ms', 'replicate')},
            **{key: mean([row[key] for row in rows]) for key in METRICS}))
    return result


def contrasts(plan, cases):
    lookup = {(row['block'], row['arm'], row['allowance']): row for row in cases}
    rows, paired = [], []
    serial = 0
    strata = [(row['profile'], row['site_count'], row['duration_ms']) for row in plan['blocks']] if plan['stage']=='validation' else None
    for allowance in plan['allowances']:
        for control in PRIMARY + SECONDARY:
            proposed = [lookup[block['index'], 'babirusa', allowance]['global_H8_ms'] for block in plan['blocks']]
            comparator = [lookup[block['index'], control, allowance]['global_H8_ms'] for block in plan['blocks']]
            delta = [right-left for left, right in zip(proposed, comparator, strict=True)]
            pvalue = sign_flip(delta, plan['analysis_seed'] + serial)
            row = dict(allowance=allowance, proposed='babirusa', comparator=control,
                family='primary' if control in PRIMARY else 'secondary', paired_cases=len(delta),
                proposed_mean_ms=mean(proposed), comparator_mean_ms=mean(comparator),
                reduction_ms=mean(delta), reduction_pct=100.*(mean(comparator)-mean(proposed))/mean(comparator),
                wins=sum(value > 1e-9 for value in delta), ties=sum(abs(value) <= 1e-9 for value in delta),
                losses=sum(value < -1e-9 for value in delta), raw_pvalue=pvalue,
                meaningful_threshold_ms=max(.05*mean(comparator), 25.),
                meaningful_observed=mean(delta) >= max(.05*mean(comparator), 25.),
                **paired_interval(proposed, comparator, plan['analysis_seed'] + 1000 + serial, strata=strata))
            rows.append(row)
            paired.extend(dict(allowance=allowance, comparator=control, block=index,
                proposed_ms=left, comparator_ms=right, reduction_ms=right-left)
                for index, (left, right) in enumerate(zip(proposed, comparator, strict=True)))
            serial += 1
    for family in ('primary', 'secondary'):
        selected = [row for row in rows if row['family'] == family]
        for row, adjusted in zip(selected, holm([row['raw_pvalue'] for row in selected]), strict=True):
            row.update(holm_pvalue=adjusted, inferential=plan['stage']=='validation',
                significant=plan['stage']=='validation' and adjusted < .05)
    return rows, paired


def report(output, report_name='report001'):
    output = Path(output).resolve()
    if Path(report_name).name != report_name:
        raise ValueError('Single report directory name required')
    plan, episodes, callbacks, operators, architectures, epochs, evidence = load_complete(output)
    target = output / report_name
    target.mkdir(exist_ok=False)
    cases = aggregate_cases(episodes)
    summary = []
    for allowance, arm in [(allowance, arm) for allowance in plan['allowances'] for arm in study.ARMS]:
        selected = [row for row in cases if row['arm'] == arm and row['allowance'] == allowance]
        if len(selected) != len(plan['blocks']):
            raise RuntimeError('Missing method/case')
        summary.append(dict(arm=arm, display=DISPLAY[arm], allowance=allowance, cases=len(selected),
            **{key: mean([row[key] for row in selected]) for key in METRICS}))
    comparisons, paired = contrasts(plan, cases)
    stratified = []
    for dimension in ('profile', 'site_count', 'duration_ms'):
        groups = defaultdict(list)
        for row in cases:
            groups[row['arm'], row['allowance'], row[dimension]].append(row)
        for (arm, allowance, value), members in groups.items():
            stratified.append(dict(dimension=dimension, stratum=value, arm=arm, allowance=allowance,
                cases=len(members), **{key: mean([row[key] for row in members]) for key in METRICS}))
    result = dict(stage=plan['stage'], independent_cases=len(plan['blocks']), episodes=len(episodes),
        summary=summary, comparisons=comparisons, strata=stratified, evidence=evidence,
        interval_scope='Paired-case unadjusted percentile 95% bootstrap intervals; validation resamples within each fixed profile/site-count/duration stratum.',
        operator_gain_scope='operator_evaluations.csv reports chronological incumbent decreases, not causal action credit or normalized marginal donation efficiency.',
        inference='Development descriptive; validation applies separate Holm families to primary and secondary global-latency comparisons.',
        global_completion_rate_denominator='Complete simulated observation window (offered interval plus drain horizon), not only offered load duration.')
    result['stopping_diagnostics'] = {allowance: dict(
        callbacks=sum(row['allowance']==allowance for row in callbacks),
        max_paid_calls_per_callback=max(row['paid_calls'] for row in callbacks if row['allowance']==allowance),
        reached_evaluation_ceiling=sum(row['paid_calls']>=row['evaluation_ceiling'] for row in callbacks if row['allowance']==allowance),
        interpretation='Declared objective-evaluation stopping allowance' if allowance=='evaluation' else 'Emergency safety ceiling, separate from soft CPU stopping limit')
        for allowance in plan['allowances']}
    save(target/'summary.json', result)
    for name, rows in (('episodes', episodes), ('case_means', cases), ('summary', summary),
            ('contrasts', comparisons), ('paired_differences', paired), ('callbacks', callbacks),
            ('operator_evaluations', operators), ('selected_architectures', architectures),
            ('issue_epochs', epochs), ('strata', stratified)):
        csv_file(target/(name+'.csv'), rows)
    text = ['# Hierarchical-service experiment results', '',
        f"Stage: {plan['stage']}. Independent cases: {len(plan['blocks'])}. Episodes: {len(episodes)}.", '',
        'All values include complete ordinary and boundary-burst workloads. Latencies include unfinished records at the eight-second cap.', '',
        '| Method | Stopping condition | Global latency (ms) | Revocation latency (ms) | Global completion (%) |',
        '|---|---|---:|---:|---:|']
    for row in summary:
        text.append(f"| {row['display']} | {row['allowance']} | {row['global_H8_ms']:.3f} | {row['revocation_H8_ms']:.3f} | {100*row['global_completion_fraction']:.3f} |")
    text += ['', 'Positive differences below favor Babirusa. Confidence intervals are paired-case, unadjusted 95% bootstrap intervals.', '',
        '| Comparator | Condition | Reduction (ms) | 95% interval (ms) | Reduction (%) | Holm p |',
        '|---|---|---:|---|---:|---:|']
    for row in comparisons:
        text.append(f"| {DISPLAY[row['comparator']]} | {row['allowance']} | {row['reduction_ms']:.3f} | [{row['reduction_ci_low_ms']:.3f}, {row['reduction_ci_high_ms']:.3f}] | {row['reduction_pct']:.2f} | {row['holm_pvalue']:.5f} |")
    if plan['stage'] == 'development':
        text += ['', 'Development p values are descriptive diagnostics, not confirmatory findings. No validation outcome has informed this revision.']
        from scipy.stats import norm
        sensitivity = []
        for control in PRIMARY:
            values = [row['reduction_ms'] for row in paired if row['comparator'] == control]
            sd = statistics.stdev(values)
            approximate = (norm.ppf(1-.05/(2*6)) + norm.ppf(.8))*sd/math.sqrt(48)
            sensitivity.append(dict(comparator=control, development_sd_ms=sd, validation_cases=48,
                approximate_80pct_detectable_difference_ms=approximate,
                assumptions='Normal paired-mean approximation, conservative Bonferroni alpha .05/6, 80% power; descriptive planning sensitivity, not guaranteed sign-flip test power.'))
        save(target/'sample_size_sensitivity.json', sensitivity)
    (target/'RESULTS.md').write_text('\n'.join(text)+'\n')
    print(str(target), flush=True)


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--output', required=True)
    parser.add_argument('--name', default='report001')
    args = parser.parse_args()
    report(args.output, args.name)
