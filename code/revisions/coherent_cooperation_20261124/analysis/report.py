"""Analyze retained Family cooperation journals; never invoke search or the model.

Run only after native timing is stopped. Raw journals are hash-verified. Existing
outputs are never overwritten. Development is descriptive. See EXPERIMENT_PLAN.md.
"""
from __future__ import annotations

import argparse
from collections import Counter, defaultdict
import csv
import gzip
import hashlib
import json
import math
from pathlib import Path

from sequence_metrics import sequence_tables

import numpy as np
from scipy.stats import t as student_t

SEARCH_METRICS = ('within_budget_reduction_pct', 'returned_reduction_pct',
    'optimizer_cpu_ms', 'paid_evaluations', 'cpu_overshoot_ms',
    'infeasible_evaluations', 'repeated_architectures')
SERVICE_METRICS = ('global_mean_ms', 'global_p95_capped_ms', 'revocation_mean_ms',
    'local_mean_ms', 'regional_mean_ms', 'global_completion_fraction',
    'global_timely_fraction', 'selection_cpu_ms', 'selection_wall_ms',
    'drain_ms', 'charged_handover_ms', 'changed_installs', 'paid_calls', 'unfinished')
COLORS = ('#0072B2', '#D55E00', '#009E73', '#CC79A7', '#E69F00', '#56B4E9', '#555555', '#882255')
STRATA = ('site_count', 'profile', 'load_multiplier')


def read(path):
    path = Path(path)
    raw = path.read_bytes()
    return json.loads(gzip.decompress(raw) if path.suffix == '.gz' else raw)


def sha(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def write_json(path, value):
    with Path(path).open('x') as stream:
        json.dump(value, stream, indent=2, sort_keys=True, allow_nan=False)
        stream.write('\n')


def write_csv(path, rows):
    fields = list(dict.fromkeys(k for row in rows for k in row))
    with Path(path).open('x', newline='') as stream:
        writer = csv.DictWriter(stream, fieldnames=fields)
        writer.writeheader()
        for row in rows:
            writer.writerow({k: json.dumps(v, sort_keys=True) if isinstance(v, (dict, list)) else v
                             for k, v in row.items()})


def number(value):
    try:
        result = float(value)
        return result if math.isfinite(result) else None
    except (ValueError, TypeError):
        return None


def score(row):
    return number(row.get('score')) if row and row.get('feasible') else None


def estimate(values, blocks):
    """Case-weighted stratified t interval; missing strata are never collapsed."""
    values = np.asarray(values, dtype=float)
    if len(values) != len(blocks) or not np.isfinite(values).all():
        raise ValueError('Finite aligned independent-case observations required')
    n = len(values)
    if not n:
        return dict(mean=None, ci_low=None, ci_high=None, n=0, interval_status='no_observations')
    result = dict(mean=float(values.mean()), ci_low=None, ci_high=None, n=n)
    keys = [tuple(b.get(k) for k in STRATA) for b in blocks]
    variances, sizes = [], []
    for key in set(keys):
        sample = values[[i for i, value in enumerate(keys) if value == key]]
        if len(sample) < 2:
            return dict(result, interval_status='fewer_than_two_cases_in_observed_stratum')
        variances.append((len(sample)/n)**2 * float(np.var(sample, ddof=1))/len(sample))
        sizes.append(len(sample))
    variance = sum(variances)
    if variance == 0:
        return dict(result, ci_low=result['mean'], ci_high=result['mean'],
                    interval_status='zero_observed_within_stratum_variance')
    df = variance**2/sum(v*v/(size-1) for v, size in zip(variances, sizes))
    radius = float(student_t.ppf(.975, df)*np.sqrt(variance))
    return dict(result, ci_low=result['mean']-radius, ci_high=result['mean']+radius,
                interval_status='pointwise_stratified_t', degrees_of_freedom=float(df))


def sign_flip(values, seed, draws=99999):
    """Two-sided test. Exact for <=16 cases; seeded Monte Carlo otherwise."""
    values = np.asarray(values, dtype=float)
    if not len(values) or not np.isfinite(values).all():
        raise ValueError('Finite nonempty paired differences required')
    observed = abs(float(values.mean()))
    if len(values) <= 16:
        count, extreme = 1 << len(values), 0
        for first in range(0, count, 4096):
            integers = np.arange(first, min(count, first+4096), dtype=np.uint64)
            signs = ((integers[:, None] >> np.arange(len(values), dtype=np.uint64)) & 1).astype(float)*2-1
            extreme += np.count_nonzero(abs((signs*values).mean(axis=1)) >= observed-1e-12)
        return float(extreme/count), 'exact_sign_flip'
    rng, extreme = np.random.default_rng(seed), 0
    for first in range(0, draws, 4096):
        signs = rng.integers(0, 2, (min(4096, draws-first), len(values)))*2-1
        extreme += np.count_nonzero(abs((signs*values).mean(axis=1)) >= observed-1e-12)
    return float((extreme+1)/(draws+1)), 'monte_carlo_sign_flip'


def holm(values):
    values = np.asarray(values, dtype=float)
    if not len(values) or not np.isfinite(values).all() or np.any((values < 0) | (values > 1)):
        raise ValueError('Finite p-values in [0,1] required')
    result, previous = np.empty(len(values)), 0.
    for rank, i in enumerate(np.argsort(values)):
        previous = max(previous, min(1., (len(values)-rank)*values[i]))
        result[i] = previous
    return result.tolist()


def assignment_key(row):
    return row['task'], row.get('allowance', row.get('criterion')), row['method'], int(row['block'])


def load_campaign(campaign):
    plan, terminal = read(campaign/'plan.json'), read(campaign/'terminal.json')
    if not terminal.get('all_native_calls_stopped'):
        raise ValueError('Native timing must be stopped before analysis')
    assignments = {int(a['index']): a for a in plan['runs']}
    if len(assignments) != len(plan['runs']):
        raise ValueError('Duplicate planned run index')
    statuses = {}
    for status in terminal['runs']:
        index = int(status['assignment']['index'])
        if index in statuses or assignments.get(index) != status['assignment']:
            raise ValueError('Duplicate or changed terminal assignment')
        statuses[index] = status
    rows, engines, raw_sources, run_accounting = [], [], {}, []
    for index, assignment in assignments.items():
        status = statuses.get(index, {'status': 'missing_terminal_status'})
        account = dict(index=index, **dict(zip(('task', 'allowance', 'method', 'block'), assignment_key(assignment))),
                       status=status['status'])
        run_accounting.append(account)
        if status['status'] != 'completed':
            continue
        path = Path(status['path'])
        if not path.is_absolute():
            path = campaign/path
        if sha(path) != status['sha256']:
            raise ValueError('Changed raw journal: '+str(path))
        raw = read(path)
        if raw.get('assignment') != assignment:
            raise ValueError('Raw assignment mismatch: '+str(path))
        raw_sources[str(path)] = status['sha256']
        if assignment['task'] == 'snapshot':
            nested = [(None, raw['result'])]
        else:
            nested = [(d.get('epoch'), d.get('result', {}).get('native_audit', {}).get('engine_result'))
                      for d in raw['outcome']['controller_decisions']]
        for epoch, engine in nested:
            if engine is not None:
                engines.append(dict(assignment=assignment, epoch=epoch, engine=engine, campaign=str(campaign),
                                    raw_path=str(path), raw_sha256=status['sha256']))
    metrics_path = campaign/'metrics.csv'
    if metrics_path.exists():
        with metrics_path.open() as stream:
            rows = list(csv.DictReader(stream))
        expected = {assignment_key(assignments[i]) for i, status in statuses.items() if status['status'] == 'completed'}
        seen = set()
        for row in rows:
            key = assignment_key(row)
            if key not in expected or key in seen:
                raise ValueError('Unexpected or duplicate metric row')
            seen.add(key)
    audit = read(campaign/'audit.json') if (campaign/'audit.json').exists() else None
    receipt = read(campaign/'metrics_receipt.json') if (campaign/'metrics_receipt.json').exists() else None
    audited = bool(audit and audit.get('valid') and receipt and receipt.get('valid'))
    if audit:
        for name in ('plan', 'terminal'):
            expected = audit.get(name+'_sha256')
            if expected and expected != sha(campaign/(name+'.json')):
                raise ValueError('Audit identity mismatch: '+name)
    if receipt:
        if receipt.get('sha256') != sha(metrics_path):
            raise ValueError('Changed metrics since receipt')
        if receipt.get('audit_sha256') != sha(campaign/'audit.json'):
            raise ValueError('Changed audit since metrics receipt')
    return plan, terminal, rows, engines, run_accounting, raw_sources, audited


def summarize_endpoints(plan, rows):
    blocks = {int(b['index']): b for b in plan['blocks']}
    summaries, lookup = [], {assignment_key(row): row for row in rows}
    conditions = sorted({(a['task'], a['allowance'], a['method']) for a in plan['runs']})
    for task, allowance, method in conditions:
        planned = sorted({int(a['block']) for a in plan['runs']
                          if (a['task'], a['allowance'], a['method']) == (task, allowance, method)})
        for metric in SEARCH_METRICS if task == 'snapshot' else SERVICE_METRICS:
            values = [(i, number(lookup.get((task, allowance, method, i), {}).get(metric))) for i in planned]
            observed = [(i, v) for i, v in values if v is not None]
            summaries.append(dict(task=task, allowance=allowance, method=method, metric=metric,
                planned_cases=len(planned), missing_cases=[i for i, value in values if value is None],
                **estimate([v for _, v in observed], [blocks[i] for i, _ in observed])))
    return summaries, lookup, blocks


def comparisons(plan, lookup, blocks, inferential):
    declaration = plan.get('analysis_plan', {})
    focal = declaration.get('focal_method', plan['methods'][0])
    specs = declaration.get('comparisons')
    if specs is None:
        specs = [dict(task=task, allowance=allowance, comparator=m, metric=metric,
                      higher_is_better=higher, family='undeclared_descriptive')
                 for task, allowance, metric, higher in (
                     ('snapshot', 'evaluation', 'within_budget_reduction_pct', True),
                     ('snapshot', 'processor_time', 'within_budget_reduction_pct', True),
                     ('snapshot', 'evaluation', 'optimizer_cpu_ms', False),
                     ('service', 'processor_time', 'global_mean_ms', False))
                 for m in plan['methods'] if m != focal]
    output, case_rows, deltas = [], [], []
    spec_keys = set()
    for spec in specs:
        task, allowance, comparator, metric = [spec[k] for k in ('task', 'allowance', 'comparator', 'metric')]
        key = (task, allowance, comparator, metric)
        if key in spec_keys:
            raise ValueError('Duplicate comparison specification')
        spec_keys.add(key)
        higher = spec['higher_is_better']
        if type(higher) is not bool:
            raise ValueError('higher_is_better must be boolean')
        expected = sorted({int(a['block']) for a in plan['runs'] if a['task'] == task and a['allowance'] == allowance
                           and a['method'] in (focal, comparator)})
        delta, included, left, right = [], [], [], []
        for case in expected:
            a = number(lookup.get((task, allowance, focal, case), {}).get(metric))
            b = number(lookup.get((task, allowance, comparator, case), {}).get(metric))
            paired = a is not None and b is not None
            advantage = (a-b if higher else b-a) if paired else None
            case_rows.append(dict(**spec, focal_method=focal, block=case, focal_value=a,
                                  comparator_value=b, complete_pair=paired, advantage=advantage))
            if paired:
                delta.append(advantage); included.append(case); left.append(a); right.append(b)
        row = dict(**spec, focal_method=focal, focal_mean=float(np.mean(left)) if left else None,
            comparator_mean=float(np.mean(right)) if right else None, planned_cases=len(expected),
            incomplete_cases=[i for i in expected if i not in included],
            **estimate(delta, [blocks[i] for i in included]),
            inference_status='descriptive')
        row['mean_advantage'] = row.pop('mean')
        row['relative_advantage_pct'] = 100*row['mean_advantage']/row['comparator_mean'] if row['comparator_mean'] else None
        row['units'] = 'percentage points' if metric.endswith('_pct') else 'ms' if metric.endswith('_ms') else 'metric units'
        output.append(row); deltas.append(delta)
    if inferential and specs:
        for family in sorted({r['family'] for r in output}):
            indices = [i for i, row in enumerate(output) if row['family'] == family]
            # A missing endpoint keeps its predeclared slot with p=1; no reduction
            # of the correction family after outcomes are seen.
            raw = []
            for i in indices:
                row = output[i]
                if row['incomplete_cases'] or not row['n']:
                    row.update(p_value=None, inference_status='incomplete_predeclared_endpoint')
                    raw.append(1.)
                else:
                    p, test = sign_flip(deltas[i], int(plan['analysis_seed'])+i)
                    row.update(p_value=p, inference_status=test)
                    raw.append(p)
            for i, adjusted in zip(indices, holm(raw)):
                output[i].update(holm_family_size=len(indices), holm_p=adjusted,
                    supports_advantage=output[i]['p_value'] is not None and adjusted < .05
                    and output[i]['mean_advantage'] > 0)
    return output, case_rows


def mechanism_tables(engines):
    pairs, observations, engines_out, details = [], [], [], []
    for item in engines:
        assignment, engine = item['assignment'], item['engine']
        common = dict(task=assignment['task'], allowance=assignment['allowance'],
                      method=assignment['method'], block=assignment['block'], epoch=item['epoch'],
                      campaign=item.get('campaign', ''), case_id=f"{item.get('campaign', '')}::{assignment['block']}")
        trace = engine['evaluation_log']
        calls = {row['call_id']: row for row in trace}
        if len(calls) != len(trace):
            raise ValueError('Duplicate paid call ID')
        counters = engine.get('diagnostic_counters', {})
        total_objective_cpu = sum(number(row.get('objective_cpu_ms')) or 0 for row in trace)
        total_cpu = number(engine.get('cpu_ms'))
        # This residual includes all non-objective engine work, not decoder CPU.
        engine_row = dict(**common, raw_path=item['raw_path'], paid_evaluations=len(trace),
            optimizer_cpu_ms=total_cpu, paid_decode_and_objective_cpu_ms=total_objective_cpu,
            non_objective_engine_cpu_ms=None if total_cpu is None else total_cpu-total_objective_cpu,
            pending_exploration=engine.get('pending_exploration') is not None,
            censored_pairs=sum(not pair['complete'] for pair in engine.get('paired_auditions', [])),
            complete_pairs=sum(pair['complete'] for pair in engine.get('paired_auditions', [])),
            diagnostic_counters=counters,
            cooperation_diagnostics=engine.get('cooperation_diagnostics'),
            final_family_state=engine.get('final_family_state'))
        for name, value in engine.items():
            if any(token in name for token in ('cpu', 'admission', 'archive', 'donor', 'cooperation')) and name not in engine_row:
                if isinstance(value, (int, float, str, bool, type(None))):
                    engine_row[name] = value
                elif name not in ('evaluation_log',):
                    details.append(dict(**common, scope='engine', name=name, value=value))
        engines_out.append(engine_row)
        for decision in engine.get('controller_decisions', []):
            if decision.get('requested') == 'donation':
                details.append(dict(**common, scope='cooperation_request', name='controller_decision', value=decision))
        for row in trace:
            proposal = row.get('proposal') or {}
            if row.get('operator') == 'family_donation' or any(token in k for k in proposal for token in ('donor', 'admission', 'compatibility', 'archive')):
                details.append(dict(**common, scope='paid_proposal', call_id=row['call_id'],
                                    name=row['operator'], value=proposal))
        for pair in engine.get('paired_auditions', []):
            rows = [calls[i] for i in pair['call_ids']]
            members = {row['pair']['member']: row for row in rows}
            if len(members) != len(rows) or (pair['complete'] and set(members) != {'local', 'donor'}):
                raise ValueError('Malformed cooperation pair')
            local, donor = members.get('local'), members.get('donor')
            before = calls.get(pair.get('frozen_team_best_call_id'))
            ls, ds, bs = score(local), score(donor), score(before)
            signed = ls-ds if pair['complete'] and ls is not None and ds is not None else None
            # An infeasible local sibling has +infinity effective cost in the
            # engine. It does not invalidate a feasible donor's incumbent gain.
            effective_local = ls if ls is not None else math.inf if local and not local['feasible'] else None
            marginal = max(0., min(bs, effective_local)-ds) if pair['complete'] and all(
                v is not None for v in (bs, effective_local, ds)) else None
            matching = [o for o in engine.get('efficiency_observations', []) if o['action'] == 'donation'
                        and set(o['call_ids']) == set(pair['call_ids'])]
            if pair['complete'] and len(matching) != 1:
                raise ValueError('Complete pair lacks unique recorded credit')
            if marginal is not None and not math.isclose(matching[0]['normalized_gain'], marginal/max(1., abs(bs)), rel_tol=1e-10, abs_tol=1e-12):
                raise ValueError('Recorded pair credit disagrees with frozen baseline')
            state = 'censored' if not pair['complete'] else 'finite_feasible' if signed is not None else 'undefined_infeasible_or_missing_score'
            pairs.append(dict(**common, pair_id=pair['pair_id'], complete=pair['complete'], outcome_status=state,
                call_ids=pair['call_ids'], local_call_id=None if local is None else local['call_id'],
                donor_call_id=None if donor is None else donor['call_id'], before_score=bs, local_score=ls,
                donor_score=ds, local_feasible=None if local is None else local['feasible'],
                donor_feasible=None if donor is None else donor['feasible'], signed_local_minus_donor=signed,
                signed_outcome=None if signed is None else 'positive' if signed > 0 else 'negative' if signed < 0 else 'zero',
                raw_marginal_gain=marginal, normalized_marginal_gain=None if marginal is None else marginal/max(1., abs(bs)),
                recorded_pair_cpu_ms=matching[0]['cpu_ms'] if matching else None,
                paid_evaluations=len(rows), paid_decode_and_objective_cpu_ms=sum(r['objective_cpu_ms'] for r in rows),
                genuine_trait_transfer=None if donor is None else donor.get('genuine_trait_transfer'),
                repeated_donor_architecture=None if donor is None else donor.get('same_plan_first_call_id') is not None,
                donor_proposal=None if donor is None else donor.get('proposal')))
        for observation in engine.get('efficiency_observations', []):
            observations.append(dict(**common, **observation))
    return pairs, observations, engines_out, details


def grouped_mechanisms(pairs, observations, engine_rows):
    keys = ('task', 'allowance', 'method', 'block')
    groups = {}
    for engine in engine_rows:
        key = tuple(engine[k] for k in keys)
        row = groups.setdefault(key, dict(zip(keys, key), engine_invocations=0, paid_evaluations=0,
            optimizer_cpu_ms=0., paid_decode_and_objective_cpu_ms=0., non_objective_engine_cpu_ms=0.,
            complete_pairs=0, censored_pairs=0, finite_signed_pairs=0, positive_signed_pairs=0,
            zero_signed_pairs=0, negative_signed_pairs=0, undefined_complete_pairs=0,
            positive_marginal_pairs=0, signed_utility_sum=0., raw_marginal_gain_sum=0.))
        row['engine_invocations'] += 1
        for k in ('paid_evaluations', 'optimizer_cpu_ms', 'paid_decode_and_objective_cpu_ms', 'non_objective_engine_cpu_ms', 'complete_pairs', 'censored_pairs'):
            row[k] += engine.get(k) or 0
    for pair in pairs:
        row = groups[tuple(pair[k] for k in keys)]
        if pair['signed_local_minus_donor'] is not None:
            row['finite_signed_pairs'] += 1
            row[pair['signed_outcome']+'_signed_pairs'] += 1
            row['signed_utility_sum'] += pair['signed_local_minus_donor']
        elif pair['complete']:
            row['undefined_complete_pairs'] += 1
        if pair['raw_marginal_gain'] is not None:
            row['raw_marginal_gain_sum'] += pair['raw_marginal_gain']
            row['positive_marginal_pairs'] += pair['raw_marginal_gain'] > 0
    operators = defaultdict(lambda: dict(completed_observations=0, paid_evaluations=0,
                                          cpu_ms=0., normalized_gain=0.))
    for observation in observations:
        key = tuple(observation[k] for k in keys)+ (observation['action'],)
        row = operators[key]
        row['completed_observations'] += 1
        for name in ('paid_evaluations', 'cpu_ms', 'normalized_gain'):
            row[name] += observation[name]
    output = []
    for key, values in operators.items():
        output.append(dict(zip(keys+('action',), key), **values,
            gain_per_paid_evaluation=values['normalized_gain']/values['paid_evaluations'] if values['paid_evaluations'] else None,
            gain_per_cpu_ms=values['normalized_gain']/values['cpu_ms'] if values['cpu_ms'] > 0 else None))
    return list(groups.values()), output


def convergence(plan, engines, blocks):
    groups = defaultdict(list)
    for item in engines:
        a, e = item['assignment'], item['engine']
        if a['task'] != 'snapshot':
            continue
        groups[a['allowance'], a['method']].append((a, e))
    rows = []
    for (allowance, method), entries in groups.items():
        if allowance == 'evaluation':
            stop = max(int(a.get('budget', e.get('budget', len(e['evaluation_log'])))) for a, e in entries)
            grid = np.arange(stop+1, dtype=float)
        else:
            limits = [number(a.get('cpu_limit_ms', e.get('cpu_limit_ms'))) for a, e in entries]
            stop = min(v for v in limits if v is not None)
            grid = np.linspace(0., stop, 161)
        curves, cases = [], []
        for a, e in entries:
            log, best = e['evaluation_log'], None
            baseline = score(log[0])
            if baseline is None or baseline <= 0:
                raise ValueError('Positive feasible initial incumbent required for percent reduction')
            x, y = [], []
            for row in log:
                s = score(row)
                if s is not None:
                    best = s if best is None else min(best, s)
                x.append(row['call_id']+1 if allowance == 'evaluation' else row['call_start_cpu_ms']+row['objective_cpu_ms'])
                y.append(100*(baseline-best)/baseline if best is not None else 0.)
            indices = np.searchsorted(x, grid, side='right')-1
            line = np.zeros(len(grid)); valid = indices >= 0
            line[valid] = np.asarray(y)[indices[valid]]
            curves.append(line); cases.append(blocks[int(a['block'])])
        data = np.asarray(curves)
        expected = len({a['block'] for a in plan['runs'] if a['task'] == 'snapshot' and a['allowance'] == allowance and a['method'] == method})
        for i, x in enumerate(grid):
            rows.append(dict(allowance=allowance, method=method, x=float(x), planned_cases=expected,
                             **estimate(data[:, i], cases)))
    return rows


def cooperation_details(engines):
    events, descriptors, clocks, archives = [], [], [], []
    for item in engines:
        a, engine = item['assignment'], item['engine']
        common = dict(task=a['task'], allowance=a['allowance'], method=a['method'], block=a['block'], epoch=item['epoch'])
        for event in engine.get('cooperation_events', []):
            events.append(dict(**common, **{k: v for k, v in event.items() if k != 'descriptors'}))
            for descriptor in event.get('descriptors', []):
                descriptors.append(dict(**common, visit_index=event.get('visit_index'),
                                        recipient_call_id=event.get('recipient_call_id'), **descriptor))
        for clock in engine.get('cooperation_clock_observations', []):
            clocks.append(dict(**common, **clock))
        for event in engine.get('archive_events', []):
            archives.append(dict(**common, **event))
    return events, descriptors, clocks, archives


def learning_gate(engines, pairs):
    """Deduplicate same context/parent/local/donor triples across methods.

    All observations remain in pairs.csv for cost accounting. Gate totals do
    not claim prospective model value or counterfactual donor supervision.
    """
    engine_map = {(e.get('campaign', ''), e['assignment']['task'], e['assignment']['allowance'],
                   e['assignment']['method'], e['assignment']['block'], e['epoch']): e['engine'] for e in engines}
    unique, total_finite = {}, 0
    for pair in pairs:
        if not pair['complete'] or pair['signed_local_minus_donor'] is None or pair['before_score'] is None:
            continue
        total_finite += 1
        key = tuple(pair[k] for k in ('campaign', 'task', 'allowance', 'method', 'block', 'epoch'))
        engine = engine_map[key]
        calls = {row['call_id']: row for row in engine['evaluation_log']}
        local, donor = calls[pair['local_call_id']], calls[pair['donor_call_id']]
        parent_id = next((p['recipient_call_id'] for p in engine.get('paired_auditions', []) if p['pair_id'] == pair['pair_id']), None)
        parent = calls.get(parent_id)
        if parent is None or not local.get('parent_call_ids') or local['parent_call_ids'][0] != parent_id or not donor.get('parent_call_ids') or donor['parent_call_ids'][0] != parent_id:
            raise ValueError('Learning label requires the same frozen recipient')
        def objective_snapshot(row):
            return (row.get('evaluation_result') or {}).get('transition_search',{}).get('snapshot_digest')
        local_context,donor_context=objective_snapshot(local),objective_snapshot(donor)
        if local_context != donor_context:
            raise ValueError('Paired candidates used different objective snapshots')
        identity = dict(context=dict(case=engine.get('case_digest') or (pair['case_id'], pair['epoch']),
                                     objective_snapshot=local_context),
                        parent=parent.get('plan') or parent.get('vector'), local=local.get('plan') or local.get('vector'),
                        donor=donor.get('plan') or donor.get('vector'))
        digest = hashlib.sha256(json.dumps(identity, sort_keys=True, separators=(',', ':')).encode()).hexdigest()
        threshold = .005*max(1.,abs(pair['before_score']))
        row = dict(triple_sha256=digest, case_id=pair['case_id'], block=pair['block'], task=pair['task'], epoch=pair['epoch'],
            signed_utility=pair['signed_local_minus_donor'], frozen_team_best_score=pair['before_score'],
            practical_label_threshold=threshold,
            positive_above_threshold=pair['signed_local_minus_donor'] > threshold,
            negative_below_threshold=pair['signed_local_minus_donor'] < -threshold,
            positive_marginal=pair['raw_marginal_gain'] is not None and pair['raw_marginal_gain'] > 0,
            occurrences=1)
        if digest in unique:
            # Identical paid architectures must have identical objective labels.
            old = unique[digest]
            if not math.isclose(old['signed_utility'], row['signed_utility'], rel_tol=1e-10, abs_tol=1e-12):
                raise ValueError('Deduplicated triple changed objective utility')
            old['occurrences'] += 1
            # Conservative gate if the frozen team best differs across methods.
            old['positive_above_threshold'] &= row['positive_above_threshold']
            old['negative_below_threshold'] &= row['negative_below_threshold']
            old['positive_marginal'] &= row['positive_marginal']
            old['practical_label_threshold'] = max(old['practical_label_threshold'], threshold)
        else:
            unique[digest] = row
    rows = list(unique.values())
    counts = dict(unique_finite_same_parent_triples=len(rows), cases=len({r['case_id'] for r in rows}),
        positive_above_threshold=sum(r['positive_above_threshold'] for r in rows),
        negative_below_threshold=sum(r['negative_below_threshold'] for r in rows),
        positive_cases=len({r['case_id'] for r in rows if r['positive_above_threshold']}),
        positive_marginal_triples=sum(r['positive_marginal'] for r in rows),
        all_finite_observations=total_finite, duplicate_observations=total_finite-len(rows))
    thresholds = dict(unique_finite_same_parent_triples=200, cases=24, positive_above_threshold=20,
                      negative_below_threshold=20, positive_cases=6)
    failures = [f'{key}: {counts[key]} < {limit}' for key, limit in thresholds.items() if counts[key] < limit]
    return dict(counts=counts, thresholds=thresholds, eligible_for_separate_model_development=not failures,
        failed_requirements=failures,
        interpretation='Adequacy gate only. No model has been trained or validated. Actual observed triples only; unavailable counterfactual donor labels are not invented. Conservative threshold and marginal classification for duplicate triples with differing frozen team best.'), rows


def stage_selection(plan, lookup):
    declaration = plan.get('analysis_plan', {})
    selection = declaration.get('selection_rule')
    # Explicit policy can be declared by the harness. No policy means no
    # automatic arm selection from retrospectively inspected endpoint values.
    if not selection:
        return dict(status='not_declared', selected_method=None)
    reference = selection['reference_method']
    candidates = selection['candidate_methods']
    tie_order = selection.get('tie_order', candidates)
    rows = []
    for method in candidates:
        complete = True
        values = {}
        for name, task, allowance, metric in (
            ('search', 'snapshot', 'processor_time', 'within_budget_reduction_pct'),
            ('service', 'service', 'processor_time', 'global_mean_ms')):
            expected = {int(a['block']) for a in plan['runs'] if a['task'] == task and a['allowance'] == allowance
                        and a['method'] in (reference, method)}
            ours, baseline = [], []
            for i in sorted(expected):
                a = number(lookup.get((task, allowance, method, i), {}).get(metric))
                b = number(lookup.get((task, allowance, reference, i), {}).get(metric))
                if a is None or b is None:
                    complete = False
                else:
                    ours.append(a); baseline.append(b)
            if not expected or not ours:
                complete = False
            values[name+'_pairs'] = len(ours)
            if ours:
                values[name+'_delta'] = float(np.mean(np.asarray(ours)-np.asarray(baseline)))
                values[name+'_reference_mean'] = float(np.mean(baseline))
        search_delta = values.get('search_delta')
        service_pct = -100*values['service_delta']/values['service_reference_mean'] if values.get('service_reference_mean') else None
        eligible = complete and search_delta >= -.5 and service_pct >= -1.
        passes = eligible and (search_delta >= .5 or service_pct >= 1.)
        rows.append(dict(method=method, complete=complete, search_advantage_pp=search_delta,
            global_latency_reduction_pct=service_pct, eligible=eligible, passes=passes, **values))
    if any(not row['complete'] for row in rows):
        return dict(status='incomplete_development_endpoints', selected_method=None, candidate_results=rows, rule=selection)
    passing = [r for r in rows if r['passes']]
    passing.sort(key=lambda r: (-r['search_advantage_pp'], -r['global_latency_reduction_pct'], tie_order.index(r['method'])))
    selected = passing[0]['method'] if passing else reference
    return dict(status='descriptive_predeclared_rule', selected_method=selected, reference_method=reference,
                candidate_results=rows, rule=selection,
                interpretation='Development arm selection only; selected performance requires fresh confirmation.')


def make_figures(target, plan, summaries, contrasts, curves, pairs, operators, case_mechanisms, clocks):
    import matplotlib
    matplotlib.use('Agg')
    import matplotlib.pyplot as plt
    plt.rcParams.update({'font.family': 'DejaVu Sans', 'font.size': 8.5, 'axes.titlesize': 10,
                         'pdf.fonttype': 42, 'ps.fonttype': 42, 'svg.fonttype': 'none',
                         'axes.spines.top': False, 'axes.spines.right': False})
    figdir = target/'figures'; figdir.mkdir()
    methods = plan['methods']
    labels = plan.get('analysis_plan', {}).get('method_labels', {})
    default_labels = {'family_current_recent':'Original donor selection', 'family_uniform_recent':'Uniform donor selection',
        'family_context_recent':'Compatible donor selection', 'family_current_diverse':'Original donor + diverse archive',
        'family_uniform_diverse':'Uniform donor + diverse archive', 'family_context_diverse':'Compatible donor + diverse archive',
        'family_no_cooperation':'Without Family cooperation', 'babirusa_stable':'Previous Babirusa',
        'matched_local':'Matched local search', 'greedy':'Greedy', 'ga':'GA', 'pso':'PSO', 'gwo':'GWO'}
    if plan.get('stage')=='validation' and plan.get('analysis_plan',{}).get('focal_method')=='family_current_recent':
        default_labels['family_current_recent']='Babirusa (retained policy)'
    label = lambda method: labels.get(method, default_labels.get(method, method.replace('_', ' ')))
    allowance_label = lambda value: 'Fixed evaluation budget' if value == 'evaluation' else 'CPU time limit'
    action_label = lambda action: {'honing':'Mud ploughing','donation':'Family cooperation','scout':'Solitary scouting','swim':'Swimming'}.get(action, action)
    color = lambda method: COLORS[methods.index(method) % len(COLORS)]
    figures = []
    def save(fig, name, caption):
        for ext in ('png', 'pdf', 'svg'):
            path = figdir/f'{name}.{ext}'
            fig.savefig(path, dpi=300, facecolor='white')
            figures.append(dict(path=str(path), sha256=sha(path), caption=caption))
        plt.close(fig)
    def point(ax, row, y, method, key='mean'):
        if row.get(key) is None:
            return
        if row.get('ci_low') is None:
            ax.plot(row[key], y, 'x', color=color(method), markersize=5)
        else:
            ax.errorbar(row[key], y, xerr=[[max(0., row[key]-row['ci_low'])],
                [max(0., row['ci_high']-row[key])]], fmt='o', color=color(method), capsize=3, markersize=4)
    panels = [('service', 'processor_time', 'global_mean_ms', 'Global latency advantage (ms)'),
              ('snapshot', 'evaluation', 'within_budget_reduction_pct', 'Cost reduction advantage (pp)'),
              ('snapshot', 'processor_time', 'within_budget_reduction_pct', 'Cost reduction advantage (pp)')]
    available = [(spec, [r for r in contrasts if (r['task'], r['allowance'], r['metric']) == spec[:3]]) for spec in panels]
    available = [(spec, rows) for spec, rows in available if rows]
    if available:
        fig, axes = plt.subplots(1, len(available), figsize=(4.4*len(available), max(4., .37*len(methods)+1.5)), squeeze=False, layout='constrained')
        for ax, (spec, rows) in zip(axes.flat, available):
            for i, row in enumerate(rows):
                point(ax, row, i, row['comparator'], 'mean_advantage')
            ax.set_yticks(range(len(rows)), [f"{label(r['comparator'])} (n={r['n']})"+
                (' *' if r.get('holm_p') is not None and r['holm_p'] < .05 else '') for r in rows]); ax.invert_yaxis()
            ax.axvline(0, color='#555555', linestyle='--', linewidth=.8)
            ax.set(xlabel=spec[3], title=allowance_label(spec[1])); ax.grid(axis='x', alpha=.2)
        save(fig, 'paired_effects', 'Case-paired focal-method advantages; positive values favor the focal method. All predeclared comparisons are retained, including unfavorable results. Bars are pointwise approximate 95% stratified t intervals, not multiplicity-adjusted intervals. Asterisks indicate Holm-adjusted p < 0.05 within the declared comparison family; they denote a difference in either direction. Crosses indicate that the interval is not estimable. Labels give complete endpoint pairs; missing pairs are listed in comparisons.csv. Development is descriptive.')
    if curves:
        allowances = list(dict.fromkeys(row['allowance'] for row in curves))
        fig, axes = plt.subplots(1, len(allowances), figsize=(6*len(allowances), 4.5), squeeze=False, layout='constrained')
        for ax, allowance in zip(axes.flat, allowances):
            for method in methods:
                rows = sorted([r for r in curves if r['allowance'] == allowance and r['method'] == method], key=lambda r: r['x'])
                if not rows:
                    continue
                ax.step([r['x'] for r in rows], [r['mean'] for r in rows], where='post', color=color(method),
                        linestyle=('-', '--', '-.', ':')[methods.index(method)%4],
                        label=f"{label(method)} (n={rows[0]['n']})", linewidth=1.5)
            ax.set(xlabel='Objective function evaluations' if allowance == 'evaluation' else 'Optimizer CPU (ms)',
                   ylabel='Best cost reduction (%)', title=allowance_label(allowance), ylim=(0, None)); ax.grid(alpha=.2)
        axes.flat[-1].legend(fontsize=7, framealpha=.9, loc='center left', bbox_to_anchor=(1.01,.5))
        save(fig, 'charged_convergence', 'Best-so-far cost reduction from the freshly paid incumbent. Every objective call is charged, including infeasible and repeated architectures and both steps of each cooperation sequence. CPU curves update only after a complete evaluation ends; post-limit returns are excluded. Means retain all available cases, with sample counts shown. Pointwise intervals and missing-case counts are in convergence.csv; curve differences are descriptive.')
    service = [r for r in summaries if r['task'] == 'service' and r['allowance'] == 'processor_time']
    if any(r['mean'] is not None for r in service):
        fig, axes = plt.subplots(1, 3, figsize=(13, max(4., .37*len(methods)+1.5)), layout='constrained')
        for ax, metric, title in zip(axes, ('local_mean_ms', 'regional_mean_ms', 'global_mean_ms'),
                                    ('Local finality', 'Regional visibility', 'Global visibility')):
            for i, method in enumerate(methods):
                row = next((r for r in service if r['method'] == method and r['metric'] == metric), None)
                if row: point(ax, row, i, method)
            ax.set_yticks(range(len(methods)), [label(m) for m in methods]); ax.invert_yaxis()
            ax.set(xlabel='Cumulative delay from original issue (ms)', title=title); ax.grid(axis='x', alpha=.2)
        save(fig, 'cumulative_tier_delays', 'Case-weighted cumulative delay from original record issue to local, regional and global endpoints. Panels are not additive stage durations. All offered originals enter capped endpoints, including unfinished records. Service includes measured selection elapsed time, actual draining and modeled administrative handover. Pointwise approximate 95% stratified t intervals; absent bars mean no estimable interval.')
    if operators and not any(m.startswith('coherent_') for m in methods):
        conditions = sorted({(r['task'], r['allowance']) for r in operators})
        fig, axes = plt.subplots(len(conditions), 2, figsize=(11, max(4., 3.5*len(conditions))), squeeze=False, layout='constrained')
        for (task, allowance), pair_axes in zip(conditions, axes):
            names = sorted({r['action'] for r in operators if r['task'] == task and r['allowance'] == allowance})
            for method_index, method in enumerate(methods):
                rows = [r for r in operators if (r['task'], r['allowance'], r['method']) == (task, allowance, method)]
                for i, action in enumerate(names):
                    matches = [r for r in rows if r['action'] == action]
                    cpu = sum(r['cpu_ms'] for r in matches)
                    gain = sum(r['normalized_gain'] for r in matches)
                    position = i+(method_index-(len(methods)-1)/2)*.7/max(1, len(methods))
                    if matches:
                        pair_axes[0].plot(position, gain/cpu if cpu else 0., 'o', color=color(method), markersize=4)
                        pair_axes[1].plot(position, cpu, 'o', color=color(method), label=label(method) if i == 0 else None, markersize=4)
            for ax in pair_axes:
                ax.set_xticks(range(len(names)), [action_label(name) for name in names], rotation=25, ha='right'); ax.grid(axis='y', alpha=.2)
                ax.set_title(f'{task.capitalize()} / {allowance_label(allowance)}')
            pair_axes[0].set_ylabel('Recorded normalized gain / CPU ms')
            pair_axes[1].set_ylabel('Completed credited-episode CPU (ms)')
        from matplotlib.lines import Line2D
        present = [m for m in methods if any(r['method']==m for r in operators)]
        axes[0, 1].legend(handles=[Line2D([0],[0],marker='o',linestyle='',color=color(m),label=label(m))
                                    for m in present], fontsize=7)
        save(fig, 'operator_utility_cpu', 'Descriptive pooled recorded gain per completed credited-episode CPU and its measured CPU denominator. Zero-gain observations are retained. These action-specific credits use different baseline rules, so rates are not causal estimates of interchangeability. Interrupted/uncredited work is excluded from these episode rates and retained in case_mechanisms.csv and engine_diagnostics.csv; total run CPU includes that work.')
    if pairs:
        finite = [r for r in pairs if r['signed_local_minus_donor'] is not None]
        transfer_methods = [m for m in methods if any(r['method']==m for r in pairs)]
        fig, axes = plt.subplots(1, 2, figsize=(12.5, max(4., .42*len(transfer_methods)+1.5)), layout='constrained')
        ticks=[]
        for i, method in enumerate(transfer_methods):
            rows = [r for r in finite if r['method'] == method]
            ticks.append(f"{label(method)} (n={len(rows)})")
            offsets = np.linspace(-.13, .13, len(rows)) if rows else []
            for offset, row in zip(offsets, rows):
                axes[0].plot(row['signed_local_minus_donor'], i+offset, 'o', color=color(method), alpha=.65, markersize=3)
            credited=[r for r in pairs if r['method']==method and r['raw_marginal_gain'] is not None]
            positive=sum(r['raw_marginal_gain']>0 for r in credited)
            no_gain=len(credited)-positive
            axes[1].barh(i,positive,color='#0072B2',label='Additional improvement' if i==0 else None)
            axes[1].barh(i,no_gain,left=positive,color='#B7B7B7',label='No additional improvement' if i==0 else None)
            axes[1].annotate(f'{positive}/{len(credited)}', (len(credited),i), xytext=(4,0), textcoords='offset points',va='center',fontsize=7)
        for ax in axes:
            ax.set_yticks(range(len(transfer_methods)),ticks);ax.invert_yaxis();ax.grid(axis='x',alpha=.2)
        axes[0].axvline(0,color='#555555',linewidth=.8)
        axes[0].set_xlabel('Local candidate cost − donated candidate cost')
        axes[1].set_xlabel('Completed transfers with defined marginal credit')
        axes[1].margins(x=.18);axes[1].legend(fontsize=7,loc='best')
        save(fig,'donation_outcomes','Left: observed signed differences between fully evaluated finite same-parent local and transferred candidates; positive favors transfer. Each point is a finite completed pair, not an explored architecture count; labels give its finite-pair count. Right: counts with additional improvement beyond both the frozen pre-pair incumbent and local candidate, versus no additional improvement; annotations give improving/total credited pairs. A feasible transfer beating the incumbent still earns credit when the local sibling is infeasible, so the right denominator may exceed the left count. The matched random arm supplies random targets, not donor knowledge. Jitter separates overlapping points without changing cost. Methods without paired transfer events are omitted; zero finite comparisons are not a measured zero effect. Infeasible and interrupted pairs remain in pairs.csv. These pooled events are descriptive and are not independent experimental cases.')
    return figures


def report_text(plan, accounting, summaries, contrasts, pairs, gate, selection, inferential, audited):
    counts = Counter(r['status'] for r in accounting)
    complete = sum(p['complete'] for p in pairs)
    signed = Counter(p['signed_outcome'] for p in pairs if p['signed_outcome'] is not None)
    lines = [f"# Family cooperation: {plan.get('stage', 'unspecified')} retained-results report", '',
        f"Planned runs: {len(accounting)}. Status counts: {dict(counts)}. Independent planned cases: {len(plan['blocks'])}. Objective/service audit and metrics receipts verified: {audited}.", '',
        'Inference is enabled only for the frozen fresh confirmation plan.' if inferential else
        'All effects below are descriptive. This report does not establish confirmatory superiority.', '',
        '| Task / allowance | Method | Endpoint | Mean | Pointwise 95% interval | Cases / planned |',
        '|---|---|---|---:|---:|---:|']
    primary = {'within_budget_reduction_pct', 'optimizer_cpu_ms', 'global_mean_ms', 'global_p95_capped_ms', 'local_mean_ms', 'regional_mean_ms'}
    fmt = lambda v: 'undefined' if v is None else f'{v:.4g}'
    for row in summaries:
        if row['metric'] in primary:
            lines.append(f"| {row['task']} / {row['allowance']} | {row['method']} | {row['metric']} | {fmt(row['mean'])} | {fmt(row['ci_low'])}, {fmt(row['ci_high'])} | {row['n']} / {row['planned_cases']} |")
    lines.extend(['', 'Positive paired advantages favor the focal method. Pointwise intervals do not incorporate multiplicity correction.', '',
        '| Focal / comparator | Endpoint / allowance | Advantage | 95% interval | Holm p |', '|---|---|---:|---:|---:|'])
    for row in contrasts:
        lines.append(f"| {row['focal_method']} / {row['comparator']} | {row['metric']} / {row['allowance']} | {fmt(row['mean_advantage'])} | {fmt(row['ci_low'])}, {fmt(row['ci_high'])} | {fmt(row.get('holm_p')) if inferential else 'descriptive'} |")
    lines.extend(['', f"Cooperation accounting: {complete} complete pairs, {len(pairs)-complete} interrupted pairs; finite signed outcomes {dict(signed)}. Full pair rows, infeasible or undefined outcomes, CPU and marginal gains remain in pairs.csv.", '',
        f"Historical simultaneous-pair data diagnostic: {json.dumps(gate['counts'], sort_keys=True)}. This excludes sequential episodes. No learned model is used or trained. "
        + ('Failed requirements: '+ '; '.join(gate['failed_requirements'])+'.' if gate['failed_requirements'] else 'Passing this gate is not evidence that a learned selector will help.'), '',
        'Sequential coherent cooperation was fixed before development. Development results do not choose the validation candidate. Sequential episode gains are realized increments after the first local move, not a counterfactual comparison with an unobserved alternative. Exclusive first-stage, second-stage and completion costs are in sequential_episodes.csv and sequential_case_totals.csv. Scheduler allocation credits overlap and must not be summed as an action CPU decomposition.', '',
        'Cases are the inference units; operator visits, cooperation pairs, epochs and individual service records are not independent replicates. Missing endpoint pairs are listed explicitly and never converted to zero. Service delays are cumulative from issue, use all offered original records and the retained capped endpoint definitions, and include selection and handover costs. Search objective quality is not delivered global latency. Unchanged zero-width intervals mean zero observed within-stratum variance, not zero uncertainty. Shared-host timing and synthetic service remain limitations.', ''])
    return '\n'.join(lines)


def analyze(campaign, target, plots=True, learning_campaigns=()):
    campaign, target = Path(campaign).resolve(), Path(target).resolve()
    if target.exists():
        raise ValueError('Preserve existing analysis: choose a new output directory')
    plan, terminal, rows, engines, accounting, sources, audited = load_campaign(campaign)
    summaries, lookup, blocks = summarize_endpoints(plan, rows)
    analysis_plan = plan.get('analysis_plan', {})
    inference_requested = bool(analysis_plan.get('confirmatory', plan.get('stage') in ('validation', 'confirmation', 'final')))
    fresh = bool(plan.get('seed_audit', {}).get('valid') or plan.get('seed_provenance', {}).get('verified_disjoint'))
    inferential = bool(inference_requested and analysis_plan.get('comparisons') and audited and fresh
                       and terminal.get('scientific_complete'))
    if inferential:
        for path, expected in plan.get('sources', {}).items():
            if sha(path) != expected:
                raise ValueError('Frozen source changed: '+path)
    contrasts, paired_endpoints = comparisons(plan, lookup, blocks, inferential)
    pairs, observations, engine_rows, details = mechanism_tables(engines)
    case_mechanisms, operators = grouped_mechanisms(pairs, observations, engine_rows)
    events, descriptors, clocks, archives = cooperation_details(engines)
    sequences, sequence_cases = sequence_tables(engines)
    learning_engines, learning_pairs = list(engines), list(pairs)
    learning_sources = {str(campaign): dict(plan_sha256=sha(campaign/'plan.json'), terminal_sha256=sha(campaign/'terminal.json'))}
    for prior_campaign in dict.fromkeys(Path(p).resolve() for p in learning_campaigns):
        if prior_campaign == campaign:
            continue
        prior_plan, _, _, prior_engines, _, _, prior_audited = load_campaign(prior_campaign)
        if not prior_audited or prior_plan.get('stage') in ('final', 'validation', 'confirmation'):
            raise ValueError('Supplemental learning campaigns must be audited development stages')
        prior_pairs, _, _, _ = mechanism_tables(prior_engines)
        learning_engines.extend(prior_engines); learning_pairs.extend(prior_pairs)
        learning_sources[str(prior_campaign)] = dict(plan_sha256=sha(prior_campaign/'plan.json'), terminal_sha256=sha(prior_campaign/'terminal.json'))
    gate, gate_rows = learning_gate(learning_engines, learning_pairs)
    gate['source_campaigns'] = learning_sources
    selection = stage_selection(plan, lookup)
    curves = convergence(plan, engines, blocks)
    target.mkdir(parents=True)
    tables = dict(summary=summaries, comparisons=contrasts, paired_endpoints=paired_endpoints,
        run_accounting=accounting, pairs=pairs, case_mechanisms=case_mechanisms,
        operator_observations=observations, operator_case_totals=operators,
        engine_diagnostics=engine_rows, diagnostic_details=details, cooperation_events=events,
        donor_descriptors=descriptors, cooperation_clocks=clocks, archive_events=archives,
        learning_triples=gate_rows, convergence=curves, sequential_episodes=sequences, sequential_case_totals=sequence_cases)
    for name, records in tables.items():
        write_csv(target/(name+'.csv'), records)
    write_json(target/'learning_gate.json', gate)
    write_json(target/'stage_selection.json', selection)
    figures = make_figures(target, plan, summaries, contrasts, curves, pairs, operators, case_mechanisms, clocks) if plots else []
    if plots and sequence_cases:
        from sequence_figures import make_sequence_figures
        figures += make_sequence_figures(target,plan,sequence_cases)
    (target/'RESULTS.md').write_text(report_text(plan, accounting, summaries, contrasts, pairs, gate, selection, inferential, audited))
    (target/'CAPTIONS.md').write_text('# Figure captions\n\n'+'\n\n'.join(f"**{Path(f['path']).stem}.** {f['caption']}" for f in figures if f['path'].endswith('.png'))+'\n')
    manifest = dict(schema='family-cooperation/analysis/v1', campaign=str(campaign), stage=plan.get('stage'),
        plan_sha256=sha(campaign/'plan.json'), terminal_sha256=sha(campaign/'terminal.json'),
        source_sha256=sha(__file__), analysis_plan=analysis_plan, audited_metrics=audited,
        fresh_seed_audit=fresh, inferential=inferential, all_native_calls_stopped=True,
        raw_sources=sources, learning_sources=learning_sources, tables={name:sha(target/(name+'.csv')) for name in tables}, figures=figures)
    write_json(target/'manifest.json', manifest)
    return dict(report=str(target), planned_runs=len(accounting), retained_engines=len(engines),
                pair_counts=Counter(p['outcome_status'] for p in pairs), gate=gate,
                selection=selection, inferential=inferential, figures=len(figures)//3)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--campaign', required=True, type=Path)
    parser.add_argument('--output', required=True, type=Path)
    parser.add_argument('--no-plots', action='store_true')
    parser.add_argument('--learning-campaign', action='append', default=[], type=Path,
                        help='Additional audited development stage for the deduplicated learning gate only; repeatable')
    args = parser.parse_args()
    print(json.dumps(analyze(args.campaign, args.output, not args.no_plots, args.learning_campaign), indent=2, allow_nan=False))
