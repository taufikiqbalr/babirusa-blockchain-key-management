#!/usr/bin/env python3
"""Recompute published tables with unchanged, manifest-bound report functions.

This adapter changes file resolution and orchestration only. It does not execute
search, simulate service, create a new test family, or remeasure CPU time.
"""
import argparse
import csv
import hashlib
import importlib.util
import json
import math
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
sys.dont_write_bytecode = True


def require(condition, message):
    if not condition:
        raise ValueError(message)


def sha(path):
    with Path(path).open('rb') as stream:
        return hashlib.file_digest(stream, 'sha256').hexdigest()


def read_csv(path, numeric=False):
    with Path(path).open(newline='') as stream:
        rows = list(csv.DictReader(stream))
    if numeric:
        for row in rows:
            for key, value in row.items():
                try:
                    row[key] = float(value)
                except (ValueError, TypeError):
                    pass
    return rows


def write_csv(path, rows):
    fields = list(dict.fromkeys(key for row in rows for key in row))
    with path.open('x', newline='') as stream:
        writer = csv.DictWriter(stream, fieldnames=fields)
        writer.writeheader()
        writer.writerows({k: json.dumps(v, sort_keys=True) if isinstance(v, (list, dict)) else v
                         for k, v in row.items()} for row in rows)


def compare_table(actual, expected_path):
    """Compare all published columns, independently of CSV column order."""
    expected = read_csv(expected_path)
    require(len(actual) == len(expected), 'Table row count differs: ' + expected_path.name)
    checked = 0
    for index, (left, right) in enumerate(zip(actual, expected, strict=True)):
        for key, value in right.items():
            other = left.get(key)
            if isinstance(other, (list, dict)):
                okay = json.loads(value) == other
            elif other is None:
                okay = value == ''
            elif isinstance(other, bool):
                okay = value == str(other)
            elif isinstance(other, (int, float)):
                okay = value != '' and math.isclose(float(value), float(other), rel_tol=1e-10, abs_tol=1e-9)
            else:
                okay = value == str(other)
            require(okay, f'Table mismatch {expected_path.name}:{index}:{key}: {value!r} vs {other!r}')
            checked += 1
    return checked


def execute(bundle_root, campaign, output):
    require(sys.flags.isolated, 'Use python -I to exclude ambient project imports')
    index = json.loads((HERE / 'analysis_inputs.json').read_text())
    entry = index['campaigns'][campaign]
    require(not output.exists(), 'Use a new output directory; prior results are never overwritten')
    bundle_root = bundle_root.resolve()
    helper = bundle_root / ('legacy_release_runner.py' if campaign.startswith('review_') else 'release_runner.py')
    require(sha(helper) == entry['runner_sha256'], 'Unexpected bundle helper')
    module_spec = importlib.util.spec_from_file_location('verified_release_helper', helper)
    base = importlib.util.module_from_spec(module_spec)
    module_spec.loader.exec_module(base)
    bundle = base.Bundle(bundle_root)
    require(sha(bundle_root / 'manifest.json') == entry['manifest_sha256'], 'Wrong scientific release')
    verified = bundle.verify()
    for relative, record in entry.get('extra_files', {}).items():
        require(sha(HERE / relative) == record['sha256'], 'Changed supplemental table: ' + relative)
    c = bundle.manifest['campaigns'][campaign]
    plan = base.read(bundle.path(c['plan']))
    tables = {}
    with base.imports(bundle):
        if campaign.startswith('review_'):
            import review_report as report
            metrics = bundle.path(c['original_directory'] + '/metrics.csv')
            rows = report.read_metrics(metrics)
            if campaign == 'review_controls':
                tables['comparisons.csv'] = report.controls_comparisons(rows, plan['analysis_seed'])
                tables['means.csv'] = report.summarize(rows)
            elif campaign == 'review_sensitivity':
                changes, contrasts = report.sensitivity_effects(rows)
                tables.update({'sensitivity_changes.csv': changes, 'comparisons.csv': contrasts,
                               'means.csv': report.summarize(rows)})
            else:
                averaged, variation = report.average_repetitions(rows)
                tables.update({'timing_case_means.csv': averaged, 'timing_variation.csv': variation,
                               'comparisons.csv': report.timing_effects(averaged),
                               'means.csv': report.summarize(averaged)})
        elif campaign.startswith('cooperation_'):
            import report
            rows = read_csv(bundle.path(c['original_directory'] + '/metrics.csv'))
            summary, lookup, blocks = report.summarize_endpoints(plan, rows)
            comparisons, paired = report.comparisons(plan, lookup, blocks,
                                                    plan['analysis_plan']['confirmatory'])
            tables.update({'summary.csv': summary, 'comparisons.csv': comparisons})
            if paired:
                tables['paired_endpoints.csv'] = paired
        else:
            import experiment_report as report
            episodes = read_csv(HERE / entry['episode_table'], numeric=True)
            cases = report.aggregate_cases(episodes)
            contrasts, paired = report.contrasts(plan, cases)
            tables.update({'case_means.csv': cases, 'contrasts.csv': contrasts,
                           'paired_differences.csv': paired})
        loaded = {name: str(Path(m.__file__).resolve().relative_to(bundle_root))
                  for name, m in sys.modules.items() if getattr(m, '__file__', None)
                  and Path(m.__file__).resolve().is_relative_to(bundle_root)}
    cells, comparisons = 0, {}
    for name, rows in tables.items():
        record = entry['expected'][name]
        expected = bundle.path(record['original']) if 'original' in record else HERE / record['relative']
        require(sha(expected) == record['sha256'], 'Changed expected table: ' + name)
        checked = compare_table(rows, expected)
        cells += checked
        comparisons[name] = dict(rows=len(rows), checked_cells=checked, expected_sha256=record['sha256'])
    require(bundle.verify() == verified, 'Scientific release changed during analysis')
    output.mkdir(parents=True)
    for name, rows in tables.items():
        write_csv(output / name, rows)
    receipt = dict(valid=True, campaign=campaign, compared_cells=cells, tables=comparisons,
                   manifest_sha256=entry['manifest_sha256'], adapter_sha256=sha(__file__),
                   analysis_index_sha256=sha(HERE / 'analysis_inputs.json'),
                   outputs={name: sha(output / name) for name in tables},
                   loaded_copied_modules=loaded, original_scientific_bytes_changed=False,
                   native_performance_remeasured=False, original_journals_reprocessed=False,
                   scope='Reanalysis of complete archived case tables using unchanged original report functions; not a new simulation or independent replication.')
    (output / 'REANALYSIS_RECEIPT.json').write_text(json.dumps(receipt, indent=2, sort_keys=True) + '\n')
    print(json.dumps(dict(valid=True, campaign=campaign, compared_cells=cells, output=str(output))))
    return receipt


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('action', nargs='?', default='analyse', choices=('analyse',))
    parser.add_argument('--bundle', type=Path, required=True)
    parser.add_argument('--campaign', required=True)
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    execute(args.bundle, args.campaign, args.output.resolve())


if __name__ == '__main__':
    main()
