#!/usr/bin/env python3
"""Apply the frozen extension's metric exporter to relocated saved journals.

Only filesystem resolution and an explicitly requested smoke-test subset are
adapted. The original metric function and endpoint equations are unchanged.
"""
import argparse
import copy
import importlib.util
import json
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
spec = importlib.util.spec_from_file_location('review_table_adapter', HERE / 'reanalyse.py')
adapter = importlib.util.module_from_spec(spec)
spec.loader.exec_module(adapter)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('action', nargs='?', default='extract', choices=('extract',))
    parser.add_argument('--bundle', type=Path, required=True)
    parser.add_argument('--campaign', choices=('review_controls', 'review_sensitivity', 'review_timing'), required=True)
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--examples', action='store_true', help='Only the original manifest-selected demonstration jobs; never used for inference')
    args = parser.parse_args()
    adapter.require(sys.flags.isolated, 'Run with python -I')
    bundle_root = args.bundle.resolve()
    index = json.loads((HERE / 'analysis_inputs.json').read_text())['campaigns'][args.campaign]
    helper = bundle_root / 'legacy_release_runner.py'
    adapter.require(adapter.sha(helper) == index['runner_sha256'], 'Changed bundle helper')
    spec = importlib.util.spec_from_file_location('verified_release_helper', helper)
    base = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(base)
    bundle = base.Bundle(bundle_root)
    adapter.require(adapter.sha(bundle_root / 'manifest.json') == index['manifest_sha256'], 'Wrong release')
    verification = bundle.verify()
    campaign = bundle.manifest['campaigns'][args.campaign]
    plan = base.read(bundle.path(campaign['plan']))
    terminal = base.read(bundle.path(campaign['terminal']))
    selected = set(campaign['example_jobs']) if args.examples else {a['index'] for a in plan['runs']}
    run_plan = copy.deepcopy(plan)
    run_plan['runs'] = [a for a in plan['runs'] if a['index'] in selected]
    output = args.output.resolve()
    adapter.require(not output.exists(), 'Use a new output directory')
    expected_path = bundle.path(campaign['original_directory'] + '/metrics.csv')
    expected = [r for r in adapter.read_csv(expected_path) if int(r['index']) in selected]
    raw_bindings = {}

    def mapped(path):
        path = Path(path)
        text = str(path)
        if text in bundle.manifest['files']:
            return bundle.path(text)
        if path.parent == output and path.name in ('plan.json', 'audit.json', 'terminal.json'):
            return bundle.path(campaign['original_directory'] + '/' + path.name)
        return path

    def read(path):
        if Path(path) == output / 'terminal.json':
            value = copy.deepcopy(terminal)
            value['runs'] = [r for r in terminal['runs'] if r['assignment']['index'] in selected]
            return value
        return base.read(mapped(path))

    def digest(path):
        resolved = mapped(path)
        value = adapter.sha(resolved)
        if str(path) in bundle.manifest['files']:
            raw_bindings[str(path)] = value
        return value

    output.mkdir(parents=True)
    with base.imports(bundle):
        import review_study
        # The bundle verifier has already checked the complete original source,
        # plan, assignment and audit bindings. Replace path-dependent guard/read/
        # sha hooks only; retain the frozen metrics() body and all formulas.
        review_study.guard = lambda path: run_plan
        review_study.read = read
        review_study.sha = digest
        review_study.metrics(output)
    actual = adapter.read_csv(output / 'metrics.csv', numeric=True)
    # The full expected columns remain checked even if a smoke subset does not
    # contain both task types; absent inapplicable values are empty in CSV.
    temp_expected = output / 'expected_rows.csv'
    adapter.write_csv(temp_expected, expected)
    cells = adapter.compare_table(actual, temp_expected)
    adapter.require(bundle.verify() == verification, 'Frozen release changed')
    receipt = dict(valid=True, campaign=args.campaign, rows=len(actual), checked_cells=cells,
                   examples_only=args.examples, complete_campaign=not args.examples,
                   assigned_run_indices=sorted(selected), raw_hashes=raw_bindings,
                   manifest_sha256=index['manifest_sha256'], script_sha256=adapter.sha(Path(__file__)),
                   original_metric_function='review_study.metrics', scientific_source_changed=False,
                   filesystem_hooks=('guard resolved by complete manifest verification', 'read', 'sha'),
                   native_performance_remeasured=False, simulator_executed=False,
                   output_sha256=adapter.sha(output / 'metrics.csv'))
    (output / 'EXTRACTION_RECEIPT.json').write_text(json.dumps(receipt, indent=2, sort_keys=True) + '\n')
    print(json.dumps({k: receipt[k] for k in ('valid', 'campaign', 'rows', 'checked_cells', 'examples_only')}))


if __name__ == '__main__':
    main()
