#!/usr/bin/env python3
"""Portable access to the frozen adaptation/search-limit studies.

Only path binding, selection of explicit replay examples and orchestration are
adapted. Original report, metric, optimizer and service functions are unchanged.
"""
import argparse
import copy
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import runpy
import shutil
import sys
import zipfile

ROOT = Path(__file__).resolve().parents[1]
sys.dont_write_bytecode = True


def module(name, path):
    spec = importlib.util.spec_from_file_location(name, path)
    value = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(value)
    return value


adapter = module('saved_table_adapter', ROOT / 'analysis/reanalyse.py')
base = module('preserved_portable_helper', ROOT / 'snapshots/controls/legacy_release_runner.py')
require, sha = adapter.require, adapter.sha


class Study:
    def __init__(self, name):
        self.root = ROOT / 'studies' / name
        self.manifest = json.loads((self.root / 'manifest.json').read_text())
        require(self.manifest['schema'] == 'babirusa/adaptation-access/v1', 'Unknown study package')

    def path(self, original):
        original = self.manifest.get('aliases', {}).get(str(original), str(original))
        p = (self.root / self.manifest['files'][original]['relative']).resolve()
        require(p.is_relative_to(self.root), 'Study path escaped repository')
        return p

    def verify(self, full=False):
        count = 0
        for original, e in self.manifest['files'].items():
            if not (full or e['included']): continue
            p = self.path(original)
            require(p.is_file() and p.stat().st_size == e['bytes'] and sha(p) == e['sha256'], 'Changed bound study file: ' + original)
            count += 1
        c = self.manifest['campaign']
        plan = base.read(self.path(c + '/plan.json'))
        terminal = base.read(self.path(c + '/terminal.json'))
        audit = base.read(self.path(c + '/audit.json'))
        freeze = base.read(self.path(c + '/freeze.json'))
        require(terminal['scientific_complete'] and terminal['all_native_calls_stopped'] and audit['valid'], 'Incomplete study')
        require(freeze['plan_sha256'] == audit['plan_sha256'] == sha(self.path(c + '/plan.json')), 'Changed frozen plan')
        require(audit['terminal_sha256'] == sha(self.path(c + '/terminal.json')), 'Changed terminal record')
        require(plan['sources'] == self.manifest['scientific_sources'], 'Changed frozen source identities')
        for assignment, status in zip(plan['runs'], terminal['runs'], strict=True):
            require(assignment == status['assignment'] and status['status'] == 'completed', 'Assignment mismatch')
            original = self.manifest.get('aliases', {}).get(status['path'], status['path'])
            require(self.manifest['files'][original]['sha256'] == status['sha256'], 'Journal identity mismatch')
        return dict(valid=True, verified_files=count, full_raw_checked=full,
                    manifest_sha256=sha(self.root / 'manifest.json'))

    def modules(self):
        original = json.loads((ROOT / 'snapshots/controls/manifest.json').read_text())['scientific_sources']
        selected = {p: h for p, h in self.manifest['scientific_sources'].items()
                    if p in original or p.endswith('/experiments/adaptation_study.py')}
        class View:
            pass
        view = View()
        view.manifest = dict(scientific_sources=selected)
        view.path = self.path
        return base.Bundle.modules(view)


def execute(name, action, output, job=None, examples=False):
    require(sys.flags.isolated, 'Use isolated Python (-I)')
    study = Study(name)
    checked = study.verify()
    c = study.manifest['campaign']
    plan = base.read(study.path(c + '/plan.json'))
    terminal = base.read(study.path(c + '/terminal.json'))
    require(not output.exists(), 'Use a new output path')
    with base.imports(study):
        import epoch_service
        original_handover = str(epoch_service._HANDOVER_PATH.resolve())
        epoch_service._HANDOVER_PATH = study.path(original_handover)
        import adaptation_study as scientific
        scientific.configure()

        def mapped(path):
            text = str(path)
            if text in study.manifest['files'] or text in study.manifest.get('aliases', {}):
                return study.path(text)
            if Path(path).parent == output and Path(path).name in ('plan.json', 'audit.json', 'terminal.json'):
                return study.path(c + '/' + Path(path).name)
            return Path(path)

        original_read = base.read
        scientific.read = lambda p: original_read(mapped(p))
        scientific.sha = lambda p: sha(mapped(p))

        if action == 'replay':
            job = study.manifest['examples']['companion'] if job is None else job
            status = next(r for r in terminal['runs'] if r['assignment']['index'] == job)
            require(sha(study.path(status['path'])) == status['sha256'], 'Changed journal')
            raw = base.read(study.path(status['path']))
            a = status['assignment']; block = plan['blocks'][a['block']]['inputs']['nominal']
            public = base.read(study.path(block['public_path']))
            future = base.read(study.path(block['future_path']))['ordinary']
            if a['task'] == 'snapshot':
                import review_context
                with review_context.assumptions('nominal'):
                    result = scientific.old.snapshot.audit_one(raw, base.read(study.path(block['snapshot_path'])))
            else:
                result = scientific.audit_service(raw, public, future)
            receipt = dict(valid=bool(result['valid']), action=action, study=name, job=job, audit=result,
                           original_journal_sha256=status['sha256'], native_performance_remeasured=False,
                           original_source_path_preserved=True, filesystem_mapping_only=True)
            output.parent.mkdir(parents=True, exist_ok=True)
            base.save(output, receipt)
        else:
            selected = set(study.manifest['examples']['jobs']) if examples else {a['index'] for a in plan['runs']}
            subset = copy.deepcopy(plan)
            subset['runs'] = [a for a in plan['runs'] if a['index'] in selected]
            scientific.guard = lambda path: subset

            def read(path):
                if Path(path) == output / 'terminal.json':
                    value = copy.deepcopy(terminal)
                    value['runs'] = [r for r in terminal['runs'] if r['assignment']['index'] in selected]
                    return value
                return original_read(mapped(path))
            scientific.read = read
            output.mkdir(parents=True)
            scientific.metrics(output)
            expected = [r for r in adapter.read_csv(study.path(c + '/metrics.csv')) if int(r['index']) in selected]
            adapter.write_csv(output / 'expected_rows.csv', expected)
            actual = adapter.read_csv(output / 'metrics.csv', numeric=True)
            cells = adapter.compare_table(actual, output / 'expected_rows.csv')
            receipt = dict(valid=True, action=action, study=name, examples_only=examples,
                           rows=len(actual), compared_cells=cells, native_performance_remeasured=False,
                           simulator_executed=False, filesystem_mapping_only=True,
                           output_sha256=sha(output / 'metrics.csv'))
            base.save(output / 'PORTABLE_METRICS_RECEIPT.json', receipt)
    require(study.verify() == checked, 'Study files changed')
    print(json.dumps(receipt))


def analyse(name, output):
    require(sys.flags.isolated, 'Use isolated Python (-I)')
    study = Study(name); checked = study.verify()
    require(not output.exists(), 'Use a new output directory')
    report = study.path(study.manifest['analysis_script'])
    old = sys.argv
    try:
        sys.argv = [str(report), '--campaign', str(study.path(study.manifest['campaign'] + '/plan.json').parent),
                    '--output', str(output), '--kind', study.manifest['kind']]
        runpy.run_path(str(report), run_name='__main__')
    finally:
        sys.argv = old
    checks = {}
    for filename, original in study.manifest['analysis_tables'].items():
        rows = adapter.read_csv(output / filename, numeric=True)
        cells = adapter.compare_table(rows, study.path(original))
        checks[filename] = dict(cells=cells, sha256=sha(output / filename))
    require(study.verify() == checked, 'Study files changed')
    base.save(output / 'PORTABLE_ANALYSIS_RECEIPT.json', dict(valid=True, study=name, tables=checks,
        original_scientific_source_changed=False, native_performance_remeasured=False))


def figures(name, output):
    study = Study(name); checked = study.verify()
    report = study.path(study.manifest['analysis_script'])
    require('report' not in sys.modules, 'Use a fresh isolated process for figure generation')
    sys.modules['report'] = module('report', report)
    script = study.path(study.manifest['plots_script'])
    old = sys.argv
    try:
        sys.argv = [str(script), '--analysis', str(study.path(study.manifest['analysis_directory'] + '/analysis_receipt.json').parent),
                    '--output', str(output)]
        runpy.run_path(str(script), run_name='__main__')
    finally:
        sys.argv = old
        del sys.modules['report']
    require(study.verify() == checked, 'Study files changed')


def independent_tables(name, output):
    """Run the separately written verification without changing its calculations."""
    require(sys.flags.isolated, 'Use isolated Python (-I)')
    study = Study(name); checked = study.verify()
    require(not output.exists(), 'Use a new output directory')
    script = study.path(study.manifest['independent_review_scripts']['tables'])
    review = module('independent_case_table_review', script)
    def mapped(path):
        text = str(path)
        if text in study.manifest['files'] or text in study.manifest.get('aliases', {}):
            return study.path(text)
        return Path(path)
    review.sha = lambda path: sha(mapped(path))
    old = sys.argv
    try:
        sys.argv = [str(script), '--campaign', str(study.path(study.manifest['campaign'] + '/plan.json').parent),
                    '--analysis', str(study.path(study.manifest['analysis_directory'] + '/analysis_receipt.json').parent),
                    '--output', str(output)]
        review.main()
    finally:
        sys.argv = old
    require(study.verify() == checked, 'Study files changed')


def hydrate(name, job, all_files):
    study = Study(name)
    require(job is not None or all_files, 'Choose --job or explicitly --all')
    terminal = base.read(study.path(study.manifest['campaign'] + '/terminal.json'))
    selected = {r['path'] for r in terminal['runs']} if all_files else set()
    if not all_files:
        statuses = {r['assignment']['index']: r for r in terminal['runs']}
        require(job in statuses, 'Unknown assignment')
        selected.add(statuses[job]['path'])
        parent = statuses[job]['assignment'].get('paired_source_index')
        if parent is not None: selected.add(statuses[parent]['path'])
    source = ROOT / 'data/raw' / study.manifest['raw_archive']
    require(sha(source) == study.manifest['raw_sha256'], 'Changed raw archive')
    restored = 0
    with zipfile.ZipFile(source) as archive:
        for original in selected:
            record = study.manifest['files'][study.manifest.get('aliases', {}).get(original, original)]
            out = study.path(original)
            if out.exists():
                require(sha(out) == record['sha256'], 'Existing journal differs; no overwrite')
                continue
            out.parent.mkdir(parents=True, exist_ok=True)
            member = study.manifest['raw_prefix'] + '/' + record['relative']
            with archive.open(member) as stream, out.open('xb') as destination:
                shutil.copyfileobj(stream, destination, 1024 * 1024)
            require(sha(out) == record['sha256'], 'Restored journal hash differs')
            restored += 1
    print(json.dumps(dict(valid=True, study=name, restored_journals=restored, all_journals=all_files)))


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('action', choices=('analyse', 'metrics', 'replay', 'figures', 'hydrate', 'independent-tables'))
    p.add_argument('--study', required=True)
    p.add_argument('--output', type=Path)
    p.add_argument('--job', type=int)
    p.add_argument('--examples', action='store_true')
    p.add_argument('--all', action='store_true')
    args = p.parse_args()
    if args.action == 'hydrate': hydrate(args.study, args.job, args.all)
    else:
        require(args.output is not None, '--output is required')
        if args.action == 'analyse': analyse(args.study, args.output.resolve())
        elif args.action == 'figures': figures(args.study, args.output.resolve())
        elif args.action == 'independent-tables': independent_tables(args.study, args.output.resolve())
        else: execute(args.study, args.action, args.output.resolve(), args.job, args.examples)


if __name__ == '__main__': main()
