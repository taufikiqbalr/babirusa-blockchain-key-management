"""Redraw five manuscript plots with expanded time labels; do not recompute inference.

Run from any working directory: python redraw_academic_figure_labels.py
Dependencies: numpy and matplotlib. Frozen plotting sources and compact data are
located relative to this script. --extract-revocation-events PATH reproduces the
compact Figure 4 curves through the original scientific plotting function.
"""
from pathlib import Path
import argparse
import csv
import hashlib
import importlib.util
import json
import re

import numpy as np
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
from matplotlib.text import Text

ROOT = Path(__file__).resolve().parents[1]
BUILD = ROOT / 'build'
INPUTS = BUILD / 'figure_inputs'
OUTPUT = ROOT / 'figures' / 'redrawn'
RECEIPT = {'scope': 'Labels-only redraw from frozen plotted data; no experiments or statistical tests.', 'figures': []}

def digest(path):
    h = hashlib.sha256()
    with Path(path).open('rb') as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b''):
            h.update(chunk)
    return h.hexdigest()

def module(name):
    path = BUILD / 'figure_sources' / (name + '_original.py')
    spec = importlib.util.spec_from_file_location(name + '_plots', path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod

def read_rows(path):
    with path.open(newline='') as stream:
        rows = list(csv.DictReader(stream))
    for row in rows:
        for key, value in list(row.items()):
            if value in ('', 'None'): row[key] = None
            elif value in ('True', 'False'): row[key] = value == 'True'
            else:
                try: row[key] = float(value)
                except (TypeError, ValueError): pass
    return rows

def arrays(fig):
    """Fingerprint all line data and error-bar paths, scales, limits and colors."""
    result = []
    for ax in fig.axes:
        result.append({
            'xlim': list(ax.get_xlim()), 'ylim': list(ax.get_ylim()),
            'xscale': ax.get_xscale(), 'yscale': ax.get_yscale(),
            'lines': [{'x': np.asarray(line.get_xdata()).tolist(),
                       'y': np.asarray(line.get_ydata()).tolist(),
                       'color': line.get_color(), 'style': line.get_linestyle(),
                       'label': line.get_label()} for line in ax.lines],
            'collections': [{'paths': [p.vertices.tolist() for p in col.get_paths()],
                             'colors': col.get_edgecolors().tolist()}
                            for col in ax.collections],
        })
    payload = json.dumps(result, sort_keys=True, allow_nan=False).encode()
    return hashlib.sha256(payload).hexdigest()

def replace_labels(fig, number):
    changed = []
    for text in fig.findobj(Text):
        old = text.get_text()
        new = old.replace('(ms)', '(milliseconds)')
        if number == 8:
            new = new.replace('Objective evaluations', 'Objective function evaluations')
        if number == 9:
            # The inherited source predates the labels already used in Revision017.
            new = new.replace('b  Search: 256 objective evaluations',
                              'b  Search: Function evaluation limit: 256')
            new = new.replace('c  Search: 80-ms CPU-time limit',
                              'c  Search: CPU time limit: 80 milliseconds')
            new = new.replace('CPU time limit: 80 ms', 'CPU time limit: 80 milliseconds')
        if number == 6:
            new = new.replace('Time per run (milliseconds)', 'Time per run\n(milliseconds)')
        if new != old:
            text.set_text(new)
            changed.append({'old': old, 'new': new})
    return changed

def save(fig, number):
    before = arrays(fig)
    changes = replace_labels(fig, number)
    after = arrays(fig)
    assert before == after, 'Label edit changed plotted observations.'
    if number in (3, 4): fig.tight_layout(h_pad=2 if number == 3 else 1.08)
    fig.canvas.draw()
    renderer = fig.canvas.get_renderer()
    inactive = set()
    for ax in fig.axes:
        for axis, lim in ((ax.xaxis, ax.get_xlim()), (ax.yaxis, ax.get_ylim())):
            lo, hi = sorted(lim)
            for tick in axis.get_major_ticks() + axis.get_minor_ticks():
                if not lo-1e-10 <= tick.get_loc() <= hi+1e-10:
                    inactive.update((id(tick.label1), id(tick.label2)))
    clipped = []
    for text in fig.findobj(Text):
        if not text.get_visible() or not text.get_text().strip() or id(text) in inactive:
            continue
        box = text.get_window_extent(renderer)
        if box.x0 < -1 or box.y0 < -1 or box.x1 > fig.bbox.width+1 or box.y1 > fig.bbox.height+1:
            clipped.append(text.get_text())
    if clipped: raise AssertionError(f'Figure {number} clipped labels: {clipped}')
    exports = {}
    for extension in ('png', 'pdf', 'svg', 'eps'):
        path = OUTPUT / f'main_figure{number:02d}.{extension}'
        fig.savefig(path, dpi=600, facecolor='white')
        exports[extension] = digest(path)
    RECEIPT['figures'].append({'figure': number, 'changes': changes,
        'numeric_graphics_sha256_before': before,
        'numeric_graphics_sha256_after': after,
        'numeric_graphics_unchanged': before == after, 'clipped_labels': clipped,
        'size_inches': list(fig.get_size_inches()), 'exports': exports})
    plt.close(fig)

def extract_events(path):
    """Retain the exact original case-weighted curves, without new inference."""
    mod = module('integrated')
    def capture(fig, unused):
        plot = {'source_event_sha256': digest(path),
                'original_plotting_source_sha256': digest(Path(mod.__file__)),
                'source_event_bytes': path.stat().st_size,
                'size_inches': list(fig.get_size_inches()), 'axes': [],
                'numeric_graphics_sha256': arrays(fig)}
        for ax in fig.axes:
            plot['axes'].append({'title': ax.get_title(), 'xlabel': ax.get_xlabel(),
                'ylabel': ax.get_ylabel(), 'xlim': list(ax.get_xlim()), 'ylim': list(ax.get_ylim()),
                'lines': [{'x': line.get_xdata().tolist(), 'y': line.get_ydata().tolist(),
                           'label': line.get_label(), 'color': line.get_color(),
                           'linewidth': line.get_linewidth(), 'linestyle': line.get_linestyle()}
                          for line in ax.lines]})
        target = INPUTS / 'integrated' / 'revocation_plotted_curves.json'
        target.write_text(json.dumps(plot, indent=2) + '\n')
        print('Captured exact Figure 4 curves:', target)
    mod.save_figure = capture
    assert mod.plot_freshness(OUTPUT, mod.iter_csv(path), 'nominal')

def freshness():
    mod = module('integrated')
    mod.configure_plots()
    plot = json.loads((INPUTS / 'integrated' / 'revocation_plotted_curves.json').read_text())
    fig, axes = plt.subplots(2, 1, figsize=plot['size_inches'], sharex=True, sharey=True)
    for ax, spec in zip(axes, plot['axes']):
        for line in spec['lines']:
            ax.plot(line['x'], line['y'], label=line['label'], color=line['color'],
                    lw=line['linewidth'], linestyle=line['linestyle'])
        ax.set(xlabel=spec['xlabel'], ylabel=spec['ylabel'], title=spec['title'],
               xlim=spec['xlim'], ylim=spec['ylim'])
        ax.grid(alpha=.2)
        ax.legend(loc='lower right', fontsize=8, frameon=False)
    fig.tight_layout()
    assert arrays(fig) == plot['numeric_graphics_sha256']
    save(fig, 4)

class Finished(Exception): pass

def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--extract-revocation-events', type=Path)
    args = parser.parse_args()
    OUTPUT.mkdir(parents=True, exist_ok=True)
    if args.extract_revocation_events:
        extract_events(args.extract_revocation_events)
        return
    manifest = json.loads((INPUTS / 'SOURCE_MANIFEST.json').read_text())
    for relative, entry in manifest.items():
        assert digest(ROOT / relative) == entry['sha256'], relative
    RECEIPT['input_manifest_sha256'] = digest(INPUTS / 'SOURCE_MANIFEST.json')
    RECEIPT['script_sha256'] = digest(__file__)
    RECEIPT['revocation_curve_sha256'] = digest(INPUTS / 'integrated/revocation_plotted_curves.json')
    mod = module('integrated')
    mod.save_figure = lambda fig, path: save(fig, 3)
    mod.plot_main(OUTPUT, read_rows(INPUTS/'integrated/summary.csv'),
                  read_rows(INPUTS/'integrated/comparisons.csv'), 'nominal')
    freshness()
    mod = module('confirmation')
    def cost_export(fig, output, name):
        if name == 'confirmation_costs':
            save(fig, 6)
            raise Finished()
        size = list(fig.get_size_inches())
        plt.close(fig)
        return size
    mod.save = cost_export
    try:
        mod.build(INPUTS/'confirmation', INPUTS/'operator_diagnostics', OUTPUT, compact_inputs=True)
    except Finished: pass
    mod = module('cooperation')
    mod.audited = lambda stage: (INPUTS/'cooperation', {})
    def cooperation_export(fig, stem, caption, sources):
        if stem == 'Fig13_cooperation_convergence': save(fig, 8)
        elif stem == 'Fig14_cooperation_paired_effects':
            save(fig, 9)
            raise Finished()
        else: raise AssertionError(stem)
    mod.export = cooperation_export
    try: mod.main()
    except Finished: pass
    assert [r['figure'] for r in RECEIPT['figures']] == [3,4,6,8,9]
    RECEIPT['valid'] = all(r['numeric_graphics_unchanged'] and not r['clipped_labels'] for r in RECEIPT['figures'])
    (OUTPUT/'LABEL_REDRAW_RECEIPT.json').write_text(json.dumps(RECEIPT, indent=2)+'\n')
    print(json.dumps({'figures': 5, 'valid': RECEIPT['valid']}))

if __name__ == '__main__': main()
