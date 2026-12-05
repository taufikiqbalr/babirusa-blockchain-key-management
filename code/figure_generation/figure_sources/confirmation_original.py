"""Publication graphics from immutable confirmation summaries; no inference is recomputed."""
from __future__ import annotations

import argparse
import csv
import hashlib
import json
from pathlib import Path

import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
from matplotlib.colors import LogNorm
import numpy as np


LABELS = {
    'branch_narrow': 'Babirusa with\nbranch cooperation',
    'legacy_babirusa': 'Original Babirusa',
    'matched_local': 'Matched local search',
    'branch_local_control': 'Two-step local search',
    'greedy': 'Greedy', 'memetic_ga': 'Memetic GA',
    'ga': 'GA', 'pso': 'PSO', 'gwo': 'GWO',
}
ORDER = list(LABELS)
BLUE = '#315F7D'
GREY = '#D1D8DC'


def digest(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def rows(path):
    with Path(path).open(newline='') as stream:
        return list(csv.DictReader(stream))


def decorate(ax):
    ax.spines[['top', 'right', 'left']].set_visible(False)
    ax.tick_params(axis='y', length=0)
    ax.grid(axis='x', color='#E2E5E7', linewidth=0.55)
    ax.set_axisbelow(True)


def errorbar(ax, value, lower, upper, y):
    ax.errorbar(value, y, xerr=[[value-lower], [upper-value]],
                fmt='o', color=BLUE, capsize=2.5, markersize=4.5,
                elinewidth=1.05, markeredgewidth=0.8)


def save(fig, output, name):
    dimensions = list(fig.get_size_inches())
    for extension in ('png', 'pdf', 'svg', 'eps'):
        fig.savefig(output / f'{name}.{extension}', dpi=600,
                    facecolor='white', metadata=None)
    plt.close(fig)
    return dimensions


def build(analysis, diagnostic, output, compact_inputs=False):
    analysis, diagnostic, output = map(Path, (analysis, diagnostic, output))
    output.mkdir(parents=True, exist_ok=True)
    if (output / 'confirmation_figure_receipt.json').exists():
        raise FileExistsError('Preserve the completed publication figure set.')
    ar = json.loads((analysis / 'analysis_receipt.json').read_text())
    if not ar['valid']:
        raise ValueError('Analysis did not pass its validation.')
    checked_tables = (['summary.csv', 'comparisons.csv'] if compact_inputs
                      else sorted(ar['table_sha256']))
    for name in checked_tables:
        expected = ar['table_sha256'][name]
        if digest(analysis / name) != expected:
            raise ValueError(f'Analysis table hash mismatch: {name}')
    dr = json.loads((diagnostic / 'receipt.json').read_text())
    if not dr['valid']:
        raise ValueError('Operator diagnostic did not pass its validation.')
    if digest(diagnostic / 'summary.json') != dr['output_sha256']['summary.json']:
        raise ValueError('Operator diagnostic summary hash mismatch.')
    sr = rows(analysis / 'summary.csv')
    cr = rows(analysis / 'comparisons.csv')
    op = json.loads((diagnostic / 'summary.json').read_text())
    lookup = {(r['method'], r['metric']): r for r in sr}
    assert len(cr) == 16 and all(int(r['n']) == 48 for r in cr)
    assert all(float(r['p_holm']) >= .05 for r in cr)
    assert all(float(lookup[m, 'completion_fraction']['mean']) == 1 for m in ORDER)
    assert [op['counts'][m]['nature_paid_Solitary scouting'] for m in
            ('legacy_babirusa', 'branch_narrow', 'branch_local_control')] == [56, 52, 49]
    plt.rcParams.update({
        'font.family': 'Liberation Sans', 'font.size': 9.5,
        'axes.labelsize': 9.5, 'xtick.labelsize': 9, 'ytick.labelsize': 9,
        'axes.titlesize': 10, 'pdf.fonttype': 42, 'ps.fonttype': 42,
        'svg.fonttype': 'none', 'axes.linewidth': .65,
        'savefig.pad_inches': .02,
    })
    dimensions = {}

    fig, axes = plt.subplots(2, 1, figsize=(6.5, 6.3))
    fig.subplots_adjust(left=.26, right=.86, top=.95, bottom=.095, hspace=.45)
    for ax, metric, panel in zip(axes,
            ('mean_global_latency_ms', 'mean_revocation_latency_ms'),
            ('a  Global visibility', 'b  Revocation visibility')):
        selected = {r['comparator']: r for r in cr if r['metric'] == metric}
        for y, method in enumerate(ORDER[1:]):
            r = selected[method]
            errorbar(ax, float(r['relative_reduction_pct']),
                     float(r['relative_ci_low']), float(r['relative_ci_high']), y)
            ax.text(1.055, y, f"{float(r['p_holm']):.3f}",
                    transform=ax.get_yaxis_transform(), ha='center', va='center', fontsize=9)
        ax.set_yticks(range(8), [LABELS[m] for m in ORDER[1:]])
        ax.set_ylim(7.6, -.6)
        ax.set_xlim(-2.7, 5.15)
        ax.set_xticks((-2, 0, 2, 4))
        ax.axvline(0, color='#444444', linewidth=.8, linestyle='--')
        ax.set_xlabel('Reduction in mean latency (%)')
        ax.text(0, 1.06, panel, transform=ax.transAxes, fontsize=10, fontweight='bold')
        ax.text(1.055, 1.06, 'Adjusted p', transform=ax.transAxes,
                ha='center', fontsize=9)
        decorate(ax)
    dimensions['confirmation_service'] = save(fig, output, 'confirmation_service')

    fig, axes = plt.subplots(1, 3, figsize=(6.5, 4.35), sharey=True)
    fig.subplots_adjust(left=.29, right=.98, bottom=.13, top=.88, wspace=.27)
    for ax, metric, title, limit, ticks in zip(axes,
            ('elapsed_selection_ms', 'drain_ms', 'handover_ms'),
            ('a  Selection', 'b  Queue drainage', 'c  Handover'),
            (420, 310, 250), ((0, 200, 400), (0, 150, 300), (0, 100, 200))):
        for y, method in enumerate(ORDER):
            r = lookup[method, metric]
            errorbar(ax, float(r['mean']), float(r['ci_low']), float(r['ci_high']), y)
        ax.set_yticks(range(9), [LABELS[m] for m in ORDER])
        ax.set_ylim(8.6, -.65)
        ax.set_xlim(0, limit)
        ax.set_xticks(ticks)
        ax.set_xlabel('Time per run (ms)')
        ax.text(0, 1.055, title, transform=ax.transAxes, fontsize=9.2, fontweight='bold')
        decorate(ax)
    dimensions['confirmation_costs'] = save(fig, output, 'confirmation_costs')

    fig = plt.figure(figsize=(6.5, 5.9))
    gs = fig.add_gridspec(2, 1, height_ratios=(1.05, 1.15),
                          left=.295, right=.86, top=.94, bottom=.18, hspace=.62)
    ax = fig.add_subplot(gs[0])
    actions = ('Mud ploughing', 'Family cooperation', 'Solitary scouting', 'Swimming')
    methods = ('legacy_babirusa', 'branch_narrow', 'branch_local_control')
    counts = np.asarray([[op['counts'][m].get('nature_paid_'+action, 0)
                          for action in actions] for m in methods])
    cmap = plt.get_cmap('Blues').copy()
    cmap.set_bad('#F7F8F9')
    im = ax.pcolormesh(np.arange(-.5, 4, 1), np.arange(-.5, 3, 1),
                      np.ma.masked_equal(counts, 0), cmap=cmap,
                      norm=LogNorm(vmin=1, vmax=2000), shading='flat',
                      edgecolors='white', linewidth=2)
    ax.set_ylim(2.5, -.5)
    ax.set_facecolor('#F7F8F9')
    for y in range(3):
        for x in range(4):
            ax.text(x, y, f'{counts[y,x]:,}', ha='center', va='center', fontsize=10,
                    color='white' if counts[y,x] > 200 else '#15252E')
    ax.set_xticks(range(4), ['Mud\nploughing', 'Family\ncooperation',
                             'Solitary\nscouting', 'Swimming'])
    ax.set_yticks(range(3), [LABELS[m] for m in methods])
    ax.tick_params(length=0)
    ax.set_xticks(np.arange(-.5,4,1), minor=True)
    ax.set_yticks(np.arange(-.5,3,1), minor=True)
    ax.grid(which='minor', color='white', linewidth=2)
    ax.tick_params(which='minor', length=0)
    ax.spines[:].set_visible(False)
    ax.text(0, 1.10, 'a  Function evaluations by action', transform=ax.transAxes,
            fontweight='bold', fontsize=10)
    bounds = ax.get_position()
    cax = fig.add_axes([bounds.x1+.02, bounds.y0, .016, bounds.height])
    cb = fig.colorbar(im, cax=cax, ticks=(1, 10, 100, 1000))
    cb.ax.set_yticklabels(['1', '10', '100', '1,000'])
    cb.ax.tick_params(labelsize=8)
    cb.solids.set_rasterized(False)
    cb.outline.set_visible(False)

    ax = fig.add_subplot(gs[1])
    c = op['counts']['branch_narrow']
    transfer_groups = [
        ('Local branch', [c['paid_donor_branch'], c['donor_branch_team_improvements'],
                          c['installed_direct_donor_branch']], BLUE),
        ('Single chain', [c['paid_donor_triplet'], c['donor_triplet_team_improvements'],
                          c['installed_direct_donor_triplet']], GREY),
    ]
    for offset, (label, values, colour) in zip((-.16, .16), transfer_groups):
        ax.barh(np.arange(3)+offset, values, height=.29, color=colour,
                edgecolor='#496578', linewidth=.5, label=label)
        for y, value in enumerate(values):
            ax.text(value+2, y+offset, str(value), va='center', fontsize=9)
    ax.set_yticks(range(3), ['Evaluated transfers', 'Improved best objective', 'Directly installed'])
    ax.set_ylim(2.5, -.6)
    ax.set_xlim(0, 150)
    ax.set_xticks((0, 50, 100, 150))
    ax.set_xlabel('Number of transfers')
    ax.text(0, 1.10, 'b  Family cooperation outcomes', transform=ax.transAxes,
            fontweight='bold', fontsize=10)
    decorate(ax)
    ax.legend(loc='lower center', bbox_to_anchor=(.5, -.45), ncol=2,
              frameon=False, fontsize=9)
    dimensions['cooperation_activity'] = save(fig, output, 'cooperation_activity')

    captions = {
        'confirmation_service': (
            'Paired service comparisons in the independent 48-case confirmation study. '
            'Points show the relative reduction in mean latency obtained by Babirusa with branch '
            'cooperation against each comparator for (a) global key-record visibility and '
            '(b) global revocation visibility. Positive values favour branch cooperation. '
            'Bars denote pointwise 95% confidence intervals from stratified paired bootstrap '
            'resampling of independent cases. The displayed p-values are from two-sided sign-flip '
            'tests with Holm correction across eight comparisons separately for each endpoint. '
            'No comparison is significant at the 0.05 level after correction; pointwise intervals '
            'should not be interpreted as multiplicity-adjusted decisions. All nine methods '
            'delivered every offered record and revocation.'),
        'confirmation_costs': (
            'Computation and transition costs in the independent 48-case confirmation study. '
            'Points show the mean accumulated (a) elapsed selection time, (b) queue drainage '
            'time and (c) modeled handover time per run; bars denote pointwise 95% stratified '
            'bootstrap confidence intervals across cases. Selection time includes the complete '
            'controller assessment, including decisions that retain the current architecture. '
            'These run-level totals are distinct from per-record latency and do not form an '
            'exclusive decomposition of it.'),
        'cooperation_activity': (
            'Descriptive operator activity in the independent confirmation study. '
            '(a) Objective function evaluations attributed to the four nature-inspired actions '
            'across 48 cases per method. Original Babirusa, branch cooperation and the two-step '
            'local control invoked the main search 54, 58 and 56 times, respectively, out of '
            '192 controller decisions each. Initial incumbent assessments and preliminary '
            'controller proposals are excluded. Swimming includes evaluations that initialize '
            'alternative family states as well as subsequent relocation. Cell values are exact '
            'counts; shading uses a logarithmic scale and empty activity is shown as zero. '
            '(b) Outcomes of the 212 donor transfers evaluated by branch cooperation, separated '
            'into complete local-branch transfers and single-chain configuration transfers. '
            'An objective improvement is relative to the best evaluated architecture available '
            'at that step; direct installation means that the transfer result itself was selected '
            'for a subsequent architecture change. These dependent event counts describe operator '
            'use and do not establish a causal reduction in service latency.'),
    }
    (output / 'CAPTIONS.json').write_text(json.dumps(captions, indent=2)+'\n')
    (output / 'CAPTIONS.md').write_text('\n\n'.join(
        f'**{name}.** {caption}' for name, caption in captions.items())+'\n')
    inputs = [analysis / name for name in ('analysis_receipt.json', 'summary.csv', 'comparisons.csv')]
    inputs += [diagnostic / name for name in ('summary.json', 'receipt.json')]
    outputs = sorted(p for p in output.iterdir() if p.name.startswith(
        ('confirmation_service.', 'confirmation_costs.', 'cooperation_activity.', 'CAPTIONS.')))
    receipt = {
        'schema': 'revision017-confirmation-figures/v2',
        'validation_scope': {
            'mode': 'compact-publication-inputs' if compact_inputs else 'all-analysis-tables',
            'analysis_tables_checked': checked_tables,
            'operator_summary_checked_against_diagnostic_receipt': True,
            'event_journals_replayed': False,
            'scope_note': ('Graphic regeneration validates only the compact tables consumed '
                           'by the plots against their original receipts; it does not repeat '
                           'the scientific experiments or full event-journal audits.'
                           if compact_inputs else 'All analysis tables are checked against '
                           'the original analysis receipt before graphic regeneration.'),
        },
        'independent_cases': 48, 'methods': ORDER, 'comparisons_per_endpoint': 8,
        'inference_recomputed': False, 'font': 'Liberation Sans (Arial-compatible)',
        'base_font_points': 9.5, 'minimum_font_points': 8,
        'raster_dpi': 600, 'dimensions_inches': dimensions,
        'all_adjusted_tests_nonsignificant': True,
        'source_sha256': {str(p): digest(p) for p in inputs},
        'builder_sha256': digest(__file__),
        'output_sha256': {p.name: digest(p) for p in outputs},
    }
    (output / 'confirmation_figure_receipt.json').write_text(
        json.dumps(receipt, indent=2, sort_keys=True)+'\n')
    print(json.dumps({'figures': list(dimensions), 'output': str(output)}, indent=2))


if __name__ == '__main__':
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('analysis', type=Path)
    p.add_argument('diagnostic', type=Path)
    p.add_argument('output', type=Path)
    p.add_argument('--compact-inputs', action='store_true',
                   help='Validate only the two plotted analysis tables and operator summary '
                        'against their original receipts; do not require unplotted event tables.')
    a = p.parse_args()
    build(a.analysis, a.diagnostic, a.output, compact_inputs=a.compact_inputs)
