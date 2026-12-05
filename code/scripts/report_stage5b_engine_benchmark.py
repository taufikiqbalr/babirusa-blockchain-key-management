#!/usr/bin/env python3
"""Publish seed-level static-engine summaries without modifying raw evidence."""
from __future__ import annotations
import argparse
from collections import defaultdict
import csv
from hashlib import sha256
import json
from pathlib import Path
from statistics import mean,stdev

METRICS = ('mean_capped_follow_up_ms_all_offered','process_cpu_ms','replica_tx_bytes',
           'closed_loop_observed_operations_s','completed_only_p95_ms')


def build(raw,output,*,plot=True):
    raw=Path(raw);output=Path(output);output.mkdir(parents=True,exist_ok=False)
    receipt=json.loads((raw/'receipt.json').read_text())
    for relative,expected in receipt['file_sha256'].items():
        if sha256((raw/relative).read_bytes()).hexdigest()!=expected:
            raise ValueError('raw evidence hash mismatch: '+relative)
    rows=[]
    for run in receipt['runs']:
        case=json.loads((raw/run['item']['run_id']/'case.json').read_text())
        m=case['measurement']
        rows.append(dict(seed=case['item']['seed'],case=case['item']['case'],engine=case['engine'],
            offered=m['offered_commands'],completed=m['observed_completed'],
            right_censored=m['offered_right_censored'],unissued=m['planned_but_unissued'],
            mean_capped_follow_up_ms_all_offered=m['mean_capped_follow_up_ms_all_offered'],
            completed_only_median_ms=m['completed_only_median_ms'],completed_only_p95_ms=m['completed_only_p95_ms'],
            process_cpu_ms=case['cpu']['process_cpu_ms'],replica_tx_bytes=case['replica_transport']['tx_bytes'],
            replica_rx_bytes=case['replica_transport']['rx_bytes'],
            closed_loop_observed_operations_s=m['closed_loop_observed_operations_s'],
            observed_timely_fraction_all_offered=m['observed_timely_fraction_all_offered'],
            fault_command_latency_ms=None if case['item']['case']=='stable' else
                (None if case['commands'][1]['first_poll_ms'] is None else
                 case['commands'][1]['first_poll_ms']-case['commands'][1]['issued_ms'])))
    with (output/'seed_results.csv').open('w',newline='') as stream:
        writer=csv.DictWriter(stream,fieldnames=list(rows[0]));writer.writeheader();writer.writerows(rows)
    grouped=defaultdict(list)
    for row in rows:grouped[(row['case'],row['engine'])].append(row)
    summaries=[]
    for (case,engine),block in grouped.items():
        summaries.append(dict(case=case,engine=engine,seeds=len(block),offered=sum(r['offered'] for r in block),
            completed=sum(r['completed'] for r in block),unissued=sum(r['unissued'] for r in block),
            means={metric:mean(r[metric] for r in block) for metric in METRICS}))
    paired=[]
    for condition in ('stable','current_primary_crash'):
        first={r['seed']:r for r in grouped[(condition,'pbft_inspired')]}
        second={r['seed']:r for r in grouped[(condition,'basic_hotstuff')]}
        if first.keys()!=second.keys():raise ValueError('unpaired seeds')
        for metric in METRICS:
            differences=[second[seed][metric]-first[seed][metric] for seed in sorted(first)]
            n=len(differences);difference=mean(differences)
            if n!=3:raise ValueError('predeclared three-seed matrix changed')
            half=4.302652729911275*stdev(differences)/(n**.5)
            paired.append(dict(case=condition,metric=metric,seeds=n,
                contrast='Basic HotStuff minus PBFT-inspired',mean_difference=difference,
                paired_t_95_ci=[difference-half,difference+half],seed_differences=differences,
                inference='exploratory unadjusted CI, three development seeds; no confirmation or family-level superiority'))
    summary=dict(raw_receipt_sha256=sha256((raw/'receipt.json').read_bytes()).hexdigest(),
        raw_file_hashes_verified=len(receipt['file_sha256']),source_dependencies_unchanged=receipt['sources_unchanged'],
        completed_declared_matrix=receipt['completed_declared_matrix'],all_public_audits_passed=receipt['all_public_audits_passed'],
        rows=rows,summaries=summaries,paired_contrasts=paired,
        scope='static four-process prototype command-ordering development comparison; no optimizer/hierarchy/capacity claim')
    (output/'summary.json').write_text(json.dumps(summary,indent=2)+'\n')
    if plot:make_plot(rows,output)
    total_offered=sum(row['offered'] for row in rows);total_completed=sum(row['completed'] for row in rows)
    total_censored=sum(row['right_censored'] for row in rows);total_unissued=sum(row['unissued'] for row in rows)
    report=['# Static command-ordering engine comparison','',
        'All twelve predeclared runs completed with unchanged executed source dependencies and passed public-evidence audits. '
        f'{total_completed} of {total_offered} actually issued commands were observed complete; {total_censored} were censored and {total_unissued} planned opportunities remained unissued. '
        'Three seeds provide development evidence. They are not a confirmation study.','',
        '| Condition | Engine | Mean first-poll latency (ms) | CPU per 12-command run (ms) | Replica TX (MB) | Closed-loop completion rate (commands/s) |',
        '| --- | --- | ---: | ---: | ---: | ---: |']
    for s in sorted(summaries,key=lambda x:(x['case'],x['engine'])):
        m=s['means'];label='Basic HotStuff' if s['engine']=='basic_hotstuff' else 'PBFT-inspired'
        report.append(f"| {s['case']} | {label} | {m['mean_capped_follow_up_ms_all_offered']:.2f} | {m['process_cpu_ms']:.1f} | {m['replica_tx_bytes']/1e6:.3f} | {m['closed_loop_observed_operations_s']:.3f} |")
    report+=['',
        'The PBFT-inspired prototype had lower average observed latency and replica TX in both conditions; Basic HotStuff used less aggregate replica CPU. '
        'These are mixed implementation outcomes. The protocol families cannot be ranked from this experiment.','',
        'The plotted markers represent individual physical seeds, while bars represent their mean. All-offered mean follow-up is the primary latency endpoint; '
        'because every issued command completed, it equals mean observed first-poll latency here. Seed-level values and exploratory paired confidence intervals '
        'are retained in `seed_results.csv` and `summary.json`. Intervals are not adjusted for multiple endpoints, and commands are not treated as independent replications.','',
        'A current-primary crash is matched by role: HotStuff rotates its leader, so the failed physical node can differ between arms. '
        'Basic HotStuff uses signature-list QCs, cumulative branch transfer and own-message loopback TCP. The PBFT-inspired engine uses local own-message handling '
        'and an extra stable ORDER attestation. Recovery scheduling also differs. Both have four active Ed25519 processes, the same opaque payloads, TCP framing, '
        'SSD, timeout bounds and declared observer policy.','',
        'TX includes observer/control RPCs, and excludes TCP/IP headers and physical retransmissions. CPU is aggregated Linux process user/system ticks, '
        'with initial bootstrap excluded and replacement startup included. The 100 ms minimum issue spacing and sequential client make the rate an observed '
        'closed-loop rate, not throughput capacity. This comparison contains no Babirusa selector, changing membership, key-lifecycle adapter or hierarchical checkpoint service.','',
        '[Detailed method](../../docs/STAGE5B_STATIC_ENGINE_COMPARISON.md) · [Basic HotStuff fidelity](../../docs/STAGE5B_HOTSTUFF_FIDELITY.md)','']
    (output/'REPORT.md').write_text('\n'.join(report))
    (output/'report_manifest.json').write_text(json.dumps({str(p.relative_to(output)):sha256(p.read_bytes()).hexdigest()
        for p in output.rglob('*') if p.is_file()},indent=2)+'\n')
    return summary


def make_plot(rows,output):
    import matplotlib
    matplotlib.use('Agg')
    import matplotlib.pyplot as plt
    cases=('stable','current_primary_crash');engines=('pbft_inspired','basic_hotstuff')
    colors=('#305F86','#C66A2B');labels=('PBFT-inspired','Basic HotStuff')
    panels=(('mean_capped_follow_up_ms_all_offered','Mean first-poll latency (ms)',1.),
            ('process_cpu_ms','Replica CPU per run (ms)',1.),
            ('replica_tx_bytes','Replica TX, including polling (MB)',1e6))
    fig,axes=plt.subplots(1,3,figsize=(12.8,4.1))
    for ax,(metric,title,scale) in zip(axes,panels):
        for engine_index,engine in enumerate(engines):
            for case_index,condition in enumerate(cases):
                values=[r[metric]/scale for r in sorted(rows,key=lambda row:row['seed']) if r['case']==condition and r['engine']==engine]
                x=case_index+(engine_index-.5)*.34
                ax.bar(x,mean(values),width=.31,color=colors[engine_index],alpha=.76,
                    label=labels[engine_index] if case_index==0 else None)
                offsets=(-.05,0,.05)
                ax.scatter([x+offset for offset in offsets],values,color='black',s=17,zorder=3)
        ax.set_xticks((0,1),('Stable','Current-primary\ncrash/restart'))
        ax.set_ylabel(title);ax.set_ylim(bottom=0);ax.grid(axis='y',alpha=.2);ax.set_axisbelow(True)
        ax.spines[['top','right']].set_visible(False)
    axes[0].legend(frameon=False,fontsize=9)
    fig.suptitle('Static four-process command ordering: mixed prototype outcomes',fontsize=13)
    fig.text(.5,.005,f"Bars: three-seed means; black markers: seeds. {sum(r['completed'] for r in rows)}/{sum(r['offered'] for r in rows)} offered commands completed. No capacity or protocol-family superiority claim.",ha='center',fontsize=8)
    fig.tight_layout(rect=(0,.04,1,.93))
    fig.savefig(output/'static_engine_comparison.png',dpi=220)
    fig.savefig(output/'static_engine_comparison.pdf')
    plt.close(fig)


def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--raw',required=True);p.add_argument('--output',required=True)
    p.add_argument('--no-plot',action='store_true');args=p.parse_args()
    result=build(args.raw,args.output,plot=not args.no_plot)
    print(json.dumps(dict(raw_file_hashes_verified=result['raw_file_hashes_verified'],runs=len(result['rows']))))

if __name__=='__main__':main()
