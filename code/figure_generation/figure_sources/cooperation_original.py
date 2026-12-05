"""Publication figures from audited coherent-cooperation case tables only."""
from pathlib import Path
import csv
import hashlib
import json
import math
import numpy as np
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
from matplotlib.lines import Line2D

ROOT=Path(__file__).resolve().parents[1]
REV=Path('/home/taufik/abobft_hierarchical/revisions/coherent_cooperation_20261124')
METHODS=['coherent_sequential','coherent_stable','coherent_local_control','matched_local','greedy','ga','pso','gwo']
LABELS={'coherent_sequential':'Babirusa: sequential cooperation','coherent_stable':'Babirusa: paired cooperation','coherent_local_control':'Two-step local control','matched_local':'Matched local search','greedy':'Greedy','ga':'GA','pso':'PSO','gwo':'GWO'}
SHORT={'coherent_sequential':'Babirusa\n(sequential cooperation)','coherent_stable':'Babirusa\n(paired cooperation)','coherent_local_control':'Two-step\nlocal control','matched_local':'Matched\nlocal search','greedy':'Greedy','ga':'GA','pso':'PSO','gwo':'GWO'}
COLORS=dict(zip(METHODS,['#176B9A','#C16D2D','#765997','#347A55','#59636D','#AD4965','#7A710A','#399AA1']))
MANIFEST={'scope':'Publication redraws from audited derived tables; no new experiments or statistical tests.','figures':[]}


def sha(p):return hashlib.sha256(Path(p).read_bytes()).hexdigest()

def rows(path):
    with Path(path).open() as stream: out=list(csv.DictReader(stream))
    for r in out:
        for k,v in list(r.items()):
            if v=='':r[k]=None
            elif v in ('True','False'):r[k]=v=='True'
            else:
                try:r[k]=float(v)
                except ValueError:pass
    return out


def audited(stage):
    r=REV/stage/'analysis001'; m=json.loads((r/'manifest.json').read_text())
    assert m['audited_metrics'] and m['fresh_seed_audit'] and m['all_native_calls_stopped']
    for name,digest in m['tables'].items():assert sha(r/(name+'.csv'))==digest
    return r,m


def export(fig,stem,caption,sources):
    fig.canvas.draw();renderer=fig.canvas.get_renderer()
    # Figure sizes are chosen at their intended 15.9-cm manuscript width.
    inactive=set()
    for ax in fig.axes:
        for axis,limits in [(ax.xaxis,ax.get_xlim()),(ax.yaxis,ax.get_ylim())]:
            low,high=sorted(limits)
            for tick in axis.get_major_ticks()+axis.get_minor_ticks():
                if not low-1e-10<=tick.get_loc()<=high+1e-10:inactive.update((id(tick.label1),id(tick.label2)))
    visible=[t for t in fig.findobj(matplotlib.text.Text) if t.get_visible() and t.get_text().strip() and id(t) not in inactive]
    clipped=[]
    for t in visible:
        b=t.get_window_extent(renderer)
        if b.x0 < -1 or b.y0 < -1 or b.x1 > fig.bbox.width+1 or b.y1 > fig.bbox.height+1:clipped.append(t.get_text())
    if clipped:raise AssertionError(f'{stem}: clipped text {clipped}')
    files={}
    for ext in ['png','pdf','svg']:
        p=ROOT/'assets'/f'{stem}.{ext}';fig.savefig(p,dpi=450,facecolor='white')
        files[ext]={'path':str(p.relative_to(ROOT)),'sha256':sha(p)}
    MANIFEST['figures'].append({'stem':stem,'caption':caption,'exports':files,'width_inches':fig.get_figwidth(),'height_inches':fig.get_figheight(),'minimum_font_pt':min(t.get_fontsize() for t in visible),'sources':[{'path':str(p),'sha256':sha(p)} for p in sources]})
    plt.close(fig)


def point(ax,r,y,method,key='mean'):
    value=r[key]
    if value is None:return
    if r.get('ci_low') is None:ax.plot(value,y,'x',color=COLORS[method],ms=5)
    else:ax.errorbar(value,y,xerr=[[max(0,value-r['ci_low'])],[max(0,r['ci_high']-value)]],fmt='o',color=COLORS[method],ms=4,capsize=2,lw=1)


def finish_axis(ax):ax.grid(alpha=.16);ax.set_axisbelow(True)

def main():
    plt.rcParams.update({'font.family':'DejaVu Sans','font.size':8.5,'axes.labelsize':8.5,'xtick.labelsize':8,'ytick.labelsize':8,'legend.fontsize':8,'axes.spines.top':False,'axes.spines.right':False,'svg.fonttype':'none','pdf.fonttype':42,'ps.fonttype':42})
    report,meta=audited('validation001')
    s=rows(report/'summary.csv');c=rows(report/'comparisons.csv');v=rows(report/'convergence.csv')
    fig,axes=plt.subplots(1,2,figsize=(6.26,4.25))
    for i,(ax,allowance) in enumerate(zip(axes,['evaluation','processor_time'])):
        for j,method in enumerate(METHODS):
            rr=sorted([r for r in v if r['allowance']==allowance and r['method']==method],key=lambda r:r['x'])
            assert rr and all(r['n']==48 for r in rr)
            ax.step([r['x'] for r in rr],[r['mean'] for r in rr],where='post',lw=1.2,color=COLORS[method],linestyle=['-','--','-.',':'][j%4],label=LABELS[method])
        ax.set_xlabel(['Objective evaluations','Optimizer CPU time (ms)'][i]);ax.set_ylabel('Best objective reduction (%)' if i==0 else '')
        ax.text(0,1.03,chr(97+i),transform=ax.transAxes,fontweight='bold');finish_axis(ax)
    maximum=max(ax.get_ylim()[1] for ax in axes)
    for ax in axes:ax.set_ylim(0,maximum)
    fig.legend(*axes[0].get_legend_handles_labels(),loc='lower center',ncol=2,frameon=False,fontsize=8,bbox_to_anchor=(.5,.005))
    fig.subplots_adjust(left=.105,right=.985,bottom=.37,top=.93,wspace=.24)
    export(fig,'Fig13_cooperation_convergence','Search progress across 48 independent cases. Each curve shows mean reduction of the best feasible objective from the independently evaluated initial architecture: (a) 256 objective evaluations and (b) an 80-ms optimizer CPU-time limit. Every objective call is charged, including repeated and infeasible candidates. CPU curves advance only after a completed evaluation; results returned after the limit are excluded from this curve. All eight methods use the same case inputs and evaluator. Curves are descriptive; corrected endpoint comparisons appear in Tables S10b and S10c.',[report/'convergence.csv',report/'comparisons.csv'])
    fig,axes=plt.subplots(3,1,figsize=(6.26,7.2))
    settings=[('service','processor_time','global_mean_ms','Global latency reduction (ms)'),('snapshot','evaluation','within_budget_reduction_pct','Objective-reduction advantage (percentage points)'),('snapshot','processor_time','within_budget_reduction_pct','Objective-reduction advantage (percentage points)')]
    for i,(ax,(task,allowance,metric,xlabel)) in enumerate(zip(axes,settings)):
        rr=[next(r for r in c if r['task']==task and r['allowance']==allowance and r['metric']==metric and r['comparator']==m) for m in METHODS if m!='coherent_sequential']
        for j,r in enumerate(rr):point(ax,r,j,r['comparator'],'mean_advantage')
        ax.set_yticks(range(len(rr)),[LABELS[r['comparator']]+(' *' if r['holm_p']<.05 else '') for r in rr],fontsize=8);ax.invert_yaxis();ax.set_xlabel(xlabel)
        ax.axvline(0,color='#777',lw=.8,ls='--');finish_axis(ax)
        ax.set_title(['a  Hierarchical service','b  Search: 256 objective evaluations','c  Search: 80-ms CPU-time limit'][i],loc='left',fontsize=9)
    fig.subplots_adjust(left=.35,right=.98,bottom=.065,top=.96,hspace=.5)
    export(fig,'Fig14_cooperation_paired_effects','Paired advantages of Babirusa with sequential Family cooperation over all seven controls in 48 independent cases. Positive values favor sequential cooperation. Points are case-mean differences and bars are pointwise 95% stratified t intervals. Asterisks denote two-sided Holm-adjusted p < 0.05 within the declared comparison families, for either direction of difference. Service contrasts use global latency; search contrasts use improvement from the initial architecture. The intervals are not multiplicity-adjusted and should not be interpreted as a simultaneous confidence region.',[report/'comparisons.csv'])
    fig,axes=plt.subplots(2,2,figsize=(6.26,6.4),sharey=True)
    for i,(ax,metric,title) in enumerate(zip(axes.flat,['local_mean_ms','regional_mean_ms','global_mean_ms','revocation_mean_ms'],['Local finality','Regional visibility','Global visibility','Global revocation visibility'])):
        for j,m in enumerate(METHODS):point(ax,next(r for r in s if r['task']=='service' and r['method']==m and r['metric']==metric),j,m)
        ax.set_yticks(range(len(METHODS)),[SHORT[m] for m in METHODS],fontsize=8);ax.set_ylim(7.65,-.65);finish_axis(ax)
        ax.set_xlabel('Cumulative latency (ms)');ax.set_title(chr(97+i)+'  '+title,loc='left',fontsize=8.5)
    fig.subplots_adjust(left=.29,right=.985,bottom=.08,top=.95,hspace=.29,wspace=.19)
    export(fig,'Fig15_cooperation_hierarchical_service','Hierarchical key-record service in the independent cooperation experiment. Points show means across 48 cases and bars show pointwise 95% stratified t intervals. Latencies run from original issue to (a) local finality, (b) regional visibility, (c) global visibility and (d) global visibility of revocations. These are cumulative endpoints, not additive stage durations. All offered records contribute, with unfinished or late outcomes assigned the eight-second cap. Measured selection time, actual queue draining and modeled handover are included. All eight methods and all cases are retained.',[report/'summary.csv'])
    # Exclusive accounting is separate from scheduler credit denominators.
    q=rows(report/'sequential_case_totals.csv');fig,axes=plt.subplots(3,2,figsize=(6.26,6.5))
    for i,(task,allowance,title) in enumerate([('snapshot','evaluation','256 objective evaluations'),('snapshot','processor_time','80-ms CPU-time limit'),('service','processor_time','Hierarchical service')]):
        for j,m in enumerate(['coherent_sequential','coherent_local_control']):
            rr=[r for r in q if r['task']==task and r['allowance']==allowance and r['method']==m]
            sums={k:sum(r[k] for r in rr) for k in ['first_gain','second_gain','first_stage_cpu_ms','second_stage_cpu_ms','completion_cpu_ms']}
            vals=[1000*sums['first_gain']/sums['first_stage_cpu_ms'] if sums['first_stage_cpu_ms'] else 0,1000*sums['second_gain']/(sums['second_stage_cpu_ms']+sums['completion_cpu_ms']) if sums['second_stage_cpu_ms']+sums['completion_cpu_ms'] else 0]
            axes[i,0].bar(np.arange(2)+(j-.5)*.34,vals,.34,color=COLORS[m],label=LABELS[m])
            bottom=0
            for k,color in zip(['first_stage_cpu_ms','second_stage_cpu_ms','completion_cpu_ms'],['#176B9A','#C16D2D','#8D9298']):
                axes[i,1].bar(j,sums[k],bottom=bottom,color=color,label=k if j==0 else None);bottom+=sums[k]
        axes[i,0].set_xticks([0,1],['Mud ploughing\n(first step)','Second step'],fontsize=8);axes[i,0].set_ylabel('Improvement ×10³\nper CPU ms',fontsize=8)
        axes[i,1].set_xticks([0,1],['Sequential\ncooperation','Two-step\nlocal control'],fontsize=8);axes[i,1].set_ylabel('Exclusive stage CPU (ms)',fontsize=8)
        for k in range(2):finish_axis(axes[i,k]);axes[i,k].set_title(chr(97+2*i+k)+'  '+title,loc='left',fontsize=8.5)
    handles=[Line2D([],[],color=COLORS[m],lw=6,label=LABELS[m]) for m in ['coherent_sequential','coherent_local_control']]+[Line2D([],[],color=color,lw=6,label=label) for color,label in [('#176B9A','Mud ploughing stage'),('#C16D2D','Second stage'),('#8D9298','Completion bookkeeping')]]
    fig.legend(handles=handles,loc='lower center',ncol=2,frameon=False,fontsize=8)
    fig.subplots_adjust(left=.11,right=.985,bottom=.16,top=.95,hspace=.62,wspace=.32)
    export(fig,'Fig16_sequential_stage_efficiency','Exclusive work and conditional improvement during sequential Family cooperation and the matched two-step local control. Left panels divide pooled realized normalized gain by the associated stage CPU; the second-step denominator includes completion bookkeeping. Right panels show disjoint first-stage, second-stage and completion CPU, including work spent in interrupted sequences. Colors identify methods in the left panels and stages in the right panels. These are descriptive event totals within the 48-case experiment, including completed evaluations that overrun a stopping limit. Local fallbacks remain in the sequential-cooperation arm, so second-step gain is not solely donor gain. Positive observed credit does not establish an advantage over an unexecuted alternative; case-paired comparisons in Fig. 7 test the complete mechanisms.',[report/'sequential_case_totals.csv'])
    stress,sm=audited('stress001');st=rows(stress/'summary.csv');order=['coherent_sequential','coherent_stable','matched_local']
    fig,axes=plt.subplots(2,2,figsize=(6.26,4.6))
    for i,(ax,metric,label) in enumerate(zip(axes.flat,['global_mean_ms','revocation_mean_ms','global_completion_fraction','selection_wall_ms'],['Global latency (ms)','Global revocation latency (ms)','Global completion (%)','Selection elapsed time per run (ms)'])):
        for j,m in enumerate(order):
            r=dict(next(r for r in st if r['metric']==metric and r['method']==m))
            if metric=='global_completion_fraction':
                for k in ['mean','ci_low','ci_high']:
                    if r[k] is not None:r[k]*=100
            point(ax,r,j,m)
        ax.set_yticks(range(3),[SHORT[m] for m in order],fontsize=8);ax.set_ylim(2.6,-.6);ax.set_xlabel(label,fontsize=8);finish_axis(ax)
        if i%2:ax.tick_params(labelleft=False)
        if metric=='global_completion_fraction':ax.set_xlim(0,103)
        ax.text(0,1.03,chr(97+i),transform=ax.transAxes,fontweight='bold')
    fig.subplots_adjust(left=.29,right=.98,bottom=.12,top=.92,hspace=.45,wspace=.25)
    export(fig,'FigS_cooperation_stress','Combined-load stress experiment across 12 independent cases and all three declared methods. Traffic is four times the reference load for 120 seconds, with decisions at 0, 30, 60 and 90 seconds and a 30-second forecast horizon. Points show case means and bars show pointwise 95% stratified t intervals, with two cases in each of six scenario strata. No hypothesis-test comparison is claimed. Panels report capped global and revocation latency, global completion and total elapsed selection time. The condition changes load, duration, horizon and decision spacing together and does not isolate any one factor.',[stress/'summary.csv'])
    (ROOT/'review/cooperation_figure_manifest.json').write_text(json.dumps(MANIFEST,indent=2)+'\n')
    print(json.dumps({'figures':len(MANIFEST['figures'])}))

if __name__=='__main__':main()
