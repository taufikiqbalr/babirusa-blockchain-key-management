"""Plot exclusive sequence resource accounting from retained case summaries."""
import hashlib
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
import numpy as np


def make_sequence_figures(target,plan,cases):
    labels=plan['analysis_plan']['method_labels']
    methods=[m for m in plan['methods'] if any(r['method']==m for r in cases)]
    conditions=sorted({(r['task'],r['allowance']) for r in cases})
    fig,axes=plt.subplots(len(conditions),2,figsize=(11,3.3*len(conditions)),squeeze=False,layout='constrained')
    for (task,allowance),panels in zip(conditions,axes):
        totals=[]
        for method in methods:
            rows=[r for r in cases if (r['task'],r['allowance'],r['method'])==(task,allowance,method)]
            totals.append({k:sum(r[k] for r in rows) for k in ('first_stage_cpu_ms','second_stage_cpu_ms','completion_cpu_ms','first_gain','second_gain','complete','censored','donor_steps','positive_donor_steps')})
        x=np.arange(len(methods));width=.32
        for i,(metric,color,name) in enumerate((('first_gain','#009E73','First local step'),('second_gain','#0072B2','Second step'))):
            values=[]
            for row in totals:
                denom=row['first_stage_cpu_ms'] if i==0 else row['second_stage_cpu_ms']+row['completion_cpu_ms']
                values.append(row[metric]/denom if denom else np.nan)
            panels[0].bar(x+(i-.5)*width,values,width,color=color,label=name)
        panels[0].set_ylabel('Realized normalized gain / CPU ms')
        bottom=np.zeros(len(methods))
        for metric,color,name in (('first_stage_cpu_ms','#009E73','First step'),('second_stage_cpu_ms','#0072B2','Second step'),('completion_cpu_ms','#BBBBBB','Completion')):
            values=np.array([r[metric] for r in totals]);panels[1].bar(x,values,bottom=bottom,color=color,label=name);bottom+=values
        panels[1].set_ylabel('Total exclusive sequence CPU (ms)')
        for i,row in enumerate(totals):
            panels[1].annotate(f"{row['complete']} complete\n{row['censored']} interrupted",(i,bottom[i]),xytext=(0,3),textcoords='offset points',ha='center',fontsize=7)
        for panel in panels:
            panel.set_xticks(x,[labels.get(m,m) for m in methods],rotation=12,ha='right');panel.grid(axis='y',alpha=.2)
            panel.set_title(('Service' if task=='service' else 'Search')+' · '+('256 evaluations' if allowance=='evaluation' else '80 ms CPU limit'))
            panel.legend(fontsize=7);panel.margins(y=.2)
    caption=('Exclusive accounting for sequential cooperation and its local-continuation control. Left: pooled realized incumbent improvement per measured stage CPU; second-step cost includes completion bookkeeping. Right: disjoint first-step, second-step and completion CPU summed across all episodes, including interrupted episodes. A missing or infeasible second step has no realized second gain; its spent CPU remains in the denominator. First- and second-step gains use the same pre-sequence incumbent normalization. These descriptive conditional rates do not establish causal donor advantage; that question is addressed by the case-paired method comparison. Cases with no cooperation episodes remain in sequential_case_totals.csv. Scheduler credits that overlap full-visit cost are not used in this figure.')
    figures=[]
    for ext in ('png','pdf','svg'):
        path=target/'figures'/('sequential_cooperation_efficiency.'+ext)
        fig.savefig(path,dpi=300,facecolor='white')
        figures.append(dict(path=str(path),sha256=hashlib.sha256(path.read_bytes()).hexdigest(),caption=caption))
    plt.close(fig)
    return figures
