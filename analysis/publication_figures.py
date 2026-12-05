"""Draw all prespecified additional controls from complete, audited CSV tables.

Run only after native timing finishes. No simulator invocation, optimizer tuning,
case filtering, statistical re-testing or synthetic result generation occurs.
"""
from pathlib import Path
import argparse,csv,hashlib,json,sys
DEPS=Path(__file__).resolve().parent/'deps'
if DEPS.is_dir():sys.path.insert(0,str(DEPS))
import numpy as np
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt

ROOT=Path(__file__).resolve().parents[1]
LABELS={'coherent_sequential':'Babirusa','matched_local':'Matched local search','greedy':'Greedy',
        'ga':'GA','memetic_ga':'Guided memetic GA','static_initial':'Static initial architecture'}
COLORS={'coherent_sequential':'#176B9A','matched_local':'#347A55','greedy':'#59636D',
        'ga':'#AD4965','memetic_ga':'#765997','static_initial':'#C16D2D'}
MANIFEST={'scope':'Complete audited review-completion campaigns; all cases and methods retained; no new inference.','figures':[]}

def sha(p):return hashlib.sha256(Path(p).read_bytes()).hexdigest()
def rows(path):
 with Path(path).open(newline='') as f:out=list(csv.DictReader(f))
 for row in out:
  for k,v in row.items():
   if v=='':row[k]=None
   elif v in ('True','False'):row[k]=v=='True'
   else:
    try:row[k]=float(v)
    except ValueError:pass
 return out

def audited(path,stage):
 path=Path(path);r=json.loads((path/'analysis_receipt.json').read_text())
 if r.get('valid') is not True or r['stage']!=stage:raise ValueError('Audited complete campaign required')
 for name,h in r['outputs'].items():
  if sha(path/name)!=h:raise ValueError('Changed analysis CSV: '+name)
 return path

def only(values,**criteria):
 found=[r for r in values if all(r[k]==v for k,v in criteria.items())]
 if len(found)!=1:raise ValueError(f'Expected single complete summary: {criteria}; found {len(found)}')
 return found[0]

def export(fig,stem,caption,sources):
 fig.canvas.draw();rend=fig.canvas.get_renderer();inactive=set()
 for ax in fig.axes:
  for axis,lim in ((ax.xaxis,ax.get_xlim()),(ax.yaxis,ax.get_ylim())):
   lo,hi=sorted(lim)
   for tick in axis.get_major_ticks()+axis.get_minor_ticks():
    if not lo-1e-10<=tick.get_loc()<=hi+1e-10:inactive.update((id(tick.label1),id(tick.label2)))
 visible=[t for t in fig.findobj(matplotlib.text.Text) if t.get_visible() and t.get_text().strip() and id(t) not in inactive]
 clipped=[]
 for text in visible:
  b=text.get_window_extent(rend)
  if b.x0<-.5 or b.y0<-.5 or b.x1>fig.bbox.width+.5 or b.y1>fig.bbox.height+.5:clipped.append(text.get_text())
 if clipped:raise ValueError(f'Clipped labels in {stem}: {clipped}')
 files={};(ROOT/'assets').mkdir(exist_ok=True)
 for ext in ('png','pdf','svg','eps'):
  file=ROOT/'assets'/f'{stem}.{ext}';fig.savefig(file,dpi=450,facecolor='white')
  files[ext]={'path':str(file.relative_to(ROOT)),'sha256':sha(file)}
 MANIFEST['figures'].append({'stem':stem,'caption':caption,'outputs':files,
   'width_inches':fig.get_figwidth(),'height_inches':fig.get_figheight(),
   'minimum_font_pt':min(t.get_fontsize() for t in visible),
   'sources':[{'path':str(p),'sha256':sha(p)} for p in sources]})
 plt.close(fig)

def controls(path):
 path=audited(path,'controls');data=rows(path/'comparisons.csv')
 if len(data)!=11 or any(r['cases']!=48 for r in data):raise ValueError('All eleven 48-case contrasts required')
 fig,axes=plt.subplots(3,1,figsize=(6.26,6.8),gridspec_kw={'height_ratios':[1.35,1,1]})
 tasks=[('service','processor_time',['static_initial','memetic_ga','matched_local','greedy','ga'],
         '(a) Global visibility: service evaluation','Latency reduction (ms)'),
        ('snapshot','evaluation',['memetic_ga','matched_local','ga'],
         '(b) Function evaluation limit: 256','Objective-reduction difference (percentage points)'),
        ('snapshot','processor_time',['memetic_ga','matched_local','ga'],
         '(c) CPU time limit: 80 ms','Objective-reduction difference (percentage points)')]
 for ax,(task,allowance,methods,title,xlabel) in zip(axes,tasks):
  ax.axvline(0,color='#333333',linewidth=.8,zorder=0)
  for y,method in enumerate(methods):
   r=only(data,task=task,allowance=allowance,comparator=method);x=r['advantage'];lo=r['ci_low'];hi=r['ci_high']
   if not lo<=x<=hi:raise ValueError('Invalid CI order')
   ax.errorbar(x,y,xerr=[[x-lo],[hi-x]],fmt='o',color=COLORS[method],capsize=3,
       markersize=5,linewidth=1.4,markerfacecolor=COLORS[method] if r['holm_p']<.05 else 'white',zorder=3)
  ax.set_yticks(range(len(methods)),[LABELS[m].replace('Static initial architecture','Static initial\narchitecture')+(' *' if only(data,task=task,allowance=allowance,comparator=m)['holm_p']<.05 else '') for m in methods])
  ax.set_ylim(len(methods)-.5,-.5);ax.set_title(title,loc='left',pad=9,fontweight='bold')
  ax.set_xlabel(xlabel);ax.grid(axis='x',color='#DDDDDD',linewidth=.5)
  ax.spines[['top','right','left']].set_visible(False);ax.tick_params(axis='y',length=0)
 fig.subplots_adjust(left=.31,right=.97,top=.95,bottom=.08,hspace=.75)
 export(fig,'Fig10_architecture_controls',
 'Additional architecture controls in 48 fresh paired cases. Points show Babirusa’s mean advantage over each stated comparator and bars are pointwise 95% stratified t intervals. Positive values favor Babirusa. Panel (a) uses comparator minus Babirusa capped global latency; panels (b) and (c) use Babirusa minus comparator objective reduction. Filled points and asterisks indicate Holm-adjusted p < 0.05 within the declared five-service or six-search comparison family; significant negative effects favor the comparator. The static architecture has no search endpoint. All eleven declared contrasts are shown. All objective function evaluations include initialization, local refinement and unsuccessful evaluations',
 [path/'comparisons.csv',path/'analysis_receipt.json'])

def sensitivity(path):
 path=audited(path,'sensitivity');means=rows(path/'means.csv');changes=rows(path/'sensitivity_changes.csv')
 methods=['coherent_sequential','matched_local','greedy'];markers=['o','s','^']
 factors=[(['resource_low','nominal','resource_high'],['0.25','0.5','1'],'Resource coefficient\n(ms/unit)'),
          (['inventory_low','nominal','inventory_high'],['64','256','1,024'],'State inventory\n(keys/site)'),
          (['handover_fast','nominal','handover_slow'],['0.5','1','2'],'Realized / forecast\nhandover')]
 fig,axes=plt.subplots(2,3,figsize=(6.26,5.9),sharex='col',sharey='row')
 for column,(conditions,ticks,label) in enumerate(factors):
  for method,marker in zip(methods,markers):
   summaries=[only(means,task='service',condition=c,allowance='processor_time',method=method,metric='global_mean_ms') for c in conditions]
   effects=[only(changes,condition=c,method=method,metric='global_mean_ms') for c in conditions]
   if any(r['cases']!=24 for r in summaries+effects):raise ValueError('24 complete sensitivity cases required')
   xs=np.arange(3)
   axes[0,column].plot(xs,[r['mean'] for r in summaries],color=COLORS[method],marker=marker,markersize=4,linewidth=1.1,label=LABELS[method])
   delta=np.array([r['change'] for r in effects]);low=np.array([r['ci_low'] for r in effects]);high=np.array([r['ci_high'] for r in effects])
   offset=methods.index(method)*.07-.07
   axes[1,column].errorbar(xs+offset,delta,yerr=[delta-low,high-delta],color=COLORS[method],marker=marker,markersize=4,linewidth=1,capsize=2)
  axes[0,column].set_title('('+chr(97+column)+')',loc='left',fontweight='bold')
  axes[1,column].set_title('('+chr(100+column)+')',loc='left',fontweight='bold')
  axes[1,column].axhline(0,color='#555555',linewidth=.7)
  axes[1,column].set_xlabel(label);axes[1,column].set_xticks(range(3),ticks)
  for ax in axes[:,column]:
   ax.spines[['top','right']].set_visible(False);ax.grid(axis='y',color='#DDDDDD',linewidth=.5)
 axes[0,0].set_ylabel('Global latency (ms)')
 axes[1,0].set_ylabel('Change from nominal (ms)')
 handles,labels=axes[0,0].get_legend_handles_labels();fig.legend(handles,labels,loc='upper center',ncol=3,frameon=False,bbox_to_anchor=(.5,.995))
 fig.subplots_adjust(left=.13,right=.98,bottom=.13,top=.88,wspace=.48,hspace=.40)
 export(fig,'FigS17_parameter_sensitivity',
 'One-factor sensitivity across 24 independent paired cases for every method and condition. Panels (a–c) show mean capped global latency; panels (d–f) show each method’s paired change from its nominal condition, with pointwise 95% stratified t intervals. Positive changes increase latency. The nominal condition uses a resource coefficient of 0.5 ms/unit, 256 keys/site and equal realized and forecast handover duration; its same results are reused as the center of all three panels. State inventory changes both prediction and execution. The handover ratio changes actual duration alone. Points are equally spaced categorical settings, and connecting segments aid reading without estimating intermediate conditions. These are descriptive sensitivity results, not additional superiority tests',
 [path/'means.csv',path/'sensitivity_changes.csv',path/'analysis_receipt.json'])

def timing(path):
 path=audited(path,'timing');data=rows(path/'timing_variation.csv')
 methods=['coherent_sequential','matched_local','greedy','memetic_ga']
 specs=[('selection_cpu_ms','cv_pct','(a) Selection CPU time','Within-case coefficient\nof variation (%)'),
        ('selection_wall_ms','cv_pct','(b) Elapsed selection time','Within-case coefficient\nof variation (%)'),
        ('global_mean_ms','range','(c) Global visibility','Within-case latency\nrange (ms)')]
 fig,axes=plt.subplots(3,1,figsize=(6.26,6.4),sharex=True)
 for ax,(metric,stat,title,ylabel) in zip(axes,specs):
  for i,method in enumerate(methods):
   values=sorted([r for r in data if r['metric']==metric and r['method']==method],key=lambda r:r['block'])
   if len(values)!=12 or len({r['block'] for r in values})!=12 or any(r['repetitions']!=5 for r in values):raise ValueError('All 12 cases and 5 repetitions required')
   y=[r['maximum']-r['minimum'] if stat=='range' else r[stat] for r in values]
   jitter=np.linspace(-.22,.22,len(values))
   ax.scatter(i+jitter,y,color=COLORS[method],s=15,edgecolors='none',zorder=3)
   ax.plot([i-.25,i+.25],[np.mean(y)]*2,color=COLORS[method],linewidth=2.4,zorder=4)
  ax.set_title(title,loc='left',fontweight='bold');ax.set_ylabel(ylabel)
  ax.spines[['top','right']].set_visible(False);ax.grid(axis='y',color='#DDDDDD',linewidth=.5)
  ax.set_xlim(-.5,3.5);ax.set_ylim(bottom=0)
 axes[-1].set_xticks(range(4),['Babirusa','Matched local\nsearch','Greedy','Guided memetic\nGA'])
 fig.subplots_adjust(left=.17,right=.98,top=.95,bottom=.10,hspace=.43)
 export(fig,'FigS18_native_timing_variation',
 'Fresh native timing variation for 12 independent cases, each run five times per method with the same workload and optimizer seed. Every point is one case’s within-case statistic across its five retained repetitions; short horizontal lines show the mean of the 12 case statistics. Panels (a) and (b) report the sample standard deviation divided by mean selection time, expressed as a percentage, separately for CPU consumption and elapsed time. These clocks describe the same selection work and are not additive. Panel (c) reports maximum minus minimum capped global latency across the five repetitions. Horizontal offsets separate cases and have no quantitative meaning. Repetitions are dependent measurements, not 60 independent cases; no significance tests are inferred from these plots',
 [path/'timing_variation.csv',path/'timing_case_means.csv',path/'analysis_receipt.json'])

def main():
 p=argparse.ArgumentParser();p.add_argument('--controls',type=Path,required=True);p.add_argument('--sensitivity',type=Path,required=True);p.add_argument('--timing',type=Path,required=True);a=p.parse_args()
 plt.rcParams.update({'font.family':'DejaVu Sans','font.size':8.5,'axes.titlesize':9,'axes.labelsize':8.5,
                      'xtick.labelsize':8.2,'ytick.labelsize':8.5,'legend.fontsize':8.2,
                      'pdf.fonttype':42,'ps.fonttype':42,'svg.fonttype':'none','axes.unicode_minus':False})
 controls(a.controls);sensitivity(a.sensitivity);timing(a.timing)
 (ROOT/'review/review_completion_figure_manifest.json').write_text(json.dumps(MANIFEST,indent=2,ensure_ascii=False)+'\n')
if __name__=='__main__':main()
