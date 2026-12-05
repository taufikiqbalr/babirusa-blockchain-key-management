#!/usr/bin/env python3
"""Recover missing per-case revocation and hierarchical endpoints from original journals."""
import argparse, csv, gzip, hashlib, json, math, statistics
from collections import defaultdict
from pathlib import Path
HORIZON=8000.
def sha(p):
 with Path(p).open('rb') as f:return hashlib.file_digest(f,'sha256').hexdigest()
def read(p):
 p=Path(p);d=p.read_bytes();return json.loads(gzip.decompress(d) if p.suffix=='.gz' else d)
def require(ok,msg):
 if not ok:raise ValueError(msg)
def percentile(values,q):
 values=sorted(values);position=(len(values)-1)*q;i=int(position);j=min(i+1,len(values)-1)
 return values[i]+(position-i)*(values[j]-values[i])
def latency(record,tier='global'):
 t=record[tier+'_ms'];issued=record['issued_ms']
 require(t is None or math.isfinite(t) and t>=issued-1e-7,'Invalid finalization time')
 return HORIZON if t is None else min(HORIZON,max(0.,t-issued))
def metrics(outcome):
 records=outcome['records'];revocations=[r for r in records if r['kind']=='revoke']
 require(records and revocations,'Missing offered or revocation cohort')
 require(len({r['operation_id'] for r in records})==len(records),'Duplicate original record')
 result={}
 for tier in ('local','regional','global'):
  v=[latency(r,tier) for r in records];result[tier+'_mean_ms']=statistics.fmean(v)
 v=[latency(r) for r in revocations]
 result.update(offered_records=len(records),revocations_offered=len(revocations),revocation_mean_ms=statistics.fmean(v),revocation_p95_ms=percentile(v,.95),revocation_completed=sum(r['global_ms'] is not None for r in revocations),revocation_timely=sum(r['global_ms'] is not None and r['global_ms']-r['issued_ms']<=HORIZON for r in revocations),global_completed=sum(r['global_ms'] is not None for r in records),global_timely=sum(r['global_ms'] is not None and r['global_ms']-r['issued_ms']<=HORIZON for r in records))
 result['revocation_completion_fraction']=result['revocation_completed']/len(revocations);result['revocation_timely_fraction']=result['revocation_timely']/len(revocations)
 for key,stored in [('global_mean_ms','global_H8_ms'),('local_mean_ms','local_H8_ms'),('regional_mean_ms','regional_H8_ms'),('revocation_mean_ms','revocation_H8_ms')]:
  if stored in outcome['metrics']:require(math.isclose(result[key],outcome['metrics'][stored],rel_tol=0,abs_tol=1e-6),'Record/aggregate disagreement: '+key)
 require(result['offered_records']==outcome['metrics']['offered'],'Missing offered records')
 return result

def write_csv(p,rows):
 with Path(p).open('x',newline='') as f:w=csv.DictWriter(f,fieldnames=list(rows[0]));w.writeheader();w.writerows(rows)
def extract(bundle,out):
 require(not out.exists(),'Preserve endpoint releases');m=read(bundle/'manifest.json');out.mkdir(parents=True)
 allrows=[];bindings={};checks=[]
 for label,c in m['campaigns'].items():
  def mapped(original):
   entry=m['files'][original];p=bundle/entry['relative']
   # Exporter use only: original data may be read when full journal archive has not been unpacked yet.
   if not p.exists():p=Path(original)
   require(p.exists() and sha(p)==entry['sha256'],'Missing/changed source journal or input')
   bindings[original]=entry['sha256'];return p
  plan=read(mapped(c['plan']));source_metrics={}
  if label.startswith('cooperation'):
   path=str(Path(c['original_directory'])/'metrics.csv')
   with mapped(path).open() as f:source_metrics={int(r['index']):r for r in csv.DictReader(f) if r['task']=='service'}
  rows=[]
  for run in c['runs']:
   a=run['assignment']
   if a.get('task','service')!='service':continue
   raw=read(mapped(run['raw']));require(raw['assignment']==a,'Assignment differs');block=plan['blocks'][a['block']];v=metrics(raw['outcome'])
   if source_metrics:
    for key in ('revocation_mean_ms','global_mean_ms','local_mean_ms','regional_mean_ms'):
     require(math.isclose(v[key],float(source_metrics[a['index']][key]),rel_tol=0,abs_tol=1e-6),'Previous case table mismatch')
   row=dict(campaign=label,job=a['index'],case=a['block'],arm=a['arm'],method=a['method'],workload=a['workload'],allowance=a['allowance'],site_count=block['site_count'],profile=block['profile'],duration_ms=block['duration_ms'],load_multiplier=block.get('load_multiplier',1.),replicate=block['replicate'],**v,raw_sha256=run['sha256'],raw_original_path=run['raw'])
   rows.append(row);allrows.append(row)
  write_csv(out/(label+'_case_endpoints.csv'),rows)
  checks.append(dict(campaign=label,service_episodes=len(rows),source_hashes_checked=True,stored_endpoints_agree=True,unit='one case-method-allowance-workload episode'))
  print(json.dumps(checks[-1]),flush=True)
 write_csv(out/'all_case_endpoints.csv',allrows)
 # Reconfiguration Table 3 averages the two workload episodes within case, before averaging independent cases.
 groups=defaultdict(list)
 for r in allrows:
  if r['campaign']=='reconfiguration_validation':groups[(r['case'],r['arm'],r['allowance'])].append(r)
 averaged=[]
 keys=['global_mean_ms','regional_mean_ms','local_mean_ms','revocation_mean_ms','revocation_completion_fraction','revocation_timely_fraction']
 for (case,arm,allowance),rows in sorted(groups.items()):
  require(len(rows)==2 and {r['workload'] for r in rows}=={'ordinary','boundary_burst'},'Incomplete reconfiguration workload pair')
  averaged.append(dict(case=case,arm=arm,allowance=allowance,**{k:statistics.fmean(r[k] for r in rows) for k in keys},workload_episodes=2))
 write_csv(out/'reconfiguration_case_means.csv',averaged)
 summary=[]
 for label in m['campaigns']:
  selected=averaged if label=='reconfiguration_validation' else [r for r in allrows if r['campaign']==label]
  by=defaultdict(list)
  for r in selected:by[(r['arm'],r['allowance'])].append(r)
  for (arm,allowance),rows in sorted(by.items()):summary.append(dict(campaign=label,arm=arm,allowance=allowance,independent_cases=len(rows),**{k:statistics.fmean(r[k] for r in rows) for k in keys}))
 write_csv(out/'case_weighted_summary.csv',summary)
 receipt=dict(valid=True,release_manifest_sha256=sha(bundle/'manifest.json'),horizon_ms=HORIZON,all_episode_count=len(allrows),case_unit='Independent generated network case; workloads averaged inside reconfiguration cases',missing_policy='All offered original records retained; absent global finality contributes 8000 ms',revocation_policy='Original records with kind=revoke; global visibility, not relying-party enforcement',checks=checks,original_bindings=bindings,outputs={p.name:sha(p) for p in out.glob('*.csv')})
 with (out/'EXTRACTION_RECEIPT.json').open('x') as f:json.dump(receipt,f,indent=2,sort_keys=True);f.write('\n')
 return receipt
if __name__=='__main__':
 p=argparse.ArgumentParser();p.add_argument('--bundle',type=Path,required=True);p.add_argument('--output',type=Path,required=True);a=p.parse_args();r=extract(a.bundle.resolve(),a.output.resolve());print(json.dumps(dict(valid=r['valid'],episode_rows=r['all_episode_count'])))
