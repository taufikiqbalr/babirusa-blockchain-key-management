#!/usr/bin/env python3
"""Copy exact frozen scientific source and records; never rewrite original bytes."""
import argparse, csv, fcntl, gzip, hashlib, json, shutil, sys, zipfile
from pathlib import Path

HERE=Path(__file__).resolve().parent
PROJECT=HERE.parents[2]
CAMPAIGNS={
 'reconfiguration_validation':PROJECT/'revisions/transition_aware_search_20261122/validation001',
 'cooperation_development':PROJECT/'revisions/coherent_cooperation_20261124/development001',
 'cooperation_validation':PROJECT/'revisions/coherent_cooperation_20261124/validation001',
 'cooperation_stress':PROJECT/'revisions/coherent_cooperation_20261124/stress001',
}
def sha(p): return hashlib.file_digest(open(p,'rb'),'sha256').hexdigest()
def read(p):
 p=Path(p); return json.loads(gzip.decompress(p.read_bytes()) if p.suffix=='.gz' else p.read_bytes())
def require(ok,msg):
 if not ok: raise ValueError(msg)
def save(p,v):
 with Path(p).open('x') as f: json.dump(v,f,indent=2,sort_keys=True,allow_nan=False);f.write('\n')
def relative(p): return 'files/'+str(Path(p).resolve()).lstrip('/')

def export(target):
 require(not target.exists(),'Destination exists: preserve releases')
 entries={}; campaigns={}; sources={}; selected=set()
 def add(path,role,expected=None):
  path=Path(path).resolve(); h=sha(path)
  require(expected is None or h==expected,'Changed frozen file: '+str(path))
  if str(path) in entries: require(entries[str(path)]['sha256']==h,'Conflicting source history')
  else: entries[str(path)]=dict(relative=relative(path),sha256=h,bytes=path.stat().st_size,roles=[])
  if role not in entries[str(path)]['roles']: entries[str(path)]['roles'].append(role)
 for label,directory in CAMPAIGNS.items():
  plan=read(directory/'plan.json'); terminal=read(directory/'terminal.json');audit=read(directory/'audit.json')
  require(terminal['scientific_complete'] and terminal['all_native_calls_stopped'] and audit['valid'],'Incomplete campaign')
  require(read(directory/'freeze.json')['plan_sha256']==sha(directory/'plan.json'),'Changed plan')
  for p,h in plan['sources'].items():
   add(p,'scientific_source',h)
   if p in sources: require(sources[p]==h,'Different frozen version at same original path')
   sources[p]=h
  for name in ('plan.json','freeze.json','terminal.json','audit.json','metrics.csv','metrics_receipt.json','started.json'):
   if (directory/name).exists(): add(directory/name,'campaign_metadata')
  for b in plan['blocks']:
   for kind in ('public','future','snapshot'):
    if kind+'_path' in b: add(b[kind+'_path'],'fixed_input',b[kind+'_sha256'])
  runs=[]
  for a,s in zip(plan['runs'],terminal['runs'],strict=True):
   require(a==s['assignment'] and s['status']=='completed','Incomplete assignment')
   add(s['path'],'raw_journal',s['sha256'])
   runs.append(dict(assignment=a,raw=s['path'],sha256=s['sha256']))
  defaultmethod='babirusa' if label.startswith('reconfiguration') else 'coherent_sequential'
  eligible=[r for r in runs if r['assignment']['method']==defaultmethod and r['assignment'].get('task','service')=='service' and r['assignment']['allowance']=='processor_time' and r['assignment']['workload']=='ordinary']
  default=eligible[0]['assignment']['index'];selected.add(eligible[0]['raw'])
  snapshots=[r for r in runs if r['assignment'].get('task')=='snapshot' and r['assignment']['method']=='coherent_sequential' and r['assignment']['allowance']=='evaluation']
  if snapshots:selected.add(snapshots[0]['raw'])
  campaigns[label]=dict(original_directory=str(directory),plan=str(directory/'plan.json'),terminal=str(directory/'terminal.json'),audit=str(directory/'audit.json'),runs=runs,default_service_job=default,default_snapshot_job=snapshots[0]['assignment']['index'] if snapshots else None,source_count=len(plan['sources']))
 target.mkdir(parents=True)
 try:
  for original,e in entries.items():
   e['included_in_portable']=('raw_journal' not in e['roles']) or original in selected
   if not e['included_in_portable']:continue
   dest=target/e['relative'];dest.parent.mkdir(parents=True,exist_ok=True);shutil.copyfile(original,dest)
   require(sha(dest)==e['sha256'],'Copy hash mismatch')
  helper={}
  for name in ('release_runner.py','export_release.py','extract_endpoints.py','test_release_tools.py','relocation_guard.py','README.md','requirements.txt'):
   shutil.copyfile(HERE/name,target/name);helper[name]=dict(sha256=sha(target/name),bytes=(target/name).stat().st_size)
  manifest=dict(schema='abobft/reviewer-scientific-release/v1',release_id='abobft-review-completion-20261128-v1',files=entries,scientific_sources=sources,campaigns=campaigns,helpers=helper,original_scientific_bytes_rewritten=False,scope='Four original campaigns, exact scientific sources and all fixed inputs; selected demonstration journals in portable archive, every original journal in separate journal archive.',prior_seed_history_revalidated=False)
  save(target/'manifest.json',manifest);(target/'manifest.sha256').write_text(sha(target/'manifest.json')+'  manifest.json\n')
 except BaseException:
  (target/'EXPORT_INCOMPLETE.txt').write_text('Incomplete export: preserve for diagnosis.\n');raise
 print(json.dumps(dict(directory=str(target),files=len(entries),sources=len(sources),journal_count=sum('raw_journal' in e['roles'] for e in entries.values()),selected_journals=len(selected)),indent=2))

def archives(target):
 m=read(target/'manifest.json')
 portable=target.with_suffix('.zip');journals=target.parent/'complete_original_journals001.zip'
 for output in (portable,journals):require(not output.exists(),'Archive already exists')
 with zipfile.ZipFile(portable,'x',allowZip64=True) as z:
  for p in sorted(target.rglob('*')):
   if p.is_file():z.write(p,str(Path(target.name)/p.relative_to(target)),compress_type=zipfile.ZIP_STORED if p.suffix=='.gz' else zipfile.ZIP_DEFLATED)
 with zipfile.ZipFile(journals,'x',allowZip64=True) as z:
  for original,e in m['files'].items():
   if 'raw_journal' not in e['roles']:continue
   require(sha(original)==e['sha256'],'Changed journal during archive')
   z.write(original,str(Path(target.name)/e['relative']),compress_type=zipfile.ZIP_STORED)
 receipt={'release_id':m['release_id'],'manifest_sha256':sha(target/'manifest.json'),'archives':[]}
 for p in (portable,journals):
  with zipfile.ZipFile(p) as z: require(z.testzip() is None,'Archive CRC failure')
  receipt['archives'].append(dict(filename=p.name,bytes=p.stat().st_size,sha256=sha(p)))
 save(target.parent/'ARCHIVE_RECEIPT.json',receipt);print(json.dumps(receipt,indent=2))

if __name__=='__main__':
 p=argparse.ArgumentParser();p.add_argument('action',choices=('export','archives'));p.add_argument('--output',type=Path,required=True);a=p.parse_args()
 with open('/tmp/abobft_native_timing.lock','a') as lock:
  fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
  (export if a.action=='export' else archives)(a.output.resolve())
