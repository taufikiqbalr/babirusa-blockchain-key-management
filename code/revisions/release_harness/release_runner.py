#!/usr/bin/env python3
"""Relocated native service example and exact recorded-clock replay, unchanged science."""
from contextlib import contextmanager
import argparse, fcntl, gzip, hashlib, importlib.abc, importlib.metadata, importlib.util, json, os, platform, sys, time
from pathlib import Path, PurePosixPath
HERE=Path(__file__).resolve().parent

def require(x,msg):
 if not x:raise ValueError(msg)
def sha(p):
 with Path(p).open('rb') as f:return hashlib.file_digest(f,'sha256').hexdigest()
def read(p):
 p=Path(p);data=p.read_bytes();return json.loads(gzip.decompress(data) if p.suffix=='.gz' else data)
def dependency_versions():
 result={}
 for p in ('cryptography','numpy','scipy','matplotlib'):
  try:result[p]=importlib.metadata.version(p)
  except importlib.metadata.PackageNotFoundError:result[p]=None
 return result
def save(p,v):
 p=Path(p);require(not p.exists(),'Refuse to overwrite prior outcome');p.parent.mkdir(parents=True,exist_ok=True)
 data=(json.dumps(v,sort_keys=True,separators=(',',':'),allow_nan=False)+'\n').encode()
 if p.suffix=='.gz':data=gzip.compress(data,mtime=0)
 with p.open('xb') as f:f.write(data)

class Bundle:
 def __init__(self,path):
  self.root=Path(path).resolve();self.manifest=read(self.root/'manifest.json')
  require(self.manifest['schema']=='abobft/reviewer-scientific-release/v1','Unknown manifest')
  require(not(self.root/'EXPORT_INCOMPLETE.txt').exists(),'Incomplete export')
  require((self.root/'manifest.sha256').read_text().split()==[sha(self.root/'manifest.json'),'manifest.json'],'Changed manifest')
 def path(self,original):
  e=self.manifest['files'][original];p=PurePosixPath(e['relative'])
  require(not p.is_absolute() and '..' not in p.parts,'Invalid relative path')
  out=(self.root/p).resolve();require(out.is_relative_to(self.root),'Path escaped release');return out
 def verify(self,full=False):
  n=0
  for original,e in self.manifest['files'].items():
   if not (full or e['included_in_portable']):continue
   p=self.path(original);require(p.is_file() and p.stat().st_size==e['bytes'] and sha(p)==e['sha256'],'Missing or changed bound file: '+original);n+=1
  for name,e in self.manifest['helpers'].items():
   require(sha(self.root/name)==e['sha256'],'Changed reproduction helper: '+name)
  for label,c in self.manifest['campaigns'].items():
   plan=read(self.path(c['plan']));term=read(self.path(c['terminal']));audit=read(self.path(c['audit']))
   require(term['scientific_complete'] and term['all_native_calls_stopped'] and audit['valid'],'Original campaign incomplete')
   require(len(plan['sources'])==c['source_count'],'Changed original source count')
   for p,h in plan['sources'].items():require(self.manifest['scientific_sources'][p]==h,'Source history differs')
   for a,s,r in zip(plan['runs'],term['runs'],c['runs'],strict=True):
    require(a==s['assignment']==r['assignment'] and s['status']=='completed' and s['path']==r['raw'] and s['sha256']==r['sha256']==self.manifest['files'][r['raw']]['sha256'],'Assignment/journal binding differs')
   freeze=read(self.path(str(Path(c['original_directory'])/'freeze.json')))
   require(freeze['plan_sha256']==sha(self.path(c['plan'])),'Original freeze differs')
   if 'plan_sha256' in audit:require(audit['plan_sha256']==sha(self.path(c['plan'])) and audit['terminal_sha256']==sha(self.path(c['terminal'])),'Original audit identity differs')
  return dict(valid=True,release_id=self.manifest['release_id'],verified_files=n,scientific_source_files=len(self.manifest['scientific_sources']),all_original_journals_checked=full,manifest_sha256=sha(self.root/'manifest.json'),prior_seed_history_revalidated=False)
 def selected(self,campaign,job,require_raw=True):
  c=self.manifest['campaigns'][campaign];idx=c['default_service_job'] if job is None else job
  matches=[r for r in c['runs'] if r['assignment']['index']==idx];require(len(matches)==1,'Unknown job')
  run=matches[0];p=self.path(run['raw'])
  require(not require_raw or p.is_file(),'Replay requires the full journal archive for this job')
  raw=None
  if p.is_file():
   require(sha(p)==run['sha256'],'Changed existing journal');raw=read(p);require(raw['assignment']==run['assignment'],'Changed raw assignment')
  plan=read(self.path(c['plan']));block=plan['blocks'][run['assignment']['block']]
  return c,run,raw,block
 def modules(self):
  out={}
  for original in self.manifest['scientific_sources']:
   if not original.endswith('.py'):continue
   if '/src/abobft/' in original:
    p=PurePosixPath(original.split('/src/',1)[1]);pkg=p.name=='__init__.py';name='.'.join(p.parts[:-1] if pkg else (*p.parts[:-1],p.stem))
   else:
    name=Path(original).stem;pkg=False
    if name.startswith('test_'):continue
   require(name not in out,'Ambiguous first-party module: '+name)
   out[name]=dict(path=self.path(original),package=pkg,original=original)
  return out

class Finder(importlib.abc.MetaPathFinder):
 def __init__(self,entries):self.entries=entries
 def find_spec(self,fullname,path=None,target=None):
  e=self.entries.get(fullname)
  if e is None:
   if fullname=='abobft' or fullname.startswith('abobft.'):raise ModuleNotFoundError('Unbound scientific import: '+fullname)
   return None
  return importlib.util.spec_from_file_location(fullname,e['path'],submodule_search_locations=[str(e['path'].parent)] if e['package'] else None)

@contextmanager
def imports(bundle):
 require(sys.flags.isolated,'Run with python -I to exclude ambient project imports')
 index=bundle.modules();require(not set(index)&set(sys.modules),'Scientific modules imported before binding')
 finder=Finder(index);sys.meta_path.insert(0,finder);sys.dont_write_bytecode=True
 original_spec=importlib.util.spec_from_file_location
 dynamic_loads={}
 def mapped_spec(name,location=None,*args,**kwargs):
  if location is not None:
   location_path=str(Path(location).resolve())
   if location_path in bundle.manifest['scientific_sources']:
    dynamic_loads[name]=location_path;location=bundle.path(location_path)
  return original_spec(name,location,*args,**kwargs)
 importlib.util.spec_from_file_location=mapped_spec
 try:
  yield dynamic_loads
  copied={bundle.path(p).resolve():p for p in bundle.manifest['scientific_sources']}
  for name,module in sys.modules.items():
   file=getattr(module,'__file__',None)
   if not file:continue
   p=Path(file).resolve()
   if name in index or name.startswith('abobft') or p.is_relative_to(bundle.root/'files'):
    require(p in copied,'Unbound scientific module loaded: '+name)
 finally:
  importlib.util.spec_from_file_location=original_spec
  sys.meta_path.remove(finder)

def execute(bundle,campaign,job,action,native_output=None):
 checked=bundle.verify();c,run,raw,block=bundle.selected(campaign,job,require_raw=action=='replay');a=run['assignment']
 if action=='native':require(a.get('task','service')=='service','Native example is a complete service episode')
 public=read(bundle.path(block['public_path']));future=read(bundle.path(block['future_path']))[a['workload']]
 require(all(os.environ.get(k)=='1' for k in ('OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS')),'Set all three numerical thread counts to 1')
 with open('/tmp/abobft_native_timing.lock','a') as lock:
  fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
  with imports(bundle) as dynamic_loads:
   import service_extension as service
   import epoch_service
   # The frozen service hashes this path in configuration(); rebind only its
   # filesystem location after its manifest-mapped dynamic load, not its bytes.
   old_handover=str(epoch_service._HANDOVER_PATH.resolve())
   require(old_handover in bundle.manifest['scientific_sources'],'Unbound hard-coded handover source')
   epoch_service._HANDOVER_PATH=bundle.path(old_handover)
   import experiment_study as prior
   if campaign.startswith('cooperation'):
    import engine_adapter
    prior.controller_module=lambda:engine_adapter.controller
   else:
    import refined_study
    prior.controller_module=refined_study.controller_module
   if action=='replay':
    if a.get('task','service')=='snapshot':
     import snapshot_benchmark
     snapshot_benchmark.controller=engine_adapter.controller
     audit=snapshot_benchmark.audit_one(raw,read(bundle.path(block['snapshot_path'])))
    else:audit=prior.audit_episode(raw,public,future)
    output=dict(valid=bool(audit['valid']),action=action,campaign=campaign,job=a['index'],audit=audit,original_raw_sha256=run['sha256'],native_performance_remeasured=False)
   else:
    require(native_output is not None,'--native-output required; original outcomes never overwritten')
    callbacks=[]
    try:
     result=service.execute_episode(a,public,future,callbacks)
     save(native_output,result)
     # Audit is detached from the recorded selector clocks, after native timing.
     audit=prior.audit_episode(result,public,future)
     output=dict(valid=bool(audit['valid']),action=action,campaign=campaign,job=a['index'],audit=audit,raw_output=str(Path(native_output).resolve()),raw_sha256=sha(native_output),native_performance_remeasured=True,native_trajectory_may_differ=True)
    except BaseException:
     if not Path(native_output).exists():save(native_output,dict(incomplete=True,assignment=a,completed_callbacks=callbacks))
     raise
   copied={bundle.path(p).resolve():p for p in bundle.manifest['scientific_sources']}
   output['dynamic_file_loads']=dict(dynamic_loads)
   output['filesystem_path_rebindings']={'epoch_service._HANDOVER_PATH':old_handover}
   output['loaded_scientific_modules']={n:copied[Path(m.__file__).resolve()] for n,m in sys.modules.items() if getattr(m,'__file__',None) and Path(m.__file__).resolve() in copied}
 require(bundle.verify()==checked,'Release bytes changed during execution')
 output.update(manifest_sha256=checked['manifest_sha256'],original_absolute_paths_required=False,environment=dict(python=sys.version,platform=platform.platform(),dependencies=dependency_versions()),scope='Exact frozen scientific implementation in relocated bundle. Native demonstration is not a confirmatory comparison or a repeat of original physical timings.')
 return output

def main():
 p=argparse.ArgumentParser();p.add_argument('action',choices=('verify','replay','native'));p.add_argument('--bundle',type=Path,default=HERE);p.add_argument('--full',action='store_true');p.add_argument('--campaign',default='cooperation_validation');p.add_argument('--job',type=int);p.add_argument('--output',type=Path);p.add_argument('--native-output',type=Path);args=p.parse_args()
 b=Bundle(args.bundle);result=b.verify(args.full) if args.action=='verify' else execute(b,args.campaign,args.job,args.action,args.native_output)
 if args.output:save(args.output,result)
 print(json.dumps(result,indent=2,sort_keys=True,allow_nan=False))
if __name__=='__main__':main()
