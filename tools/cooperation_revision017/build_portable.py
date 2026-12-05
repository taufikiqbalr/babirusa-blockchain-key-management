"""Prepare exact source/data and bounded raw assets; no publication or experiments."""
from pathlib import Path
import hashlib, json, shutil, zipfile

ROOT=Path('/home/taufik/abobft_hierarchical')
HERE=Path(__file__).resolve().parent
REPO=Path('/home/taufik/babirusa_architecture_research')
OLD=REPO/'extensions/cooperation_isolation_20261201'
INTEGRATED=REPO/'extensions/integrated_lifecycle'
OUT=REPO/'extensions/cooperation_portable_revision017'
ASSETS=Path('/mnt/hdd/taufik_cooperation_release_revision017')
STUDIES={
 'cooperative_development002': ('/mnt/hdd/taufik_cooperative_architecture_20261201/development002','analysis002','cooperative_architecture_20261201/analysis_correction001'),
 'isolation_development001': ('/mnt/hdd/taufik_cooperation_isolation_20261201/development001','analysis001','cooperation_isolation_20261201/analysis'),
 'isolation_confirmation001': ('/mnt/hdd/taufik_cooperation_isolation_20261201/confirmation001','analysis001','cooperation_isolation_20261201/analysis')}
def read(p):return json.loads(Path(p).read_text())
def sha(p):
 with Path(p).open('rb') as f:return hashlib.file_digest(f,'sha256').hexdigest()
def save(p,v):Path(p).write_text(json.dumps(v,indent=2,sort_keys=True)+'\n')

def main():
 assert not OUT.exists() and not ASSETS.exists()
 OUT.mkdir(); ASSETS.mkdir(); (OUT/'EXPORT_INCOMPLETE.txt').write_text('Export in progress\n')
 files={}; sources={}; modules={}; studies={}
 def add(original, expected=None, include=True):
  p=Path(original);key=str(p);digest=sha(p)
  assert expected is None or digest==expected,(key,expected,digest)
  relative='files/'+str(p).lstrip('/')
  if key in files:
   assert files[key]['sha256']==digest
   include=include or files[key]['included_in_repository']
  files[key]=dict(relative=relative,bytes=p.stat().st_size,sha256=digest,included_in_repository=include)
  if include:
   dest=OUT/relative;dest.parent.mkdir(parents=True,exist_ok=True)
   if not dest.exists():shutil.copyfile(p,dest)
  return key
 for e in read(OLD/'MANIFEST.json')['files']:
  if e.get('original_path'):add(e['original_path'],e['sha256'])
 for e in read(OLD/'SOURCE_INDEX.json')['files']:
  key=add(e['original_path'],e['sha256']);sources[key]=e['sha256']
 im=read(INTEGRATED/'manifest.json')
 for name,e in im['modules'].items():
  key=add(e['original']);sources[key]=files[key]['sha256'];modules[name]=e
 # The unchanged import adapter expects the integrated dependency map. New
 # modules are explicit; dynamic source imports retain their original bytes.
 for name in ('cooperative_context','cooperative_family_search','balanced_moves','pressure_controller'):
  key=add(ROOT/'revisions/cooperative_architecture_20261201/engine'/f'{name}.py')
  sources[key]=files[key]['sha256'];modules[name]=dict(original=key,package=False)
 key=add(ROOT/'revisions/cooperation_isolation_20261201/experiments/improvement_study.py')
 modules['portable_cooperation_study']=dict(original=key,package=False)
 key=add(ROOT/'revisions/cooperative_architecture_20261201/experiments/improvement_study.py')
 modules['portable_first_study']=dict(original=key,package=False)
 for e in read(OLD/'RAW_DATA_INDEX.json')['files']:
  # Small status files make all design assignments inspectable without assets.
  add(e['original_path'],e['sha256'],include=e['category'] in ('status','attempts','warmup') and e['size_bytes']<1000000)
 for study,(directory,analysis,source) in STUDIES.items():
  p=Path(directory);plan=read(p/'plan.json');focal=plan['analysis']['focal']
  chosen=next(a for a in plan['runs'] if a['block']==0 and a['method']==focal)
  status=read(p/'status'/f"{chosen['index']:04d}.json")
  add(p/status['path'],status['sha256'])
  for e in plan['blocks'][0]['inputs']['nominal'].values():add(p/e['path'],e['sha256'])
  studies[study]=dict(original_directory=str(p),analysis=analysis,
   analyzer=str(ROOT/'revisions'/source/'analyze_campaign.py'),example_run=chosen['index'],
   runner='portable_first_study' if study.startswith('cooperative_') else 'portable_cooperation_study',
   cases=len(plan['blocks']),runs=len(plan['runs']))
 # All needed source was frozen; do not alter these files for relocation.
 for e in studies.values():
  plan=read(Path(e['original_directory'])/'plan.json')
  for path,digest in plan['sources'].items():assert files[path]['sha256']==digest
 for src,dest in [('release_runner.py','integrated_import_adapter.py'),('assets.py','assets.py'),('requirements.txt','requirements.txt')]:
  shutil.copyfile(INTEGRATED/src,OUT/dest)
 for name in ('portable.py','README.md','.gitignore'):
  shutil.copyfile(HERE/name,OUT/name)
 with (OUT/'.gitignore').open('a') as stream:
  for original,e in sorted(files.items()):
   if e['included_in_repository'] and '/mnt/hdd/' in original and any('/'+part+'/' in original for part in ('runs','inputs','attempts','warmup')):
    stream.write('!'+e['relative']+'\n')
 # Archive only omitted data. Existing originals are streamed; no duplicate
 # multi-gigabyte full tree is made. Each ZIP can be restored independently.
 maximum=49*1024*1024;chunk=8*1024*1024;archives=[];index_files={};archive=None;ap=None;member=0
 def close():
  nonlocal archive
  if archive:
   archive.close();assert ap.stat().st_size<=maximum
   archives.append(dict(filename=ap.name,bytes=ap.stat().st_size,sha256=sha(ap)));archive=None
 for original,e in sorted(files.items()):
  if e['included_in_repository']:continue
  fragments=[];offset=0;whole=hashlib.sha256()
  with Path(original).open('rb') as stream:
   while True:
    data=stream.read(chunk)
    if not data and offset:break
    if archive is not None and archive.fp.tell()+len(data)>maximum-1024*1024:close()
    if archive is None:
     ap=ASSETS/f'cooperation_{len(archives):04d}.zip';archive=zipfile.ZipFile(ap,'x',allowZip64=True)
    name=f'fragments/{member:09d}.bin';member+=1
    info=zipfile.ZipInfo(name,date_time=(1980,1,1,0,0,0));info.external_attr=0o100644<<16
    archive.writestr(info,data,compress_type=zipfile.ZIP_STORED if original.endswith('.gz') else zipfile.ZIP_DEFLATED,compresslevel=6)
    fragments.append(dict(asset=ap.name,member=name,offset=offset,bytes=len(data),sha256=hashlib.sha256(data).hexdigest()))
    whole.update(data);offset+=len(data)
    if not data:break
  assert offset==e['bytes'] and whole.hexdigest()==e['sha256']
  index_files[e['relative']]=dict(bytes=e['bytes'],sha256=e['sha256'],fragments=fragments)
 close()
 index=dict(schema='integrated-lifecycle/release-assets/v1',source_mode='complete-cooperation-companion-data',
  maximum_asset_bytes=maximum,fragment_bytes=chunk,assets=archives,files=index_files,
  archive_bytes=sum(a['bytes'] for a in archives),public_upload_performed=False)
 save(ASSETS/'release_assets.json',index)
 (ASSETS/'release_assets.sha256').write_text(sha(ASSETS/'release_assets.json')+'  release_assets.json\n')
 for name in ('release_assets.json','release_assets.sha256'):shutil.copyfile(ASSETS/name,OUT/name)
 helpers={p.name:dict(bytes=p.stat().st_size,sha256=sha(p)) for p in OUT.iterdir() if p.is_file() and p.name!='EXPORT_INCOMPLETE.txt'}
 manifest=dict(schema='cooperation/portable-release/v1',files=files,scientific_sources=sources,modules=modules,studies=studies,
  helpers=helpers,archived_raw_files=len(index_files),archived_raw_bytes=sum(e['bytes'] for e in index_files.values()),
  method_retained='Revision012 original Babirusa; branch cooperation remains experimental',public_upload_performed=False)
 save(OUT/'manifest.json',manifest);(OUT/'manifest.sha256').write_text(sha(OUT/'manifest.json')+'  manifest.json\n')
 (OUT/'EXPORT_INCOMPLETE.txt').unlink()
 save(ASSETS/'LOCAL_RELEASE_RECEIPT.json',dict(valid=True,repository_directory=str(OUT),assets_directory=str(ASSETS),
  manifest_sha256=sha(OUT/'manifest.json'),asset_index_sha256=sha(ASSETS/'release_assets.json'),
  assets=len(archives),archived_files=len(index_files),archived_bytes=index['archive_bytes'],public_upload_performed=False))
 print(json.dumps(dict(valid=True,files=len(files),assets=len(archives),repository=str(OUT))))

if __name__=='__main__':main()
