#!/usr/bin/env python3
"""Final relocated proof for the historical bundle, after native campaigns stop."""
import hashlib,json,os,shutil,subprocess,sys
from pathlib import Path
HERE=Path(__file__).resolve().parent
def sha(p):
 with Path(p).open('rb') as f:return hashlib.file_digest(f,'sha256').hexdigest()
def main():
 bundle=Path('/tmp/babirusa_scientific_release_20261128')
 output=Path('/tmp/babirusa_historical_final_20261128');output.mkdir(parents=True,exist_ok=False)
 env=dict(os.environ,OMP_NUM_THREADS='1',OPENBLAS_NUM_THREADS='1',MKL_NUM_THREADS='1',PYTHONPATH='/nonexistent')
 requests=[('validation_service','replay','cooperation_validation',None),('reconfiguration_service','replay','reconfiguration_validation',None),('development_service','replay','cooperation_development',None),('higher_load_service','replay','cooperation_stress',None),('validation_snapshot','replay','cooperation_validation',15),('development_snapshot','replay','cooperation_development',14),('native_without_archived_raw','native','cooperation_validation',45)]
 records=[]
 for name,action,campaign,job in requests:
  receipt=output/(name+'.json')
  command=[sys.executable,'-I',str(bundle/'relocation_guard.py'),'--runner',str(bundle/'release_runner.py'),action,'--campaign',campaign,'--output',str(receipt)]
  if job is not None:command+=['--job',str(job)]
  if action=='native':command+=['--native-output',str(output/(name+'.json.gz'))]
  with (output/(name+'.stdout.log')).open('x') as log:
   result=subprocess.run(command,env=env,cwd='/tmp',stdout=log,stderr=subprocess.STDOUT)
  record=dict(name=name,command=command,returncode=result.returncode,receipt=str(receipt),receipt_sha256=sha(receipt) if receipt.exists() else None)
  records.append(record)
  with (output/'attempts.jsonl').open('a') as f:f.write(json.dumps(record)+'\n')
  if result.returncode or not json.loads(receipt.read_text())['valid']:raise RuntimeError('Portability check failed: '+name)
  print(json.dumps(dict(check=name,valid=True)),flush=True)
 with (output/'SUITE_RECEIPT.json').open('x') as f:json.dump(dict(valid=True,manifest_sha256=sha(bundle/'manifest.json'),original_project_and_mnt_reads_denied=True,tests=records,scope='Seven engineering portability checks; no inferential native performance measurement'),f,indent=2)
 shutil.copytree(output,HERE/'verification001/historical_final')
if __name__=='__main__':main()
