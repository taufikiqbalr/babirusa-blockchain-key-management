"""Record completed portable-release checks without changing scientific evidence."""
from pathlib import Path
import hashlib,json,shutil
REPO=Path('/home/taufik/babirusa_architecture_research')
EXT=REPO/'extensions/cooperation_portable_revision017'
TEST=Path('/mnt/hdd/cooperation_portability_revision017')
WORK=TEST/'work'
DEST=REPO/'provenance/cooperation_revision017'
def sha(p):
 with Path(p).open('rb') as f:return hashlib.file_digest(f,'sha256').hexdigest()
def read(p):return json.loads(Path(p).read_text())
def main():
 names=('verify','smoke','replay_confirmation','replay_development_one','replay_development_two',
  'restore_run_zero','replay_restored_run_zero','all_asset_integrity','statistics_development_one',
  'statistics_development_two','statistics_confirmation','restore_all','verify_full','full_confirmation_extraction')
 receipts={name:read(WORK/(name+'.json')) for name in names}
 assert all(r['valid'] for r in receipts.values())
 expected=TEST/'files/mnt/hdd/taufik_cooperation_isolation_20261201/confirmation001/analysis001'
 actual=WORK/'full_confirmation_extraction'
 tables={p.name:dict(actual_sha256=sha(p),expected_sha256=sha(expected/p.name)) for p in sorted(actual.glob('*.csv'))}
 assert len(tables)==6 and all(e['actual_sha256']==e['expected_sha256'] for e in tables.values())
 assert receipts['verify_full']['files_checked']==4213
 assert sum(receipts[n]['comparison_rows'] for n in names if n.startswith('statistics_'))==52
 assert sum(receipts[n]['summary_rows'] for n in names if n.startswith('statistics_'))==493
 out=DEST/'checks';out.mkdir(parents=True,exist_ok=True)
 for name in names:shutil.copyfile(WORK/(name+'.json'),out/(name+'.json'))
 result=dict(valid=True,source_manifest_sha256=sha(EXT/'manifest.json'),asset_index_sha256=sha(EXT/'release_assets.json'),
  relocation_root=str(TEST),original_source_and_campaign_access_denied=True,
  repository_bound_files=4213,all_bulk_data_restored_and_verified=True,
  cohort_statistical_reproductions=3,summary_rows_reproduced=493,comparison_rows_reproduced=52,
  selected_full_service_replays=4,selected_controller_audits=16,
  raw_confirmation_runs_reextracted=432,raw_confirmation_csv_files_byte_identical=tables,
  signed_smoke_records=9,signed_smoke_tier_applications=27,
  raw_assets=126,raw_asset_bytes=5916830590,
  native_performance_remeasured=False,public_upload_performed=False,
  checks={n:dict(path='checks/'+n+'.json',sha256=sha(out/(n+'.json'))) for n in names},
  verification_script_sha256=sha(__file__))
 (DEST/'PORTABILITY_VERIFICATION.json').write_text(json.dumps(result,indent=2,sort_keys=True)+'\n')
 shutil.copyfile('/mnt/hdd/taufik_cooperation_release_revision017/LOCAL_RELEASE_RECEIPT.json',DEST/'LOCAL_RELEASE_INDEX.json')
 (DEST/'VERIFICATION.md').write_text('''# Portable release verification

The cooperation package was copied to an alternate directory. The checks denied
access to the original source and campaign folders and used a separate Python
environment with the pinned scientific packages.

- All 4,213 bound source/data/artifact files passed integrity checks after full
  companion-data restoration.
- All three case-table analyses reproduced 493 summary rows and 52 contrasts.
- Four selected full service replays, including an asset-restored PSO run,
  passed all 16 controller audits and complete saved-clock outcome comparisons.
- The signed-lifecycle correctness example applied nine records at all three
  tiers through four administrative architecture changes.
- Extracting all 432 confirmation journals reproduced all six CSV outputs
  byte for byte, including individual revocation observations.
- All 126 raw assets passed their declared hashes. The complete asset set is
  5,916,830,590 bytes; no file exceeds the declared 49 MiB asset limit.

These are reproduction and correctness checks, not new performance measurements.
Saved clocks cannot reproduce physical CPU timing on another host. The complete
receipts and source identities are in `PORTABILITY_VERIFICATION.json` and `checks/`.
The original scientific files, earlier partial export, native journals and
statistical definitions were not changed. No remote publication was performed.
''')
 print(json.dumps({k:result[k] for k in ('valid','cohort_statistical_reproductions','raw_confirmation_runs_reextracted','selected_full_service_replays')}))
if __name__=='__main__':main()
