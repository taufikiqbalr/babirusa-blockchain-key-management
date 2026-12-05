"""Copy final reviewed Revision017 documents into the local repository only."""
from pathlib import Path
import argparse,hashlib,json,shutil
ROOT=Path('/home/taufik/abobft_hierarchical/manuscript/discover_ai_20261201_revision017')
REPO=Path('/home/taufik/babirusa_architecture_research')
def sha(p):
 with Path(p).open('rb') as f:return hashlib.file_digest(f,'sha256').hexdigest()
def main():
 p=argparse.ArgumentParser(description=__doc__);p.add_argument('--final-reviewed',action='store_true');a=p.parse_args()
 assert a.final_reviewed,'Run only after the manuscript owner confirms final review'
 out=REPO/'docs/paper/revision017';assert not out.exists(),'Preserve an existing publication export'
 names=['Manuscript_Revision017.docx','Manuscript_Revision017.pdf',
  'Supplementary_Information_Revision017.docx','Supplementary_Information_Revision017.pdf',
  'Cover_Letter_Draft.docx','Cover_Letter_Draft.pdf','Cover_Letter_Draft.md','README.md']
 assert all((ROOT/n).is_file() and (ROOT/n).stat().st_size>0 for n in names)
 assert sha(ROOT/'Manuscript_Revision017.docx')=='3c19656b993ccb8558dbd2e0c6aead317aa50f725d971fa1d8ab3863dcc05f18'
 assert sha(ROOT/'Supplementary_Information_Revision017.docx')=='90e0bb4f6a064bdb9c8874e1392aab79bcc724aa9f54b3afd3401277a5235ce0'
 sources=[ROOT/n for n in names]
 for folder in ('figures','data','source'):
  sources.extend(p for p in (ROOT/folder).rglob('*') if p.is_file())
 sources.extend(p for p in (ROOT/'build').iterdir() if p.is_file() and p.suffix in ('.py','.txt','.md','.json'))
 sources.extend(p for p in (ROOT/'review').iterdir() if p.is_file() and p.suffix in ('.json','.md'))
 records=[]
 for src in sorted(sources):
  relative=src.relative_to(ROOT);dest=out/relative;dest.parent.mkdir(parents=True,exist_ok=True)
  shutil.copyfile(src,dest);assert sha(src)==sha(dest)
  records.append(dict(path=str(relative),original_path=str(src),bytes=src.stat().st_size,sha256=sha(dest)))
 record=dict(valid=True,revision='017',files=records,scientific_source_changed=False,
  public_upload_performed=False,copy_script_sha256=sha(__file__))
 (out/'MANIFEST.json').write_text(json.dumps(record,indent=2,sort_keys=True)+'\n')
 (out/'MANIFEST.sha256').write_text(sha(out/'MANIFEST.json')+'  MANIFEST.json\n')
 p=REPO/'README.md';text=p.read_text();marker='## Latest cooperation code and data\n'
 new='''## Current manuscript: Revision017

The [manuscript (DOCX)](docs/paper/revision017/Manuscript_Revision017.docx), [manuscript (PDF)](docs/paper/revision017/Manuscript_Revision017.pdf), [Supplementary Information (DOCX)](docs/paper/revision017/Supplementary_Information_Revision017.docx), [Supplementary Information (PDF)](docs/paper/revision017/Supplementary_Information_Revision017.pdf), and [draft cover letter](docs/paper/revision017/Cover_Letter_Draft.docx) incorporate the independent cooperation comparison and revised journal prose. The [new figures and supporting publication material](docs/paper/revision017/README.md) are included. The principal method remains the original Babirusa formulation; the branch-cooperation revision is reported as a separate experiment with unresolved advantages after multiplicity correction.

'''
 assert marker in text and '## Current manuscript: Revision017' not in text
 text=text.replace(marker,new+marker)
 text=text.replace('The current [manuscript (DOCX)](extensions/integrated_lifecycle/','The preserved Revision016 [manuscript (DOCX)](extensions/integrated_lifecycle/')
 text=text.replace('current Revision016 documents are linked above and contained in the integrated extension','current Revision017 documents are linked above; Revision016 remains in the integrated extension')
 text=text.replace('| `extensions/integrated_lifecycle/` | Current Revision016 manuscript,','| `extensions/integrated_lifecycle/` | Preserved Revision016 manuscript,')
 p.write_text(text)
 print(json.dumps(dict(valid=True,destination=str(out),files=len(records),public_upload_performed=False)))
if __name__=='__main__':main()
