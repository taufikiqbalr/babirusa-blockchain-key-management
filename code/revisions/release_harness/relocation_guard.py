#!/usr/bin/env python3
"""Exercise a relocated runner while denying reads of the original project trees."""
import argparse, os, runpy, sys
from pathlib import Path
DENIED=(Path('/home/taufik/abobft_hierarchical'),Path('/mnt/hdd'),Path('/home/taufik/li_babirusa_bft'))
p=argparse.ArgumentParser();p.add_argument('--runner',type=Path,required=True);p.add_argument('arguments',nargs=argparse.REMAINDER);a=p.parse_args()
runner=a.runner.resolve()
if any(runner.is_relative_to(x) for x in DENIED):raise ValueError('Copy the portable release outside original project trees first')
def audit(event,args):
 if event=='open' and args and isinstance(args[0],(str,bytes,os.PathLike)):
  path=Path(os.fsdecode(args[0])).absolute()
  if any(path.is_relative_to(x) for x in DENIED):raise RuntimeError('Original workspace access rejected: '+str(path))
sys.addaudithook(audit)
sys.argv=[str(runner),*a.arguments]
runpy.run_path(str(runner),run_name='__main__')
