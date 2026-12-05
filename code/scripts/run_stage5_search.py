#!/usr/bin/env python3
"""Freeze and execute Stage 5's development search comparison once."""
from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path

from abobft.common import canonical
from abobft.stage5.benchmarks import PUBLIC_SEEDS, study_plan, run_study


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output",type=Path)
    parser.add_argument("--plan-only",type=Path)
    parser.add_argument("--seeds",type=int,default=len(PUBLIC_SEEDS))
    parser.add_argument("--profile",action="append")
    parser.add_argument("--method",action="append")
    parser.add_argument("--load-plan",type=Path)
    args=parser.parse_args()
    if not 1<=args.seeds<=len(PUBLIC_SEEDS):
        parser.error("--seeds must be in 1..12")
    if args.load_plan:
        plan=json.loads(args.load_plan.read_text())
    else:
        kwargs=dict(seeds=PUBLIC_SEEDS[:args.seeds],profiles=args.profile)
        if args.method:
            kwargs["methods"]=args.method
        plan=study_plan(**kwargs)
    if args.plan_only:
        with args.plan_only.open("xb") as stream:
            stream.write(canonical(plan)+b"\n")
        print(json.dumps(dict(plan=str(args.plan_only),invocations=plan["invocation_count"])))
        return
    if args.output is None:
        parser.error("--output or --plan-only is required")
    root=Path(__file__).resolve().parents[1]
    paths=sorted((root/"src"/"abobft").rglob("*.py"))+[Path(__file__).resolve()]
    manifest={str(path.relative_to(root)):hashlib.sha256(path.read_bytes()).hexdigest() for path in paths}
    progress=lambda done,total,case,budget: print(json.dumps(dict(done=done,total=total,case=case,budget=budget)),flush=True)
    receipt=run_study(args.output,plan,source_manifest=manifest,progress=progress)
    after={str(path.relative_to(root)):hashlib.sha256(path.read_bytes()).hexdigest() for path in paths}
    if after!=manifest:
        (args.output/"source_changed.json").write_bytes(canonical(dict(before=manifest,after=after))+b"\n")
        raise SystemExit("source changed during search study; retain as development only")
    print(json.dumps(receipt,sort_keys=True))


if __name__=="__main__":
    main()
