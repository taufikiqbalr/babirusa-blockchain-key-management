#!/usr/bin/env python3
"""Freeze and run fresh matched-parent development microtrials once."""
from __future__ import annotations

import argparse
import hashlib
import importlib
import json
from pathlib import Path

from abobft.common import canonical
from abobft.stage5b.operator_attribution import (
    NATIVE_OBJECTIVE, PUBLIC_SEEDS, attribution_plan, run_attribution_study)


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output",type=Path)
    parser.add_argument("--plan-only",type=Path)
    parser.add_argument("--load-plan",type=Path)
    parser.add_argument("--seeds",type=int,default=len(PUBLIC_SEEDS))
    parser.add_argument("--profile",action="append")
    parser.add_argument("--objective",help="Explicit calibrated callable as module:function")
    parser.add_argument("--objective-label",default=NATIVE_OBJECTIVE)
    args=parser.parse_args()
    if not 1<=args.seeds<=len(PUBLIC_SEEDS):
        parser.error("--seeds must be in 1..12")
    if args.objective and args.objective_label==NATIVE_OBJECTIVE:
        parser.error("a supplied objective requires its own explicit --objective-label")
    if args.load_plan:
        plan=json.loads(args.load_plan.read_text())
    else:
        kwargs=dict(seeds=PUBLIC_SEEDS[:args.seeds],objective_label=args.objective_label)
        if args.profile:
            kwargs["profiles"]=args.profile
        plan=attribution_plan(**kwargs)
    if args.plan_only:
        args.plan_only.parent.mkdir(parents=True,exist_ok=True)
        with args.plan_only.open("xb") as stream:
            stream.write(canonical(plan)+b"\n")
        print(json.dumps(dict(plan=str(args.plan_only),invocations=plan["invocation_count"],
            objective_label=plan["objective_label"])),flush=True)
        return
    if args.output is None:
        parser.error("--output or --plan-only is required")
    objective=None
    if args.objective:
        module,separator,function=args.objective.partition(":")
        if not separator or not module or not function:
            parser.error("--objective must be module:function")
        objective=getattr(importlib.import_module(module),function)
    root=Path(__file__).resolve().parents[1]
    # Pin the actual imported source contract only. Other agents may extend a
    # different Stage 5b runtime while this isolated microstudy is executing.
    relative=("src/abobft/__init__.py","src/abobft/common.py",
        "src/abobft/stage4/__init__.py","src/abobft/stage4/selection.py",
        "src/abobft/stage5/__init__.py","src/abobft/stage5/benchmarks.py",
        "src/abobft/stage5b/operator_attribution.py",
        "scripts/run_stage5b_attribution.py","tests/test_stage5b_attribution.py")
    paths=[root/name for name in relative]
    namespace_init=root/"src/abobft/stage5b/__init__.py"
    namespace_present=namespace_init.exists()
    if namespace_present:
        paths.append(namespace_init)
    manifest={str(path.relative_to(root)):hashlib.sha256(path.read_bytes()).hexdigest() for path in paths}
    # Preserve executable evidence before the first objective, including tests.
    args.output.mkdir(parents=True,exist_ok=False)
    snapshot=args.output/"source"
    for path in paths:
        destination=snapshot/path.relative_to(root)
        destination.parent.mkdir(parents=True,exist_ok=True)
        destination.write_bytes(path.read_bytes())
    contract=dict(scope="actual operator-microstudy import closure plus executable tests",
        namespace_init_present_at_import=namespace_present,
        python=__import__("sys").version,
        cryptography=__import__("cryptography").__version__,
        frozen_before_objective=True)
    (args.output/"source_contract.json").write_bytes(canonical(contract)+b"\n")
    # The run function owns a new child directory and retains partial failures;
    # its receipt inventories this invocation's source snapshot separately.
    run_output=args.output/"run"
    progress=lambda done,total,case,regime:print(json.dumps(dict(done=done,total=total,
        case=case,regime=regime)),flush=True)
    receipt=run_attribution_study(run_output,plan,objective=objective,
        objective_label=args.objective_label,source_manifest=manifest,progress=progress)
    after={str(path.relative_to(root)):hashlib.sha256(path.read_bytes()).hexdigest() for path in paths}
    if after!=manifest or namespace_init.exists()!=namespace_present:
        (args.output/"source_changed.json").write_bytes(canonical(dict(before=manifest,after=after))+b"\n")
        raise SystemExit("source changed during attribution; retain the evidence as development only")
    print(json.dumps(receipt,sort_keys=True),flush=True)


if __name__=="__main__":
    main()
