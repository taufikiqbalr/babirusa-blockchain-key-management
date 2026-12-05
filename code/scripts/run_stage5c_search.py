#!/usr/bin/env python3
"""Freeze the new search composition and run all predeclared comparison arms."""
from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path
import sys

from abobft.common import canonical
from abobft.stage5c.search_study import PUBLIC_SEEDS, study_plan, validate_plan, run_study


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path)
    parser.add_argument("--plan-only", type=Path)
    parser.add_argument("--load-plan", type=Path)
    parser.add_argument("--seeds", type=int, default=len(PUBLIC_SEEDS))
    parser.add_argument("--profile", action="append")
    parser.add_argument("--method", action="append")
    args = parser.parse_args()
    if not 1 <= args.seeds <= len(PUBLIC_SEEDS):
        parser.error("--seeds must be in 1..12")
    if args.load_plan:
        plan = json.loads(args.load_plan.read_text())
        validate_plan(plan)
    else:
        kwargs = dict(seeds=PUBLIC_SEEDS[:args.seeds], profiles=args.profile)
        if args.method:
            kwargs["methods"] = args.method
        plan = study_plan(**kwargs)
    if args.plan_only:
        args.plan_only.parent.mkdir(parents=True, exist_ok=True)
        with args.plan_only.open("xb") as stream:
            stream.write(canonical(plan)+b"\n")
        print(json.dumps(dict(plan=str(args.plan_only), invocations=plan["invocation_count"])), flush=True)
        return
    if args.output is None:
        parser.error("--output or --plan-only is required")
    root = Path(__file__).resolve().parents[1]
    relative = ("src/abobft/__init__.py", "src/abobft/common.py", "src/abobft/stage4/__init__.py",
        "src/abobft/stage4/selection.py", "src/abobft/stage5/__init__.py", "src/abobft/stage5/search.py",
        "src/abobft/stage5/benchmarks.py", "src/abobft/stage5c/__init__.py", "src/abobft/stage5c/search.py",
        "src/abobft/stage5c/search_study.py", "scripts/run_stage5c_search.py",
        "tests/test_stage5c_search.py", "tests/test_stage5c_search_study.py")
    paths = [root/name for name in relative]
    manifest = {str(p.relative_to(root)):hashlib.sha256(p.read_bytes()).hexdigest() for p in paths}
    args.output.mkdir(parents=True, exist_ok=False)
    for path in paths:
        target = args.output/"source"/path.relative_to(root)
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(path.read_bytes())
    contract = dict(scope="actual search-study Python import closure plus executable tests; stdlib and cryptography environment versions recorded",
        python=sys.version, cryptography=__import__("cryptography").__version__,
        paths=manifest, frozen_before_first_objective=True,
        excludes="unimported concurrent Stage 5c forecast, controller, service and documentation development",
        import_instrumentation="frozen Stage 5 AST guard compiled once at import; its own measured import CPU is retained in old-arm metadata, outside invocation timing")
    (args.output/"source_contract.json").write_bytes(canonical(contract)+b"\n")
    progress = lambda done,total,case,budget: print(json.dumps(dict(done=done,total=total,
        case=case,budget=budget)), flush=True)
    try:
        receipt = run_study(args.output/"run", plan, source_manifest=manifest, progress=progress)
        after = {str(p.relative_to(root)):hashlib.sha256(p.read_bytes()).hexdigest() for p in paths}
        if after != manifest:
            (args.output/"source_changed.json").write_bytes(canonical(dict(before=manifest,after=after))+b"\n")
            raise RuntimeError("imported search-study source changed during execution")
    except BaseException as exc:
        (args.output/"failure.json").write_bytes(canonical(dict(completed=False,
            error=type(exc).__name__,message=str(exc),all_partial_evidence_retained=True))+b"\n")
        raise
    print(json.dumps(receipt, sort_keys=True), flush=True)


if __name__ == "__main__":
    main()
