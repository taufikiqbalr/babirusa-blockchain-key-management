"""Actual-engine/controller smoke on dedicated non-study inputs; no inference."""
from pathlib import Path
import argparse
import json
import paired_study as study


def smoke(output):
    output=Path(output).resolve()
    study.require(not output.exists(),'Preserve prior smoke receipt')
    public,futures=study.service.make_inputs(study.SMOKE_SEEDS['public_seed'],'hotspot',8,2.,48000.)
    future=futures['ordinary']
    fixture=study.make_fixture(public,future)
    receipts=[]
    for method in ('coherent_stable','coherent_simultaneous','coherent_sequential','coherent_local_control'):
        assignment=dict(index=0,block=0,case=0,task='snapshot',method=method,arm=method,
            variant='transition',workload='ordinary',allowance='evaluation',budget=256,
            cpu_limit_ms=None,seed=study.SMOKE_SEEDS['snapshot_seed'])
        raw=study.snapshot.invoke(fixture,assignment)
        receipts.append(dict(method=method,task='snapshot',audit=study.snapshot.audit_one(raw,fixture)))
    assignment=dict(index=0,block=0,case=0,task='service',method='coherent_sequential',arm='coherent_sequential',
        variant='transition',workload='ordinary',allowance='processor_time',budget=1000000,
        cpu_limit_ms=80.,seed=study.SMOKE_SEEDS['service_seed'])
    callbacks=[]
    raw=study.service.execute_episode(assignment,public,future,callbacks)
    receipts.append(dict(method='coherent_sequential',task='service',
        audit=study.prior.audit_episode(raw,public,future)))
    public,futures=study.extended_workload.make_inputs(study.SMOKE_SEEDS['long_public_seed'],'mobile',8,4.,120000.)
    assignment=dict(assignment,seed=study.SMOKE_SEEDS['long_service_seed'])
    raw=study.service.execute_episode(assignment,public,futures['ordinary'],[])
    receipts.append(dict(method='coherent_sequential',task='long_service',audit=study.prior.audit_episode(raw,public,futures['ordinary'])))
    result=dict(valid=all(row['audit']['valid'] for row in receipts),
        purpose='Actual scientific dependency and audit compatibility smoke only; outcomes not used for selection',
        reserved_seeds=sorted({*study.SMOKE_SEEDS.values(),
            study.SMOKE_SEEDS['public_seed']+study.stress_scenarios.FUTURE_SEED_OFFSET,
            study.SMOKE_SEEDS['long_public_seed']+study.stress_scenarios.FUTURE_SEED_OFFSET,
            *(study.SMOKE_SEEDS['long_service_seed']+i for i in range(4)),
            *(study.SMOKE_SEEDS['long_service_seed']*10+i for i in range(4)),
            *(study.SMOKE_SEEDS['service_seed']+i for i in range(4)),
            *(study.SMOKE_SEEDS['service_seed']*10+i for i in range(4))}),
        receipts=receipts,sources=study.sources())
    study.require(result['valid'],'Smoke audit failed')
    study.save(output,result)
    print(json.dumps(dict(valid=True,checks=len(receipts),output=str(output)),indent=2))


if __name__=='__main__':
    parser=argparse.ArgumentParser();parser.add_argument('--output',type=Path,required=True)
    smoke(parser.parse_args().output)
