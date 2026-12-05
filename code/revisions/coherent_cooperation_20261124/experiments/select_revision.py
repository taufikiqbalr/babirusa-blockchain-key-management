"""Record audited development; validate the candidate fixed before any outcomes."""
import argparse
import csv
import json
import math
from pathlib import Path
from statistics import mean
import paired_study as study

CANDIDATE='coherent_sequential'
REFERENCE='coherent_stable'


def characterize(means):
    """Descriptive development contrasts do not select or tune the candidate."""
    rows=[]
    for comparator in means:
        if comparator==CANDIDATE:continue
        search=means[CANDIDATE]['search']-means[comparator]['search']
        service=100*(means[comparator]['service']-means[CANDIDATE]['service'])/means[comparator]['service']
        rows.append(dict(comparator=comparator,search_advantage_pp=search,service_advantage_pct=service,
            search_effect_target_met=search>=.5,service_effect_target_met=service>=1.))
    return rows


def select(campaign,output):
    campaign,output=Path(campaign).resolve(),Path(output).resolve()
    plan=study.guard(campaign)
    study.require(plan['stage']=='development','Development progression only')
    receipt,audit,terminal=(study.read(campaign/name) for name in ('metrics_receipt.json','audit.json','terminal.json'))
    study.require(receipt['valid'] and audit['valid'] and terminal['scientific_complete'] and
        receipt['sha256']==study.sha(campaign/'metrics.csv') and
        receipt['audit_sha256']==study.sha(campaign/'audit.json') and
        audit['plan_sha256']==study.sha(campaign/'plan.json') and
        audit['terminal_sha256']==study.sha(campaign/'terminal.json'),'Complete immutable audited development required')
    with (campaign/'metrics.csv').open() as handle:metrics=list(csv.DictReader(handle))
    means={}
    expected={str(b['index']) for b in plan['blocks']}
    for method in plan['methods']:
        search=[r for r in metrics if r['method']==method and r['task']=='snapshot' and r['allowance']=='processor_time']
        service=[r for r in metrics if r['method']==method and r['task']=='service']
        study.require(len(search)==len(service)==len(expected) and {r['block'] for r in search}==expected and
            {r['block'] for r in service}==expected,'Incomplete development metrics')
        means[method]=dict(search=mean(float(r['within_budget_reduction_pct']) for r in search),
                           service=mean(float(r['global_mean_ms']) for r in service))
        study.require(all(math.isfinite(v) for v in means[method].values()) and means[method]['service']>0,'Invalid means')
    evidence={str((campaign/name).resolve()):study.sha(campaign/name) for name in study.DEVELOPMENT_EVIDENCE}
    result=dict(schema='coherent-cooperation/development-selection/v1',stage='development',
        selected_method=CANDIDATE,reference_method=REFERENCE,prospectively_fixed_candidate=True,
        performance_based_selection=False,promoted=False,means=means,comparisons=characterize(means),evidence=evidence,
        rule='Sequential coherent cooperation fixed before development. Complete scientifically valid development is required, but effect sign and targets do not gate validation. No outcome-directed tuning.',
        interpretation='Progression records experimental readiness, not acceptance as a better production optimizer. Final adoption remains evidence-dependent.',
        inferential_claim=False,conditional_validation='48 fresh validation cases and 12 descriptive high-load long-duration cases irrespective of development effect direction.')
    study.save(output,result)
    print(json.dumps(result,indent=2))


if __name__=='__main__':
    parser=argparse.ArgumentParser();parser.add_argument('--campaign',type=Path,required=True);parser.add_argument('--output',type=Path,required=True)
    args=parser.parse_args();select(args.campaign,args.output)
