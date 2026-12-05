"""Counterbalanced exact-candidate engineering benchmark, not service evidence."""
from pathlib import Path
import json
import random
import statistics
from time import process_time_ns, perf_counter_ns

from abobft.stage6ad import model
from abobft.stage6ak import adapter
import profile_original
import transition_objective as original
import refined_objective as refined

OUT=Path(__file__).resolve().parent/'engineering_benchmark.json'


def run():
    if OUT.exists():raise RuntimeError('Preserve existing engineering benchmark')
    fixtures=profile_original.fixtures()
    schedules=[]
    rng=random.Random(2026112221)
    for index,fixture in enumerate(fixtures):
        for count in (4,16,64):
            for replicate in range(8):
                arms=['original_full_ledger','prepared_exact_duration'];rng.shuffle(arms)
                schedules.append((index,count,replicate,arms))
    rows=[]
    for index,count,replicate,arms in schedules:
        fixture=fixtures[index];scores={}
        for arm in arms:
            module=original if arm=='original_full_ledger' else refined
            cpu,wall=process_time_ns(),perf_counter_ns()
            with adapter.context(),module.context(fixture['case'],fixture['prepared'],fixture['snapshot'],'transition'):
                last=None
                for _ in range(count):last=model.evaluate(fixture['case'],fixture['candidate'])
            cpu_ms=(process_time_ns()-cpu)/1e6;wall_ms=(perf_counter_ns()-wall)/1e6
            scores[arm]=last['score']
            rows.append(dict(fixture=index,sites=fixture['site_count'],candidate_calls=count,replicate=replicate,
                arm=arm,cpu_ms=cpu_ms,wall_ms=wall_ms,score=last['score']))
        if len(set(scores.values()))!=1:raise RuntimeError('Engineering benchmark changed the objective scalar')
    summary=[]
    for index in range(len(fixtures)):
        for count in (4,16,64):
            left=[r['cpu_ms'] for r in rows if r['fixture']==index and r['candidate_calls']==count and r['arm']=='original_full_ledger']
            right=[r['cpu_ms'] for r in rows if r['fixture']==index and r['candidate_calls']==count and r['arm']=='prepared_exact_duration']
            old,new=statistics.mean(left),statistics.mean(right)
            summary.append(dict(fixture=index,sites=fixtures[index]['site_count'],candidate_calls=count,
                original_mean_cpu_ms=old,refined_mean_cpu_ms=new,reduction_pct=100*(old-new)/old,
                original_per_candidate_cpu_ms=old/count,refined_per_candidate_cpu_ms=new/count))
    result=dict(scope='Controlled engineering comparison on two fixed archived candidate pairs; setup included each batch; every repeated evaluation recomputed; counterbalanced execution. Not end-to-end service evidence or a population-level statistical claim.',
        fixtures=[{k:f[k] for k in ('site_count','block','epoch','call_id','source')} for f in fixtures],
        seed=2026112221,replicates_per_condition=8,rows=rows,summary=summary,
        benchmarked_scope='Common service evaluator plus transition objective context/evaluation; excludes candidate decoding, optimizer scheduling, output ledger copying and final installation gate.')
    OUT.write_text(json.dumps(result,indent=2))
    print(json.dumps(summary,indent=2))

if __name__=='__main__':run()
