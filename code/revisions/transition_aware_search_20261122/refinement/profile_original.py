"""Controlled engineering profile on fixed archived inputs, not service evidence."""
from copy import deepcopy
import cProfile
import gzip
import json
from pathlib import Path
import pstats
from time import process_time

import transition_objective as objective
from abobft.stage6ak import service_model

ROOT = Path(__file__).resolve().parent.parent
OUT = Path(__file__).resolve().parent

def read(path):
    path=Path(path)
    if path.suffix=='.gz':
        with gzip.open(path,'rt') as stream:return json.load(stream)
    return json.loads(path.read_text())


def fixtures():
    plan=read(ROOT/'development001/plan.json')
    terminal=read(ROOT/'development001/terminal.json')
    selected=[]
    for sites in (8,16):
        block=next(b for b in plan['blocks'] if b['site_count']==sites)
        entry=next(row for row in terminal['runs'] if row['assignment']['block']==block['index'] and row['assignment']['arm']=='babirusa' and row['assignment']['workload']=='ordinary')
        episode=read(entry['path'])['outcome']
        found=None
        for journal in episode['controller_decisions']:
            native=journal['result']['native_audit'];engine=native['engine_result']
            if engine is None:continue
            changed=[row for row in engine['evaluation_log'] if row['feasible'] and row['plan']!=journal['installed_plan']]
            if changed:
                found=(journal,changed[0]);break
        if found is None:raise RuntimeError('Fixed case has no feasible changed engine candidate')
        journal,candidate=found
        selected.append(dict(site_count=sites,block=block['index'],epoch=journal['epoch'],call_id=candidate['call_id'],
            source=entry['path'],case=journal['public_case'],installed=journal['installed_plan'],candidate=candidate['plan'],
            prepared=journal['result']['native_audit']['prepared_forecast'],
            snapshot=journal['result']['native_audit']['search_objective_snapshot']))
    return selected


def main():
    cases=fixtures();prof=cProfile.Profile();summaries=[]
    for row in cases:
        begin=process_time()
        for _ in range(20):
            base=service_model.evaluate(row['case'],row['candidate'])
            prof.enable()
            objective.score(row['case'],row['candidate'],base,row['installed'],row['snapshot'])
            prof.disable()
        summaries.append({key:row[key] for key in ('site_count','block','epoch','call_id','source')} | {'repetitions':20,'service_plus_transition_total_cpu_ms':1000*(process_time()-begin)})
    prof.dump_stats(str(OUT/'original_profile.pstats'))
    with (OUT/'original_profile.txt').open('w') as stream:
        pstats.Stats(prof,stream=stream).strip_dirs().sort_stats('cumulative').print_stats(35)
    (OUT/'original_profile.json').write_text(json.dumps({'scope':'Engineering diagnosis on fixed historical candidate pairs; profiling overhead included; not measured service improvement.','fixtures':summaries},indent=2))

if __name__=='__main__':main()
