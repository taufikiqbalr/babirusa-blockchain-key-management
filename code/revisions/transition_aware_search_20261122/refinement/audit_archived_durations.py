"""Check all archived feasible candidate durations against original full ledgers."""
from pathlib import Path
import json
import hashlib

from abobft.common import digest
import prepared_handover
from profile_original import read, ROOT

OUT=Path(__file__).resolve().parent/'archived_duration_equivalence.json'


def sha(path):return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def run():
    if OUT.exists():raise RuntimeError('Preserve existing equivalence receipt')
    terminal=read(ROOT/'development001/terminal.json')
    if not terminal['all_native_calls_stopped'] or not terminal['scientific_complete']:
        raise RuntimeError('Complete archived development required')
    episodes=callbacks=feasible=changed=unchanged=stored_transition_checks=0
    hashes={};profiles=set();sites=set();domains=set()
    for status in terminal['runs']:
        if status['status']!='completed' or sha(status['path'])!=status['sha256']:
            raise RuntimeError('Invalid archived outcome binding')
        hashes[status['path']]=status['sha256']
        raw=read(status['path']);episodes+=1
        for journal in raw['outcome']['controller_decisions']:
            callbacks+=1;case=journal['public_case'];native=journal['result']['native_audit']
            profiles.add(case['profile']);sites.add(case['site_count']);domains.add(str(native['search_mode']))
            prepared=prepared_handover.prepare(case,journal['installed_plan'])
            candidates=native['pilot_rows']+(native['engine_result']['evaluation_log'] if native['engine_result'] else [])
            for row in candidates:
                if not row['feasible'] or row['plan'] is None:continue
                feasible+=1
                actual=prepared_handover.duration(prepared,row['plan'])
                receipt=prepared_handover.verify_against_full(prepared,row['plan'],actual)
                changed+=actual['changed'];unchanged+=not actual['changed']
                stored=row['evaluation_result'].get('transition_search')
                if stored and stored['applied']:
                    if stored['handover_ms']!=actual['duration_ms']:
                        raise RuntimeError('Archived paid duration differs')
                    if actual['changed'] and stored['transition_digest']!=receipt['transition_digest']:
                        raise RuntimeError('Archived full transition digest differs')
                    stored_transition_checks+=1
    result=dict(valid=True,scope='Complete archived feasible paid pilot/engine set, including repeated/unchanged candidates; exact duration, phase, affected-chain and transfer-byte equivalence plus archived full transition digests. Offline only; no service counterfactual or native optimizer execution.',
        episodes=episodes,callbacks=callbacks,feasible_candidates=feasible,changed_candidates=changed,
        unchanged_candidates=unchanged,stored_transition_checks=stored_transition_checks,
        profiles=sorted(profiles),site_counts=sorted(sites),search_domains=sorted(domains),raw_sha256=hashes,
        source_sha256={str(p):sha(p) for p in (Path(__file__),Path(prepared_handover.__file__),Path(prepared_handover.deployment.__file__))})
    OUT.write_text(json.dumps(result,indent=2));print(json.dumps({k:v for k,v in result.items() if k not in ('raw_sha256','source_sha256')},indent=2))

if __name__=='__main__':run()
