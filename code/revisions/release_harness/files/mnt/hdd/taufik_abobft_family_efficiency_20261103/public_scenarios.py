"""Prospective announced public telemetry evolution; no future outcomes."""
from copy import deepcopy
import random
from abobft.stage6ad import architecture
from abobft.stage6ak import service_model

EPOCHS=(0.,3000.,6000.,9000.)
STRATA=(('balanced',8),('hotspot',8),('mobile',8),('balanced',16),('hotspot',16),('mobile',16))


def public_cases(seed,profile,site_count):
    base=service_model.with_public_assumptions(architecture.make_case(seed,
        profile=profile,site_count=site_count),availability_window_ms=500.)
    cases=[]
    for epoch in range(4):
        case=deepcopy(base)
        offset=epoch*max(1,site_count//4)
        for index,site in enumerate(case['sites']):
            site['rate_per_s']=base['sites'][(index+offset)%site_count]['rate_per_s']
        for chain,pools in case['node_pools'].items():
            for hub,pool in pools.items():
                for index,node in enumerate(pool):
                    old=base['node_pools'][chain][hub][index]['availability']
                    # Announced rotating responsiveness expectation, not a
                    # realized future responsive set or Byzantine-honesty label.
                    loss=.04 if (int(hub)+epoch)%3==0 else 0.
                    node['availability']=max(.75,min(.999,old-loss))
        case['announced_epoch']=epoch
        case['announced_request_ms']=EPOCHS[epoch]
        cases.append(case)
    return base,cases


def assignments(seeds,allocation_seed):
    rng=random.Random(allocation_seed)
    return [dict(seed=seed,profile=(pair:=STRATA[rng.randrange(6)])[0],site_count=pair[1]) for seed in seeds]
