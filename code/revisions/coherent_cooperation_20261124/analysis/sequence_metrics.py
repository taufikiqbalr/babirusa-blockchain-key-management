"""Exclusive sequence costs and realized gains, without counterfactual donor claims."""
from collections import defaultdict
import math


def feasible_score(row):
    value=row.get('score') if row and row.get('feasible') else None
    return value if isinstance(value,(int,float)) and math.isfinite(value) else None


def sequence_tables(engines):
    rows,groups=[],{}
    for item in engines:
        engine=item['engine'];assignment=item['assignment']
        if 'cooperation_mode' not in engine.get('config',{}):continue
        key=(assignment['task'],assignment['allowance'],assignment['method'],assignment['block'])
        common=dict(zip(('task','allowance','method','block'),key))
        group=groups.setdefault(key,dict(**common,engine_invocations=0,episodes=0,complete=0,censored=0,
            donor_steps=0,local_fallback_steps=0,local_control_steps=0,positive_second_steps=0,
            positive_donor_steps=0,paid_calls=0,first_gain=0.,second_gain=0.,donor_gain=0.,
            first_stage_cpu_ms=0.,second_stage_cpu_ms=0.,completion_cpu_ms=0.,episode_cpu_ms=0.,
            optimizer_cpu_ms=0.))
        group['engine_invocations']+=1;group['optimizer_cpu_ms']+=engine['cpu_ms']
        calls={r['call_id']:r for r in engine['evaluation_log']}
        clocks=engine.get('episode_clock_observations',[])
        episodes=engine.get('cooperation_episodes',[])
        if len(clocks)!=len(episodes):raise ValueError('Sequence/clock length mismatch')
        for episode,clock in zip(episodes,clocks,strict=True):
            ids=episode['call_ids']
            if clock['episode_id']!=episode['episode_id'] or clock['call_ids']!=ids:raise ValueError('Sequence/clock identity mismatch')
            if len(ids)!=(2 if episode['complete'] else 1):raise ValueError('Sequence completion count mismatch')
            first=calls[ids[0]];second=calls[ids[1]] if episode['complete'] else None
            original=calls[episode['initial_recipient_call_id']]
            before=calls.get(episode['frozen_team_best_call_id'])
            bs,fs,ss,os=map(feasible_score,(before,first,second,original))
            if bs is None:raise ValueError('Sequence lacks feasible frozen incumbent')
            expected_parent=first if (fs if fs is not None else math.inf)<(os if os is not None else math.inf) else original
            if episode['intermediate_parent_call_id']!=expected_parent['call_id']:raise ValueError('Wrong paid intermediate parent')
            if first['parent_call_ids'][0]!=original['call_id'] or (second and second['parent_call_ids'][0]!=expected_parent['call_id']):raise ValueError('Broken sequential ancestry')
            first_gain=max(0.,bs-fs) if fs is not None else 0.
            second_gain=max(0.,min(bs,fs if fs is not None else math.inf)-ss) if ss is not None else 0.
            denominator=max(1.,abs(bs));normalized=second_gain/denominator
            if episode['complete'] and not math.isclose(episode['normalized_allocation_gain'],normalized,rel_tol=1e-10,abs_tol=1e-12):raise ValueError('Incorrect realized second-step credit')
            if not episode['complete'] and episode['normalized_allocation_gain'] is not None:raise ValueError('Censored sequence invented a reward')
            kind=episode['second_kind']
            genuine=episode['genuine_trait_transfer']
            if genuine and (kind!='donor' or not second.get('genuine_trait_transfer')):raise ValueError('Local continuation labelled genuine donation')
            names=('first_stage_cpu_ms','second_stage_cpu_ms','completion_cpu_ms')
            if any(not isinstance(clock[k],(int,float)) or not math.isfinite(clock[k]) or clock[k]<0 for k in (*names,'cpu_ms')):raise ValueError('Invalid sequence clocks')
            if not math.isclose(sum(clock[k] for k in names),clock['cpu_ms'],abs_tol=1e-6):raise ValueError('Exclusive clocks do not sum')
            row=dict(**common,epoch=item['epoch'],episode_id=episode['episode_id'],complete=episode['complete'],
                paid_calls=len(ids),call_ids=ids,initial_recipient_call_id=original['call_id'],
                intermediate_parent_call_id=expected_parent['call_id'],frozen_team_best_call_id=before['call_id'],
                second_kind=kind,genuine_trait_transfer=genuine,first_feasible=fs is not None,second_feasible=ss is not None,
                first_gain=first_gain/denominator,second_gain=normalized,donor_gain=normalized if genuine else 0.,
                **{k:clock[k] for k in names},episode_cpu_ms=clock['cpu_ms'],
                realized_gain_only=True,counterfactual_donor_advantage_estimated=False)
            rows.append(row)
            group['episodes']+=1;group['complete']+=episode['complete'];group['censored']+=not episode['complete']
            for k in ('paid_calls','first_gain','second_gain','donor_gain',*names,'episode_cpu_ms'):group[k]+=row[k]
            if kind:group[kind+'_steps']+=1
            group['positive_second_steps']+=normalized>1e-12
            group['positive_donor_steps']+=genuine and normalized>1e-12
    for group in groups.values():
        second_cpu=group['second_stage_cpu_ms']+group['completion_cpu_ms']
        group['second_gain_per_cpu_ms']=group['second_gain']/second_cpu if second_cpu>0 else None
        group['second_gain_per_paid_call']=group['second_gain']/group['complete'] if group['complete'] else None
        group['episode_gain_per_cpu_ms']=(group['first_gain']+group['second_gain'])/group['episode_cpu_ms'] if group['episode_cpu_ms']>0 else None
        group['episode_gain_per_paid_call']=(group['first_gain']+group['second_gain'])/group['paid_calls'] if group['paid_calls'] else None
    return rows,list(groups.values())
