"""Budgeted family cooperation with paid same-parent operator auditions.

Biological names label search actions, not cryptographic or consensus rules.
Every objective call is paid. Structural screening retains proposal identities
only; it never supplies a score, verifies a message or caches a key/result.
"""
from collections import Counter
import math
import random
from time import perf_counter, process_time

from abobft.common import Configuration, ProtocolRejected, canonical
from abobft.stage5c import search as base
from abobft.stage6d import search as historical
from .operators import cooperative_candidates, generic_coupled_candidates, is_local_neighbor


NEW_METHODS = ("babirusa", "no_cooperation", "random_cooperation", "fixed_schedule",
               "no_screening", "paired_shake")
DELEGATED = {"babirusa_d":"babirusa", "local":"local", "multi_start_local":"multi_start_local",
             "greedy":"greedy", "ga":"ga", "retain":"retain"}
METHODS = NEW_METHODS + tuple(DELEGATED)
feasible = base.feasible


def optimize(objective, rows, active, *, budget, seed, method="babirusa", domain_cap=1,
             family_count=3, cpu_limit_ms=None):
    if method in DELEGATED:
        mapped = DELEGATED[method]
        result = historical.optimize(objective, rows, active, budget=budget, seed=seed,
            method=mapped, domain_cap=domain_cap, family_count=family_count, cpu_limit_ms=cpu_limit_ms)
        result.update(method=method, source_method=mapped, search_implementation="unchanged_stage6d_control")
        return result
    if method not in NEW_METHODS:
        raise ProtocolRejected("unknown Stage6t method")
    began, wall = process_time(), perf_counter()
    if not callable(objective) or not isinstance(active, Configuration) or type(seed) is not int:
        raise ProtocolRejected("objective, active configuration and integer seed required")
    for name, value, maximum in (("budget",budget,1000000),("domain_cap",domain_cap,1000000),
                                  ("family_count",family_count,1000)):
        if type(value) is not int or not 1 <= value <= maximum:
            raise ProtocolRejected("invalid positive integer " + name)
    if cpu_limit_ms is not None and (type(cpu_limit_ms) not in (int,float)
            or not math.isfinite(cpu_limit_ms) or cpu_limit_ms <= 0):
        raise ProtocolRejected("invalid CPU limit")
    rows = base._rows(rows)
    size, original, rng = len(active.members), (active.members,active.leader), random.Random(seed)
    ranked = sorted((n for n in rows if rows[n]["available"]), key=lambda n:base._rank(n,rows))
    paid, centres, credits, streams, first = [], {}, {}, {}, {}
    counts, screened, auditions = Counter(), Counter(), []
    best, objective_cpu, cpu_stop = None, 0.0, False
    stop_reason = "evaluation_ceiling"
    screening = method != "no_screening"

    def remaining():
        nonlocal cpu_stop
        if len(paid) >= budget:return False
        if cpu_limit_ms is not None and 1000*(process_time()-began) >= cpu_limit_ms:
            cpu_stop = True
            return False
        return True

    def choice(row):return tuple(row["members"]),row["leader"]
    def score(row):return row["score"] if row["objective_ok"] else math.inf

    def evaluate(candidate, operator, family, parents=(), donor=None, **extra):
        nonlocal best, objective_cpu
        if not remaining():return None
        if not feasible(*candidate,rows,size,domain_cap):
            raise ProtocolRejected("infeasible internal proposal")
        if any(type(i) is not int or not 0 <= i < len(paid) for i in parents):
            raise ProtocolRejected("unpaid search parent")
        stamp, error = process_time(), None
        try:
            value = objective(*candidate)
            if type(value) not in (float,int) or not math.isfinite(value):
                raise ValueError("objective must return finite scalar")
            value = float(value)
        except Exception as exc:
            value,error = None,type(exc).__name__+": "+str(exc)[:256]
        elapsed = 1000*(process_time()-stamp);objective_cpu += elapsed
        members, leader = candidate
        imported = (sorted((set(members)&set(paid[parents[1]]["members"]))
                           -set(paid[parents[0]]["members"])) if donor is not None else [])
        row = dict(call_id=len(paid),operator=operator,members=list(members),leader=leader,
            score=value,score_ms=value,objective_ok=error is None,objective_error=error,
            parent_call_ids=list(parents),family_id=family,donor_family_id=donor,
            donated_nodes=imported,duplicate_of_call_id=first.get(candidate),objective_cpu_ms=elapsed,
            family_center_before_call_id=centres.get(family),family_update_to_call_id=None,
            family_update_reason=None,pair_id=None,pair_role=None,**extra)
        paid.append(row);first.setdefault(candidate,row["call_id"]);counts[operator] += 1
        if error is None and (best is None or value < best["score"]):best = row
        return row

    def install(family, candidates, event_row, *, force=False, reason="strict_paid_improvement"):
        candidates = [row for row in candidates if row is not None]
        if not candidates or event_row is None:return
        winner = min(candidates,key=lambda row:(score(row),row["call_id"]))
        if family not in centres or force or score(winner) < score(paid[centres[family]]):
            centres[family] = winner["call_id"]
            event_row["family_update_to_call_id"] = winner["call_id"]
            event_row["family_update_reason"] = reason

    def next_from(family, lane, key, factory):
        state = streams.setdefault(family,{})
        if lane not in state or state[lane][0] != key:state[lane] = key,iter(factory())
        iterator = state[lane][1]
        # Bound structural work in one turn, without claiming global exhaustion.
        for _ in range(4096):
            if not remaining():return None
            candidate = next(iterator,None)
            if candidate is None:return None
            if screening and candidate in first:
                screened[lane] += 1
                continue
            return candidate
        screened["structural_turn_bound"] += 1
        return None

    def solo(family,parent):
        return next_from(family,"solo",parent["call_id"],
            lambda:base.neighbors(choice(parent),rows,domain_cap))

    def second(family,parent):
        if method == "no_cooperation":return solo(family,parent),None,"recipient_refinement"
        if method == "paired_shake":
            candidate = next_from(family,"second",(parent["call_id"],None),
                lambda:generic_coupled_candidates(choice(parent),rows,domain_cap))
            return candidate,None,"independent_coupled_shake"
        others = historical._donor_order(parent,[paid[i] for f,i in centres.items() if f != family])
        if method == "random_cooperation":rng.shuffle(others)
        for donor in others:
            key = parent["call_id"],donor["call_id"]
            candidate = next_from(family,"donor:"+str(donor["family_id"]),key,
                lambda:cooperative_candidates(choice(parent),choice(donor),rows,domain_cap))
            if candidate is not None:return candidate,donor,"true_family_donation"
        return None,None,"true_family_donation"

    def draw_fresh(parent=None, distant=False):
        options = []
        for _ in range(32 if not distant else 48):
            if not remaining():break
            candidate = base._draw(rows,size,domain_cap,rng)
            if candidate is None:break
            if screening and candidate in first:
                screened["scout"] += 1
                continue
            options.append(candidate)
            if not distant or len(options) >= 7:break
        if not options:return None
        if distant and parent is not None:
            return max(options,key=lambda item:(len(set(item[0])-set(parent["members"])),item))
        return options[0]

    warm = original if feasible(*original,rows,size,domain_cap) else base._draw(rows,size,domain_cap,rng,ranked)
    if warm is not None:
        row = evaluate(warm,"incumbent" if warm == original else "feasible_repair",0)
        install(0,[row],row,reason="paid_initialization")
    if warm is not None and remaining():
        greedy = base._draw(rows,size,domain_cap,rng,ranked)
        for leader in sorted(greedy[0],key=lambda n:base._rank(n,rows)):
            row = evaluate((greedy[0],leader),"shared_greedy_setup",0)
            install(0,[row],row)
            if not remaining():break
    # A short honing turn replaces D's potentially exhaustive initial descent.
    for _ in range(min(2,size)):
        if not centres or not remaining():break
        parent=paid[centres[0]];candidate=solo(0,parent)
        if candidate is None:break
        row=evaluate(candidate,"initial_honing",0,(parent["call_id"],))
        install(0,[row],row)
    for family in range(1,family_count):
        candidate=draw_fresh()
        if candidate is None:break
        row=evaluate(candidate,"family_seed",family)
        install(family,[row],row,force=True,reason="paid_initialization")
    credits.update({family:0.0 for family in centres})
    round_id,stagnant=0,0
    while centres and remaining():
        before_count=len(paid);before_best=math.inf if best is None else best["score"]
        order=sorted(centres) if method=="fixed_schedule" else sorted(centres,key=lambda f:(-credits[f],f))
        for family in order:
            if not remaining():break
            parent=paid[centres[family]]
            solo_candidate=solo(family,parent)
            other,donor,kind=second(family,parent)
            if solo_candidate is None and other is None:continue
            pair_id=len(auditions);first_row=other_row=None
            if solo_candidate is not None:
                first_row=evaluate(solo_candidate,"solo_honing",family,(parent["call_id"],))
                if first_row is not None:first_row.update(pair_id=pair_id,pair_role="solo")
            if other is not None:
                parents=(parent["call_id"],) if donor is None else (parent["call_id"],donor["call_id"])
                other_row=evaluate(other,kind,family,parents,None if donor is None else donor["family_id"])
                if other_row is not None:other_row.update(pair_id=pair_id,pair_role="cooperative")
            event=other_row if other_row is not None else first_row
            complete=first_row is not None and other_row is not None
            gain=(max(0.0,min(score(parent),score(first_row))/2-score(other_row)/2)
                  if complete and all(math.isfinite(score(x)) for x in (parent,first_row,other_row)) else 0.0)
            credits[family]=.5*credits[family]+.5*gain
            auditions.append(dict(pair_id=pair_id,family_id=family,parent_call_id=parent["call_id"],
                donor_family_id=None if donor is None else donor["family_id"],
                solo_call_id=None if first_row is None else first_row["call_id"],
                cooperative_call_id=None if other_row is None else other_row["call_id"],complete=complete,
                incremental_credit=gain,credit_after=credits[family],operator=kind,round_id=round_id,
                credit_rule="max(0,min(parent,paid_solo)-paid_second)/two_paid_calls; incomplete/nonfinite=0"))
            install(family,[first_row,other_row],event)
            if gain>0 and method!="fixed_schedule" and remaining():
                current=paid[centres[family]];candidate,new_donor,new_kind=second(family,current)
                if candidate is not None:
                    parents=(current["call_id"],) if new_donor is None else (current["call_id"],new_donor["call_id"])
                    row=evaluate(candidate,"earned_"+new_kind,family,parents,
                        None if new_donor is None else new_donor["family_id"],credit_source_pair_id=pair_id)
                    install(family,[row],row)
        if remaining():
            family=max(centres,key=lambda f:(score(paid[centres[f]]),f));parent=paid[centres[family]]
            candidate=draw_fresh(parent,distant=stagnant>=3)
            if candidate is not None:
                row=evaluate(candidate,"swim_relocation" if stagnant>=3 else "independent_scout",family)
                install(family,[row],row,force=True,reason="paid_explorer_reseed")
                if row is not None:credits[family]=0.0
        if len(paid)==before_count:
            stop_reason="no_unseen_proposal_in_bounded_round";break
        stagnant=stagnant+1 if best is None or best["score"]>=before_best else 0
        round_id+=1
    selected=None if best is None else dict(members=list(best["members"]),leader=best["leader"],
                                           score=best["score"],call_id=best["call_id"])
    changed=best is not None and choice(best)!=original
    proposal=None if not changed else Configuration(active.chain,active.epoch+1,
        tuple(best["members"]),best["leader"],active.digest).to_dict()
    result=dict(method=method,seed=seed,budget=budget,cpu_limit_ms=cpu_limit_ms,candidate=proposal,
        changed=changed,selected=selected,members=None if best is None else list(best["members"]),
        leader=None if best is None else best["leader"],selected_score=None if best is None else best["score"],
        selected_call_id=None if best is None else best["call_id"],evaluations=len(paid),evaluation_log=paid,
        operator_counts=dict(counts),auditions=auditions,family_centers={str(f):i for f,i in centres.items()},
        family_credits={str(f):v for f,v in credits.items()},screened_proposals=dict(screened),
        duplicates=sum(row["duplicate_of_call_id"] is not None for row in paid),
        failed_objective_calls=sum(not row["objective_ok"] for row in paid),objective_cpu_ms=objective_cpu,
        cpu_ms=0.0,wall_ms=0.0,cpu_overshoot_ms=0.0,cpu_boundary_stop=cpu_stop,
        reason="no_feasible_available_committee" if warm is None else "no_successful_paid_objective" if best is None else
               "cpu_boundary" if cpu_stop else stop_reason,
        search_implementation="stage6t_paid_family_auditions",installed=False,
        objective_accounting="Every objective invocation paid, including setup, repeated geometry, failures and incomplete auditions",
        screening_scope="Post shared setup proposal identities only; no objective result reused for a proposal",
        score_convention="Unchanged caller objective; no biological bonus, free probe or final rescore",
        cpu_measurement_scope="Whole search through trace/result canonicalization; cooperative pre-objective/structural stops")
    canonical(result)
    result["cpu_ms"]=1000*(process_time()-began);result["wall_ms"]=1000*(perf_counter()-wall)
    result["cpu_overshoot_ms"]=max(0.0,result["cpu_ms"]-cpu_limit_ms) if cpu_limit_ms is not None else 0.0
    return result


def audit_trace(result, rows, active, *, domain_cap=1):
    if result.get("search_implementation")=="unchanged_stage6d_control":
        original=dict(result,method=result["source_method"])
        return historical.audit_trace(original,rows,active,domain_cap=domain_cap)
    if result["method"] not in NEW_METHODS:raise ProtocolRejected("unknown audited method")
    rows=base._rows(rows);trace=result["evaluation_log"];centres={};first={};best=None
    method=result["method"]
    if len(trace)!=result["evaluations"] or len(trace)>result["budget"]:
        raise ProtocolRejected("invalid paid count")
    pairs=result["auditions"];pair_events={};credits={}
    for number,pair in enumerate(pairs):
        if pair["pair_id"]!=number:raise ProtocolRejected("invalid audition index")
        parent_id=pair["parent_call_id"]
        if type(parent_id) is not int or not 0<=parent_id<len(trace):
            raise ProtocolRejected("unpaid audition parent")
        parent=trace[parent_id];ids=[pair["solo_call_id"],pair["cooperative_call_id"]]
        complete=all(p is not None for p in ids)
        if pair["complete"] is not complete:raise ProtocolRejected("incomplete audition hidden")
        actual=[p for p in ids if p is not None]
        if (actual!=sorted(set(actual)) or parent["family_id"]!=pair["family_id"]
                or any(type(p) is not int or not parent_id<p<len(trace) for p in actual)):
            raise ProtocolRejected("invalid paid audition order")
        for role,p in zip(("solo","cooperative"),ids):
            if p is not None and (trace[p]["pair_id"]!=number or trace[p]["pair_role"]!=role
                    or trace[p]["parent_call_ids"][0]!=parent_id
                    or trace[p]["family_id"]!=pair["family_id"]):
                raise ProtocolRejected("audition does not share its paid parent")
        other=None if ids[1] is None else trace[ids[1]]
        if other is not None and (other["operator"]!=pair["operator"]
                or other["donor_family_id"]!=pair["donor_family_id"]):
            raise ProtocolRejected("audition second operator mismatch")
        candidates=[parent]+[trace[p] for p in ids if p is not None]
        gain=(max(0.0,min(candidates[0]["score"],candidates[1]["score"])/2-candidates[2]["score"]/2)
              if complete and all(row["objective_ok"] for row in candidates) else 0.0)
        if pair["incremental_credit"]!=gain:raise ProtocolRejected("unpaid or changed audition credit")
        event=max(actual) if actual else len(trace)
        pair_events.setdefault(event,[]).append(pair)
    allowed={"incumbent","feasible_repair","shared_greedy_setup","family_seed",
             "initial_honing","solo_honing","independent_scout","swim_relocation"}
    second_kind=("recipient_refinement" if method=="no_cooperation" else
                 "independent_coupled_shake" if method=="paired_shake" else "true_family_donation")
    allowed.add(second_kind)
    if method!="fixed_schedule":allowed.add("earned_"+second_kind)
    def value(row):return row["score"] if row["objective_ok"] else math.inf
    def apply_credit(pair):
        family=pair["family_id"]
        credits[family]=.5*credits.get(family,0.)+.5*pair["incremental_credit"]
        if pair["credit_after"]!=credits[family]:raise ProtocolRejected("invalid paid credit update")
    for i,row in enumerate(trace):
        candidate=tuple(row["members"]),row["leader"];family=row["family_id"];operator=row["operator"]
        before=centres.get(family)
        if (row["call_id"]!=i or not feasible(*candidate,rows,len(active.members),domain_cap)
                or operator not in allowed):
            raise ProtocolRejected("invalid paid feasible choice or operator")
        if row["duplicate_of_call_id"]!=first.get(candidate):raise ProtocolRejected("invalid repeat accounting")
        if (method!="no_screening" and operator not in {"incumbent","feasible_repair","shared_greedy_setup"}
                and candidate in first):raise ProtocolRejected("screened search paid a repeated proposal")
        first.setdefault(candidate,i)
        parents=row["parent_call_ids"]
        if any(type(p) is not int or not 0<=p<i for p in parents):raise ProtocolRejected("unpaid parent")
        if row["family_center_before_call_id"]!=before:raise ProtocolRejected("family event order mismatch")
        if type(row["objective_ok"]) is not bool:raise ProtocolRejected("invalid objective status")
        if row["objective_ok"]:
            if type(row["score"]) not in (int,float) or not math.isfinite(row["score"]):
                raise ProtocolRejected("invalid paid score")
            if best is None or row["score"]<best["score"]:best=row
        elif row["score"] is not None:raise ProtocolRejected("failed objective has score")
        if row["score_ms"]!=row["score"]:raise ProtocolRejected("paid score alias changed")
        refining=operator in {"initial_honing","solo_honing","recipient_refinement","earned_recipient_refinement"}
        coupled="coupled_shake" in operator or "family_donation" in operator
        if refining or coupled:
            if not parents or parents[0]!=before:raise ProtocolRejected("search parent is not current paid centre")
            parent=trace[parents[0]];parent_choice=base._choice(parent)
            if refining and (len(parents)!=1 or not is_local_neighbor(parent_choice,candidate)):
                raise ProtocolRejected("invalid solo refinement geometry")
            if coupled:
                incoming=set(candidate[0])-set(parent["members"])
                outgoing=set(parent["members"])-set(candidate[0])
                if (len(incoming) not in (1,2) or len(incoming)!=len(outgoing)
                        or is_local_neighbor(parent_choice,candidate)):
                    raise ProtocolRejected("invalid genuinely coupled geometry")
        elif parents:raise ProtocolRejected("unexplained paid parent")
        if row["donor_family_id"] is not None:
            donor_family=row["donor_family_id"]
            if len(parents)!=2 or parents[1]!=centres.get(donor_family):
                raise ProtocolRejected("donor is not current paid family centre")
            parent,donor=[trace[p] for p in parents]
            incoming=set(candidate[0])-set(parent["members"])
            if ("family_donation" not in operator or donor_family==family
                    or donor["family_id"]!=donor_family or base._choice(donor)==candidate
                    or not incoming<=set(donor["members"])-set(parent["members"])
                    or not set(parent["members"])-set(candidate[0])<=set(parent["members"])-set(donor["members"])
                    or row["donated_nodes"]!=sorted(incoming)):
                raise ProtocolRejected("invalid genuinely coupled donation ancestry")
        elif row["donated_nodes"] or "family_donation" in operator or len(parents)>1:
            raise ProtocolRejected("unexplained donor attribution")
        if row["pair_id"] is not None:
            number=row["pair_id"]
            if type(number) is not int or not 0<=number<len(pairs):raise ProtocolRejected("unknown paid audition")
            pair=pairs[number]
            key="solo_call_id" if row["pair_role"]=="solo" else "cooperative_call_id"
            if pair[key]!=i:raise ProtocolRejected("paid audition membership mismatch")
        elif row["pair_role"] is not None:raise ProtocolRejected("orphan audition role")
        if operator.startswith("earned_"):
            number=row.get("credit_source_pair_id")
            if type(number) is not int or not 0<=number<len(pairs):raise ProtocolRejected("unpaid earned credit")
            source=pairs[number];source_ids=[p for p in (source["solo_call_id"],source["cooperative_call_id"]) if p is not None]
            if (not source["complete"] or source["incremental_credit"]<=0
                    or source["family_id"]!=family or max(source_ids)>=i):
                raise ProtocolRejected("earned trial has no earlier positive paid credit")
        # Replay the exact delayed best-paid update, including incomplete pairs.
        update_candidates=[row]
        if row["pair_id"] is not None:
            pair=pairs[row["pair_id"]]
            pair_ids=[p for p in (pair["solo_call_id"],pair["cooperative_call_id"]) if p is not None]
            update_candidates=[] if i!=max(pair_ids) else [trace[p] for p in pair_ids]
        winner=min(update_candidates,key=lambda r:(value(r),r["call_id"])) if update_candidates else None
        force=operator in {"independent_scout","swim_relocation"}
        expected=(winner["call_id"] if winner is not None and
                  (before is None or force or value(winner)<value(trace[before])) else None)
        if row["family_update_to_call_id"]!=expected:raise ProtocolRejected("invalid strict paid family update")
        reason=("paid_explorer_reseed" if force else "paid_initialization" if before is None else "strict_paid_improvement") if expected is not None else None
        if row["family_update_reason"]!=reason:raise ProtocolRejected("invalid family update reason")
        if expected is not None:centres[family]=expected
        if operator in {"incumbent","feasible_repair","family_seed"}:credits.setdefault(family,0.)
        for pair in pair_events.get(i,[]):apply_credit(pair)
        if force:credits[family]=0.
    for pair in pair_events.get(len(trace),[]):apply_credit(pair)
    expected_selected=None if best is None else dict(members=best["members"],leader=best["leader"],score=best["score"],call_id=best["call_id"])
    if (result["selected"]!=expected_selected or result["selected_call_id"]!=(None if best is None else best["call_id"])
            or result["selected_score"]!=(None if best is None else best["score"])
            or result["members"]!=(None if best is None else best["members"])
            or result["leader"]!=(None if best is None else best["leader"])):
        raise ProtocolRejected("selected endpoint is not first best paid call")
    changed=best is not None and base._choice(best)!=(active.members,active.leader)
    proposal=None if not changed else Configuration(active.chain,active.epoch+1,tuple(best["members"]),best["leader"],active.digest).to_dict()
    if result["changed"]!=changed or result["candidate"]!=proposal or result["installed"] is not False:
        raise ProtocolRejected("selected proposal or installation scope changed")
    if result["family_centers"]!={str(f):p for f,p in centres.items()} or result["family_credits"]!={str(f):v for f,v in credits.items()}:
        raise ProtocolRejected("final family centres or credits mismatch")
    if (result["operator_counts"]!=dict(Counter(r["operator"] for r in trace))
            or result["duplicates"]!=sum(r["duplicate_of_call_id"] is not None for r in trace)
            or result["failed_objective_calls"]!=sum(not r["objective_ok"] for r in trace)):
        raise ProtocolRejected("aggregate paid accounting changed")
    return dict(valid=True,paid_evaluations=len(trace),complete_auditions=sum(p["complete"] for p in pairs),
                incomplete_auditions=sum(not p["complete"] for p in pairs),
                genuine_donation_calls=sum(row["donor_family_id"] is not None for row in trace),
                objective_recomputed=False,scope="Feasibility, current paid ancestry, strict delayed centres, first-best endpoint, genuine donations and same-parent credit replay; no runtime or biological authority")
