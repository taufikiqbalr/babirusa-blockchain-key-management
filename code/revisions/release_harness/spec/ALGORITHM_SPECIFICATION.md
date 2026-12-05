# Reproducible Babirusa action and controller specification

This document describes the frozen sequential cooperation revision. Source anchors refer to `revisions/coherent_cooperation_20261124/engine/coherent_family_search.py` unless stated otherwise. The names **Mud ploughing, Family cooperation, Solitary scouting and Swimming** are preserved. Their update rules are engineering decisions motivated by documented behaviour; no exclusive animal trait, literal knowledge donation, learned policy or new BFT voting rule is claimed.

## 1. States, ties and evaluated evidence

The backbone family uses the global best feasible evaluated architecture. Up to two auxiliary families each retain their own evaluated center and a capacity-three archive. A candidate updates the center/global incumbent only on strict score improvement; equal scores retain the earlier incumbent (`:121`, `:322`). Infeasible states have effective score+∞. Archives retain distinct decoded architectures under the recent-retention policy in `family_cooperation_20261124/engine/cooperation_policy.py:update_archive`; inactive families' archives remain available.

The first installed/initial architecture is evaluated and charged. Every requested complete objective call, including duplicate and infeasible candidates, counts toward the budget; pure structural screens consume measured CPU but do not obtain objective values. No fitness cache exists. A call may begin before the soft CPU limit and finish after it. Analysis must distinguish completed-within-limit quality from the final returned incumbent.

## 2. Mud ploughing

The ordinary local operator cycles topology, sizing and leader roles. Descriptors come from `architecture_neighborhood_20261114/architecture_moves.py:178` and `stage6aj/search.py:_path_descriptors`. A family/role queue preserves its cursor across improvements; it rebuilds on an active-axis signature change or exhausted queue. Each descriptor is refreshed against the current evaluated parent. Up to sixteen pure admission checks skip already reserved parent-descriptor pairs and unchanged decoded plans; if all checks fail, the final proposal is still evaluated when budget remains (`:338`). This avoids obtaining uncharged fitness and bounds failed proposal work.

The engineered neighborhood includes categorical singleton moves, coupled hub–leader and size–leader moves, and label-preserving shard/region split–merge proposals. A split chooses the highest-load splittable group (lowest label breaks ties), uses the member nearest the weighted centroid as one seed and the farthest member as the other (lowest member index breaks ties), and assigns by nearest seed. A merge removes the highest label into the nearest retained weighted centroid (lowest label breaks ties). Recentered groups use the nearest allowed hub, and leaders are ranked by descending public responsiveness, ascending CPU multiplier, then identifier. Existing unaffected labels remain stable. New chain committees start at the tier floor. These are explicit domain-specific heuristics rather than biological measurements.

## 3. Family cooperation

A cooperation visit consumes two evaluations if the budget permits:

1. Evaluate the ordinary Mud ploughing proposal l from the scheduled family center x.
2. Use l as the intermediate recipient only if F(l)<F(x); otherwise retain x, including ties.
3. Enumerate evaluated archives from other families. Sort donor entries by `(effective objective, −decoded distance in the current role, family index, evaluation index)`.
4. For each donor, enumerate changed physical chains in canonical local→regional→global order. Copy the same chain's decoded hub, size and leader together. Counts, assignments, all other chains and the meaning of validator identities must stay unchanged.
5. Inspect at most16descriptors in this lazy order. Reject an identical first-local vector, duplicate transfer within the visit, previously evaluated decoded plan, unchanged/repair-erased donor triplet, changed unrelated chain or decoder failure. Select the first admitted descriptor. No complete objective is queried during this screening.
6. Evaluate the transfer. If none is admitted, evaluate the next ordinary local continuation from the intermediate recipient. The matched two-step control always takes that local continuation.

`coherent_transfer.py:24` encodes donor categories at midpoint coordinates; `:153` checks exact decoded transfer and outside preservation. `coherent_family_search.py:408` implements ordering/admission, and `:621` implements sequential composition. Auxiliary recipient centers are not silently replaced by the team incumbent. A donor's complete architecture score only orders donors; the child receives its own fresh complete score.

Let b be the pre-visit team incumbent, l the first result and s the second. Normalize by D=max(1,|F(b)|), with finite-baseline guards. The first component credit is max(0,F(b)−F(l))/D. The second component credit is max(0,min(F(b),F(l))−F(s))/D. Both donor and local-control arms use this same realized second-step credit. It is not causal advantage over an unevaluated alternative. The full two-call count and full visit CPU enter each scheduler component's efficiency denominator; these overlapping allocations are **not** additive runtime shares. Exclusive first/second/completion timing is recorded separately (`:755–809`). Interrupted sequences retain all completed evaluations and incurred CPU, but do not invent second-step credit.

## 4. Solitary scouting and Swimming

Solitary scouting samples an independent bounded vector with no parent. Swimming uniformly resamples coordinates of one role while retaining the other roles of its evaluated parent. A feasible exploratory seed receives one subsequent Mud ploughing evaluation in the next role before its episode credit is assigned. Exploration can therefore cross an initially worse state without accepting it as the global incumbent.

Both screen up to16proposals for a previously unseen decoded architecture. Scouts, topology Swimming and family activation additionally require topology distinct from active family centers. Sizing/leader Swimming requires a changed decoded role. Admission exhaustion retains and pays the final proposal if budget permits (`:375`). The prose should call Swimming a partial restart or relocation; it is not exclusively a stagnation-triggered action, because scheduled probes and random action selection may also invoke it.

## 5. Complete score-to-probability mapping

For action a, the last at most8completed observations store normalized gain g, paid count e and measured CPU t. Define

\[r_a=\frac{\sum g}{\max(1,\sum e)},\quad c_a=\frac{\sum g}{\max(0.001,\sum t)},\quad u_a=\sqrt{r_ac_a}.\]

An empty or all-zero history gives utility0. With Mud ploughing utility u_m, define s_a=u_a/(u_m+u_a) when the denominator is positive, otherwise0. If eligible, Family cooperation receives probability0.01+0.09s_c, Solitary scouting0.01+0.03s_s, and Swimming0.01+0.03s_w. An ineligible action gets0. Mud ploughing receives the remainder. Thus cooperation is bounded1–10% and each exploratory action1–4%; these are not unrestricted learned action values (`:147–182`).

The first nine visits are guided Mud ploughing. After that, an exploration opportunity whose paid-call distance from the previous probe is≥24forces alternating scout/swim probes; otherwise a seeded categorical draw uses the probabilities above. Eligibility requires sufficient remaining calls and private quota. Role order is topology/sizing/leaders, shifted by family index (`:559–616`).

## 6. Auxiliary-family activation and retirement

Activation requires global stagnation≥18paid calls,≥18paid calls since the last activation attempt, at least two remaining calls, and the private-work quota. The next unused private slot receives topology Swimming plus local refinement; each of the two slots has one activation attempt. A feasible seed distinct from all active topologies activates the family. After4own paid evaluations, promote it if it has improved the team incumbent or if its center is within2% of team best and has improved its seed by≥0.5%. Otherwise retire. An active auxiliary family also retires after12own calls without team improvement. Archives remain retained.

Ordinary dispatch provides three backbone visits for each auxiliary opportunity, cycling eligible satellites. An every-prefix quota additionally enforces `5(private_paid+proposed_calls)≤total_paid+proposed_calls`, including the paid incumbent in total. Consequently auxiliary work never exceeds20% of any paid prefix (`:129`, `:569–741`). Maximum family count3is fixed, not optimized after observing the new evaluation results.

## 7. Controller pseudocode and different decision rules

The common controller first pays seven fixed pilot proposals: incumbent; public leader choice; floor sizes plus public leaders; weighted-centroid placement; nearest routing/placement; one smaller semantic count pair; one larger semantic count pair. Each is charged, and incomplete pilot sequences remain valid under a CPU stop (`service_controller_20261114/controller_modes.py:117`). It computes the common public drain/handover gate and selects the smallest architecture domain containing the best worthwhile pilot: fixed topology, fixed counts or full architecture. If no pilot justifies change, retain without launching the main engine.

When search is invoked, the installed architecture is paid again as engine incumbent. Pilot calls, preparation and assessment CPU reduce the remaining budget; all evaluated feasible engine/pilot candidates can be considered by the final installation gate, subject to the recorded domain and paid-pilot exceptions. The search objective includes resource preference and stationary predicted recovery; final installation minimizes predicted latency plus recovery with actual elapsed selection time and the common hysteresis threshold. These criteria are deliberately distinct (`transition_aware_search_20261122/refinement/refined_controller.py:182`).

```text
Pay installed architecture
while another paid call can start:
    complete pending exploratory refinement, if any
    otherwise activate eligible unused family after stagnation, if quota allows
    otherwise choose backbone/private family, role and bounded action
    Mud ploughing: generate/refine one candidate and evaluate
    Family cooperation: evaluate local move; choose better paid recipient;
                        evaluate first admitted coherent donor or local fallback
    Solitary scouting / Swimming: evaluate a diverse seed;
                                   queue one local refinement if feasible
    update only evaluated centers, archives and incumbent using strict improvement
    apply probation/retirement and update completed-episode gain/cost history
return best evaluated feasible architecture and complete paid/timing journal
```

Saved-clock replay reconstructs recorded scheduling and every evaluated proposal; it validates accounting and deterministic structure. It is not fresh physical CPU replication. Native timing repetitions need separate jobs and records.
