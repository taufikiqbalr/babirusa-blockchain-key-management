# Babirusa cooperation revision: completed implementation and validation

The revised method produced lower mean global visibility delay than the tested GA, PSO and GWO implementations, but no comparison established an advantage after the declared Holm correction. Its mean was almost identical to original Babirusa and matched local search. The development improvement therefore did not confirm on fresh cases. Retain the existing method as the manuscript method; preserve this revision as a tested cooperation variant, without promoting it as a superior replacement.

## What was implemented

The revision remains Level 2 architecture optimization. It selects hierarchical assignments, chain counts, locations, committee sizes and leaders within the existing representation. The agreement engine, application verification, workloads, queues, feasibility rules, installation gate and cost accounting are unchanged.

- **Mud ploughing:** guided local refinement. A local proposal is evaluated before any scheduled transfer.
- **Family cooperation:** transfer a previously evaluated complete local branch into the better evaluated recipient; preserve its chain location, committee size, leader, regional parent and affected site assignments. Bounded single-chain transfer remains a fallback. Each recipient proposal receives a new charged evaluation.
- **Solitary scouting:** independent exploration retained from the existing method.
- **Swimming:** initialize an alternative family from a topology-diverse public pilot, with a fresh evaluation under the current transition objective. Private evaluations never exceed 20% of a paid prefix.

Cooperation opportunities begin after nine ordinary visits and recur every four ordinary visits when two steps and an eligible donor are available. The matched two-step local control uses the same initialization and schedule, replacing donation with another local step. Initialization and scheduling are a joint change; this experiment does not isolate their individual effects. Nature names describe the algorithmic analogy, not evidence that the mathematical rules are unique to babirusas.

Implementation: [cooperative search specification](../cooperative_architecture_20261201/engine/COOPERATIVE_SEARCH.md) and [frozen experiment plan](PLAN.md).

## Development and confirmation

| Cohort | Independent cases | Native runs | Outcome |
|---|---:|---:|---|
| First development | 24 | 240 | Added load-aware proposals degraded service; neither candidate passed selection. |
| Second development | 24 | 240 | With those shared changes disabled, branch cooperation met the declared screening rule. |
| Fresh confirmation | 48 | 432 | No corrected global or revocation comparison established an improvement. |

All 912 native runs and all 912 full controller/service audits completed successfully. The three cohorts remain separate; they are not pooled. Second-development global means were 670.07 ms for branch cooperation, 677.35 ms for original Babirusa and 685.93 ms for matched local search. Selection used these development data only. The chosen implementation and analysis were frozen before executing the 48 confirmation cases.

Confirmation covered 8 and 16 sites, balanced/hotspot/mobile traffic and load multipliers of 1 and 2, with four cases in each of 12 strata. Each run offered traffic for 48 seconds followed by a 10-second observation tail, with four controller decisions. Search used the existing soft 80 ms CPU limit and a 1,000,000-function-evaluation safety ceiling. Full elapsed selection time, simulated drainage and modeled handover were charged to delivered service. This study is not a new fixed-256-evaluation search experiment.

Methods ran in frozen randomized order on the same physical core within a case; independent cases ran concurrently on 12 distinct physical cores. The optimizer itself is sequential. Timings remain specific to this implementation and shared host. Guided family, local and memetic methods share the structural neighborhood; generic population methods retain their declared generators, so the comparison does not give every method identical search information.

## Confirmation results

Each method delivered all **1,030,920 records**, including **343,640 revocations**, across its 48 cases. Case means have equal weight; individual records are not independent statistical replicates. Lower latency is better.

| Method | Global visibility (ms) | Revocation visibility (ms) | Elapsed selection (ms/run) |
|---|---:|---:|---:|
| Revised Babirusa (branch cooperation) | 671.68 | 671.89 | 327.48 |
| Original Babirusa | 671.79 | 671.83 | 272.88 |
| Matched local search | 671.64 | 672.35 | 275.22 |
| Matched two-step local search | 675.55 | 675.91 | 310.20 |
| Greedy selection | 676.90 | 676.81 | 294.78 |
| Guided memetic genetic algorithm | 685.12 | 685.16 | 306.50 |
| Genetic algorithm | 685.15 | 684.55 | 323.50 |
| Particle swarm optimization | 689.28 | 689.96 | 361.03 |
| Grey wolf optimization | 686.61 | 687.23 | 341.46 |

### Global visibility: all declared paired comparisons

Positive reductions favor revised Babirusa. Intervals are pointwise 95% intervals.

| Comparator | Relative reduction (%) | Pointwise 95% interval (%) | Holm-adjusted p |
|---|---:|---:|---:|
| Original Babirusa | +0.015 | [-2.268, +1.756] | 1.00000 |
| Matched local search | -0.007 | [-2.307, +1.788] | 1.00000 |
| Matched two-step local search | +0.572 | [-0.087, +1.244] | 0.74350 |
| Greedy selection | +0.770 | [-1.481, +2.885] | 1.00000 |
| Guided memetic genetic algorithm | +1.961 | [-0.669, +4.393] | 0.82184 |
| Genetic algorithm | +1.965 | [+0.131, +3.678] | 0.31656 |
| Particle swarm optimization | +2.553 | [+0.403, +4.743] | 0.25096 |
| Grey wolf optimization | +2.174 | [+0.385, +3.763] | 0.25096 |

### Revocation visibility: all declared paired comparisons

Positive reductions favor revised Babirusa. Intervals are pointwise 95% intervals.

| Comparator | Relative reduction (%) | Pointwise 95% interval (%) | Holm-adjusted p |
|---|---:|---:|---:|
| Original Babirusa | -0.009 | [-2.326, +1.765] | 1.00000 |
| Matched local search | +0.068 | [-2.339, +1.923] | 1.00000 |
| Matched two-step local search | +0.595 | [-0.119, +1.318] | 0.82365 |
| Greedy selection | +0.726 | [-1.622, +2.902] | 1.00000 |
| Guided memetic genetic algorithm | +1.937 | [-0.751, +4.306] | 0.82365 |
| Genetic algorithm | +1.849 | [+0.008, +3.533] | 0.43740 |
| Particle swarm optimization | +2.618 | [+0.454, +4.886] | 0.24072 |
| Grey wolf optimization | +2.232 | [+0.411, +3.857] | 0.24072 |

The analysis used 19,999 paired stratified bootstrap resamples and 99,999 two-sided sign flips with the finite-simulation correction. Holm adjustment covers all eight comparisons separately for global and revocation visibility. The declared practical criterion additionally required at least 1% relative improvement and no per-case completion loss. None of the sixteen comparisons passed the corrected test. Nonsignificance does not demonstrate equivalence.

Positive pointwise intervals for some population-method contrasts do not override the corrected tests: the percentile bootstrap interval and sign-flip test are different procedures, and the intervals are not simultaneous. An independent implementation reproduced all 153 summary means, all 16 contrasts and their uncertainty calculations.

## Service cost and interpretation

Revised Babirusa used 327.48 ms of elapsed selection time per run, compared with 272.88 ms for original Babirusa and 275.22 ms for matched local search. Its accumulated drainage/handover times were 77.96/114.75 ms per run, compared with 40.30/100.55 ms for original Babirusa. These run totals are not additive components of per-record latency, and their association does not by itself establish which operator caused a delay.

The full-journal diagnostic found 212 actual donor evaluations in revised Babirusa, compared with none in original Babirusa in this cohort. Of these, 130 transferred complete local branches and 82 transferred single-chain tuples; 43 improved the evaluated team best, and 12 donor outputs were directly installed. This confirms that the revision increased exposure to Family cooperation. Objective improvement at an individual search step is not evidence of lower delivered service latency.

The largest adverse case used 16 sites, mobile traffic and the higher load. Revised Babirusa and the matched two-step control installed the same architecture, selected through Mud ploughing with early-family ancestry and no recorded donor ancestry. Revised Babirusa had 336.54 ms higher mean global delay than original Babirusa in that case. This identifies a shared initialization/search or prediction issue for further investigation; it does not isolate a causal defect in donation. The case is retained in every reported comparison.

In that same case, two later retain decisions consumed 352.23 and 401.18 ms without invoking the family search engine. These intervals belong to controller assessment and cannot be attributed to donation execution. They motivate profiling the common controller as well as the optimizer; any common change should be supplied to every eligible comparison method.

The revised method improved global means numerically by 0.57% against the matched two-step control and by 0.02% against original Babirusa. Neither contrast establishes a benefit from donation. A future revision should target cost-effective cooperation and service stability during mobility, with a new development cohort and separately frozen confirmation design. The present confirmation is complete and will not be extended or retuned to change its conclusion.

## Figures and review materials

- [Global visibility chart](/mnt/hdd/taufik_cooperation_isolation_20261201/confirmation001/figures001/global_visibility.png); [vector PDF](/mnt/hdd/taufik_cooperation_isolation_20261201/confirmation001/figures001/global_visibility.pdf).
- [Revocation visibility chart](/mnt/hdd/taufik_cooperation_isolation_20261201/confirmation001/figures001/revocation_visibility.png).
- [Selection and transition costs](/mnt/hdd/taufik_cooperation_isolation_20261201/confirmation001/figures001/selection_and_transition_costs.png).
- [Independent statistical verification](review/CONFIRMATION_RESULTS_REVIEW.md).
- [Operator activity and adverse-case diagnosis](review/operator_attribution_confirmation002/REPORT.md).
- [Mechanism specification](../cooperative_architecture_20261201/engine/COOPERATIVE_SEARCH.md).
- [Unrounded paired case data](/mnt/hdd/taufik_cooperation_isolation_20261201/confirmation001/analysis001/case_metrics.csv); [complete contrast table](/mnt/hdd/taufik_cooperation_isolation_20261201/confirmation001/analysis001/comparisons.csv).
- [Analysis integrity receipt](/mnt/hdd/taufik_cooperation_isolation_20261201/confirmation001/analysis001/analysis_receipt.json); [full replay receipt](/mnt/hdd/taufik_cooperation_isolation_20261201/confirmation001/replay001/complete.json).

The full replay reconstructs paid candidate evaluations and controller decisions, and reproduces application outcomes with the recorded clocks. It is not an independent repetition of physical CPU timing. All unfavorable cases are retained. These experiments concern an integrated simulation, not a deployed distributed service or a new BFT agreement protocol.

Original manuscript and previous experiment releases are preserved. This report supplies a new completed comparison; it does not replace historical search/ablation results or make a new superiority claim.
