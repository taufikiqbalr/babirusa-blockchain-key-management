# Transition-aware architecture search: experimental design

This experiment tests whether incorporating the cost of changing the installed
hierarchy into the search objective improves delivered key-management service.
The contribution concerns architecture optimization: local shard count,
regional-chain count, assignments, placement, committee size and leadership.
The BFT agreement rules are unchanged.

## Development and independent validation

Development uses 12 independent network cases, covering every combination of
8 or 16 edge sites, 12- or 48-second workload duration, and balanced, hotspot
or mobile profiles. Each case has ordinary and boundary-burst versions of the
same complete registration–rotation–revocation lifecycles. These two workloads
are dependent observations and are averaged within each case.

The eight arms are transition-aware Babirusa, common-objective greedy, matched
local search, genetic algorithm, particle swarm optimization, grey wolf
optimization, Babirusa with the previous steady-state search objective, and
transition-aware Babirusa without family donation. Every method uses the same
installed architecture, public telemetry, candidate feasibility constraints,
public pilot candidates, reconfiguration controller and physical service model.
The two Babirusa controls isolate objective alignment and family donation.

Development uses a soft 80-ms CPU limit for each decision and contains 192
episodes. After development, one implementation is frozen before validation
inputs are generated. Validation uses 48 new independent cases: four repetitions
of the 12 scenario combinations. Each case is evaluated under both a
256-candidate-evaluation allowance and a soft 80-ms CPU limit, giving 1,536
episodes. The CPU condition has a one-million-call safety ceiling; reaching it
must be reported. The limit is checked between complete calls, so an in-progress
call may finish after the limit. Four decisions are requested per episode.

The 48-case validation size provides balanced scenario coverage; no statistical
power guarantee is asserted. Development variability will be used to describe
the sensitivity of this fixed sample size. It will not change the validation
sample size, cases or stopping rules. Validation outcomes will not be used to
retune the implementation.

## Outcomes and comparisons

The primary endpoint is mean global key-record latency capped at eight seconds.
Every original record is included; missing or later outcomes receive the
eight-second cap. This avoids discarding unfinished requests. First average the
two workload episodes within a case, then give all independent cases equal
weight. Compute comparisons separately for each stopping condition.

The primary comparison family consists of Babirusa against greedy, matched local
search and Babirusa with the steady-state objective, under both stopping
conditions (six comparisons in validation). A separate secondary family compares
Babirusa against GA, PSO, GWO and Babirusa without donation under both stopping
conditions (eight comparisons). Use two-sided paired sign-flip tests on case
mean differences, with 99,999 Monte Carlo draws and Holm correction within each
family. A paired-case bootstrap with 20,000 resamples provides percentile 95%
confidence intervals; these intervals are unadjusted and labelled accordingly.
All effects, including ties and results favoring a control, are retained.
The sign-flip test assumes that paired differences are sign-exchangeable under
the null, commonly justified by symmetry. Cases are stratified synthetic draws,
and this assumption is a limitation; the effect intervals and case-level results
are reported so interpretation does not depend only on a p value.

A practically meaningful reduction is defined before outcomes as at least
`max(5% of the comparator mean, 25 ms)`. Report the continuous effect and interval
alongside this magnitude threshold. Statistical significance and practical
magnitude are distinct statements. Development comparisons are descriptive.

Secondary outcomes include local and regional capped latency, global revocation
capped latency, completion and timely fractions, completion rate, elapsed and
CPU selection time, actual drain and handover costs, architecture changes,
candidate evaluations and architecture configurations. Operator diagnostics
report objective improvement per candidate and per CPU millisecond without
treating the resulting repeated measurements as independent network cases.

## Timing, provenance and fairness

All native episodes run sequentially with one numerical thread. CPU time is
measured with `process_time`; elapsed time uses `perf_counter`. The event model
charges full elapsed selection time, actual causal queue draining and actual
state-transfer/handover time. A CPU stopping condition is not a wall-clock
deadline. Timing results describe these implementations on the recorded host.

Case, workload, optimizer and order seeds are declared before results and
checked against recursively inherited experimental declarations. Source files,
public inputs and withheld traces are hashed. Optimizers receive public
snapshots and current service observations; they do not receive future traces.
Run order is randomized before results. Preserve all completed outcomes and the
first technical failure; do not silently rerun, replace a case or reroll seeds.
After native timing ends, recompute every saved candidate objective and replay
the entire service with the saved decision clocks. Verify all original-record
endpoints independently from the raw records before producing figures.
