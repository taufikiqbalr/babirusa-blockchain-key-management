# Independent validation analysis

This clarification is recorded before validation inputs are generated and before
any validation outcome is available. It refines the previously declared paired
case bootstrap; the optimizer, controller and endpoint are unchanged.

Validation has 48 independent cases in 12 fixed strata: balanced, hotspot and
mobile profiles, 8 and 16 edge sites, and 12- and 48-second offered intervals.
Each stratum contains four independently seeded cases. Ordinary and
boundary-burst outcomes are averaged within a case. Each case has equal weight.

For confidence intervals, resample four complete paired cases with replacement
within each of the 12 strata, retaining each selected case's outcomes for all
compared algorithms. Use 20,000 resamples and percentile 95% intervals. This
preserves the balanced scenario composition. Report absolute reductions in
milliseconds and percentage reductions of the case-weighted mean latency.
The intervals are unadjusted; significance is assessed with the declared tests,
not by treating these intervals as simultaneous confidence intervals.

Two-sided paired sign-flip tests use 99,999 Monte Carlo draws on the 48 case
differences. The primary Holm family comprises Babirusa versus greedy, matched
local search and Babirusa with the steady-state objective, under both stopping
conditions (six tests). A separate secondary Holm family comprises GA, PSO, GWO
and Babirusa without donation, under both conditions (eight tests). Sign-flip
inference assumes sign exchangeability of paired differences under the null;
symmetry is one justification and remains an inferential limitation.

The primary endpoint remains capped global key-record latency, including every
original request with an eight-second penalty for a missing or later result.
A meaningful observed reduction is at least `max(5% of comparator mean, 25 ms)`.
This magnitude criterion is distinct from statistical significance and does not
by itself establish that the population effect exceeds the threshold.

Development results use an unstratified descriptive bootstrap because each
stratum has only one development case. Development results are not used as
additional validation observations. The validation sample size and seed schedule
remain fixed after development. Technical failures and every completed outcome
are preserved without rerunning or replacing cases.

Chronological best-score decreases in evaluation logs are descriptive search
diagnostics. They are not treated as causal donation credit or normalized
marginal action efficiency. The donation ablation compares complete service
outcomes; native paired-action credits are needed for within-search donation
efficiency analyses.
