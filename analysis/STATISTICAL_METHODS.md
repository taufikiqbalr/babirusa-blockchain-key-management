# Inspectable statistical definitions

These definitions describe the executed analyses. The reviewer adapter calls the unchanged archived functions; it does not substitute a new analysis or add comparisons. All case-level results remain separate by experiment.

## Endpoints and effects

The global endpoint averages the delay of **every original offered key record** in a service episode. A record without global visibility by the observation cutoff, or with a delay above 8,000 ms, contributes 8,000 ms. Completed earlier records contribute their nonnegative issue-to-global-visibility delay. Revocation latency applies the same rule to every offered revocation record. This endpoint measures visibility of the commitment, not enforcement of revocation by relying parties.

Records, controller decisions, donor events, workloads and repeated executions are not independent cases. The historical reconfiguration study first averages its two workloads within each case, method and stopping criterion. The repeated-timing study first averages all five executions within each case and method. The other principal comparisons have one endpoint per case, method and condition.

For lower-is-better service latency, the paired difference is `d_i = control_i - Babirusa_i`; positive values favor Babirusa. Reported relative reduction is `100 * (mean(control) - mean(Babirusa)) / mean(control)`. It is a ratio of case means, **not** the mean of casewise percentages. Arithmetic uses unrounded values.

For snapshot search, each case's objective reduction is `100 * (initial score - best eligible score) / initial score`. The selected endpoints distinguish the best result within the stopping allowance from the returned result. Differences between methods' reduction percentages are **percentage points**. A maximum allowance is not an assertion that every invocation used every allowed function evaluation.

## Pointwise stratified intervals

The cooperation and new-control analyses use case-paired, pointwise 95% stratified t intervals. Strata are site count × traffic profile × offered-load multiplier. If stratum h contains n_h of N cases, let `w_h = n_h/N`, and let `s_h^2` be its sample variance of the paired differences. Then

```text
mean difference = sum_h w_h * mean_h(d)
V = sum_h [w_h^2 * s_h^2 / n_h]
nu = V^2 / sum_h [(w_h^2 * s_h^2 / n_h)^2 / (n_h - 1)]
interval = mean difference ± t_(0.975, nu) * sqrt(V)
```

At least two observed cases per stratum are needed. The cooperation report returns an explicit unavailable-interval status otherwise; the extension refuses an undersized stratum. Zero observed variance is flagged and does not establish zero population variability. These are approximate pointwise intervals, **not** multiplicity-adjusted confidence regions. A pointwise interval can exclude zero while a Holm-adjusted comparison remains unresolved.

The sensitivity study uses the same pointwise intervals for paired condition-minus-nominal changes and method differences. Its contrasts are descriptive; there is no additional superiority-testing family. Positive condition changes increase the measured metric. The repeated-timing study uses an ordinary paired t interval with 11 degrees of freedom after averaging five executions within each of its 12 cases. Within-case coefficients of variation and ranges describe execution variability; they are not confidence intervals for a paired mean.

## Historical reconfiguration intervals

The older reconfiguration-objective study retains its original **20,000 stratified bootstrap resamples** of independent cases. Strata are profile × site count × duration. Both workload endpoints have already been averaged within each case. The 2.5th and 97.5th percentiles summarize paired absolute effects and the ratio-of-means relative effects. These are pointwise percentile intervals; they are not replaced with the later t-interval method.

## Sign-flip tests and finite-simulation correction

For the declared principal contrasts, the statistic is the absolute paired mean `T = abs(mean(d))`. Each Monte Carlo draw independently assigns a sign from {-1,+1} to each case difference. With B = 99,999 draws and K randomized absolute means at least as large as the observed statistic (the implementation includes a 1e-12 floating-point tolerance), the two-sided p-value is:

```text
p = (K + 1) / (B + 1)
```

The +1 correction prevents a zero Monte Carlo p-value. It is not a multiple-testing correction. Case pairing alone does not justify sign flipping: interpretation requires independent cases and sign symmetry or method-label exchangeability under the null. The cooperation utility also supports exact enumeration for 16 or fewer cases; its 12-case higher-load study is descriptive and does not invoke a new confirmatory family.

Original RNG seeds, draw batching and integer dtypes are retained in the archived functions. Those details can affect the exact finite Monte Carlo realization, so the adapter calls the original functions rather than silently changing their implementation.

## Declared Holm families

For m p-values in a declared family, sorted p-values are multiplied by their remaining family sizes; adjusted values are the cumulative maximum, truncated at 1, then restored to original order. The criterion is adjusted p < 0.05. A positive effect is additionally needed to support an advantage. An unresolved comparison is not equivalence.

| Experiment | Family | Comparisons |
|---|---|---:|
| Historical reconfiguration | Primary: greedy, matched local search, steady-state objective, each under both stopping criteria | 6 |
| Historical reconfiguration | Secondary: GA, PSO, GWO, no Family cooperation, each under both stopping criteria | 8 |
| Independent cooperation | Primary service: paired cooperation and matched local search | 2 |
| Independent cooperation | Secondary service: greedy, GA, PSO, GWO | 4 |
| Independent cooperation | Secondary search: those six comparators under both stopping criteria | 12 |
| Independent cooperation | Transfer attribution in service: two-step local continuation | 1 |
| Independent cooperation | Transfer attribution in search: two-step local continuation under both stopping criteria | 2 |
| New architecture controls | Service: unchanged initial architecture, guided memetic GA, matched local search, greedy, GA | 5 |
| New architecture controls | Search: guided memetic GA, matched local search and GA under both stopping criteria | 6 |

There is no joint correction across all these historically distinct families. Development, higher-load, sensitivity and repeated-execution summaries remain descriptive. The newer study's 1% service and 0.5-percentage-point search reference effects do not establish that a confidence bound exceeds either target. A significant nonzero effect and a practically large lower confidence bound are different claims.

## Exact implementation locations

Locations below are relative to the extracted scientific release. The `files/home/taufik/...` prefixes preserve provenance inside the archive; their original absolute locations are not needed by the tested reanalysis adapter.

| Scope | Archived report and functions |
|---|---|
| Reconfiguration | `files/home/taufik/abobft_hierarchical/revisions/transition_aware_search_20261122/analysis/experiment_report.py`: `aggregate_cases`, `contrasts`, `paired_interval`, `sign_flip`, `holm` |
| Cooperation | `files/home/taufik/abobft_hierarchical/revisions/coherent_cooperation_20261124/analysis/report.py`: `summarize_endpoints`, `comparisons`, `estimate`, `sign_flip`, `holm` |
| New controls and diagnostics | `files/home/taufik/abobft_hierarchical/revisions/review_completion_20261128/analysis/review_report.py`: `controls_comparisons`, `sensitivity_effects`, `average_repetitions`, `timing_effects` |
| New study's t intervals and sign flips | `files/home/taufik/abobft_hierarchical/revisions/journal_chart_extension_20261122/analysis/service_report.py`: `stratified_t_interval`, `sign_flip`, `holm` |

The source manifests bind all these files. `analysis_inputs.json` binds the expected tables and supplementary historical episode tables. `verification/relocated002/` records every regenerated table check with original-project and `/mnt/hdd` reads denied. This verifies reproducible statistical reporting from saved case data; it does not establish predictive accuracy of the physical model or reproduce fresh CPU speed.
