# Independent confirmation results review

**No confirmation comparison establishes a service advantage after Holm correction. Retain the original method; no further tuning or sample expansion is justified by these results.**

The frozen 48-case, 432-run confirmation is complete. This independent review reproduces all 153 summary means and all 16 paired effect estimates, bootstrap intervals, sign-flip p-values, Holm adjustments and published claim flags from the case table. Development data are used only to verify the pre-confirmation selection history; they do not enter any confirmation estimate or test.

**Primary global-delay gains meeting the corrected significance, at least 1% point estimate and completion requirements:** none.

**Secondary revocation-delay gains meeting the same requirements in their separate correction family:** none.

## Integrity and selection history

The complete matrix is 48 independent cases × nine methods, with four cases in each of the twelve declared 8/16-site × balanced/hotspot/mobile × load1/2 strata. All case seeds, assignments, offered counts and paired physical-core assignments match the frozen plan. All 432 status assignments and their recorded journal hashes match the analysis receipt. All 115 currently installed scientific source hashes and all prior-plan hash bindings match the freeze. Plan creation and freeze precede native execution. All arms retain the original neighborhood/controller switches; the balanced and pressure extensions remain disabled.

The confirmation manifest binds the development selection receipt by SHA-256. Independently reevaluating the development rule again selects only `branch_narrow`; `early_narrow` is ineligible. The selected source bindings are unchanged in confirmation. The 48 confirmation public-case seeds are disjoint from the 24 development seeds. The selected method was therefore fixed before this cohort; no candidate is reselected using confirmation results. A separate namespace audit reconstructs 297 proposed seed values against 5,444 seeds in 22 prior plans, finding zero forbidden collisions; only seven explicitly allowed warmup/analysis values overlap the development declaration. Chronology uses recorded local timestamps and hash bindings, not an external timestamp attestation.

Every method completes all 1,030,920 offered records across its 48 cases, including all 343,640 revocations. All 432 case and 1,296 operation completion fractions are 1.0. Both total and revocation-specific per-case completion constraints pass for every comparison. This separately addresses the analyzer’s use of total completion for both endpoint-family flags.

This review validates tables and metadata, without re-reading all large native journals. The separate full controller/service replay is still running at review time. Saved-clock replay checks accounting and decisions; it does not recreate independent native performance timing.

## All-method confirmation means

Means give each independent case equal weight. Lower latency is better. Selection, drain and handover are cumulative milliseconds per run; they are not additive components of per-record mean delay.

| Method | Global mean ms | Revocation mean ms | Selection ms/run | Drain ms/run | Handover ms/run | Complete cases |
|---|---:|---:|---:|---:|---:|---:|
| `matched_local` | 671.6379 | 672.3527 | 275.22 | 79.29 | 109.17 | 48/48 |
| `branch_narrow` | 671.6836 | 671.8949 | 327.48 | 77.96 | 114.75 | 48/48 |
| `legacy_babirusa` | 671.7855 | 671.8315 | 272.88 | 40.30 | 100.55 | 48/48 |
| `branch_local_control` | 675.5503 | 675.9142 | 310.20 | 93.84 | 134.62 | 48/48 |
| `greedy` | 676.8960 | 676.8067 | 294.78 | 170.26 | 128.87 | 48/48 |
| `memetic_ga` | 685.1177 | 685.1638 | 306.50 | 100.61 | 140.86 | 48/48 |
| `ga` | 685.1472 | 684.5527 | 323.50 | 161.53 | 161.77 | 48/48 |
| `gwo` | 686.6073 | 687.2339 | 341.46 | 168.56 | 178.30 | 48/48 |
| `pso` | 689.2798 | 689.9558 | 361.03 | 186.29 | 155.72 | 48/48 |

## All sixteen confirmation comparisons

The focal method is `branch_narrow`. Reduction is comparator minus focal, so positive values favor branch. Relative reduction is the ratio of the two case-weighted means. Each endpoint uses its own full eight-comparator Holm family. All intervals below are pointwise 95% paired stratified bootstrap intervals, not simultaneous intervals.

### Primary global visibility

| Comparator | Reduction ms | Reduction % [pointwise 95% CI] | Raw p | Holm p | Practical gain? | Pointwise lower bound >1% with supported gain? |
|---|---:|---:|---:|---:|---|---|
| `legacy_babirusa` | +0.1019 | +0.0152 [-2.2681, +1.7557] | 0.99576 | 1.00000 | No | No |
| `matched_local` | -0.0458 | -0.0068 [-2.3070, +1.7881] | 0.99775 | 1.00000 | No | No |
| `branch_local_control` | +3.8667 | +0.5724 [-0.0866, +1.2444] | 0.14870 | 0.74350 | No | No |
| `greedy` | +5.2124 | +0.7700 [-1.4813, +2.8845] | 0.53977 | 1.00000 | No | No |
| `memetic_ga` | +13.4340 | +1.9608 [-0.6688, +4.3934] | 0.20546 | 0.82184 | No | No |
| `ga` | +13.4636 | +1.9651 [+0.1310, +3.6783] | 0.05276 | 0.31656 | No | No |
| `pso` | +17.5962 | +2.5528 [+0.4035, +4.7431] | 0.03399 | 0.25096 | No | No |
| `gwo` | +14.9237 | +2.1735 [+0.3851, +3.7628] | 0.03137 | 0.25096 | No | No |

### Secondary revocation visibility

| Comparator | Reduction ms | Reduction % [pointwise 95% CI] | Raw p | Holm p | Practical gain? | Pointwise lower bound >1% with supported gain? |
|---|---:|---:|---:|---:|---|---|
| `legacy_babirusa` | -0.0634 | -0.0094 [-2.3264, +1.7649] | 0.99691 | 1.00000 | No | No |
| `matched_local` | +0.4578 | +0.0681 [-2.3390, +1.9228] | 0.97596 | 1.00000 | No | No |
| `branch_local_control` | +4.0193 | +0.5946 [-0.1188, +1.3176] | 0.16473 | 0.82365 | No | No |
| `greedy` | +4.9118 | +0.7257 [-1.6216, +2.9017] | 0.57943 | 1.00000 | No | No |
| `memetic_ga` | +13.2689 | +1.9366 [-0.7514, +4.3062] | 0.20382 | 0.82365 | No | No |
| `ga` | +12.6579 | +1.8491 [+0.0076, +3.5332] | 0.07290 | 0.43740 | No | No |
| `pso` | +18.0609 | +2.6177 [+0.4541, +4.8859] | 0.03198 | 0.24072 | No | No |
| `gwo` | +15.3390 | +2.2320 [+0.4108, +3.8569] | 0.03009 | 0.24072 | No | No |

## Why positive pointwise intervals do not imply a confirmed gain

The global-delay bootstrap intervals for GA, PSO and GWO are respectively +0.8924 to +25.3285 ms, +2.7528 to +33.1000 ms, and +2.6406 to +25.9675 ms. Their raw sign-flip p-values are 0.05276, 0.03399 and 0.03137; the corresponding Holm-adjusted p-values are 0.31656, 0.25096 and 0.25096. These results are internally consistent and were independently reproduced.

The pointwise stratified percentile bootstrap interval is **not an inversion of the paired sign-flip test**. The two procedures use different resampling constructions, so a positive percentile interval can coexist with a raw sign-flip p-value at or above 0.05, as for GA. Holm then adjusts all eight comparisons within the endpoint family. Thus the positive unadjusted intervals for PSO and GWO do not override their nonsignificant corrected tests. The same distinction applies to the revocation family. None of these generic-comparator pointwise relative lower bounds exceeds 1%, either.

## Supported and unsupported interpretations

- **Global versus `legacy_babirusa`:** no Holm-corrected evidence of a difference; numerical reduction +0.0152% does not establish a service gain or equivalence.
- **Global versus `matched_local`:** no Holm-corrected evidence of a difference; numerical reduction -0.0068% does not establish a service gain or equivalence.
- **Global versus `branch_local_control`:** no Holm-corrected evidence of a difference; numerical reduction +0.5724% does not establish a service gain or equivalence.
- **Global versus `greedy`:** no Holm-corrected evidence of a difference; numerical reduction +0.7700% does not establish a service gain or equivalence.
- **Global versus `memetic_ga`:** no Holm-corrected evidence of a difference; numerical reduction +1.9608% does not establish a service gain or equivalence.
- **Global versus `ga`:** no Holm-corrected evidence of a difference; numerical reduction +1.9651% does not establish a service gain or equivalence.
- **Global versus `pso`:** no Holm-corrected evidence of a difference; numerical reduction +2.5528% does not establish a service gain or equivalence.
- **Global versus `gwo`:** no Holm-corrected evidence of a difference; numerical reduction +2.1735% does not establish a service gain or equivalence.
- **Revocation versus `legacy_babirusa`:** no Holm-corrected evidence of a difference; numerical reduction -0.0094% does not establish a service gain or equivalence.
- **Revocation versus `matched_local`:** no Holm-corrected evidence of a difference; numerical reduction +0.0681% does not establish a service gain or equivalence.
- **Revocation versus `branch_local_control`:** no Holm-corrected evidence of a difference; numerical reduction +0.5946% does not establish a service gain or equivalence.
- **Revocation versus `greedy`:** no Holm-corrected evidence of a difference; numerical reduction +0.7257% does not establish a service gain or equivalence.
- **Revocation versus `memetic_ga`:** no Holm-corrected evidence of a difference; numerical reduction +1.9366% does not establish a service gain or equivalence.
- **Revocation versus `ga`:** no Holm-corrected evidence of a difference; numerical reduction +1.8491% does not establish a service gain or equivalence.
- **Revocation versus `pso`:** no Holm-corrected evidence of a difference; numerical reduction +2.6177% does not establish a service gain or equivalence.
- **Revocation versus `gwo`:** no Holm-corrected evidence of a difference; numerical reduction +2.2320% does not establish a service gain or equivalence.

Legacy Babirusa, ordinary matched local and the second-local continuation remain substantive comparisons regardless of which generic optimizer contrasts pass. Branch versus second-local is the matched donor-policy comparison, including screening cost and resulting trajectories. Branch versus legacy changes initialization, cooperation scheduling and transfer policy jointly. Comparisons against GA, PSO and GWO also include differences in their declared proposal generators; they cannot by themselves establish a causal benefit from cooperation.

## Independent statistical reproduction

The implementation was not imported into this review. The review independently generated 19,999 paired stratified resamples using a concatenated 48-index matrix and reproduced 99,999 sign flips with an algebraically equivalent Bernoulli-matrix calculation. It reconstructed Holm adjustment separately for the eight global and eight revocation p-values. Seed2631960100 and the frozen comparator/endpoint offsets were retained to make exact Monte Carlo verification possible. All values and claim flags match; the maximum interval discrepancy is 3.41e-13, attributable to floating-point summation order.

The decision rules are distinct: corrected p<0.05 establishes a statistically resolved difference; a positive difference plus no per-case completion loss establishes supported service gain; a relative point estimate≥1% adds the practical criterion. A statement that improvement exceeds1% additionally requires a pointwise relative interval lower bound>1%, while retaining the pointwise qualification. A favorable unadjusted p-value or a pointwise interval excluding zero does not replace Holm correction. Sign-flip validity assumes exchangeability/symmetry of paired differences under the null.

## Complete case evidence and limits

All 48 cases and their nine unrounded method endpoints are retained in [CONFIRMATION_RESULTS_REVIEW.json](CONFIRMATION_RESULTS_REVIEW.json), together with paired differences, seeds, bootstrap limits, sign-flip extreme counts, raw/adjusted p-values, completion checks and artifact hashes. No case was removed and no optimizer, threshold, sample size or frozen result was changed.

No comparison meets the declared corrected criteria in this confirmation. These results support only the comparisons that meet their declared criteria. Preserve unsupported results alongside supported ones; do not tune or extend this completed confirmation to obtain a favorable result. The contribution remains Level2 architecture selection in the tested simulation and shared-host implementation, not a new BFT agreement protocol or a physically deployed distributed system.

Frozen inputs and analysis: `/mnt/hdd/taufik_cooperation_isolation_20261201/confirmation001`. Statistical plan: [statistical_plan.md](../statistical_plan.md). No development estimate is pooled into this report’s confirmation results.
