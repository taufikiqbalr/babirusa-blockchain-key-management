# Statistical plan: cooperation with the original common framework

This plan is fixed before the second development cohort is executed. The first
24-case development cohort motivated removal of the shared neighborhood and
pressure changes; its observations do not enter the new estimates. The two
candidate implementations remain unchanged. The study is development followed
by conditional fresh confirmation, not retrospective confirmation.

## Cases and candidate selection

Development comprises 24 paired cases, two in each of 12 strata defined by
8/16 sites, balanced/hotspot/mobile traffic and load multipliers 1/2. Ten methods
are declared in PLAN.md. All native runs must finish before comparative analysis.

Candidate order is `early_narrow`, then `branch_narrow`. Reference is
`legacy_babirusa`; the additional local-control reference is `matched_local`.
The analysis configuration calls the latter field `shared_reference` for
compatibility with the existing implementation, but no new shared framework
change is enabled in this study. An eligible candidate requires:

- At least 1% lower arithmetic mean global visibility delay than original Babirusa.
- No higher arithmetic mean global visibility delay than matched local search.
- No lower completed-record count in any case than either reference.

Choose at most one eligible candidate by lower global mean, followed by lower
elapsed selection time for mean ties within 1e-9 ms, then declared candidate
order. Report all unsuccessful variants. Development analysis has descriptive
paired intervals but no confirmatory p-values. If no candidate qualifies,
retain original Babirusa and do not run the planned confirmation cohort.

Confirmation consists of 48 fresh cases, four per stratum, with the selected
candidate and eight controls (nine methods, 432 runs). The fixed sample size is
a resource-constrained paired design, not a power guarantee for a 1% effect.
No candidate tuning, sample-size extension or outcome-based exclusion follows
the confirmation freeze. Seed namespaces and source hashes are in plan.json.

## Endpoints

The primary endpoint is mean global key-record visibility delay within each
case, then an equal-weight arithmetic mean across cases. Completed records
contribute global completion time minus issuance. Unfinished records contribute
terminal observation cutoff minus issuance, a lower bound; they are never
dropped and completion is reported alongside latency. A lower delay with lower
completion is not accepted as a service gain.

The secondary endpoint uses the same rule for revocation records. Tier
visibility, upper-tail delay, selection time, drainage, handover, evaluations,
family activations, donor admissions and completed transfers are diagnostics.
Counts of records, decisions or donor events do not increase the independent
sample size. Native CPU time influences operator scheduling; measured elapsed
time is charged to service, and the two are not interchangeable.

## Paired estimation and confirmation tests

For focal mean A and comparator mean B, relative reduction is 100(B-A)/B.
Positive values favor the focal method. Unrounded case values determine effects.
Pointwise 95% percentile intervals use 19,999 paired bootstrap resamples within
the 12 strata, preserving equal case weights. They are not simultaneous intervals.

Confirmation uses two-sided paired sign-flip tests with 99,999 random sign
vectors, absolute mean paired difference, and finite-simulation correction
(extreme+1)/100000. This inference assumes exchangeability/symmetry of paired
differences under the null. Holm adjustment at alpha=0.05 applies to all eight
focal contrasts in the global-delay family. All eight revocation contrasts form
a separate secondary family. The dynamic implementation uses the full declared
comparator list, not a subset selected from favorable outcomes.

A positive Holm-significant contrast, a reduction of at least 1% and no
per-case completion loss are required for a practically meaningful gain under
this plan. Significance alone is not practical importance. An interval crossing
zero does not establish equivalence. A statement that improvement exceeds 1%
requires the pointwise interval's lower bound to exceed 1%, explicitly retaining
that pointwise qualification. Development intervals are never substituted for
confirmation tests.

## Integrity and artifacts

All methods use identical signed workloads, public observations and future
environment traces within a case, the same resource and safety constraints,
the common full objective, and the unchanged installation gate. The optimizer
does not receive future traces. All selection and transition costs remain
charged. All case results and all contrasts are reported regardless of direction.

The analyzer requires the complete case-method matrix, 12 balanced strata,
matching assignments and raw-journal hashes. Original scientific code and
data remain immutable. Technical failures are recorded separately; a shared
scientific correction requires a documented affected-campaign rerun, never
selective replacement based on performance. Parser-only corrections preserve
original files, record exact differences and rerun the full analysis.

The experiment plan, selection receipt, original and new source hashes, inputs,
per-case endpoints, per-record revocations, controller diagnostics, execution
environment and replay receipts are retained. CPU timing claims remain limited
to the tested shared-host implementation. Replaying saved clocks verifies
accounting but is not independent physical timing replication.
