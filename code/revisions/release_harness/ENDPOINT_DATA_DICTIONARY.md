# Completed endpoint tables

The seven CSV files under `case_endpoints001/` are derived from original immutable service journals. `EXTRACTION_RECEIPT.json` records each source hash and output hash. `FINAL_RELEASE_BINDING.json` connects those unchanged data to the final portable manifest after wrapper-only development. `ORIGINAL_CASE_TABLE_COMPARISON.json` verifies the old reconfiguration case means exactly.

- `cooperation_validation_case_endpoints.csv`: 384 rows, one for each of 48 independent cases and eight methods.
- `cooperation_development_case_endpoints.csv`: 120 rows, one for each of 24 development cases and five methods.
- `cooperation_stress_case_endpoints.csv`: 36 rows, one for each of 12 higher-load cases and three methods.
- `reconfiguration_validation_case_endpoints.csv`: 1,536 episode rows, with two workload conditions and two search-budget conditions retained separately.
- `reconfiguration_case_means.csv`: 768 case/method/budget rows; each averages the ordinary and boundary-burst workload episodes within the same case. These are the case means underlying the old principal comparison.
- `all_case_endpoints.csv`: all 2,076 episode rows together, retaining campaign identity.
- `case_weighted_summary.csv`: method means with equal weight per independent case within each study and budget condition. Experiments are not pooled.

Every latency is in milliseconds from the original record's issue time to its indicated layer's finality. The endpoints are cumulative: global visibility includes the preceding local and regional path. `revocation_mean_ms` averages only original `kind=revoke` records. Missing global visibility contributes 8000 ms; observed delays are capped at 8000 ms. The p95 value uses ordinary linearly interpolated empirical quantiles. `revocations_offered`, `revocation_completed`, and `revocation_timely` preserve their denominators and counts. `revocation_completion_fraction` and `revocation_timely_fraction` are episode proportions, not independent record-level replicates. The latter requires observed global visibility within 8000 ms of issue.

`job` identifies the original assignment; `case` identifies the generated network case; `arm`, `method`, `workload`, and `allowance` identify the original design. `site_count`, `profile`, `duration_ms`, `load_multiplier`, and `replicate` retain scenario information. `raw_sha256` and `raw_original_path` locate the exact journal in the release manifest. Absolute original paths are provenance identifiers, not required filesystem locations.

Global visibility of a revocation record is an application dissemination endpoint. It is not a measurement of relying-party enforcement, certificate checking by external clients, or Byzantine-safe live membership replacement.
