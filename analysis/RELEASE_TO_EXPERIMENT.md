# Release-to-experiment map

The manuscript contains several experiments with different implementations, case cohorts and statistical designs. They are not pooled. The exact source hashes, input paths and input hashes are in `release_to_experiment.json`; `analysis_inputs.json` additionally binds every expected comparison table used by the reanalysis adapter.

## Versioned scientific releases

| Label used below | Scientific identifier | Recommended source archive | Extracted folder |
|---|---|---|---|
| Historical | `abobft-review-completion-20261128-v1` | `portable_scientific_release002.zip` | `portable_scientific_release001/` |
| Controls | `abobft-review-controls-20261128-v1` | `portable_review_extension002.zip` | `portable_review_extension001/` |
| Supporting | `abobft-supporting-studies-20261128-v1` | `supporting_source_inputs001.zip` | `supporting_source_inputs001/` |
| Diagnostic | `abobft-honing-guidance-20261128-v1` | `diagnostic_complete001.zip` | `diagnostic_complete001/` |

The `002` source ZIPs correct specification prose, not scientific source or data. They retain the v1 scientific manifests and the original internal folder names. Seven companion ZIPs, including the complete journals, preserve 14,484 original journals. These are local identifiers, not repository DOIs. Exact ZIP digests and byte counts are in `ARCHIVE_VERIFICATION.json` and `archives.sha256`.

## Main and additional control experiments

For concise paths, `P` below denotes `files/home/taufik/abobft_hierarchical/revisions/` **inside the extracted release**. Every study directory contains `plan.json`, `freeze.json`, `terminal.json` and `audit.json`. Its plan identifies the source snapshot, seeds, method assignments and fixed input hashes. Absolute paths retained in these original plans are provenance; the tested wrappers resolve checked relative copies.

| Study / adapter campaign | Release | Independent cases | Executed assignments | Study directory after P | Inspectable case data and expected outputs |
|---|---|---:|---|---|---|
| Reconfiguration objective / `reconfiguration_validation` | Historical | 48 | 1,536 service episodes = 48 × 8 methods × 2 stopping criteria × 2 workloads | `transition_aware_search_20261122/validation001/` | Reviewer `data/reconfiguration_validation/episodes.csv`; recompute 768 method–case–criterion means, 14 contrasts and 672 paired differences. Two workloads are averaged within case. |
| Cooperation development / `cooperation_development` | Historical | 24 | 120 service + 240 snapshot = 360 | `coherent_cooperation_20261124/development001/` | Archived `metrics.csv`; `summary.csv`, empty descriptive `comparisons.csv`. |
| Independent cooperation / `cooperation_validation` | Historical | 48 | 384 service + 768 snapshot = 1,152 | `coherent_cooperation_20261124/validation001/` | Archived `metrics.csv`; `summary.csv`, 21 `comparisons.csv` rows, 1,008 `paired_endpoints.csv` rows. |
| Higher-load cooperation / `cooperation_stress` | Historical | 12 | 36 service | `coherent_cooperation_20261124/stress001/` | Archived `metrics.csv`; summary and 2 descriptive contrasts. |
| Architecture controls / `review_controls` | Controls | 48 | 288 service + 384 snapshot = 672 | `review_completion_20261128/controls001/` | Archived `metrics.csv`; `analysis001/means.csv` and 11 `comparisons.csv` rows. |
| Parameter sensitivity / `review_sensitivity` | Controls | 24 | 24 × 3 methods × 7 settings = 504 service | `review_completion_20261128/sensitivity001/` | Archived `metrics.csv`; 126 paired condition changes, 14 descriptive method comparisons and means. |
| Repeated executions / `review_timing` | Controls | 12 | 12 × 4 methods × 5 executions = 240 service | `review_completion_20261128/timing001/` | Archived `metrics.csv`; 48 case-method averages, 192 variation rows, 3 descriptive contrasts and means. |

The last three campaigns contain the previously reported **1,416 new runs**, not 1,416 independent cases. The controls use a separate 48-case cohort from the cooperation experiment. CPU time and objective function evaluations are separate stopping criteria. Service latency charges elapsed selection time and modeled transition costs, rather than treating the soft CPU stopping limit as the entire charged interval.

The `README.md` provides one executable command for each campaign. All seven commands were tested outside the original workspace. `reanalyse.py` invokes the exact original report functions and checks the expected results; it does not run the optimizer. Case/episode tables are also copied into the compact reviewer bundle for direct inspection. Historical per-case revocation endpoints are in `data/historical_record_endpoints/all_case_endpoints.csv`, with an extraction receipt and the original data dictionary in `prior_verification/`.

## Source freezes and input construction

The full digests are machine-readable in the JSON index. The short prefixes here are navigation aids, not replacements for full hash checks.

| Campaign | Original freeze SHA-256 prefix | Fixed input files |
|---|---|---:|
| Reconfiguration validation | `c73efdbbe30bafc5` | 96 public/future files |
| Cooperation development | `0919922bc44de5da` | 72 public/future/snapshot files |
| Cooperation validation | `b7a712427de707db` | 144 public/future/snapshot files |
| Higher-load cooperation | `57b47ed18c62ca41` | 24 public/future files |
| New architecture controls | `6f222ad0fa363802` | 144 public/future/snapshot files |
| Sensitivity | `3fe039ef74f17d6c` | 336 condition-specific public/future files |
| Repeated timing | `c93cbd78f3a120e7` | 24 public/future files reused across the five repetitions |

The historical release binds 85 distinct scientific files across its four campaigns; the controls release binds 68. Per-campaign source sets are recorded separately, so implementation versions are not inferred from a manuscript revision number. The input generators and complete generated workload traces are preserved. Reviewers need not regenerate random inputs before replaying an original assignment.

## Retrospective forecast diagnostic in Revision011

`forecast_diagnostics/forecast_diagnostics.py` and `ANALYSIS_PLAN.md` derive the new diagnostic from all 240 adaptive service journals in `controls001`: the same 48 cases, five methods and 960 decisions. The static comparator and 384 snapshot searches are outside this diagnostic's scope. This adds analysis of existing outcomes, **not** new native runs or independent cases.

`forecast_diagnostics/analysis001/RECEIPT.json` binds the script, plan, all 240 original journal hashes and the four output tables: `decision_rows.csv`, `case_errors.csv`, `error_summary.csv` and `elapsed_time_summary.csv`. `INTERPRETATION.md` distinguishes clock origins and shared-model handover consistency from predictive validation. Its exact executable command against the full extracted controls archive is in `README.md`.

## Earlier supporting studies and their narrower portability scope

The three supporting studies preserve every source file, fixed input, plan, result and journal. Their original source verifiers run after extraction. Their scientific report programs contain historical absolute paths and have **not** been newly verified after relocation. The commands below document the original interfaces; they require the original layout or a separately validated adapter. They must write to a new output directory, never into a completed archived report.

| Study | Cases | Search/service assignments and journals | Exact original report entrypoint | Expected case/comparison tables |
|---|---:|---|---|---|
| Bounded family study | 150 | 2,100 search assignments + 2,100 service replay journals | `files/mnt/hdd/taufik_abobft_family_efficiency_20261103/adaptive_report.py --campaign CAMPAIGN --output NEW_REPORT` | Under that study's `validation001/report001/`: `case_results.csv`, `comparisons.csv`, `paired_effects.csv` |
| Fixed-topology and fixed-size restrictions | 60 | 1,320 search assignments + 1,320 replay journals | `P/architecture_neighborhood_20261114/report.py --campaign CAMPAIGN --output NEW_REPORT` | `validation001/report001/case_results.csv`, `comparisons.csv`, `paired_effects.csv` |
| Handover preparation | 12 | 144 service journals | `P/bulk_handover_preparation_20261114/analysis/service_report.py --output CAMPAIGN --report-name NEW_REPORT` | `development001/service_report001/case_means.csv`, `paired_contrasts.csv`, `paired_case_differences.csv` |
| Honing × path guidance | 30 | 1,500 search + 1,500 replay journals | `files/mnt/hdd/taufik_abobft_honing_guidance_20261103/report.py --campaign CAMPAIGN --output NEW_REPORT` | Original nested `Babirusa_Honing_Guidance_Factorial_20261103.zip`: `report/cases.csv`, `report/paired_tests.csv`, `report/paired_effects.csv`, `report/aggregate.csv` |

For Supporting, run `python3.12 -I verify_supporting.py` inside the extracted source folder; add `--full` after merging `complete_supporting_journals001.zip`. For Diagnostic, run `python3.12 -I verify_archive.py --full` inside `diagnostic_complete001/`. The latter includes all original journals in one ZIP and embeds public cases and future traces in its frozen plan. These commands verify exact preservation; they do not establish a fresh numerical execution or repeat physical CPU timings.

## Review boundary

The package supports inspection of the scientific implementation and independent checking of saved calculations. It does not demonstrate shared-hub CPU contention, empirical handover calibration, secure live membership transitions, a new agreement protocol, parallel optimizer execution or authenticated remote revocation enforcement. The manuscript's local-search comparisons remain unresolved. No access URL is invented or treated as available before actual deposition.
