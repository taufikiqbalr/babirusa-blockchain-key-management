# Retrospective prediction and execution diagnostics

All 240 adaptive service runs from the existing 48-case architecture-control study were retained, covering 960 decisions, 561 installed switches and 399 retentions. This is a descriptive analysis of saved records, not a new simulation or confirmatory test. Each journal was checked against its frozen completion-record hash. All cohort means and completion counts were reconstructed from original record timestamps.

## Selected-action global latency

Each method has 48 cases and 192 forecast intervals. Errors are forecast minus observed, in milliseconds: a negative bias means the forecast mean is below the executed mean. The four interval means receive equal weight within case. These diagnostic means therefore differ slightly from the primary service endpoint, which weights all original records within case. Every cohort completed within eight seconds, so the observation cap has no effect here.

| Method | Forecast mean (ms) | Observed interval mean (ms) | Bias (ms) | MAE (ms) | RMSE (ms) |
|---|---:|---:|---:|---:|---:|
| Babirusa | 580.644 | 588.644 | -8.000 | 33.715 | 46.661 |
| Matched local search | 579.608 | 592.849 | -13.241 | 34.324 | 46.828 |
| Greedy | 591.785 | 600.117 | -8.332 | 39.203 | 62.655 |
| GA | 594.941 | 599.564 | -4.623 | 33.396 | 46.438 |
| Guided memetic GA | 586.154 | 602.280 | -16.127 | 38.093 | 57.652 |

## Drain discrepancy after initialization

Predictions refer to residual drain at internal gate entry; executed drain starts after the longer outer selection interval. Their difference is an operational discrepancy across those time origins. The 240 initial switches have zero forecast and observed drain and are reported separately in the CSV. The table below includes all 321 later switches, averaging within each contributing case before averaging across cases. Its method-specific subsets are not matched comparative tests.

| Method | Contributing cases | Later switches | Bias (ms) | MAE (ms) | RMSE (ms) |
|---|---:|---:|---:|---:|---:|
| Babirusa | 37 | 63 | -57.030 | 126.870 | 200.921 |
| Matched local search | 35 | 58 | -56.580 | 161.791 | 267.269 |
| Greedy | 36 | 56 | -154.051 | 243.183 | 485.612 |
| GA | 44 | 72 | -87.666 | 191.134 | 298.466 |
| Guided memetic GA | 44 | 72 | -158.785 | 252.869 | 420.587 |

## Timing boundary and modeled handover

Outer charged selection time minus elapsed internal controller time at gate entry includes both setup before the internal clock and processing after its sample. The whole outer interval is charged to service. Values below are per decision, not per service episode or per record.

| Method | Mean difference (ms) | Median (ms) | Maximum (ms) |
|---|---:|---:|---:|
| Babirusa | 7.324 | 6.891 | 37.978 |
| Matched local search | 7.492 | 6.793 | 54.870 |
| Greedy | 7.423 | 6.763 | 47.512 |
| GA | 7.712 | 7.102 | 66.842 |
| Guided memetic GA | 8.113 | 7.057 | 72.819 |

Forecast and charged handover agree exactly for all 561 switches because they share the same nominal synthetic model. This is accounting consistency, not physical validation. No rejected candidate is executed counterfactually in these records, so candidate-ranking accuracy cannot be determined. Forecast and execution discrepancies do not validate shared-hub CPU contention, which the event model does not implement.

These observations do not alter the published primary service means or their inference. No fitted correction, hypothesis test, new timing measurement or superiority claim was introduced. Full decision and case rows, including initial and retained decisions, are in this directory. See `../INTERPRETATION.md` for the post-execution source-based clarification of time origins.
