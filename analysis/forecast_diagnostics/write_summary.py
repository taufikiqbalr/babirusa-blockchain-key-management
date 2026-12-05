"""Format verified retrospective tables; does not execute or fit a model."""
import csv
import hashlib
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parent
OUT = ROOT / "analysis001"
LABELS = {"coherent_sequential": "Babirusa", "matched_local": "Matched local search",
          "greedy": "Greedy", "ga": "GA", "memetic_ga": "Guided memetic GA"}
receipt = json.loads((OUT / "RECEIPT.json").read_text())
for name, expected in receipt["output_sha256"].items():
    assert hashlib.sha256((OUT / name).read_bytes()).hexdigest() == expected, name
with (OUT / "error_summary.csv").open() as f:
    errors = list(csv.DictReader(f))
with (OUT / "elapsed_time_summary.csv").open() as f:
    clocks = list(csv.DictReader(f))
lines = ["# Retrospective prediction and execution diagnostics", "",
         "All 240 adaptive service runs from the existing 48-case architecture-control study were retained, covering 960 decisions, 561 installed switches and 399 retentions. This is a descriptive analysis of saved records, not a new simulation or confirmatory test. Each journal was checked against its frozen completion-record hash. All cohort means and completion counts were reconstructed from original record timestamps.", "",
         "## Selected-action global latency", "",
         "Each method has 48 cases and 192 forecast intervals. Errors are forecast minus observed, in milliseconds: a negative bias means the forecast mean is below the executed mean. The four interval means receive equal weight within case. These diagnostic means therefore differ slightly from the primary service endpoint, which weights all original records within case. Every cohort completed within eight seconds, so the observation cap has no effect here.", "",
         "| Method | Forecast mean (ms) | Observed interval mean (ms) | Bias (ms) | MAE (ms) | RMSE (ms) |",
         "|---|---:|---:|---:|---:|---:|"]
for r in errors:
    if r["metric"] == "global":
        values = " | ".join(f"{float(r[k]):.3f}" for k in ("forecast_mean_ms", "observed_mean_ms", "bias_ms", "mae_ms", "rmse_ms"))
        lines.append(f"| {LABELS[r['method']]} | {values} |")
lines += ["", "## Drain discrepancy after initialization", "",
          "Predictions refer to residual drain at internal gate entry; executed drain starts after the longer outer selection interval. Their difference is an operational discrepancy across those time origins. The 240 initial switches have zero forecast and observed drain and are reported separately in the CSV. The table below includes all 321 later switches, averaging within each contributing case before averaging across cases. Its method-specific subsets are not matched comparative tests.", "",
          "| Method | Contributing cases | Later switches | Bias (ms) | MAE (ms) | RMSE (ms) |",
          "|---|---:|---:|---:|---:|---:|"]
for r in errors:
    if r["metric"] == "drain" and r["subset"] == "later_switches":
        values = " | ".join(f"{float(r[k]):.3f}" for k in ("bias_ms", "mae_ms", "rmse_ms"))
        lines.append(f"| {LABELS[r['method']]} | {r['cases']} | {r['observations']} | {values} |")
lines += ["", "## Timing boundary and modeled handover", "",
          "Outer charged selection time minus elapsed internal controller time at gate entry includes both setup before the internal clock and processing after its sample. The whole outer interval is charged to service. Values below are per decision, not per service episode or per record.", "",
          "| Method | Mean difference (ms) | Median (ms) | Maximum (ms) |",
          "|---|---:|---:|---:|"]
for r in clocks:
    values = " | ".join(f"{float(r[k]):.3f}" for k in ("mean_difference_ms", "median_difference_ms", "max_difference_ms"))
    lines.append(f"| {LABELS[r['method']]} | {values} |")
lines += ["", "Forecast and charged handover agree exactly for all 561 switches because they share the same nominal synthetic model. This is accounting consistency, not physical validation. No rejected candidate is executed counterfactually in these records, so candidate-ranking accuracy cannot be determined. Forecast and execution discrepancies do not validate shared-hub CPU contention, which the event model does not implement.", "",
          "These observations do not alter the published primary service means or their inference. No fitted correction, hypothesis test, new timing measurement or superiority claim was introduced. Full decision and case rows, including initial and retained decisions, are in this directory. See `../INTERPRETATION.md` for the post-execution source-based clarification of time origins.", ""]
(OUT / "REPORT.md").write_text("\n".join(lines))
print(OUT / "REPORT.md")
