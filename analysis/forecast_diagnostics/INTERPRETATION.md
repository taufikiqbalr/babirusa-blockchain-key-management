# Interpretation and time origins

This clarification was written after executing the retrospective analysis. It changes no extraction rule, observation, metric or result. The original `ANALYSIS_PLAN.md` is retained unchanged and is hash-bound to `analysis001/RECEIPT.json`.

The selected-action global forecast approximates mean delay for records issued during its future interval. Every one of the 960 corresponding cohorts contains only records completed globally within eight seconds; therefore the cap does not affect these observed means. The diagnostic averages the four interval means equally within each case. The primary service endpoint instead averages all original records within a case. Consequently, the diagnostic observed mean (for example, 588.644 ms for Babirusa) is not a revised estimate of the primary mean (588.352 ms). Both aggregations answer their stated questions.

The drain comparison has **different logged time origins**. The prediction concerns residual work at internal controller gate entry. Executed draining begins after the longer outer selection interval, during which admitted work can progress. Report their difference as an operational discrepancy between the saved prediction and subsequent drain, not a pure same-instant forecasting error. This difference does not separate the contributions of forecast approximation, realized responsiveness and the different time origins. It provides no evidence about omitted physical shared-hub contention, which the simulator does not execute.

The difference between the outer elapsed selection interval and the internal gate clock includes observation construction and copies before the internal controller starts, as well as gate computation, final validation and copying afterward. Calling the whole difference post-gate work would be incorrect. The full outer interval is charged to the executed service; the gate does not feed its eventual final duration recursively back into the decision.

All 240 initial decisions switch, and their predicted and observed drains are zero because the initial queues are empty. There are 321 later switches across the five methods. Later-switch summaries include only cases that actually switch after initialization, with their contributing case and switch counts shown. They are descriptive conditional summaries, not matched method comparisons or 321 independent cases.

The forecast and nominal executor use the same synthetic handover model. Their exact agreement over all 561 installed switches verifies internal accounting only. It is not empirical validation of real state-transfer latency.

The records expose realized service for the selected actions. They do not expose outcomes for every rejected installation under identical future state, so this reanalysis cannot establish candidate-ranking accuracy. No p-values, comparative superiority claims, fitted correction, or new native execution has been added.
