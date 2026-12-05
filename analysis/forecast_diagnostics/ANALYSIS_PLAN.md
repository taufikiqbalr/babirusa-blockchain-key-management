# Retrospective forecast diagnostics

This is a descriptive reanalysis of saved Revision010 architecture-control service journals, requested to distinguish predictive accuracy from accounting consistency. It is not a new confirmatory experiment, parameter calibration, or timing replication. The implementation, predictions and outcomes remain unchanged. The field schema was inspected in one original Babirusa run before specifying this analysis; no aggregate error summaries were inspected.

## Complete scope

Include every nominal adaptive service assignment in `review_completion_20261128/controls001`: 48 cases for each of Babirusa, matched local search, greedy, GA and guided memetic GA, with four decision requests per episode. Static assignments have no forecast/controller and are counted separately. Snapshot searches have no executed service and are excluded by task definition. Bind every consumed journal to its terminal-record SHA-256 before extraction.

Join each controller decision to its transition episode by decision index and epoch. Join the saved issue-time prediction cohort by epoch and observation digest. Check the forecast horizon and cohort interval. No cases, methods, or decisions are chosen by outcome.

## Reported quantities

1. **Selected-action global-latency discrepancy:** saved final-gate forecast minus the mean globally visible delay for original records issued in the corresponding forecast interval. Report forecast mean, observed mean, signed bias, mean absolute error and root mean square error. Verify completion and the eight-second cap: when all cohort records complete within the cap, the saved capped mean equals the uncapped observed mean. Otherwise retain the row and flag that the targets differ. Aggregate four decisions within each case before reporting method-level summaries. The root mean square error is the square root of the mean of case mean squared errors, not the mean of case root mean square errors.
2. **Drain discrepancy:** saved selected-change drain forecast minus the simulated drain duration, for every completed installed switch. Report initial decisions and later decisions separately so empty initial queues do not hide forecast error. Retention decisions are counted but are not treated as switch-drain predictions. Report both event counts and case-averaged error summaries; neither changes nor records become independent inferential cases.
3. **Handover discrepancy:** forecast minus charged handover for the same completed installed switches. Nominal forecasts and execution share the synthetic handover model; agreement demonstrates internal accounting consistency, not physical calibration.
4. **Elapsed-time accounting difference:** full charged outer callback time minus internal controller elapsed time recorded at the gate's timing snapshot, for all adaptive decisions. Source inspection shows that the outer clock also includes setup before the internal controller starts, as well as gate/validation/copy work afterward. The difference is therefore not solely post-gate computation. Report mean, median and maximum as descriptive timing-accounting diagnostics. These are saved clocks and are not new native measurements.

## Boundaries

No hypothesis tests, p-values, model fitting, retuning, or favorable-case selection will be added. Individual intervals/changes are dependent within case. Predictions reflect chosen actions and the controller's information; they cannot measure the counterfactual ranking accuracy of unevaluated or uninstalled architectures. The retrospective future cohorts were never available to the controller. The simulator's independent chain servers cannot validate physical shared-hub contention, regardless of these error statistics.

Provide every extracted row, case summaries, method summaries, a source-hash receipt, the executable extraction/analysis script and focused tests for joins and aggregation. Add a concise supplemental table and clearly scoped main-text discussion only after source and numerical review.
