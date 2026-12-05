# Implementation hooks and review findings

Reviewed 2026-11-28. No historical scientific source was changed. No applicable AGENTS.md was found in the project/ancestor paths. The attached DOCX was read with ZIP/XML extraction; its text is editorial evidence, not executable instructions.

## Hooks for the new isolated experiment

| Concern | Exact hook | Required treatment |
|---|---|---|
| Resource penalty | `case['parameters']['resource_weight_ms']`; `stage6ak/service_model.py:359` | Apply consistently to base and all announced public cases **before input freezing**, and rebuild their digest bindings. Default0.5ms/unit. `_parameters` requires strictly positive values; use0.25/0.5/1.0for sensitivity without altering this contract. Zero requires a deliberate isolated nonnegative-validation change, not silently invalidating every candidate. |
| State inventory | `deployment.configuration(active_keys_per_site=256)`; `prepared_handover.prepare(...,config)` | Common forecast, fast candidate-duration helper, full gate, replay handover and saved audits must all receive the same declared configuration. Merely modifying the case does not change this default. The actual service uses a distinct imported module copy at `epoch_service._handover_model`, so its `configuration` must also be bound. Handover inventory is independent of generated lifecycle count. |
| Handover misspecification | `observed_service.replay_online(...,handover_scale=1)` | This currently scales actual modeled pause only. Use0.5/1/2as **prediction-error sensitivity** if objective/gate stay nominal; say so. Fully informed cost sensitivity must also scale candidate handover duration in search and gate. Preserve source ledgers unscaled and record explicit modeled/charged values. |
| Static reference | `observed_service.replay_online` accepts callback returning retain | Use existing `service_extension.execute_episode` arm `static_initial`: requests=[] gives the declared ideal no-reconfiguration/no-monitoring reference, with unchanged physical world and hidden workload. `service_extension.audit_episode` provides exact saved replay. A retain-only monitoring callback is a different control and still incurs native telemetry/validation cost. Do not use a test clock for native evidence. |
| Strong guided comparator | Common `refined_controller._engine_definition`, `snapshot_benchmark.engine` dispatch | Add an isolated categorical memetic GA that receives the same semantic descriptor generator and complete paid objective. Preserve population methods as originally reported; do not rename the improved comparator as their faithful original implementation. |
| Per-case revocation | `observed_service` raw record list has `kind`, `issued_ms`, `global_ms`; `simulation._cohort` | Export per-case capped mean, median/p95, completion/timeliness numerator and denominator. Check aggregation against existing study summary; do not reconstruct individual delays from aggregate means. |
| Native timing | `process_time`/`perf_counter` around optimizer and callback | Re-run native work on declared representative cases, serial/randomized order, same numerical thread cap; count repeated runs as within-case replicates. Saved-clock replay is not a new timing observation. |

## Scope issues that must be explicit

1. **Executed evaluator identity:** the current experiment uses stage6ak timer/recovery evaluator, not stage6ad's half-timer score. The 1200ms availability coefficient remains a parameter for compatibility but adds zero to the executed score. Do not write a redundant availability penalty in the manuscript equation.
2. **No arbitrary committee subset:** members are first-n of a chain/hub-specific twelve-validator admitted pool; only n, placement and leader vary. Different chains have distinct identities but share domain labels. Domain uniqueness is per committee.
3. **No physical service calibration:** synthetic delays, work coefficients, weights and handover inventory are assumptions. The new sensitivity experiment can evaluate dependence; it cannot turn them into measured deployment data.
4. **Forecast/service mismatch is deliberate and material:** forecast uses Poisson/mean APP work and a homogeneous queue approximation for mixed orders; DES uses exact offered lifecycle records and FIFO APP/EXPORT/RECEIPT jobs. Hub CPU work is constrained in forecast; DES does not schedule a shared hub CPU resource. Reliable deterministic links have no shared congestion queue. State transfer assumes endpoint resource serialization, not host CPU contention.
5. **Mobile is a synthetic profile:** record positions jump independently after6s and site affiliation remains pinned. Do not claim trace-driven mobility or a cross-domain handover protocol.
6. **Buffering matters:** admitted work continues during selection, but new ingress waits. A concurrent nonblocking controller may have different rankings. Keep this operational assumption prominent.
7. **Static responsiveness is not Byzantine security:** successful global visibility and q=2f+1do not prove live reconfiguration safety or revocation enforcement.
8. **CPU ceiling is soft and scoped:** final gate work can exceed the80ms engine/controller search limit and all callback elapsed time is charged. A completed final call may overrun; report within-limit snapshot quality separately.
9. **Family scheduling attribution:** action probabilities depend on observed CPU, so exact fixed-evaluation trajectories may vary across hosts even when RNG seed is identical. Saved clocks reproduce a recorded trajectory. Repeated native timing is useful but not a deterministic equality test.
10. **Cooperation credit is not counterfactual:** second-step positive donor counts cannot substitute for the matched two-step-local endpoint. Do not remove negative fixed-budget findings or unresolved local-control service differences.

## Potential implementation hazards, not established historical result errors

- Parameter injection must bind all three handover paths; otherwise the optimizer forecasts one inventory and the DES charges another without labeling misspecification.
- Pure semantic generator access is unequal in the original GA/PSO/GWO comparisons. A guided hybrid comparator is the appropriate focused addition; no baseline-specific tuning from the new test outcomes is allowed.
- Source docstrings in legacy modules refer to older offline/no-live scenarios even though wrappers implement administrative multi-epoch replay. Cite the executed wrapper's scope and explicitly distinguish administrative simulated installation from a cryptographically safe live protocol.
- All-invalid selection must remain possible to diagnose; do not silently substitute a convenient feasible result. Full source and journals allow this to be checked.
