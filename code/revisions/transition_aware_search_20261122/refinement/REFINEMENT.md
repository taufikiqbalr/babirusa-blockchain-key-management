# Exact evaluation refinement after development

The first development campaign remains unchanged. Its 192 episodes showed weak service improvement from the new recovery term and a substantial evaluation overhead: recorded Babirusa candidate CPU time averaged 3.5828 ms with the transition objective and 0.5009 ms with the steady objective. Those averages involve different candidate sets and are descriptive diagnostics, not an isolated estimate of overhead.

A controlled profile therefore evaluated fixed archived changed architectures from the first eight-site and sixteen-site cases. In 40 profiled calls, objective wrapping consumed about 0.180 CPU seconds; canonical serialization and hashing accumulated about 0.095 seconds, and deep copying about 0.044 seconds. These timings include profiler overhead and overlapping call stacks. They identify avoidable work rather than establish service improvement.

## Unchanged mathematical model

The refinement preserves the service objective, recovery formula, public-state snapshot, all architecture constraints, final acceptance rule and Babirusa operators. Each selector receives the same refined evaluation path. No candidate objective or transition result is reused.

A search now prepares installed-side constants once: validated copies of public inputs and the installed architecture, site paths, validator descriptions, normal control-order durations and input digests. This setup is measured before allocating the remaining optimizer CPU time. The steady-objective control performs the same preparation, then omits the candidate recovery term.

Each changed candidate independently computes its affected chains, transfer byte totals, endpoint transfer schedule, new control orders and routing acknowledgements. These use the exact original arithmetic and ordering. The search requires only the resulting interruption duration, so it does not construct and hash the full explanatory transition ledger for every candidate. Candidate-specific transfer work remains inside the paid evaluation, including repeated candidates. The final gate continues to construct complete transition ledgers through the original bulk preparation.

The original service evaluator returns a fresh result. The refined wrapper makes an outer dictionary copy, changes its scalar score and adds separate transition metadata without mutating nested metrics or components. It avoids deep-copying that fresh result before the search engine performs its own recorded-result copy. The context is discarded after each invocation; there is no cross-invocation state or fitness cache.

## Provenance and independent checks

The refined controller and objective have new schema identifiers. Search rows explicitly identify `exact_duration_full_ledger_checked_offline`; they do not claim to contain a full transition digest. The candidate plan, public case, installed state and snapshot remain bound by the native controller and engine ledgers.

During offline objective auditing, every feasible changed transition-objective candidate is checked against `deployment.handover`, which independently constructs the original complete ledger. Duration, phase values, affected chains and state/wire byte totals must match exactly. This is additional to the search engine's deterministic paid-ledger audit. The final installation transition retains its original full ledger and digest.

Tests cover unchanged architectures, invalid candidates, all six scenario combinations, random structure/count/size changes, input detachment, repeated computations, no mutation of service results, every method and objective variant, original-ledger corruption, setup accounting and context restoration. An archived equivalence receipt checks every feasible paid candidate in the complete first development campaign.

## Engineering benchmark scope

The counterbalanced benchmark uses the same two fixed archived candidate pairs, eight repeats for batches of 4, 16 and 64 candidate evaluations, and includes context setup for every batch. Every candidate objective is recomputed. At 16 evaluations per batch, CPU time decreased by 73.25% and 79.19% for the eight-site and sixteen-site fixtures, respectively. Results and individual timings are retained in `engineering_benchmark.json`.

These are implementation-level results on two candidate pairs. They do not measure global service latency or establish optimizer superiority. They exclude proposal decoding, search scheduling, recorded-result copying and the final gate. A new, disjoint service campaign is needed before attributing any service effect to this refinement. The earlier development campaign must remain available and must not be pooled with results from the refined implementation.

## Files and API

- `prepared_handover.py`: per-search installed-state preparation and exact candidate-duration calculations.
- `refined_objective.py`: common service-evaluator wrapper and independent full-ledger audit mode.
- `refined_controller.py`: the existing controller API, bound to the refined objective.
- `tests/test_prepared_duration.py`: mathematical-equivalence, accounting and provenance checks.
- `profile_original.py`, `benchmark_exact_objective.py`, `audit_archived_durations.py`: retained diagnostic scripts.

`refined_controller.make_controller(method, variant='transition', budget=256, cpu_limit_ms=80, seed=0)` and `audit_decision(case, installed, observation, result)` preserve the previous signatures. Only this isolated refinement directory changes; the frozen first development modules remain untouched.
