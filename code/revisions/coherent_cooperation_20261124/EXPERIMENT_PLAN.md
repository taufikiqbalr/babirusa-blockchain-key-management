# Sequential Family cooperation: frozen experimental design

This revision evaluates a coherent single-chain transfer after an independently paid local step. It changes only the Level 2 architecture search. The architecture objective, feasibility repair, BFT voting rules, service controller, actual drain handling and modeled administrative handover are retained. The optimizer uses topology, shard count and committee-size decisions; Family cooperation transfers a physical chain's hub, size and leader jointly. There is no reinforcement learning, runtime language model, fitness cache or cryptographic change.

## Prospective candidate and study stages

The sequential donor mechanism is the validation candidate **before development outcomes exist**. Development checks the mechanism and its resource accounting; its effect direction does not choose or tune the validation algorithm. After complete audited development, the same source is rebound to that evidence and frozen for fresh validation. No candidate-selection optimization, repeated seeds or significance-seeking reruns are permitted. A scientific implementation defect requires an explicit preserved correction and new design, not replacement of an unfavorable result.

| Stage | Independent cases | Methods | Settings per method | Native jobs |
|---|---:|---:|---:|---:|
| Diagnostic development | 24 | 5 | 3 | 360 |
| Fresh validation | 48 | 8 | 3 | 1,152 |
| Long-duration, high-load service | 12 | 3 | 1 | 36 |
| Total | 84 | — | — | 1,548 |

Development methods are the previous Babirusa policy, the previous simultaneous coherent single-chain transfer, the new sequential coherent transfer, sequential local continuation, and matched local search. Validation methods are the new sequential coherent transfer, previous Babirusa, matched local search, common-objective greedy, genetic algorithm, particle swarm optimization, grey wolf optimization, and sequential local continuation. Long-duration service compares sequential coherent transfer, previous Babirusa and matched local search.

The sequential local continuation control uses the same scheduled two-step structure, first paid local move, better paid intermediate parent, payment ceiling, family quota and second-step allocation-credit rule. Its second proposal is an ordinary local continuation. Between-method differences estimate the operational effect of enabling coherent transfer plus its admission overhead. Individual observed second-step improvements do **not** establish donor causality because the unchosen continuation is not evaluated.

## Cases, inputs and randomization

Core cases form a balanced factorial design: 8 or 16 source sites; balanced, hotspot or mobile public telemetry; source-load multipliers of 1 or 2; two independent replicates in development and four in validation. Each core service episode offers complete registration–rotation–revocation lifecycles over 48 seconds, followed by 10 seconds of drain observation. Public controller requests occur at 0, 12, 24 and 36 seconds. All methods share each frozen public world, initial architecture, hidden future trace and run-seed assignment; method/task order is randomized once before timing.

The supplemental service cases use 8 or 16 sites, the same three telemetry profiles, two replicates, a source-load multiplier of 4 and a 120-second offered interval. They have four public decisions at 0, 30, 60 and 90 seconds, with 10 seconds of follow-up. The service decision horizon is 30 seconds instead of 12 seconds. Thus this study changes duration, load, decision horizon and update cadence; it does not isolate duration or load independently. It is a declared descriptive stress study, not an additional superiority-testing family.

The 120-second workload uses an isolated imported copy of the existing duration sampler. Only its admitted-duration set is extended; lifecycle generation, source rates, temporal phase mapping and availability mathematics are unchanged. Extra owners arrive during the longer interval; short traces are not stretched. The original sampler module and files are untouched. Tests require exact 12- and 48-second equality, complete and ordered long lifecycles, new registrations after 48 seconds and four correct public epochs. Long traces carry explicit source and extension metadata.

The initial public-seed namespaces are 2211010100 for development, 2231010100 for validation and 2251010100 for supplemental service. Future traces, optimizer invocations, shuffle and analysis randomness have separate declared offsets. Dedicated smoke and contract-test seeds are outside these namespaces. The preparation script checks all declared nearby previous plans and their bound inputs for collisions, including the preceding Family cooperation and coherent/linked transfer revisions. Previous outcomes may motivate this revision but do not count as its validation data.

## Resource limits and service endpoint

Core cases have three settings: a fixed public snapshot with at most 256 paid objective evaluations; the same snapshot with an 80 ms optimizer CPU limit; and dynamic service with an 80 ms CPU limit for each common-controller invocation. Every objective call is charged, including the freshly evaluated incumbent, repeated and infeasible candidates, donor proposals and local continuation. Soft time limits are checked between complete calls. Snapshot reporting distinguishes the best result completed within the limit from the returned result and records overshoot. Snapshot preparation CPU is separately recorded and is not included in optimizer CPU.

All methods share the same complete objective. Snapshot improvement is measured relative to a newly paid evaluation of the same installed architecture in a common public context. Service uses measured full callback elapsed time, actual remaining drain and modeled administrative handover. No true future service outcome enters search. The global primary endpoint is issue-to-global latency averaged over **all offered original records**, capped at 8,000 ms; missing completions count as 8,000 ms. Local and regional cumulative delays, upper-tail global delay, revocation delay, completion and timely fractions, selection time, drain, handover and changed installations are also retained. These are synthetic event-driven service results, not a distributed deployment benchmark.

Native jobs run serially under `/tmp/abobft_native_timing.lock`, with one numerical thread and a fixed randomized job order. Analysis, replay audits and tests do not run concurrently with native timing. CPU clocks are host measurements, not deterministic reproducible values. Full source hashes, environment metadata, clock journals and raw evaluation proposals are retained.

## Mechanism attribution and accounting

Each sequential episode records its initial paid recipient, first local proposal, selected paid intermediate parent, optional second proposal, true donor or local-fallback/control identity, completion status and realized second-step gain. Incomplete episodes retain spent CPU and paid evaluations without invented second-step outcomes. Exclusive first-step, second-step and completion clocks sum to the full visit clock; their stage rates include interrupted costs. The scheduler's overlapping allocation credits are retained for exact replay but are not summed as an action-level CPU decomposition.

Simultaneous pairs from the old mechanisms remain in separate tables. Their local-minus-donor differences and marginal gains do not share the same interpretation as sequential incremental gains. Proposal/evaluation counts are retained instead of inferring exploration efficiency from overlapping scatter points. Family activation, donor admission, repeat/infeasible evaluations, final architecture and full hierarchical outcomes remain available in raw journals.

## Statistical analysis and interpretation

Independent generated cases are the unit of inference. Epochs, individual records, donor visits and evaluations are not independent replicates. Validation uses two-sided paired sign-flip tests with 99,999 Monte Carlo draws and a fixed analysis seed. The null requires sign symmetry or method-label exchangeability of independent case differences; pairing alone does not ensure it.

Declared Holm correction families are: primary global service versus previous Babirusa and matched local search (2 tests); secondary global service versus greedy, GA, PSO and GWO (4); search improvement versus those six comparators under two stopping conditions (12); service versus sequential local continuation (1); and search versus sequential local continuation under two conditions (2). Family-wise error is controlled within each declared family, not jointly across all families. Missing endpoints retain their family slots and do not become zero effects.

A global latency reduction of 1% and a search-improvement increase of 0.5 percentage points are declared useful effect targets. They do not gate validation and do not replace uncertainty estimates. The 48-case sample balances the factorial conditions; it is not claimed to provide guaranteed power for a 1% effect. Means and approximate pointwise 95% stratified t intervals accompany corrected tests. Intervals do not include multiplicity adjustment. Development and long-duration service are descriptive. All comparisons, including adverse and null results, are retained; the candidate is not promoted as superior merely because it was implemented.

## Reproduction commands

Use the absolute wrapper so the unchanged dependencies and one-thread settings are explicit. Run tests and scientific smoke before preparing any campaign. Root orchestration starts native campaigns only after source review. These commands create new directories and refuse to overwrite previous campaigns.

```bash
REV=/home/taufik/abobft_hierarchical/revisions/coherent_cooperation_20261124
$REV/experiments/run.sh -m unittest discover -s "$REV/experiments" -p 'test_*.py'
$REV/experiments/run.sh -m unittest discover -s "$REV/analysis" -p 'test_*.py'
$REV/experiments/run.sh "$REV/experiments/smoke_study.py" --output "$REV/review/smoke_receipt.json"
$REV/experiments/run.sh "$REV/experiments/paired_study.py" prepare --stage development --output "$REV/development001"
$REV/experiments/run.sh "$REV/experiments/paired_study.py" run --output "$REV/development001"
$REV/experiments/run.sh "$REV/experiments/paired_study.py" audit --output "$REV/development001" --workers 4
$REV/experiments/run.sh "$REV/experiments/paired_study.py" metrics --output "$REV/development001"
$REV/experiments/run.sh "$REV/analysis/report.py" --campaign "$REV/development001" --output "$REV/development001/analysis001"
$REV/experiments/run.sh "$REV/experiments/select_revision.py" --campaign "$REV/development001" --output "$REV/development001/progression.json"
$REV/experiments/run.sh "$REV/experiments/paired_study.py" freeze_revision --development "$REV/development001" --selection "$REV/development001/progression.json" --output "$REV/revision_freeze.json"
$REV/experiments/run.sh "$REV/experiments/paired_study.py" prepare --stage validation --revision-freeze "$REV/revision_freeze.json" --selection "$REV/development001/progression.json" --output "$REV/validation001"
$REV/experiments/run.sh "$REV/experiments/paired_study.py" run --output "$REV/validation001"
$REV/experiments/run.sh "$REV/experiments/paired_study.py" audit --output "$REV/validation001" --workers 4
$REV/experiments/run.sh "$REV/experiments/paired_study.py" metrics --output "$REV/validation001"
$REV/experiments/run.sh "$REV/analysis/report.py" --campaign "$REV/validation001" --output "$REV/validation001/analysis001"
$REV/experiments/run.sh "$REV/experiments/paired_study.py" prepare --stage stress --revision-freeze "$REV/revision_freeze.json" --selection "$REV/development001/progression.json" --output "$REV/stress001"
$REV/experiments/run.sh "$REV/experiments/paired_study.py" run --output "$REV/stress001"
$REV/experiments/run.sh "$REV/experiments/paired_study.py" audit --output "$REV/stress001" --workers 4
$REV/experiments/run.sh "$REV/experiments/paired_study.py" metrics --output "$REV/stress001"
$REV/experiments/run.sh "$REV/analysis/report.py" --campaign "$REV/stress001" --output "$REV/stress001/analysis001"
```

Completed immutable per-job journals may be resumed after an intentional boundary stop. An attempted interrupted or failed native job is preserved and is not rerun or replaced. Every raw proposal is independently re-evaluated, optimizer decisions are replayed with recorded clocks, and the entire causal service path is replayed using saved callback durations before metrics are accepted.
