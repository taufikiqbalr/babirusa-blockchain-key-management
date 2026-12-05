# Reviewer scientific release

Release identifier: **abobft-review-completion-20261128-v1**. This is a local, versioned reviewer release, not a publicly deposited DOI or permanent URL. Its content hashes are in `manifest.json` and `ARCHIVE_RECEIPT.json`. No external publication or author-approved software licence is implied.

## What is included

The portable archive contains the exact scientific source used by both principal manuscript experiments: the reconfiguration-objective validation and the subsequent cooperation development, validation and higher-load campaigns. All plan-bound scientific files are copied byte for byte, including five dependencies originally stored under `/mnt/hdd`. Original absolute paths remain in provenance records, but execution resolves modules and inputs to checked relative copies. Original source and result bytes are never rewritten. The portable wrapper also maps the frozen service’s explicit deployment-file loader to the copied file and rebinds its source-hash pathname to that copy; this changes filesystem resolution only, not service equations or decisions.

All fixed public inputs, full generated request/availability traces and snapshot fixtures for these four campaigns are included. Complete original plans, terminal records and original audit receipts are included. The selected demonstration is the first ordinary, CPU-limited service job for the study's Babirusa method in each campaign's declared execution order, without outcome-based selection. The first sequential-cooperation fixed-evaluation snapshot in each applicable campaign is also included. The separate `complete_original_journals001.zip` contains **every original run journal** of these campaigns. Extract it beside the portable archive so that their common `portable_scientific_release001/` directory merges.

The available journals contain original record issue and local/regional/global completion times, all controller observations and decisions, paid candidate evaluations and stored clocks, transition episodes, queue/drain diagnostics and aggregate event counters. They do **not** contain an independent network packet capture or an exhaustive per-message event list. The deterministic service replay regenerates service evolution and checks complete recorded outcomes. Synthetic inputs contain no participant personal data.

`case_endpoints001/` supplies the completed per-case revocation endpoints. The extraction script checks each journal's original hash and recomputes all-original, capped global visibility latency directly from records; it also verifies agreement with existing aggregates. A revocation is globally visible when its record reaches the global layer; this endpoint is not proof that every relying party enforces revocation.

## Environment and verification

Use Linux CPython 3.12, preferably 3.12.13. The original native environment used NumPy 2.4.4, SciPy 1.16.3 and Matplotlib 3.10.8; `requirements.txt` pins those versions. The shared original `abobft.common` module imports `cryptography`; 46.0.7 is the version present during this release verification (the original experiment did not separately record its version). No cryptographic procedure is added to the architecture study.

```bash
python3.12 -m venv .venv
.venv/bin/python -m pip install -r requirements.txt
.venv/bin/python -I release_runner.py verify
# After extracting the complete journal archive:
.venv/bin/python -I release_runner.py verify --full
```

`-I` excludes inherited PYTHONPATH and user-site modules. A manifest-backed importer maps first-party modules to their copied sources; imported aliases are checked against bound copied files. All helpers are separately hashed. `relocation_guard.py` adds a verification-only filesystem audit hook that rejects reads of the original project trees when testing a copy outside those trees. The verifier checks original plan/freeze and assignment/raw identities, but does not recursively rerun the historical seed-use audit of earlier experiments not in this release.

## Recorded-clock replay and native example

Set one numerical thread and do not run timing-sensitive examples in parallel with other jobs:

```bash
export OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1 MKL_NUM_THREADS=1
# Re-evaluate selected proposals and replay the exact recorded service clocks.
.venv/bin/python -I release_runner.py replay \
  --campaign cooperation_validation --output cooperation_replay_receipt.json
.venv/bin/python -I release_runner.py replay \
  --campaign reconfiguration_validation --output reconfiguration_replay_receipt.json
# Execute one complete service episode with fresh physical CPU/wall clocks.
.venv/bin/python -I release_runner.py native \
  --campaign cooperation_validation \
  --native-output native_service_example.json.gz --output native_receipt.json
```

Campaign names are `cooperation_development`, `cooperation_validation`, `cooperation_stress`, and `reconfiguration_validation`. `--job N` selects any original plan assignment. Native service execution needs only the copied source, fixed inputs and plan, so it supports every original service case without its archived raw journal. Recorded-clock replay requires the raw journal; install the complete journal archive for unselected replay jobs. The default selected job is listed in each manifest campaign entry. Snapshot jobs can also be replayed with `--job` (native examples intentionally execute service episodes).

The native example uses the same complete archived workload and unchanged scientific implementation and preserves every measured clock in a new journal. The example's output is audited after timing. It is **not** a new confirmatory comparison and is not expected to reproduce the original physical CPU times or CPU-dependent trajectory. Saved-clock replay tests recorded objective/control/service consistency, not fresh machine-speed replication. Original outcomes are never overwritten; failed attempts retain available callback journals. Use a new output filename for each declared attempt. The runner takes the same `/tmp/abobft_native_timing.lock` used by the research campaigns.

## Reproduce endpoint tables

After installing the complete journals, run from any location:

```bash
.venv/bin/python -I extract_endpoints.py --bundle . --output new_endpoint_tables
.venv/bin/python -I test_release_tools.py
```

`extract_endpoints.py` has an explicitly disclosed workspace-export fallback to original paths when an unselected journal has not been extracted; outside the original workspace all required journals must be present. Its receipt binds every actually read file. It preserves all offered records, caps missing or late global visibility at 8000 ms, and averages the two workloads within each reconfiguration case before computing case means. It does not treat individual records as independent experimental replicates.

## Archiving and scope

The portable source/input archive and large journal archive are separate to keep the executable example manageable. `manifest.json` contains the complete expected file map, whether each journal is in the small archive, exact byte counts, original campaign source sets and SHA-256 hashes. `ARCHIVE_RECEIPT.json` identifies both ZIP files. Hashes identify bytes; they are not an external signature or a public preservation guarantee. The files must be uploaded as reviewer-accessible supplementary material or deposited in an author-approved archive before any public persistent-link claim is made.

The supplied scientific implementation is a synthetic Level 2 architecture/service simulator. These materials do not add Byzantine-safe membership transitions, live distributed deployment, physical handover calibration or parallel optimizer execution. Original reported unfavorable and inconclusive results remain intact.
