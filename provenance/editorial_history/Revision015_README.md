# Babirusa architecture research

Research code and data for **Babirusa-inspired architecture optimization for hierarchical blockchain-based IoT key management** by Taufik Iqbal Ramdhani, Ruki Harwahyu and Riri Fitri Sari, Universitas Indonesia.

This package studies architecture selection in a hierarchical blockchain service: chain counts, assignments, locations, committee sizes and leaders. The Babirusa search uses **Mud ploughing, Family cooperation, Solitary scouting and Swimming**. Search executes sequentially; the configured service comprises distributed local, regional and global chains. The scientific scope is Level 2 architecture optimization, with standard agreement behavior modeled by the underlying service implementation.

The comparison includes computation time, queue drainage and modeled handover. Positive results against the reported population baselines coexist with unresolved service comparisons against greedy and closely matched local search. Saved results are preserved, including unfavorable outcomes. No caching or reinforcement-learning mechanism is introduced.

The [additional study results](studies/optimize_once/RESULTS.md) compare recurring selection with a common initial-only choice. Across 96 cases, recurring Babirusa reduced mean global latency by 1.86%; matched local search also benefited (1.78%). These findings support recurring adaptation under the tested conditions, rather than a new general advantage for Babirusa. A separate 24-case study examines search limits and cooperation exposure.

Revision013 sharpens the [technical contribution and its boundaries](docs/novelty_revision013/FOCUSED_COMPARISON.md) while retaining the Revision012 method and all experimental results. Its contribution combines a constrained hierarchy representation, dependency-preserving chain-configuration transfer, and evaluation of search and transition costs. The additional service benefit of Family cooperation over matched local refinement remains unresolved.

Revision014 improves [algorithm presentation and journal prose](docs/editorial_revision014/EDITORIAL_SUMMARY.md) while retaining the Revision012 scientific method, all experimental results and the preceding novelty comparison. The unresolved service benefit of Family cooperation over matched local refinement is unchanged.

Revision015 adds a [Li-inspired application prototype](extensions/li_lifecycle/README.md) for signed registration, communication-key rotation, terminal revocation and current-record signing-key possession checks. It uses P-256 ECDSA/SHA-256, with explicit differences from Li's published secp256k1 description; it does not implement BLS. The separate 30-case study contains 960 identities, 2,880 signed records and 8,640 tier applications. Public proof traces, measured application timings and record sizes are included. These costs are not retroactively included in the architecture comparisons. Finality and authentication of imported parent records are external assumptions. The [publication review](docs/application_revision015/EDITORIAL_SUMMARY.md) records this scope; the frozen optimizer remains Revision012.

## Quick start

Use Python 3.12 on Linux. The pinned dependencies match the original experiment environment.

```bash
python3.12 -m venv .venv
.venv/bin/python -m pip install -r requirements.txt
.venv/bin/python -I research.py list
.venv/bin/python -I research.py --deny-original verify
.venv/bin/python -I research.py --deny-original analyse review_controls --output work/control_analysis
.venv/bin/python -I research.py --deny-original metrics review_controls --examples --output work/control_example_metrics
```

These commands verify source/data and recompute saved statistics; they do not measure fresh native performance. Use a new output directory on each execution. The `--deny-original` guard rejects access to the author’s original project trees. Paths stored inside frozen plans are provenance, resolved to local copies by the adapters.

## Contents

| Directory | Content |
|---|---|
| `snapshots/` | Four unchanged, hash-bound scientific implementations, fixed inputs, plans, tables and selected journal examples |
| `analysis/` | Thin relocation adapters and exact archived statistical/figure programs |
| `data/tables/` | Convenient links to complete case/episode tables; these resolve within this repository |
| `data/raw/` | Nine exact source/data archives and the nested honing report; ignored by Git |
| `release_assets/` | Complete upload-ready raw/source assets, split where needed; ignored by Git |
| `figures/published/` | Manuscript figures, including unfavorable and unresolved comparisons |
| `docs/paper/` | Current author manuscript and Supplementary Information, Revision015; Revision014, Revision013 and Revision012 retained for provenance |
| `extensions/li_lifecycle/` | Separate Li-inspired signed key-lifecycle application, public records, proof traces and reproduction commands |
| `provenance/` | File hashes, archive hashes, study mapping and verification receipts |
| `studies/` | Historical campaigns and the completed recurring-adaptation and search-limit studies |
| `tests/` | Wrapper/integrity tests; scientific test sources remain in each snapshot |

Start with [reproduction commands](docs/REPRODUCING.md), [data and experiment mapping](docs/DATA.md), and [scientific scope](docs/PROVENANCE.md). The original [statistical definitions](analysis/STATISTICAL_METHODS.md) explain effects, confidence intervals, sign-flip tests, correction families and the finite-simulation correction. The [release-to-experiment index](analysis/RELEASE_TO_EXPERIMENT.md) distinguishes independent cases from repeated runs.

## Study access

The [registry](studies/registry.json) identifies seven historical analysis campaigns, four supporting studies and the two additional studies. The [additional-study guide](docs/ADDITIONAL_STUDIES.md) explains the 96-case adaptation and 24-case search-limit cohorts, their stopping criteria and the recorded-prefix control.

```bash
.venv/bin/python -I research.py --deny-original study analyse optimize_once --output work/adaptation_analysis
.venv/bin/python -I research.py --deny-original study replay optimize_once --output work/companion_replay.json
.venv/bin/python -I research.py --deny-original study analyse search_limits --output work/limit_analysis
.venv/bin/python -I research.py --deny-original study independent-tables optimize_once --output work/adaptation_independent_review
.venv/bin/python -I research.py --deny-original study independent-tables search_limits --output work/limits_independent_review
```

## Reuse and publication status

This is a locally prepared repository, not a published GitHub release. No DOI or public access URL is claimed. The project licence has not yet been selected by the authors; see [licence status](docs/LICENSE_STATUS.md). Dependency licences do not grant a licence to this research code. [GitHub preparation](docs/GITHUB_RELEASE.md) explains the tracked files and separate large assets. No upload is performed by any command here.
