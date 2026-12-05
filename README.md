# Babirusa-Inspired Architecture Optimization for Hierarchical Blockchain-Based IoT Key Management

Research code, case-level datasets, statistical reanalysis scripts, figure-generation code, and verification provenance accompanying the manuscript:

> **Babirusa-inspired architecture optimization for hierarchical blockchain-based IoT key management**  
> Taufik Iqbal Ramdhani<sup>1,2</sup>, Ruki Harwahyu<sup>1</sup>, Riri Fitri Sari<sup>1,*</sup>, Adian Fatchur Rochim<sup>3</sup>, Teuku Yuliar Arif<sup>4</sup>  
> <sup>1</sup>Department of Electrical Engineering, Faculty of Engineering, Universitas Indonesia, Depok, Indonesia  
> <sup>2</sup>Research Center for Artificial Intelligence, Research Organization for Electronics and Informatics, National Research and Innovation Agency (BRIN), Bandung, Indonesia  
> <sup>3</sup>Department of Computer Engineering, Faculty of Engineering, Universitas Diponegoro, Semarang, Indonesia  
> <sup>4</sup>Department of Electrical and Computer Engineering, Faculty of Engineering, Universitas Syiah Kuala, Banda Aceh, Indonesia  
> <sup>*</sup>Correspondence: Riri Fitri Sari (`riri@ui.ac.id`)

---

## Overview & Scientific Scope

This repository supports the evaluation of **Babirusa**, a sequential multi-family discrete metaheuristic for joint architecture optimization in a three-tier hierarchical blockchain Internet of Things (IoT) public-key management service (local shards → regional chains → global chain).

- **Decision Space:** Jointly selects local shard counts (`S ∈ {2, 4, 8}`), regional chain counts (`R ∈ {1, 2, 4}`, `R ≤ S`), site-to-shard (`a`) and shard-to-region (`b`) assignments, chain hub locations (`h`), committee sizes (`n ∈ {4, 7, 10}`, `n = 3f + 1`, `q = 2f + 1`), and leaders (`l`) under weighted committee-membership (`U(x) ≤ U_max`) and utilization (`< 0.95`) constraints.
- **Search Actions:**
  1. **Mud ploughing:** guided categorical local refinement with path-ordered proposals and load-weighted split/merge moves;
  2. **Family cooperation:** sequential transfer of coupled chain tuples `(h_c, n_c, l_c)` from another family's feasible archive (plus a separately evaluated **branch-cooperation** extension transferring complete local branches);
  3. **Solitary scouting:** independent vector sampling followed by local refinement;
  4. **Swimming:** single-variable-group partial restart followed by local refinement.
- **End-to-End Service Evaluation:** Integrates signed ECDSA P-256 / SHA-256 registration, versioned communication-key rotation, and terminal revocation records with measured application admission, measured selection time, simulated queue drainage, and modeled administrative handover within an existing PBFT-style ordering model (voting rules unchanged).

### Principal Empirical Findings

| Study | Independent Cases | Key Result (Mean Global Visibility Delay) | Statistical Outcome (Holm-Corrected) |
|---|---:|---|---|
| **Principal Integrated Key-Lifecycle Service** (`data/integrated_service/`) | 48 (10 methods, 480 runs) | Babirusa: **688.12 ms** vs. Unchanged initial architecture: **774.99 ms** (**11.21% reduction**); Matched local search: 678.35 ms; Greedy: 678.48 ms; Two-step local: 687.17 ms | Significant vs. unchanged initial architecture (*p* < 0.001); differences vs. adaptive comparators not statistically significant |
| **Independent Branch-Cooperation Evaluation** (`data/branch_cooperation/`) | 48 (9 methods, 432 runs) | Branch cooperation: **671.68 ms** vs. Original Babirusa: **671.79 ms**, Matched local search: **671.64 ms** (212 evaluated donor transfers; 43 step improvements; 12 directly installed) | None of the 8 global-delay or 8 revocation-delay contrasts significant after Holm correction |
| **Supporting Cooperation Study (Fixed-Size Records)** (`analysis/data/cooperation_validation/`) | 48 (8 methods) | Sequential cooperation: **587.59 ms**; significant latency reductions vs. GA (2.86%), PSO (2.62%), GWO (3.71%) | Significant vs. GA/PSO/GWO; matched local search ahead on 256-evaluation snapshot objective |
| **Recurring Adaptation Control (Fixed-Size Records)** (`data/recurring_adaptation/`) | 96 (5 conditions) | Recurring Babirusa **591.86 ms** vs. Initial-only **603.11 ms** (**1.86% reduction**); Matched local search **1.78% reduction** | Both within-method recurring effects significant (*p* = 0.00002) |

All unfavorable, null, and inconclusive comparisons are retained in the datasets and analysis tables.

---

## Repository Structure

| Path | Contents |
|---|---|
| `code/abobft/` | Core hierarchical BFT simulation, key-lifecycle, epoch transition, audit, and Babirusa optimization package (`code/pyproject.toml` included) |
| `code/scripts/` | Phase and stage experiment runners, calibration tools, and reporting scripts |
| `code/tests/` | Unit and integration test suite for the hierarchical BFT and Babirusa optimization modules |
| `code/revisions/` | Frozen per-study optimization engines & experiment harnesses (`architecture_neighborhood_20261114`, `bulk_handover_preparation_20261114`, `transition_aware_search_20261122`, `coherent_cooperation_20261124`, `family_cooperation_20261124`, `family_relinking_20261124`, `release_harness`) |
| `code/figure_generation/` | Reproducible Matplotlib scripts for vector schematic diagrams (`generate_schematics.py`) and empirical plots |
| `data/integrated_service/` | Principal 48-case integrated signed-lifecycle summary, paired contrasts, and revocation-propagation curve tables |
| `data/branch_cooperation/` | Independent 48-case branch-cooperation confirmation, development summaries, statistical plans, and operator diagnostics |
| `data/recurring_adaptation/` | 96-case recurring-vs.-initial-only adaptation contrast tables, metrics, and operator exposure |
| `data/search_limits/` | Evaluation-limit study contrast tables, metrics, and operator exposure |
| `data/tables/honing_guidance/` | 30-case traversal × guidance × family-count diagnostic tables |
| `analysis/` | Statistical reanalysis scripts (`reanalyse.py`, `test_reanalyse.py`, `STATISTICAL_METHODS.md`, `RELEASE_TO_EXPERIMENT.md`), forecast diagnostics (`forecast_diagnostics/`), and case-level CSVs (`analysis/data/`) for reconfiguration, cooperation, architecture controls, sensitivity, and repeated timing |
| `figures/manuscript_revision027/` | All 10 final manuscript figures (`Fig01`–`Fig10` in PNG, SVG, PDF, and EPS) with `FIGURE_LIST.md` |
| `figures/published/` | Additional supplementary and historical publication figures |
| `provenance/` | Hash manifests, archive verification receipts, portability checks, and sensitive-file scan receipts |
| `tools/` | Packaging and verification helper scripts |

---

## Quick Start

Requires **Python 3.11+** (tested with Python 3.12, NumPy 2.x, SciPy 1.16+, Matplotlib 3.9+, Cryptography 44+, Pytest 8+).

```bash
python -m venv .venv
# Linux/macOS: source .venv/bin/activate
# Windows PowerShell: .venv\Scripts\Activate.ps1
pip install -r requirements.txt
pip install -e code[test]
```

### Run Verification Tests

```bash
# Reanalysis adapter unit tests
python analysis/test_reanalyse.py

# Core key-lifecycle and Babirusa operator unit tests
pytest code/tests/test_keys.py code/tests/test_stage6t_model.py code/tests/test_stage6t_operators.py
```

### Regenerate Vector Schematics (Figs. 1 & 2)

```bash
python code/figure_generation/generate_schematics.py
```

### Inspect Statistical Methods & Case-Level Tables

- Statistical definitions (stratified bootstrap, paired sign-flip tests, finite-simulation correction, Holm families): [`analysis/STATISTICAL_METHODS.md`](analysis/STATISTICAL_METHODS.md)
- Study-to-dataset mapping: [`analysis/RELEASE_TO_EXPERIMENT.md`](analysis/RELEASE_TO_EXPERIMENT.md)
- Principal integrated 48-case results: [`data/integrated_service/summary.csv`](data/integrated_service/summary.csv) and [`data/integrated_service/comparisons.csv`](data/integrated_service/comparisons.csv)
- Independent branch-cooperation confirmation: [`data/branch_cooperation/confirmation/summary.csv`](data/branch_cooperation/confirmation/summary.csv) and [`data/branch_cooperation/confirmation/comparisons.csv`](data/branch_cooperation/confirmation/comparisons.csv)
- Recurring adaptation & search-limit tables: [`data/recurring_adaptation/comparisons.csv`](data/recurring_adaptation/comparisons.csv) and [`data/search_limits/comparisons.csv`](data/search_limits/comparisons.csv)

---

## Large Raw Event-Log Archives

Complete per-record discrete-event journals (several gigabytes across all cohorts, including `portable_scientific_release002.zip` and `supporting_source_inputs001.zip`) exceed GitHub's 100 MB per-file limit and are excluded from Git tracking via `.gitignore`. All derived case-level datasets, paired contrasts, operator summaries, statistical scripts, and source code are tracked directly in this repository; full raw event logs are available from the corresponding author upon reasonable request.

---

## Funding, License & Citation

This work was supported by Universitas Indonesia through the Indonesian Collaborative Research (RKI) program (Grant `PKS-624/UN2.R/HKP.05/2025`) and the Indonesia Endowment Fund for Education (LPDP).

This repository is released under the **MIT License** — see [`LICENSE`](LICENSE) for details. Please see [`CITATION.cff`](CITATION.cff) for citation metadata.
