#!/usr/bin/env bash
set -euo pipefail
export PYTHONDONTWRITEBYTECODE=1
export OPENBLAS_NUM_THREADS=1
export OMP_NUM_THREADS=1
export MKL_NUM_THREADS=1
ROOT='/home/taufik/abobft_hierarchical'
export PYTHONPATH="$ROOT/revisions/coherent_cooperation_20261124/experiments:$ROOT/revisions/coherent_cooperation_20261124/engine:$ROOT/revisions/family_relinking_20261124/experiments:$ROOT/revisions/family_relinking_20261124/engine:$ROOT/revisions/family_cooperation_20261124/experiments:$ROOT/revisions/family_cooperation_20261124/engine:$ROOT/revisions/nature_actions_20261124/experiments:$ROOT/revisions/nature_actions_20261124:$ROOT/revisions/journal_chart_extension_20261122/snapshot_study:$ROOT/revisions/journal_chart_extension_20261122/analysis:$ROOT/revisions/journal_chart_extension_20261122:$ROOT/revisions/transition_aware_search_20261122/refinement:$ROOT/revisions/transition_aware_search_20261122:$ROOT/revisions/bulk_handover_preparation_20261114:$ROOT/revisions/paid_architecture_arbitration_20261114:$ROOT/revisions/release_aware_drain_20261114:$ROOT/revisions/service_controller_20261114:$ROOT/revisions/architecture_neighborhood_20261114:/mnt/hdd/taufik_abobft_family_efficiency_20261103:/mnt/hdd/taufik_abobft_confirmatory_20261103:/mnt/hdd/taufik_abobft_cooperation_revision_20261103:$ROOT/src:$ROOT/scripts:/home/taufik/li_babirusa_bft/src"
export MPLCONFIGDIR="$ROOT/revisions/coherent_cooperation_20261124/tmp/mpl"
export TMPDIR="$ROOT/revisions/coherent_cooperation_20261124/tmp"
mkdir -p "$MPLCONFIGDIR"
exec /home/taufik/taufik-py312/bin/python3.12 "$@"
