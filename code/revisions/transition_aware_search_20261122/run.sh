#!/usr/bin/env bash
set -euo pipefail
export PYTHONDONTWRITEBYTECODE=1
export OPENBLAS_NUM_THREADS=1
export OMP_NUM_THREADS=1
export MKL_NUM_THREADS=1
export PYTHONPATH='/home/taufik/abobft_hierarchical/revisions/transition_aware_search_20261122:/home/taufik/abobft_hierarchical/revisions/bulk_handover_preparation_20261114:/home/taufik/abobft_hierarchical/revisions/paid_architecture_arbitration_20261114:/home/taufik/abobft_hierarchical/revisions/release_aware_drain_20261114:/home/taufik/abobft_hierarchical/revisions/service_controller_20261114:/home/taufik/abobft_hierarchical/revisions/architecture_neighborhood_20261114:/mnt/hdd/taufik_abobft_family_efficiency_20261103:/mnt/hdd/taufik_abobft_confirmatory_20261103:/mnt/hdd/taufik_abobft_cooperation_revision_20261103:/home/taufik/abobft_hierarchical/src:/home/taufik/abobft_hierarchical/scripts:/home/taufik/li_babirusa_bft/src'
export MPLCONFIGDIR='/home/taufik/abobft_hierarchical/revisions/transition_aware_search_20261122/tmp/mpl'
export TMPDIR='/home/taufik/abobft_hierarchical/revisions/transition_aware_search_20261122/tmp'
mkdir -p "$MPLCONFIGDIR"
cd /home/taufik/abobft_hierarchical/revisions/transition_aware_search_20261122
exec /home/taufik/taufik-py312/bin/python3.12 "$@"
