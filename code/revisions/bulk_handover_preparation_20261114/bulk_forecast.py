"""Release-aware gate with equivalent per-stage bulk handover preparation.

The objective, paid options, release projection, threshold and gate arithmetic
are unchanged. There is no state or fitness reuse across preparation calls.
"""
from abobft.common import digest
import causal_forecast as legacy
import release_forecast as frozen
import batch_handover

configuration = frozen.configuration
metrics = frozen.metrics
prepare = frozen.prepare


def prepare_candidates(case, paid_rows, prepared):
    """Preserve paid-row order and first occurrence; factor installed-side work."""
    legacy._require(digest(case) == prepared['case_digest'], 'matching public case')
    options, unique, changed_plans = [], set(), []
    for row in paid_rows:
        values = metrics(row)
        if values is None or row.get('plan') is None:
            continue
        key = digest(row['plan'])
        if key in unique:
            continue
        unique.add(key)
        changed = row['plan'] != prepared['installed_plan']
        options.append(dict(row=row, values=values, plan_digest=key, changed=changed, transition=None))
        if changed:
            changed_plans.append(row['plan'])
    # The original does not validate an installed plan or compute any handover
    # when all options are retention/invalid. Preserve this behavior exactly.
    if changed_plans:
        transitions = iter(batch_handover.handovers(case, prepared['installed_plan'], changed_plans))
        for option in options:
            if option['changed']:
                option['transition'] = next(transitions)
    return options


def choose(case, paid_rows, prepared, selection_wall_ms, *, candidates=None):
    if candidates is None:
        candidates = prepare_candidates(case, paid_rows, prepared)
    return frozen.choose(case, paid_rows, prepared, selection_wall_ms, candidates=candidates)
