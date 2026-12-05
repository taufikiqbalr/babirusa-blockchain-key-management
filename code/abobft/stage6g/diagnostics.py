"""Postcutoff receipt representation observations, without a derived state cache."""
from abobft.common import canonical
from abobft.stage6f.diagnostics import snapshot as existing_snapshot


SCHEMA = "stage6g/upstream-diagnostics/v1"


def snapshot(runtime):
    from .receipts import RECEIPT_SCHEMA, is_receipt_reference
    result = existing_snapshot(runtime)
    result["schema"] = SCHEMA
    state = runtime.adapter.machine.application_state
    receipts = state.get("receipts", {})
    compact = sum(is_receipt_reference(value) for value in receipts.values())
    legacy = sum(isinstance(value, dict) and "parent_certificate" in value
                 for value in receipts.values())
    result["receipt_representation"] = dict(
        compact_generation=runtime.intents.compact_receipts,
        reference_schema=RECEIPT_SCHEMA,
        ledger_canonical_bytes=len(canonical(state)),
        compact_receipts=compact, legacy_receipts=legacy,
        other_receipts=len(receipts) - compact - legacy,
        embedded_parent_certificate_bytes=sum(len(canonical(value["parent_certificate"]))
            for value in receipts.values() if isinstance(value, dict) and "parent_certificate" in value),
        scope="unsigned postcutoff current ledger bytes and receipt counts; not network or CPU savings")
    return result
