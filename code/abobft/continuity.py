"""Certificate-derived epochs and durable hierarchical checkpoint obligations.

This is a deterministic application-state prototype over an *already ordered*
BFT log.  A quorum signature is not a replacement for agreement.  Source
histories are replayed from a caller-pinned genesis through ``EpochMachine``;
there is no controller-maintained membership registry to trust.

Ledger methods return candidates.  A caller must validate and order the
candidate using APPLY before sending an export or treating a receipt as
durable.  Storing an obligation does not mean that its destination has seen it.
"""

from __future__ import annotations

import json
import re
from typing import Any, Mapping

from .common import (
    Certificate,
    Configuration,
    ProtocolRejected,
    canonical,
    digest,
    verify_certificate,
)
from .epoch import EpochMachine


class CheckpointUnavailable(ProtocolRejected):
    """A valid-looking dependency is not in the verified prefix yet.

    The caller may retry after it obtains the missing ORDER/checkpoint prefix.
    This exception never installs an unverified checkpoint in application state.
    """


def _copy(value: Any) -> Any:
    return json.loads(canonical(value))


def _hash(value: Any, *, empty: bool = False) -> bool:
    return isinstance(value, str) and (
        (empty and value == "") or bool(re.fullmatch(r"[0-9a-f]{64}", value))
    )


def _identifier(value: Any, label: str) -> str:
    if not isinstance(value, str) or not value or len(value) > 256:
        raise ProtocolRejected(f"invalid {label}")
    return value


_CHECKPOINT_FIELDS = {
    "chain", "epoch", "configuration", "destination_chain", "source_order",
    "application_height", "previous_checkpoint", "operation_ids", "payload_root",
}


class EpochHistory:
    """Replay a complete certified source prefix and derive epoch height ranges.

    An epoch with an accepted ACTIVATE at application height h may certify
    checkpoints only through h.  Its successor starts at h+1.  Thus a delayed
    old-epoch checkpoint remains acceptable, but an unsigned assertion about
    the old epoch's cutoff is never authority.  An APPLY must actually appear
    in this prefix; a standalone CHECKPOINT quorum is insufficient.

    The caller pins both the genesis configuration and initial application
    state.  This object authenticates a supplied ordered prefix; it does not
    discover the latest prefix or resolve competing underlying ORDER decisions.
    """

    def __init__(
        self,
        genesis: Configuration,
        registry: Mapping[str, str],
        initial_state: dict | None = None,
        *,
        application_state: dict | None = None,
        application_validator=None,
    ) -> None:
        if initial_state is not None and application_state is not None:
            raise ProtocolRejected("supply one initial application-state argument")
        if application_state is not None:
            initial_state = application_state
        self.genesis = genesis
        self.registry = dict(registry)
        self._initial_state = {} if initial_state is None else _copy(initial_state)
        self.machine = EpochMachine(
            genesis, self.registry, self._initial_state,
            application_validator=application_validator,
        )
        self._orders: list[dict] = []
        self._configurations: dict[int, Configuration] = {0: genesis}
        self._ranges: dict[int, dict] = {
            0: {"first": 1, "last": None, "activation": ""},
        }
        self._applies: dict[str, dict] = {}

    @property
    def chain(self) -> str:
        return self.genesis.chain

    @property
    def application_height(self) -> int:
        return self.machine.application_height

    @property
    def active(self) -> Configuration:
        return self.machine.active

    @property
    def log_head(self) -> str:
        return self.machine.log_head

    @property
    def sequence(self) -> int:
        return self.machine.sequence

    def configuration_for(self, epoch: int) -> Configuration:
        if type(epoch) is not int or epoch < 0:
            raise ProtocolRejected("invalid checkpoint epoch")
        if epoch not in self._configurations:
            raise CheckpointUnavailable("epoch activation is absent from the verified prefix")
        return self._configurations[epoch]

    def height_range(self, epoch: int) -> dict:
        self.configuration_for(epoch)
        return _copy(self._ranges[epoch])

    def apply_record(self, order_digest: str) -> dict:
        if not _hash(order_digest):
            raise ProtocolRejected("invalid source ORDER digest")
        if order_digest not in self._applies:
            raise CheckpointUnavailable("finalized source APPLY is absent from the verified prefix")
        return _copy(self._applies[order_digest])

    def order_record(self, sequence: int) -> dict:
        """Return one isolated record from the already verified ordered prefix.

        Sequences are consecutive and one-based. Looking up one historical
        certificate does not require serializing every earlier application
        state. This is a direct view of durable protocol history, not a second
        index or a signature-verification cache.
        """
        if type(sequence) is not int or sequence < 1:
            raise ProtocolRejected("invalid historical ORDER sequence")
        if sequence > self.sequence or sequence > len(self._orders):
            raise CheckpointUnavailable("historical ORDER is absent from the verified prefix")
        record = self._orders[sequence - 1]
        if record["body"]["sequence"] != sequence:
            raise ProtocolRejected("historical ORDER position is inconsistent")
        return _copy(record)

    def iter_apply_orders(self, *, epoch: int | None = None, newest: bool = False,
                          require_operations: bool = False,
                          state_maps: tuple[str, ...] = (), state_key: str | None = None):
        """Read matching verified APPLYs without copying unrelated history.

        The existing ordered prefix remains the authority; this builds no
        index and remembers no verification result. Each yielded record is an
        isolated copy. Callers holding the runtime lock may stop after their
        first match rather than serialize every cumulative application state.
        ``state_maps`` matches a key in any named application-state map.
        """
        if epoch is not None and (type(epoch) is not int or epoch < 0):
            raise ProtocolRejected("invalid APPLY lookup epoch")
        if type(newest) is not bool or type(require_operations) is not bool:
            raise ProtocolRejected("invalid APPLY lookup direction or operations flag")
        if (not isinstance(state_maps, tuple)
                or any(not isinstance(name, str) or not name for name in state_maps)
                or (state_maps and (not isinstance(state_key, str) or not state_key))
                or (not state_maps and state_key is not None)):
            raise ProtocolRejected("invalid APPLY lookup map key")
        # Freeze the visited positions, not copies of their cumulative states.
        # Runtime callers hold their ordinary lock for the complete lookup.
        positions = range(len(self._orders) - 1, -1, -1) if newest else range(len(self._orders))
        for index in positions:
            record = self._orders[index]
            body = record["body"]
            command = body["command"]
            if command.get("type") != "APPLY" or (epoch is not None and body["epoch"] != epoch):
                continue
            state = command.get("state", {})
            if require_operations and not state.get("operations"):
                continue
            if state_maps and not any(isinstance(state.get(name), dict)
                                      and state_key in state[name] for name in state_maps):
                continue
            yield _copy(record)

    def apply_order(self, certificate: Certificate) -> dict:
        """Execute exactly the next certified ORDER; rejected input is atomic."""
        previous = self.machine.active
        # EpochMachine validates the complete command before mutating its state.
        event = self.machine.apply_order(certificate)
        if event["type"] == "APPLY":
            self._applies[certificate.digest] = {
                "certificate": certificate.to_dict(),
                "configuration": previous.to_dict(),
                "epoch": previous.epoch,
                "application_height": self.machine.application_height,
                "state": self.machine.application_state,
            }
        elif event["type"] == "ACTIVATE":
            cutoff = self.machine.application_height
            self._ranges[previous.epoch]["last"] = cutoff
            installed = self.machine.active
            self._configurations[installed.epoch] = installed
            self._ranges[installed.epoch] = {
                "first": cutoff + 1,
                "last": None,
                "activation": certificate.digest,
            }
        self._orders.append(certificate.to_dict())
        return _copy(event)

    def verify_checkpoint(self, certificate: Certificate) -> dict:
        if not isinstance(certificate, Certificate):
            raise ProtocolRejected("expected CHECKPOINT certificate")
        body = certificate.body
        if set(body) != _CHECKPOINT_FIELDS:
            raise ProtocolRejected("invalid CHECKPOINT fields")
        config = self.configuration_for(body["epoch"])
        verify_certificate(certificate, config, self.registry, purpose="CHECKPOINT")
        destination = _identifier(body["destination_chain"], "checkpoint destination")
        if destination == self.chain:
            raise ProtocolRejected("checkpoint destination must differ from its source")
        height = body["application_height"]
        if type(height) is not int or height < 1:
            raise ProtocolRejected("invalid checkpoint application height")
        interval = self._ranges[config.epoch]
        if height < interval["first"] or (
            interval["last"] is not None and height > interval["last"]
        ):
            raise ProtocolRejected("checkpoint lies outside its certified epoch height range")
        if not _hash(body["previous_checkpoint"], empty=True) or not _hash(body["payload_root"]):
            raise ProtocolRejected("invalid checkpoint hash")
        ids = body["operation_ids"]
        if (
            not isinstance(ids, list)
            or not ids
            or any(not isinstance(i, str) or not i for i in ids)
            or ids != sorted(set(ids))
        ):
            raise ProtocolRejected("checkpoint original operation IDs must be sorted and distinct")
        record = self.apply_record(body["source_order"])
        if record["epoch"] != config.epoch or record["application_height"] != height:
            raise ProtocolRejected("checkpoint does not bind the claimed source APPLY")
        operations = record["state"].get("operations")
        if not isinstance(operations, dict) or sorted(operations) != ids:
            raise ProtocolRejected("checkpoint does not preserve all source original operations")
        if any(
            not isinstance(operation, dict) or operation.get("operation_id") != original_id
            for original_id, operation in operations.items()
        ):
            raise ProtocolRejected("checkpoint original identities disagree with their payloads")
        if digest(operations) != body["payload_root"]:
            raise ProtocolRejected("checkpoint payload root does not match the source APPLY")
        return _copy(body)

    def to_dict(self) -> dict:
        return {
            "schema": "abobft-epoch-history/v1",
            "genesis": self.genesis.to_dict(),
            "initial_state": _copy(self._initial_state),
            "orders": _copy(self._orders),
        }

    @classmethod
    def from_dict(
        cls,
        value: dict,
        registry: Mapping[str, str],
        *,
        expected_genesis: Configuration,
        expected_initial_state: dict | None = None,
        expected_log_head: str | None = None,
        application_validator=None,
    ) -> "EpochHistory":
        """Replay while retaining caller-pinned trust anchors.

        Serialized genesis/initial-state fields are checked, never adopted as
        independent authority.  A truncated but otherwise valid prefix remains
        a prefix; callers that need a particular head must also pin that head.
        """
        expected_fields = {"schema", "genesis", "initial_state", "orders"}
        if not isinstance(value, dict) or set(value) != expected_fields:
            raise ProtocolRejected("invalid serialized source history")
        initial = {} if expected_initial_state is None else _copy(expected_initial_state)
        if (
            value["schema"] != "abobft-epoch-history/v1"
            or value["genesis"] != expected_genesis.to_dict()
            or value["initial_state"] != initial
            or not isinstance(value["orders"], list)
        ):
            raise ProtocolRejected("source history does not match pinned trust anchors")
        result = cls(
            expected_genesis, registry, initial,
            application_validator=application_validator,
        )
        for row in value["orders"]:
            result.apply_order(Certificate.from_dict(row))
        if expected_log_head is not None and result.log_head != expected_log_head:
            raise ProtocolRejected("source history does not reach the pinned log head")
        return result


def checkpoint_content(
    history: EpochHistory,
    source_order: Certificate | str,
    destination_chain: str,
    previous_checkpoint: str = "",
) -> dict:
    """Create a CHECKPOINT body bound to one replayed source APPLY.

    Payloads are cumulative original operations.  This transparent correctness
    prototype deliberately does not claim compact Merkle proofs or bounded
    storage; roots avoid recursive inclusion of pending-export certificates.
    """
    destination = _identifier(destination_chain, "checkpoint destination")
    if destination == history.chain:
        raise ProtocolRejected("checkpoint destination must differ from its source")
    if not _hash(previous_checkpoint, empty=True):
        raise ProtocolRejected("invalid previous checkpoint digest")
    order_digest = source_order.digest if isinstance(source_order, Certificate) else source_order
    record = history.apply_record(order_digest)
    operations = record["state"].get("operations")
    if not isinstance(operations, dict) or not operations:
        raise ProtocolRejected("source APPLY contains no original operations")
    config = history.configuration_for(record["epoch"])
    return {
        "chain": config.chain,
        "epoch": config.epoch,
        "configuration": config.digest,
        "destination_chain": destination,
        "source_order": order_digest,
        "application_height": record["application_height"],
        "previous_checkpoint": previous_checkpoint,
        "operation_ids": sorted(operations),
        "payload_root": digest(operations),
    }


_MAP_FIELDS = (
    "operations", "key_records", "anchors", "source_heads", "source_heights",
    "pending_exports", "receipts", "export_heads", "export_heights",
)


class ContinuityLedger:
    """Immutable-candidate helpers for application state replicated by APPLY.

    Pending exports and receipts are protocol obligations, not application
    caching.  Neither this class nor EpochHistory performs optimizer fitness
    memoization or uses learning.  Candidate generation has no network side
    effects and never changes this instance.
    """

    def __init__(self, chain: str, state: dict | None = None) -> None:
        self.chain = _identifier(chain, "ledger chain")
        if state is None:
            candidate = {"chain": chain, **{key: {} for key in _MAP_FIELDS}}
        else:
            candidate = _copy(state)
            if not isinstance(candidate, dict) or candidate.get("chain") != chain:
                raise ProtocolRejected("ledger state belongs to a different chain")
            for key in _MAP_FIELDS:
                # Allows the explicit addition of the two outgoing ancestry
                # maps to earlier empty prototype states, never removal.
                candidate.setdefault(key, {})
        if any(not isinstance(candidate[key], dict) for key in _MAP_FIELDS):
            raise ProtocolRejected("ledger maps must be JSON objects")
        if set(candidate["source_heads"]) != set(candidate["source_heights"]):
            raise ProtocolRejected("source checkpoint head/height maps disagree")
        if set(candidate["export_heads"]) != set(candidate["export_heights"]):
            raise ProtocolRejected("export checkpoint head/height maps disagree")
        self._state = candidate

    def snapshot(self) -> dict:
        return _copy(self._state)

    def export_head(self, destination_chain: str) -> str:
        return self._state["export_heads"].get(destination_chain, "")

    def unexported_operation_ids(self, destination_chain: str) -> list[str]:
        """Originals not represented in this destination's durable export tail.

        An operation can be finalized before a CHECKPOINT is assembled.  Its
        identity remains in replicated ``operations``; exposing this difference
        prevents an empty pending-export map being mistaken for no owed work.
        This method does not establish eventual scheduling or delivery.
        """
        destination = _identifier(destination_chain, "export destination")
        head = self.export_head(destination)
        represented: set[str] = set()
        if head:
            if head in self._state["pending_exports"]:
                checkpoint = self._state["pending_exports"][head]["checkpoint"]
            elif head in self._state["receipts"]:
                checkpoint = self._state["receipts"][head]["checkpoint"]
            else:
                raise ProtocolRejected("outgoing head has no durable export or receipt")
            represented = set(Certificate.from_dict(checkpoint).body["operation_ids"])
        return sorted(set(self._state["operations"]) - represented)

    def unacknowledged_operation_ids(self, destination_chain: str) -> list[str]:
        """All originals not yet covered by a durable receipt from destination."""
        destination = _identifier(destination_chain, "receipt destination")
        acknowledged: set[str] = set()
        for receipt in self._state["receipts"].values():
            if receipt["parent_chain"] == destination:
                acknowledged.update(Certificate.from_dict(
                    receipt["checkpoint"]).body["operation_ids"])
        return sorted(set(self._state["operations"]) - acknowledged)

    def candidate_operations(self, operations: list[dict]) -> dict:
        from .keys import apply_operations

        return apply_operations(self.snapshot(), operations, source_chain=self.chain)

    def candidate_accept_checkpoint(
        self,
        certificate: Certificate,
        source_history: EpochHistory,
    ) -> dict:
        """Validate an export and propose parent inclusion, without committing.

        Missing checkpoint predecessors are retriable.  They are not silently
        installed, because doing so could acknowledge a checkpoint fork.  An
        exact repeated checkpoint is an idempotent candidate after full crypto
        verification; different content at an accepted height is rejected.
        """
        from .keys import apply_operations

        body = source_history.verify_checkpoint(certificate)
        if body["destination_chain"] != self.chain:
            raise ProtocolRejected("checkpoint is addressed to another parent")
        state = self.snapshot()
        identity = certificate.digest
        if identity in state["anchors"]:
            accepted = Certificate.from_dict(state["anchors"][identity])
            if accepted.digest != identity or accepted.body != body:
                raise ProtocolRejected("stored checkpoint identity is inconsistent")
            return state
        source = body["chain"]
        head = state["source_heads"].get(source, "")
        height = state["source_heights"].get(source, 0)
        if body["application_height"] <= height:
            raise ProtocolRejected("checkpoint height is not strictly increasing")
        if body["previous_checkpoint"] != head:
            if body["previous_checkpoint"] in state["anchors"]:
                raise ProtocolRejected("checkpoint forks an accepted source ancestry")
            raise CheckpointUnavailable("checkpoint predecessor has not been accepted")
        record = source_history.apply_record(body["source_order"])
        operations = record["state"]["operations"]
        if head:
            old_body = Certificate.from_dict(state["anchors"][head]).body
            for original_id in old_body["operation_ids"]:
                if (
                    original_id not in operations
                    or operations[original_id] != state["operations"].get(original_id)
                ):
                    raise ProtocolRejected("checkpoint removes or changes a prior original operation")
        # Exact already-known originals remain in the ledger and are idempotent
        # in apply_operations.  Sort each owner's newly observed versions before
        # applying a cumulative source snapshot at a parent.
        originals = sorted(
            operations.values(),
            key=lambda operation: (
                operation.get("owner_id", ""), operation.get("version", 0),
                operation.get("operation_id", ""),
            ),
        )
        state = apply_operations(state, originals, source_chain=None)
        state["anchors"][identity] = certificate.to_dict()
        state["source_heads"][source] = identity
        state["source_heights"][source] = body["application_height"]
        return state

    def candidate_queue_export(
        self,
        certificate: Certificate,
        source_history: EpochHistory,
    ) -> dict:
        """Propose a durable obligation before the checkpoint may be sent."""
        if source_history.chain != self.chain:
            raise ProtocolRejected("cannot export a different chain's checkpoint")
        body = source_history.verify_checkpoint(certificate)
        state = self.snapshot()
        identity = certificate.digest
        # Previously discharged obligations are never reopened by a replay.
        if identity in state["receipts"]:
            return state
        if identity in state["pending_exports"]:
            prior = Certificate.from_dict(state["pending_exports"][identity]["checkpoint"])
            if prior.digest != identity or prior.body != body:
                raise ProtocolRejected("stored export identity is inconsistent")
            return state
        destination = body["destination_chain"]
        if body["previous_checkpoint"] != state["export_heads"].get(destination, ""):
            raise ProtocolRejected("export does not extend the durable outgoing ancestry")
        if body["application_height"] <= state["export_heights"].get(destination, 0):
            raise ProtocolRejected("export height is not strictly increasing")
        record = source_history.apply_record(body["source_order"])
        operations = record["state"]["operations"]
        if any(state["operations"].get(i) != value for i, value in operations.items()):
            raise ProtocolRejected("export operations are absent from the durable local candidate")
        state["pending_exports"][identity] = {
            "checkpoint": certificate.to_dict(),
            "destination_chain": destination,
            "operation_ids": list(body["operation_ids"]),
        }
        state["export_heads"][destination] = identity
        state["export_heights"][destination] = body["application_height"]
        return state

    def candidate_parent_receipt(
        self,
        parent_order: Certificate,
        parent_history: EpochHistory,
        checkpoint_digest: str,
    ) -> dict:
        """Discharge only after exact inclusion in a replayed parent APPLY.

        A transport acknowledgement, READY, CHECKPOINT certificate, or a parent
        ORDER that does not include this exact anchor is insufficient.  The
        resulting local state still needs its own ordered APPLY for durability.
        """
        if not isinstance(parent_order, Certificate) or parent_order.purpose != "ORDER":
            raise ProtocolRejected("receipt must be a finalized parent ORDER")
        if not _hash(checkpoint_digest):
            raise ProtocolRejected("invalid receipt checkpoint digest")
        record = parent_history.apply_record(parent_order.digest)
        if record["certificate"] != parent_order.to_dict():
            # Distinct signer subsets can prove the same content.  Verify the
            # supplied subset instead of treating content identity as a sig bypass.
            config = Configuration.from_dict(record["configuration"])
            verify_certificate(parent_order, config, parent_history.registry, purpose="ORDER")
        state = self.snapshot()
        already_received = checkpoint_digest in state["receipts"]
        if already_received:
            prior = state["receipts"][checkpoint_digest]
            if prior["parent_chain"] != parent_history.chain:
                raise ProtocolRejected("receipt is from another parent")
            queued = Certificate.from_dict(prior["checkpoint"])
            pending = {
                "destination_chain": queued.body["destination_chain"],
                "operation_ids": queued.body["operation_ids"],
            }
        elif checkpoint_digest in state["pending_exports"]:
            pending = state["pending_exports"][checkpoint_digest]
            queued = Certificate.from_dict(pending["checkpoint"])
        else:
            raise ProtocolRejected("receipt names no durable pending export")
        if pending["destination_chain"] != parent_history.chain:
            raise ProtocolRejected("receipt is from another parent")
        anchors = record["state"].get("anchors", {})
        if not isinstance(anchors, dict) or checkpoint_digest not in anchors:
            raise ProtocolRejected("parent ORDER does not contain the checkpoint anchor")
        included = Certificate.from_dict(anchors[checkpoint_digest])
        if included.digest != checkpoint_digest or included.body != queued.body:
            raise ProtocolRejected("parent anchor differs from the queued checkpoint")
        parent_operations = record["state"].get("operations")
        if not isinstance(parent_operations, dict) or any(
            parent_operations.get(original_id) != state["operations"].get(original_id)
            for original_id in pending["operation_ids"]
        ):
            raise ProtocolRejected("parent anchor has not preserved all original operation payloads")
        if already_received:
            return state
        state["receipts"][checkpoint_digest] = {
            "parent_chain": parent_history.chain,
            "parent_order": parent_order.digest,
            "application_height": record["application_height"],
            "checkpoint": queued.to_dict(),
            "parent_certificate": parent_order.to_dict(),
        }
        del state["pending_exports"][checkpoint_digest]
        return state
