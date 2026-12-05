"""Phase-one integration without synthesizing any quorum certificates.

``validate_order`` checks a proposed value before a replica votes. A stable
ORDER certificate is applied through the original verified state machine only
after genuine stage-two prepare/commit and order-signature collection.
"""
from __future__ import annotations

from copy import deepcopy

from ..common import Certificate, Configuration, ProtocolRejected, canonical, sign_vote
from ..continuity import ContinuityLedger, EpochHistory
from ..validation import LedgerValidator


class Stage2Adapter:
    def __init__(self,genesis,registry,initial_state=None,*,ledger=False,parents=None,admitted_nodes=None):
        self.genesis=genesis
        self.registry=dict(registry)
        self.parents=dict(parents or {})
        self.admitted_nodes=frozenset(registry if admitted_nodes is None else admitted_nodes)
        if not set(genesis.members) <= self.admitted_nodes or not self.admitted_nodes <= set(registry):
            raise ProtocolRejected("chain admission does not cover its genesis configuration")
        self.ledger=ledger
        if initial_state is None:
            initial_state=ContinuityLedger(genesis.chain).snapshot() if ledger else {}
        self.initial_state=deepcopy(initial_state)
        self.proofs={}
        validator=LedgerValidator(genesis.chain,self.proofs,self.parents) if ledger else None
        self.history=EpochHistory(genesis,self.registry,application_state=initial_state,
                                  application_validator=validator)
        self.proofs[genesis.chain]=self.history

    @property
    def active(self): return self.history.active

    @property
    def sequence(self): return self.history.sequence

    @property
    def log_head(self): return self.history.log_head

    @property
    def machine(self): return self.history.machine

    def validate_order(self,body):
        """Pure pre-vote validation, matching the phase-one command contract."""
        expected={"chain","epoch","configuration","sequence","previous","command"}
        if not isinstance(body,dict) or set(body) != expected:
            raise ProtocolRejected("invalid proposed ORDER fields")
        if (body["chain"] != self.active.chain or type(body["epoch"]) is not int
                or body["epoch"] != self.active.epoch or body["configuration"] != self.active.digest
                or type(body["sequence"]) is not int or body["sequence"] != self.sequence+1
                or body["previous"] != self.log_head):
            raise ProtocolRejected("proposed ORDER does not extend the local finalized prefix")
        command=body["command"]
        if not isinstance(command,dict) or not isinstance(command.get("type"),str):
            raise ProtocolRejected("invalid proposed application command")
        kind=command["type"]
        machine=self.machine
        if kind == "APPLY":
            if set(command) != {"type","state"} or not isinstance(command["state"],dict):
                raise ProtocolRejected("invalid APPLY fields")
            canonical(command["state"])
            if machine.phase != "ACTIVE":
                raise ProtocolRejected("application is frozen during transition")
            if self.ledger:
                LedgerValidator(self.active.chain,self.proofs,self.parents)(
                    machine.application_state,deepcopy(command["state"]))
        elif kind == "PREPARE":
            if set(command) != {"type","candidate","transition_id"} or machine.phase != "ACTIVE":
                raise ProtocolRejected("invalid or competing transition preparation")
            self._transition_id(command["transition_id"])
            if command["transition_id"] in machine.transition_history:
                raise ProtocolRejected("transition was already resolved")
            candidate=Configuration.from_dict(command["candidate"])
            if (candidate.chain != self.active.chain or candidate.epoch != self.active.epoch+1
                    or candidate.previous != self.active.digest or len(candidate.members) != len(self.active.members)
                    or not set(candidate.members) <= self.admitted_nodes):
                raise ProtocolRejected("invalid incoming configuration")
        elif kind in {"ACTIVATE","ABORT"}:
            expected={"type","transition_id","ready"} if kind == "ACTIVATE" else {"type","transition_id"}
            if set(command) != expected or machine.phase != "PREPARING":
                raise ProtocolRejected("invalid transition resolution")
            self._transition_id(command["transition_id"])
            pending=machine.pending_transition
            if command["transition_id"] != pending["transition_id"]:
                raise ProtocolRejected("transition does not match the frozen boundary")
            if kind == "ACTIVATE":
                from ..common import verify_certificate
                ready=Certificate.from_dict(command["ready"])
                candidate=Configuration.from_dict(pending["candidate"])
                verify_certificate(ready,candidate,self.registry,purpose="READY")
                if ready.body != machine.ready_content():
                    raise ProtocolRejected("READY does not bind the exact transferred snapshot")
        else:
            raise ProtocolRejected("unsupported application command")

    @staticmethod
    def _transition_id(value):
        if not isinstance(value,str) or not value or len(value)>256:
            raise ProtocolRejected("invalid transition identifier")

    def apply_order(self,certificate):
        if not isinstance(certificate,Certificate):
            certificate=Certificate.from_dict(certificate)
        if certificate.body["sequence"] <= self.sequence:
            record=self.history.order_record(certificate.body["sequence"])
            from ..common import verify_certificate
            if record is None or Certificate.from_dict(record).digest != certificate.digest:
                raise ProtocolRejected("conflicting historical ORDER")
            config=self.history.configuration_for(certificate.body["epoch"])
            verify_certificate(certificate,config,self.registry,purpose="ORDER")
            return
        self.validate_order(certificate.body)
        self.history.apply_order(certificate)

    def export_state(self):
        return self.history.to_dict()

    def ready_vote(self,node,key):
        """Sign only after this observer has verified the PREPARE and its data.

        Caller must durably persist this locally reconstructed state before
        returning the vote. Transport/core storage supplies that ordering.
        """
        pending=self.machine.pending_transition
        if pending is None:
            raise ProtocolRejected("no transferred prepared state")
        candidate=Configuration.from_dict(pending["candidate"])
        if node not in candidate.members:
            raise ProtocolRejected("node is not an incoming validator")
        return sign_vote("READY",self.machine.ready_content(),node,key).to_dict()

    def checkpoint_vote(self,content,node,key):
        """Attest only an exact locally finalized current-epoch source record."""
        from ..continuity import checkpoint_content
        if not isinstance(content,dict) or node not in self.active.members:
            raise ProtocolRejected("only active source validators attest checkpoints")
        expected=checkpoint_content(self.history,content["source_order"],
            content["destination_chain"],content["previous_checkpoint"])
        if content != expected or content["epoch"] != self.active.epoch:
            raise ProtocolRejected("checkpoint must bind the exact current-epoch finalized source state")
        if self.parents.get(self.active.chain) != content["destination_chain"]:
            raise ProtocolRejected("checkpoint destination is not the pinned parent")
        if self.ledger and content["previous_checkpoint"] != ContinuityLedger(
                self.active.chain,self.machine.application_state).export_head(content["destination_chain"]):
            raise ProtocolRejected("checkpoint does not extend the durable outgoing head")
        return sign_vote("CHECKPOINT",content,node,key).to_dict()

    def install_proof_orders(self,records,genesis_by_chain,initial_states):
        """Atomically install a publicly verifiable dependency batch.

        Trust roots come from node configuration, never the proof request.
        A wholly historical batch still undergoes complete certificate
        verification, but cannot mutate history and needs no rollback copy.
        Every mixed or advancing batch retains the ordinary complete rollback.
        """
        backup=None if self._proof_records_read_only(records,genesis_by_chain) else deepcopy(self.proofs)
        try:
            self._install_proof_orders(records,genesis_by_chain,initial_states)
        except (ProtocolRejected,KeyError,TypeError,ValueError,IndexError,AttributeError) as exc:
            if backup is not None:
                # Own consensus did not advance during proof import. Keep the
                # original own history, then restore and rebind every validator.
                backup[self.active.chain]=self.history
                self.proofs.clear()
                self.proofs.update(backup)
                if self.ledger:
                    for chain,history in self.proofs.items():
                        history.machine._application_validator=LedgerValidator(chain,self.proofs,self.parents)
            if isinstance(exc,ProtocolRejected):
                raise
            raise ProtocolRejected("malformed dependency proof batch") from exc

    def _proof_records_read_only(self,records,genesis_by_chain):
        """Classify mutation potential only; this does not authenticate input.

        The ordinary verifier below still parses and authenticates every
        incoming certificate, including duplicate signer variants. Its only
        mutating branches create a missing history or advance its sequence.
        Empty, malformed and genuinely advancing batches use full rollback.
        """
        if not isinstance(records,list) or not records:
            return False
        try:
            for row in records:
                chain=row["chain"]
                body=row["certificate"]["body"]
                sequence=body["sequence"]
                if (not isinstance(chain,str) or chain not in genesis_by_chain
                        or body["chain"] != chain or chain not in self.proofs
                        or type(sequence) is not int or not 1<=sequence<=self.proofs[chain].sequence):
                    return False
        except (KeyError,TypeError,ValueError,IndexError,AttributeError):
            return False
        return True

    def _install_proof_orders(self,records,genesis_by_chain,initial_states):
        """Verify dependency history in chronological order from pinned roots.

        Records carry real finalized ORDER QCs, never controller authorization.
        Existing prefixes are idempotent. All callbacks see already verified
        predecessor dependencies. Source own-chain records are also proof input.
        """
        if not isinstance(records,list):
            raise ProtocolRejected("dependency proof records must be a list")
        for row in records:
            chain=row["chain"]
            cert=Certificate.from_dict(row["certificate"])
            if chain not in genesis_by_chain or cert.body["chain"] != chain:
                raise ProtocolRejected("dependency lacks a pinned source genesis")
            if chain == self.active.chain:
                # Own ordering is installed by the voting core, not a proof RPC.
                if cert.body["sequence"]>self.sequence:
                    raise ProtocolRejected("proof RPC cannot advance local consensus")
                existing=self.history.order_record(cert.body["sequence"])
                if existing is None or Certificate.from_dict(existing).digest != cert.digest:
                    raise ProtocolRejected("own dependency prefix mismatch")
                from ..common import verify_certificate
                verify_certificate(cert,self.history.configuration_for(cert.body["epoch"]),
                                   self.registry,purpose="ORDER")
                continue
            if chain not in self.proofs:
                genesis=Configuration.from_dict(genesis_by_chain[chain])
                if genesis.chain != chain:
                    raise ProtocolRejected("pinned dependency genesis mismatch")
                self.proofs[chain]=EpochHistory(genesis,self.registry,
                    application_state=initial_states[chain],
                    application_validator=LedgerValidator(chain,self.proofs,self.parents))
            history=self.proofs[chain]
            if cert.body["sequence"] <= history.sequence:
                existing=history.order_record(cert.body["sequence"])
                if existing is None or Certificate.from_dict(existing).digest != cert.digest:
                    raise ProtocolRejected("conflicting dependency prefix")
                from ..common import verify_certificate
                verify_certificate(cert,history.configuration_for(cert.body["epoch"]),self.registry,purpose="ORDER")
            else:
                history.apply_order(cert)
