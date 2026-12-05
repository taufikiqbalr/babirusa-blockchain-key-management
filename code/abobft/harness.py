"""Small explicit ordered-log fixture for correctness and integration exercises.

There is no simulated clock, network, throughput estimator or consensus voter
in this module. ORDER fixtures embody an *assumed* agreed log. This makes the
boundary inspectable rather than presenting signatures as distributed consensus.
"""
from __future__ import annotations

from .common import Certificate, Configuration, digest, fixture_certificate, fixture_keys, public_registry
from .continuity import ContinuityLedger, EpochHistory, checkpoint_content
from .validation import LedgerValidator


class FixtureHierarchy:
    def __init__(self, seed=2026102901):
        self.chains = ("local-0","regional-0","global-0")
        self.nodes = {chain:tuple(f"{chain}/v{i:02}" for i in range(16)) for chain in self.chains}
        self.keys = fixture_keys(tuple(n for nodes in self.nodes.values() for n in nodes),seed=seed)
        self.registry = public_registry(self.keys)
        self.parents = {"local-0":"regional-0","regional-0":"global-0"}
        self.histories = {}
        self.orders = []
        self.genesis = {}
        for chain in self.chains:
            nodes = self.nodes[chain]
            config = Configuration(chain,0,nodes[:4],nodes[0])
            self.genesis[chain] = config
            initial = ContinuityLedger(chain).snapshot()
            self.histories[chain] = EpochHistory(config,self.registry,application_state=initial,
                application_validator=LedgerValidator(chain,self.histories,self.parents))

    def ledger(self,chain) -> ContinuityLedger:
        return ContinuityLedger(chain,self.histories[chain].machine.application_state)

    def order(self,chain,command,*,signers=None) -> Certificate:
        history = self.histories[chain]
        certificate = fixture_certificate("ORDER",history.machine.order_content(command),
            history.active,self.keys,signers=signers)
        event = history.apply_order(certificate)
        self.orders.append(dict(chain=chain,event=event,certificate=certificate.to_dict()))
        return certificate

    def apply(self,chain,state) -> Certificate:
        return self.order(chain,dict(type="APPLY",state=state))

    def append_operations(self,chain,operations) -> Certificate:
        return self.apply(chain,self.ledger(chain).candidate_operations(operations))

    def checkpoint(self,source,source_order,*,destination=None) -> Certificate:
        history = self.histories[source]
        destination = destination or self.parents[source]
        content = checkpoint_content(history,source_order,destination,
            self.ledger(source).export_head(destination))
        config = history.configuration_for(content["epoch"])
        return fixture_certificate("CHECKPOINT",content,config,self.keys)

    def queue(self,checkpoint) -> Certificate:
        source = checkpoint.body["chain"]
        return self.apply(source,self.ledger(source).candidate_queue_export(checkpoint,self.histories[source]))

    def deliver(self,checkpoint) -> Certificate:
        body = checkpoint.body
        source_state = self.ledger(body["chain"]).snapshot()
        if (checkpoint.digest not in source_state["pending_exports"]
                and checkpoint.digest not in source_state["receipts"]):
            from .common import ProtocolRejected
            raise ProtocolRejected("fixture sender must durably queue a checkpoint before transmission")
        return self.apply(body["destination_chain"],self.ledger(body["destination_chain"]).candidate_accept_checkpoint(
            checkpoint,self.histories[body["chain"]]))

    def acknowledge(self,checkpoint,parent_order) -> Certificate:
        source,parent = checkpoint.body["chain"],checkpoint.body["destination_chain"]
        return self.apply(source,self.ledger(source).candidate_parent_receipt(
            parent_order,self.histories[parent],checkpoint.digest))

    def candidate(self,chain,offset=4) -> Configuration:
        active = self.histories[chain].active
        members = self.nodes[chain][offset:offset+len(active.members)]
        return Configuration(chain,active.epoch+1,members,members[0],active.digest)

    def prepare(self,chain,candidate=None,transition_id=None) -> Certificate:
        candidate = candidate or self.candidate(chain)
        transition_id = transition_id or digest(dict(chain=chain,candidate=candidate.digest,
            sequence=self.histories[chain].sequence+1))
        return self.order(chain,dict(type="PREPARE",candidate=candidate.to_dict(),transition_id=transition_id))

    def ready(self,chain) -> Certificate:
        machine = self.histories[chain].machine
        candidate = Configuration.from_dict(machine.pending_transition["candidate"])
        return fixture_certificate("READY",machine.ready_content(),candidate,self.keys)

    def activate(self,chain,ready) -> Certificate:
        transition_id = self.histories[chain].machine.pending_transition["transition_id"]
        return self.order(chain,dict(type="ACTIVATE",transition_id=transition_id,ready=ready.to_dict()))

    def abort(self,chain) -> Certificate:
        transition_id = self.histories[chain].machine.pending_transition["transition_id"]
        return self.order(chain,dict(type="ABORT",transition_id=transition_id))

    def export(self) -> dict:
        return dict(schema="abobft-correctness-fixture/v1",
            scope="conditional_ordered_log_no_network_or_service_benchmark",
            registry=self.registry,genesis={c:g.to_dict() for c,g in self.genesis.items()},
            topology=self.parents,orders=self.orders,
            histories={c:h.to_dict() for c,h in self.histories.items()})
