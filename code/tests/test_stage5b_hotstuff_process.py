"""Actual independent-key TCP processes, not fixture-issued quorum evidence."""
import asyncio
from copy import deepcopy
import pytest
from abobft.stage5b.hotstuff import BasicHotStuff
from abobft.stage5b.hotstuff_deployment import HotStuffDeployment


def test_four_processes_commit_owner_signed_key_operation(tmp_path):
    async def run():
        from abobft.keys import KeyOwner
        d = HotStuffDeployment(tmp_path/"actual", seed=2026110301)
        try:
            await d.start()
            statuses = [await d.rpc(n, dict(op="status")) for n in d.nodes]
            assert len({s["pid"] for s in statuses}) == 4
            operation = KeyOwner(2026110301, "benchmark-0", 0).operation("real-key", 1.)
            command = dict(command_id=operation["operation_id"], operation=operation)
            await d.submit(command, node=d.nodes[2])
            assert await d.wait_committed("real-key") == command
            for n in d.nodes:
                history = await d.history(n)
                assert history["decisions"][0]["qc"]["phase"] == "COMMIT"
                assert len({v["sender"] for v in history["decisions"][0]["qc"]["votes"]}) == 3
            return d
        finally: await d.close()
    asyncio.run(run())


def test_actual_primary_crash_then_recovery_without_client_resubmit(tmp_path):
    async def run():
        d = HotStuffDeployment(tmp_path/"crash", seed=2026110302)
        try:
            await d.start()
            primary = d.nodes[0]
            await d.stop_node(primary, crash=True)
            await d.submit(dict(command_id="while-primary-down", value=2), node=d.nodes[2])
            await d.wait_committed("while-primary-down", nodes=d.nodes[1:], timeout=20)
            await d.start([primary])
            await d.wait_committed("while-primary-down", timeout=20)
            await d.submit(dict(command_id="after-restart", value=3), node=primary)
            await d.wait_committed("after-restart", timeout=20)
            histories = [(await d.history(n))["commands"] for n in d.nodes]
            assert all(h == histories[0] for h in histories)
        finally: await d.close()
    asyncio.run(run())


def test_actual_two_two_partition_prevents_quorum_then_heal_and_restart(tmp_path):
    async def run():
        d = HotStuffDeployment(tmp_path/"partition", seed=2026110303)
        try:
            await d.start()
            await d.submit(dict(command_id="before-partition"))
            await d.wait_committed("before-partition")
            before = await d.rpc(d.nodes[2], dict(op="status"))
            assert before["locked_qc"]["view"] >= 1
            for i,n in enumerate(d.nodes):
                await d.rpc(n, dict(op="network_policy", blocked=list(d.nodes[2:] if i<2 else d.nodes[:2])))
            await d.submit(dict(command_id="during-partition"), node=d.nodes[0])
            await asyncio.sleep(1.1)
            for n in d.nodes:
                history = await d.history(n)
                assert [c["command_id"] for c in history["commands"]] == ["before-partition"]
            await d.stop_node(d.nodes[2], crash=True)
            await d.start([d.nodes[2]])
            restored = await d.rpc(d.nodes[2], dict(op="status"))
            assert restored["locked_qc"]["view"] >= before["locked_qc"]["view"]
            for n in d.nodes: await d.rpc(n, dict(op="network_policy", blocked=[]))
            await d.wait_committed("during-partition", timeout=25)
            await d.submit(dict(command_id="after-heal"), node=d.nodes[3])
            await d.wait_committed("after-heal", timeout=25)
            histories = [(await d.history(n))["commands"] for n in d.nodes]
            assert all(h == histories[0] for h in histories)
        finally: await d.close()
    asyncio.run(run())


def test_actual_single_byzantine_primary_equivocation_does_not_create_fork(tmp_path):
    async def run():
        from abobft.stage5b.hotstuff import sign_message
        from abobft.stage5b.hotstuff_audit import PublicHotStuffVerifier, audit_directory
        from abobft.stage2.tcp import RPCRejected
        d = HotStuffDeployment(tmp_path/"equivocation", seed=2026110304)
        try:
            await d.start()
            await d.stop_node(d.nodes[0], crash=True)
            verifier = PublicHotStuffVerifier(d.configuration, d.registry)
            def proposal(command):
                block = dict(parent=verifier.genesis, command=dict(command_id=command), view=1, proposer=d.nodes[0])
                return sign_message("PREPARE", verifier.context(1, block=block,
                    justify=verifier.genesis_qc, branch=[]), d.nodes[0], d.keys[d.nodes[0]])
            a, b = proposal("equivocation-A"), proposal("equivocation-B")
            # Only the faulty primary key is used to inject two signed proposals;
            # no QC or other replica vote is fabricated by this driver.
            await d.rpc(d.nodes[1], dict(op="message", message=a))
            await d.rpc(d.nodes[2], dict(op="message", message=a))
            await d.rpc(d.nodes[3], dict(op="message", message=b))
            with pytest.raises(RPCRejected): await d.rpc(d.nodes[1], dict(op="message", message=b))
            await d.submit(dict(command_id="honest-request"), node=d.nodes[1])
            await d.wait_committed("honest-request", nodes=d.nodes[1:], timeout=20)
            for n in d.nodes[1:]:
                ids = [c["command_id"] for c in (await d.history(n))["commands"]]
                assert ids == ["honest-request"]
        finally: await d.close()
        assert audit_directory(d.directory)["passed"]
    asyncio.run(run())
