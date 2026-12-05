"""Basic HotStuff deterministic tests; synthetic QC helpers are test-only."""
from collections import deque
from copy import deepcopy
import pytest
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

from abobft.common import Configuration, ProtocolRejected, fixture_keys, public_registry
from abobft.stage5b.hotstuff import BasicHotStuff, sign_message, verify_message


def cluster(tmp_path):
    members = tuple(f"n{i}" for i in range(4))
    keys = fixture_keys(members, 2026110301)
    config = Configuration("unit", 0, members, members[0])
    registry = public_registry(keys)
    replicas = {n:BasicHotStuff(n, keys[n], config, registry, db_path=tmp_path/(n+".sqlite")) for n in members}
    return replicas, keys, config, registry


def drain(replicas, outputs=None, *, drop=None):
    queue = deque(outputs or [pair for r in replicas.values() for pair in r.resend()])
    delivered = 0
    while queue:
        recipient, envelope = queue.popleft()
        if drop and drop(recipient, envelope): continue
        queue.extend(replicas[recipient].receive(envelope))
        delivered += 1
        assert delivered < 2000
    return delivered


def close(replicas):
    for r in replicas.values(): r.close()


def test_basic_three_phase_real_replica_votes_and_decision(tmp_path):
    replicas, keys, config, registry = cluster(tmp_path)
    try:
        drain(replicas)
        drain(replicas, replicas["n2"].submit(dict(command_id="a", value=3)))
        for replica in replicas.values():
            assert replica.history()["commands"] == [dict(command_id="a", value=3)]
            assert replica.view == 2
            decision = replica.history()["decisions"][0]
            assert decision["qc"]["phase"] == "COMMIT"
            assert len(decision["qc"]["votes"]) == 3
            replica.verify_qc(decision["qc"], phase="COMMIT")
            assert replica.state["locked_qc"]["view"] == 1
            assert set(replica.state["vote_log"]["1"]) == {"PREPARE", "PRECOMMIT", "COMMIT"}
    finally: close(replicas)


def test_timeout_preserves_pending_and_rotates_failed_primary(tmp_path):
    replicas, *_ = cluster(tmp_path)
    try:
        drain(replicas, replicas["n2"].submit(dict(command_id="a")), drop=lambda n,m:n=="n0" or m["sender"]=="n0")
        out = [pair for n,r in replicas.items() if n != "n0" for pair in r.timeout()]
        drain(replicas, out, drop=lambda n,m:n=="n0" or m["sender"]=="n0")
        # NEWVIEW may arrive before the relayed pending request; retry is public.
        drain(replicas, [pair for n,r in replicas.items() if n != "n0" for pair in r.resend()],
              drop=lambda n,m:n=="n0" or m["sender"]=="n0")
        assert all(r.history()["commands"] == [dict(command_id="a")] for n,r in replicas.items() if n != "n0")
    finally: close(replicas)


def test_missing_newview_quorum_does_not_propose(tmp_path):
    replicas, *_ = cluster(tmp_path)
    try:
        replicas["n0"].submit(dict(command_id="a"))
        msgs = replicas["n0"].resend()+replicas["n1"].resend()
        drain(replicas, msgs)
        assert not replicas["n0"].state["leader_messages"]
        assert not replicas["n0"].state["vote_log"]
    finally: close(replicas)


def test_vote_and_lock_survive_restart_and_equivocation_is_rejected(tmp_path):
    replicas, keys, config, registry = cluster(tmp_path)
    try:
        drain(replicas)
        out = replicas["n0"].submit(dict(command_id="a"))
        drain(replicas, out, drop=lambda n,m:m["kind"]=="DECIDE")
        before = deepcopy(replicas["n2"].state)
        assert before["locked_qc"]["phase"] == "PRECOMMIT"
        replicas["n2"].close()
        replicas["n2"] = BasicHotStuff("n2", keys["n2"], config, registry, db_path=tmp_path/"n2.sqlite")
        assert replicas["n2"].state == before
        proposal = deepcopy(replicas["n0"].state["leader_messages"]["1"]["PREPARE"])
        proposal["body"]["block"]["command"] = dict(command_id="evil")
        proposal = sign_message("PREPARE", proposal["body"], "n0", keys["n0"])
        with pytest.raises(ProtocolRejected, match="unsafe|equivocation"):
            replicas["n2"].receive(proposal)
        assert replicas["n2"].state == before
        drain(replicas, replicas["n0"].resend())
        assert all(r.history()["commands"] == [dict(command_id="a")] for r in replicas.values())
    finally: close(replicas)


@pytest.mark.parametrize("mutation", ["signature", "chain", "phase", "duplicate", "quorum", "node", "view", "extra"])
def test_qc_rejects_tamper_context_duplicate_and_short_quorums(tmp_path, mutation):
    replicas, *_ = cluster(tmp_path)
    try:
        drain(replicas); drain(replicas, replicas["n0"].submit(dict(command_id="a")))
        qc = deepcopy(replicas["n2"].history()["decisions"][0]["qc"])
        if mutation == "signature": qc["votes"][0]["signature"] = "00"*64
        if mutation == "chain": qc["votes"][0]["body"]["chain"] = "foreign"
        if mutation == "phase": qc["phase"] = "PREPARE"
        if mutation == "duplicate": qc["votes"][1] = qc["votes"][0]
        if mutation == "quorum": qc["votes"].pop()
        if mutation == "node": qc["node"] = "00"*32
        if mutation == "view": qc["view"] = 2
        if mutation == "extra": qc["extra"] = True
        with pytest.raises(ProtocolRejected): replicas["n2"].verify_qc(qc)
    finally: close(replicas)


def test_wrong_key_rejected_on_restart(tmp_path):
    replicas, keys, config, registry = cluster(tmp_path)
    try:
        with pytest.raises(ProtocolRejected): BasicHotStuff("n2", keys["n1"], config, registry)
    finally: close(replicas)


def test_delayed_phase_does_not_vote_in_new_view(tmp_path):
    replicas, *_ = cluster(tmp_path)
    try:
        drain(replicas); drain(replicas, replicas["n0"].submit(dict(command_id="a")))
        later = replicas["n0"].state["leader_messages"]["1"]["COMMIT"]
        before = deepcopy(replicas["n2"].state["vote_log"])
        assert replicas["n2"].receive(later) == []
        assert replicas["n2"].state["vote_log"] == before
    finally: close(replicas)


def test_duplicate_request_id_idempotent_conflict_rejected(tmp_path):
    replicas, *_ = cluster(tmp_path)
    try:
        drain(replicas); drain(replicas, replicas["n0"].submit(dict(command_id="a", value=1)))
        drain(replicas, replicas["n1"].submit(dict(command_id="a", value=1)))
        assert len(replicas["n2"].history()["commands"]) == 1
        with pytest.raises(ProtocolRejected): replicas["n2"].submit(dict(command_id="a", value=2))
    finally: close(replicas)


def synthetic_qc(replica, keys, phase, view, node):
    """Adversarial unit fixture only: intentionally owns all test private keys."""
    return dict(phase=phase, view=view, node=node, votes=[sign_message(phase+"_VOTE",
        replica.context(view, node=node), n, keys[n]) for n in replica.config.members[:3]])


def test_safe_node_refuses_old_conflicting_branch_but_allows_newer_prepare_qc(tmp_path):
    replicas, keys, *_ = cluster(tmp_path)
    try:
        drain(replicas)
        drain(replicas, replicas["n0"].submit(dict(command_id="locked")), drop=lambda n,m:m["kind"]=="DECIDE")
        r = replicas["n2"]
        assert r.state["locked_qc"]["view"] == 1
        r.timeout()
        old_proposal = deepcopy(replicas["n0"].state["leader_messages"]["1"]["PREPARE"])
        evil_block = dict(parent=r.genesis, command=dict(command_id="conflict"), view=2, proposer="n1")
        evil = sign_message("PREPARE", r.context(2, block=evil_block, justify=r.genesis_qc, branch=[]), "n1", keys["n1"])
        before = deepcopy(r.state)
        with pytest.raises(ProtocolRejected, match="unsafe"):
            r.receive(evil)
        assert r.state == before
        # Exercise the actual liveness disjunct using an intentionally synthetic
        # higher prepare QC. This is not a reachable honest execution claim.
        b = r._block_id(evil_block)
        r.state["nodes"][b] = evil_block
        newer = synthetic_qc(r, keys, "PREPARE", 2, b)
        r.verify_qc(newer, phase="PREPARE")
        assert not r.extends(b, r.state["locked_qc"]["node"])
        assert r.safe_node(b, newer)
        assert not r.safe_node(b, r.genesis_qc)
    finally: close(replicas)


def test_no_commit_vote_before_own_prepare_and_precommit_phases(tmp_path):
    replicas, keys, *_ = cluster(tmp_path)
    try:
        drain(replicas)
        drain(replicas, replicas["n0"].submit(dict(command_id="a")),
              drop=lambda n,m:n=="n2" and m["kind"] in {"PREPARE","PRECOMMIT","COMMIT","DECIDE"})
        r = replicas["n2"]
        later = replicas["n0"].state["leader_messages"]["1"]["COMMIT"]
        before = deepcopy(r.state)
        with pytest.raises(ProtocolRejected, match="out-of-order"):
            r.receive(later)
        assert r.state == before
        assert not r.state["vote_log"]
    finally: close(replicas)


def test_decide_and_sync_require_commit_qc_and_matching_block_view(tmp_path):
    replicas, keys, *_ = cluster(tmp_path)
    try:
        drain(replicas); drain(replicas, replicas["n0"].submit(dict(command_id="a")))
        r = replicas["n2"]
        decision = r.history()["decisions"][0]
        node = decision["qc"]["node"]
        qc = synthetic_qc(r, keys, "COMMIT", 2, node)
        forged = sign_message("SYNC", r.context(2, qc=qc, branch=decision["branch"]), "n1", keys["n1"])
        before = deepcopy(r.state)
        with pytest.raises(ProtocolRejected, match="block view"): r.receive(forged)
        assert r.state == before
        qc = synthetic_qc(r, keys, "PREPARE", 1, node)
        forged = sign_message("SYNC", r.context(1, qc=qc, branch=decision["branch"]), "n1", keys["n1"])
        with pytest.raises(ProtocolRejected): r.receive(forged)
    finally: close(replicas)


def test_committed_prefix_rejects_later_conflicting_commit_qc_even_when_signed(tmp_path):
    replicas, keys, *_ = cluster(tmp_path)
    try:
        drain(replicas); drain(replicas, replicas["n0"].submit(dict(command_id="a")))
        r = replicas["n2"]
        block = dict(parent=r.genesis, command=dict(command_id="conflicting"), view=2, proposer="n1")
        qc = synthetic_qc(r, keys, "COMMIT", 2, r._block_id(block))
        message = sign_message("SYNC", r.context(2, qc=qc, branch=[block]), "n1", keys["n1"])
        before = deepcopy(r.state)
        with pytest.raises(ProtocolRejected, match="committed prefix"): r.receive(message)
        assert r.state == before
    finally: close(replicas)


def test_block_parent_and_prepare_justify_must_match(tmp_path):
    replicas, keys, *_ = cluster(tmp_path)
    try:
        drain(replicas)
        block = dict(parent="00"*32, command=dict(command_id="a"), view=1, proposer="n0")
        message = sign_message("PREPARE", replicas["n2"].context(1, block=block,
            justify=replicas["n2"].genesis_qc, branch=[]), "n0", keys["n0"])
        with pytest.raises(ProtocolRejected, match="justification"): replicas["n2"].receive(message)
    finally: close(replicas)


def test_foreign_nonleader_and_invalid_owner_commands_rejected(tmp_path):
    replicas, keys, *_ = cluster(tmp_path)
    try:
        drain(replicas)
        block = dict(parent=replicas["n2"].genesis, command=dict(command_id="a"), view=1, proposer="n0")
        message = sign_message("PREPARE", replicas["n2"].context(1, block=block,
            justify=replicas["n2"].genesis_qc, branch=[]), "n1", keys["n1"])
        with pytest.raises(ProtocolRejected, match="current leader"): replicas["n2"].receive(message)
        with pytest.raises(ProtocolRejected): replicas["n2"].submit(dict(command_id="bad", operation={}))
    finally: close(replicas)


def test_public_verifier_has_no_signing_or_voting_capability(tmp_path):
    from abobft.stage5b.hotstuff_audit import PublicHotStuffVerifier
    replicas, _, config, registry = cluster(tmp_path)
    try:
        drain(replicas); drain(replicas, replicas["n0"].submit(dict(command_id="a")))
        public = PublicHotStuffVerifier(config, registry)
        assert public.verify_decisions(replicas["n2"].history()["decisions"])["commands"] == [dict(command_id="a")]
        assert not hasattr(public, "key") and not hasattr(public, "store")
        with pytest.raises(ProtocolRejected): public.submit(dict(command_id="anything"))
        with pytest.raises(ProtocolRejected): public.timeout()
    finally: close(replicas)


def test_public_decision_verifier_rejects_changed_execution_and_branch(tmp_path):
    from abobft.stage5b.hotstuff_audit import PublicHotStuffVerifier
    replicas, _, config, registry = cluster(tmp_path)
    try:
        drain(replicas); drain(replicas, replicas["n0"].submit(dict(command_id="a")))
        decisions = replicas["n2"].history()["decisions"]
        changed = deepcopy(decisions); changed[0]["executed_command_ids"] = []
        with pytest.raises(ProtocolRejected): PublicHotStuffVerifier(config, registry).verify_decisions(changed)
        changed = deepcopy(decisions); changed[0]["branch"][0]["command"]["command_id"] = "fake"
        with pytest.raises(ProtocolRejected): PublicHotStuffVerifier(config, registry).verify_decisions(changed)
    finally: close(replicas)


@pytest.mark.parametrize('restart',[False,True])
def test_leader_reports_formed_prepare_qc_before_own_precommit_delivery(tmp_path,restart):
    replicas, keys, config, registry = cluster(tmp_path)
    try:
        drain(replicas)
        drain(replicas,replicas['n0'].submit(dict(command_id='prepare-knowledge-gap')),
            drop=lambda n,m:m['kind']=='PRECOMMIT')
        leader=replicas['n0']
        assert leader.state['leader_messages']['1']['PRECOMMIT']['body']['qc']['view']==1
        assert 'PRECOMMIT' not in leader.state['vote_log']['1']
        assert leader.state['prepare_qc']['view']==1
        if restart:
            leader.close()
            replicas['n0']=leader=BasicHotStuff('n0',keys['n0'],config,registry,db_path=tmp_path/'n0.sqlite')
        outputs=leader.timeout()
        report=next(m for _,m in outputs if m['kind']=='NEWVIEW')
        assert report['body']['view']==2
        assert report['body']['high_qc']==leader.state['leader_messages']['1']['PRECOMMIT']['body']['qc']
        assert report['body']['high_qc']['view']==1
        assert leader.state['locked_qc']['view']==0
    finally:close(replicas)


def test_public_audit_rejects_externally_signed_qc_without_own_journal_votes(tmp_path):
    """Synthetic negative fixture owns all keys; never used in live evidence."""
    import json,shutil,sqlite3
    from abobft.stage5b.hotstuff_audit import audit_directory
    from abobft.common import canonical
    replicas,keys,config,registry=cluster(tmp_path)
    try:
        drain(replicas);drain(replicas,replicas['n0'].submit(dict(command_id='a')))
        states={n:deepcopy(r.state) for n,r in replicas.items()}
    finally:close(replicas)
    evidence=tmp_path/'evidence';evidence.mkdir()
    (evidence/'configuration.json').write_text(json.dumps(dict(configuration=config.to_dict(),registry=registry)))
    for node in config.members:
        folder=evidence/node;folder.mkdir();shutil.copyfile(tmp_path/(node+'.sqlite'),folder/'replica.sqlite')
    assert audit_directory(evidence)['passed']
    verifier=__import__('abobft.stage5b.hotstuff_audit',fromlist=['PublicHotStuffVerifier']).PublicHotStuffVerifier(config,registry)
    state=states['n0'];parent=state['committed_blocks'][-1]
    block=dict(parent=parent,command=dict(command_id='externally-forged-execution'),view=2,proposer='n1')
    node=verifier._block_id(block)
    qc=dict(phase='COMMIT',view=2,node=node,votes=[sign_message('COMMIT_VOTE',verifier.context(2,node=node),n,keys[n]) for n in config.members[:3]])
    branch=state['decisions'][-1]['branch']+[block]
    state['nodes'][node]=block;state['committed_blocks'].append(node);state['committed_commands'].append(block['command'])
    state['decisions'].append(dict(qc=qc,branch=branch,executed_command_ids=[block['command']['command_id']]))
    with sqlite3.connect(evidence/'n0'/'replica.sqlite') as db:
        db.execute('UPDATE state SET value=? WHERE id=1',(canonical(state).decode(),))
    with pytest.raises(ProtocolRejected,match='own-vote journal'):audit_directory(evidence)
