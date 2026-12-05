"""Exact public-stream pagination, failure semantics and durable cursor replay."""
from copy import deepcopy
import json

import pytest

from abobft.common import Certificate, ProtocolRejected, canonical, fixture_certificate
from abobft.continuity import ContinuityLedger
from abobft.harness import FixtureHierarchy
from abobft.keys import KeyOwner
from abobft.stage2.application import Stage2Adapter
from abobft.stage2.node import ProofJournal
from abobft.stage2.voting import Replica
from abobft.stage3.evidence import EvidenceBook
from abobft.stage6j.evidence import PagedEvidenceBook
from test_stage6g_replay import assumed_cycle


def make_book(path, fixture, *, enabled=True):
    chain = "regional-0"
    roots = {name: genesis.to_dict() for name, genesis in fixture.genesis.items()}
    initial = {name: ContinuityLedger(name).snapshot() for name in fixture.chains}
    adapter = Stage2Adapter(fixture.genesis[chain], fixture.registry, initial[chain],
        ledger=True, parents=fixture.parents, admitted_nodes=fixture.nodes[chain])
    journal = ProofJournal(path, roots, initial)
    node = fixture.nodes[chain][0]
    replica = Replica(node, fixture.keys[node], fixture.registry, adapter, path,
        before_replay=journal.before_replay, participants=fixture.nodes[chain])
    journal.finish_replay()
    return PagedEvidenceBook(adapter, replica, journal, roots, initial, paged_evidence=enabled)


def close(book):
    book.replica.close()
    book.journal.close()


def install(book, fixture):
    for record in fixture.orders:
        book.install([{k: record[k] for k in ("chain", "certificate")}])


def expected_page(book, after, limit):
    records = EvidenceBook.export(book)
    if after > len(records):
        raise ProtocolRejected("evidence cursor exceeds this peer's history")
    return {"records": records[after:after + limit],
        "cursor": after + len(records[after:after + limit]), "total": len(records)}


@pytest.fixture
def populated(tmp_path):
    fixture = FixtureHierarchy(seed=2026139801)
    owner = KeyOwner(2026139801, "local-0", 0)
    assumed_cycle(fixture, owner.operation("register", 0), compact=False)
    assumed_cycle(fixture, owner.operation("rotate", 1), compact=True)
    book = make_book(tmp_path / "journal.sqlite", fixture)
    install(book, fixture)
    try:
        yield fixture, book
    finally:
        close(book)


@pytest.mark.parametrize("value", [None, 0, 1, "true", [], {}])
def test_flag_is_strict_before_constructing_journals(value):
    with pytest.raises(ProtocolRejected, match="boolean"):
        PagedEvidenceBook(paged_evidence=value)


@pytest.mark.parametrize("after,limit", [(-1, 1), (True, 1), (1.0, 1), ("1", 1),
    (0, 0), (0, 65), (0, True), (0, 1.0), (0, None)])
def test_page_bounds_match_runtime_contract(populated, after, limit):
    _, book = populated
    with pytest.raises(ProtocolRejected, match="page bounds"):
        book.export_page(after, limit)


def test_every_offset_and_limit_matches_ordinary_full_export(populated):
    _, book = populated
    expected = EvidenceBook.export(book)
    for after in range(len(expected) + 1):
        for limit in (1, 2, 16, 64):
            result = book.export_page(after, limit)
            assert result == {"records": expected[after:after + limit],
                "cursor": after + len(expected[after:after + limit]), "total": len(expected)}
    with pytest.raises(ProtocolRejected, match="cursor exceeds"):
        book.export_page(len(expected) + 1, 1)
    assert book.page_counters["scanned_pages"] > 1
    assert book.page_counters["legacy_pages"] == 0


def test_disabled_flag_preserves_ordinary_export_and_cursor(populated):
    _, book = populated
    book._paged_evidence = False
    for after in (0, 1, len(book.export())):
        assert book.export_page(after, 16) == expected_page(book, after, 16)
    assert book.page_counters["legacy_pages"] == 3
    assert book.page_counters["scanned_pages"] == 0


def test_only_page_rows_are_materialized_and_no_output_aliases_escape(populated, monkeypatch):
    import abobft.stage6j.evidence as module
    _, book = populated
    original, copied = module.deepcopy, []
    def tracking(value):
        copied.append(value)
        return original(value)
    monkeypatch.setattr(module, "deepcopy", tracking)
    before = canonical(book.replica.state)
    result = book.export_page(1, 2)
    assert len(copied) == len(result["records"]) == 2
    result["records"][0]["certificate"]["body"]["command"]["state"]["operations"]["fake"] = {}
    assert canonical(book.replica.state) == before
    assert book.export_page(1, 2) == expected_page(book, 1, 2)
    copied.clear()
    assert book.export_page(len(book.export()), 2)["records"] == []
    assert copied == []


@pytest.mark.parametrize("subset", [False, True])
def test_duplicate_content_preserves_first_occurrence_and_total(populated, subset):
    fixture, book = populated
    expected = EvidenceBook.export(book)
    first = deepcopy(expected[0])
    if subset:
        certificate = first["certificate"]
        config = fixture.genesis[first["chain"]]
        certificate = fixture_certificate("ORDER", certificate["body"], config,
            fixture.keys, signers=fixture.nodes[first["chain"]][:4])
        first["certificate"] = certificate.to_dict()
    book.journal.append(book.adapter.sequence, [first])
    assert book.export() == expected
    for after in range(len(expected) + 1):
        assert book.export_page(after, 1) == expected_page(book, after, 1)


@pytest.mark.parametrize("after", [0, 1, 100])
def test_conflicting_suffix_is_rejected_even_outside_requested_page(populated, after):
    fixture, book = populated
    conflict = deepcopy(book.export()[0])
    body = conflict["certificate"]["body"]
    body["command"]["state"]["invented"] = {}
    conflict["certificate"] = fixture_certificate("ORDER", body,
        fixture.genesis[conflict["chain"]], fixture.keys).to_dict()
    book.journal.append(book.adapter.sequence, [conflict])
    with pytest.raises(ProtocolRejected, match="conflicting durable"):
        EvidenceBook.export(book)
    with pytest.raises(ProtocolRejected, match="conflicting durable"):
        book.export_page(after, 1)


@pytest.mark.parametrize("attack", ["certificate", "signature_shape", "unused_group_json"])
def test_malformed_suffix_keeps_ordinary_failure_semantics(populated, attack):
    _, book = populated
    row = deepcopy(book.export()[0])
    if attack == "certificate":
        row["certificate"]["purpose"] = "invalid-purpose"
        book.journal.append(book.adapter.sequence, [row])
    elif attack == "signature_shape":
        row["certificate"]["signatures"][0]["signature"] = "bad"
        book.journal.append(book.adapter.sequence, [row])
    else:
        with book.connection:
            book.connection.execute("INSERT INTO stage2_proof_events(own_sequence,records) VALUES(?,?)",
                (book.adapter.sequence + 100, "not-json"))
    with pytest.raises((ProtocolRejected, ValueError, KeyError, TypeError)) as ordinary:
        EvidenceBook.export(book)
    with pytest.raises(type(ordinary.value)):
        book.export_page(0, 1)


def test_unvisited_group_preserves_ordinary_certificate_reachability(populated):
    _, book = populated
    malformed = {"certificate": {"purpose": "bad"}}
    expected = book.export()
    book.journal.append(book.adapter.sequence + 100, [malformed])
    assert book.export() == expected
    assert book.export_page(0, 64) == expected_page(book, 0, 64)


@pytest.mark.parametrize("hook", ["instance_history", "class_history", "instance_export", "subclass_export"])
def test_unknown_history_or_export_hook_uses_legacy_path(populated, monkeypatch, hook):
    _, book = populated
    expected = book.export()
    calls = []
    if hook == "instance_history":
        def history():
            calls.append("history")
            return deepcopy(book.replica.state["history"])
        book.replica.history = history
    elif hook == "class_history":
        original = Replica.history
        def history(self):
            calls.append("history")
            return original(self)
        monkeypatch.setattr(Replica, "history", history)
    elif hook == "instance_export":
        def export():
            calls.append("export")
            return deepcopy(expected)
        book.export = export
    else:
        class CustomBook(PagedEvidenceBook):
            def export(self):
                calls.append("export")
                return deepcopy(expected)
        book.__class__ = CustomBook
    assert book.export_page(0, 1) == {"records": expected[:1], "cursor": 1, "total": len(expected)}
    assert calls
    assert book.page_counters["legacy_pages"] == 1
    assert book.page_counters["scanned_pages"] == 0


def test_every_row_is_parsed_but_unique_records_do_not_compute_digests(populated, monkeypatch):
    import abobft.stage6j.evidence as module
    _, book = populated
    total = len(book.export())
    original, parsed = Certificate.from_dict.__func__, []
    def tracking(cls, value):
        parsed.append(value)
        return original(cls, value)
    monkeypatch.setattr(Certificate, "from_dict", classmethod(tracking))
    def unexpected_digest(self):
        raise AssertionError("unique exports do not require a content digest")
    monkeypatch.setattr(Certificate, "digest", property(unexpected_digest))
    assert book.export_page(0, 1)["total"] == total
    assert len(parsed) == total


def test_append_stability_peer_cursor_and_cold_replay_all_lifecycles(tmp_path):
    fixture = FixtureHierarchy(seed=2026139802)
    owner = KeyOwner(2026139802, "local-0", 0)
    assumed_cycle(fixture, owner.operation("register", 0), compact=False)
    assumed_cycle(fixture, owner.operation("rotate", 1), compact=True)
    assumed_cycle(fixture, owner.operation("revoke", 2, "revoke"), compact=True)
    path = tmp_path / "restart.sqlite"
    book = make_book(path, fixture)
    prior = []
    try:
        for record in fixture.orders:
            book.install([{k: record[k] for k in ("chain", "certificate")}])
            current = book.export_page(0, 64)
            assert current["records"][:len(prior)] == prior
            assert current == expected_page(book, 0, 64)
            prior = current["records"]
        book.set_cursor("peer", 3)
        before = canonical(book.adapter.machine.application_state)
        assert book.export_page(3, 2) == expected_page(book, 3, 2)
        assert book.get_cursor("peer") == 3
    finally:
        close(book)
    recovered = make_book(path, fixture)
    try:
        assert canonical(recovered.adapter.machine.application_state) == before
        assert recovered.adapter.machine.application_state["key_records"][owner.owner_id]["kind"] == "revoke"
        assert recovered.get_cursor("peer") == 3
        assert recovered.export_page(0, 64)["records"] == prior
        for after in range(len(prior) + 1):
            assert recovered.export_page(after, 2) == expected_page(recovered, after, 2)
    finally:
        close(recovered)
