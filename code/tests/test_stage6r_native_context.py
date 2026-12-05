"""Native provenance is bounded evidence, never fault attribution or validity."""
from copy import deepcopy
from hashlib import sha256
import json
import os
from pathlib import Path

from abobft.stage6r import native_context as context


def test_real_context_distinguishes_native_backends_and_contains_no_environment(monkeypatch):
    monkeypatch.setenv("STAGE6R_SECRET_TEST_VALUE", "never-record-this-sensitive-value")
    raw = context.collect_context("local-0/v00")
    assert raw["schema"] == context.SCHEMA and raw["pid"] == os.getpid()
    assert raw["ppid"] == os.getppid() and raw["process_start_ticks"] > 0
    assert isinstance(raw["versions"]["stdlib_ssl"], str)
    assert isinstance(raw["versions"]["cryptography_backend_ssl"], str)
    assert "never-record-this-sensitive-value" not in json.dumps(raw)
    assert "environment" not in raw and "private_key" not in raw and "memory" not in raw
    assert set(raw["native_files"]) == {"python_executable", "sqlite_extension",
        "stdlib_ssl_extension", "cryptography_extension"}
    for row in raw["native_files"].values():
        assert row["recorded"] and row["error"] is None
        assert len(row["sha256"]) == 64 and row["bytes"] > 0
    assert raw["process_maps"] and "not original crash memory" in raw["scope"]


def test_file_fingerprint_and_unavailable_fields_are_explicit(tmp_path):
    path = tmp_path / "native.so"
    path.write_bytes(b"a genuine synthetic binary fixture")
    row = context.file_fingerprint(path)
    assert row["sha256"] == sha256(path.read_bytes()).hexdigest()
    assert row["bytes"] == path.stat().st_size and row["recorded"]
    absent = context.file_fingerprint(tmp_path / "absent.so")
    assert absent["recorded"] is False and absent["bytes"] is None and absent["sha256"] is None
    assert absent["error"] == "FileNotFoundError"


def test_atomic_generation_filename_hash_and_no_overwrite(tmp_path, monkeypatch):
    raw = dict(schema=context.SCHEMA, node_id="local-0/v00", pid=123, ppid=100,
               process_start_ticks=456, scope=context.SCOPE)
    monkeypatch.setattr(context, "collect_context", lambda node: deepcopy(raw))
    target = tmp_path / "owned" / "replica.sqlite"
    first = context.write_context("local-0/v00", target)
    assert first["path"] == "native_context_123_456.json" and first["recorded"]
    saved = target.parent / first["path"]
    before = saved.read_bytes()
    assert first["sha256"] == sha256(before).hexdigest() and json.loads(before) == raw
    assert not target.exists()
    second = context.write_context("local-0/v00", target)
    assert second["recorded"] is False and second["error"] == "FileExistsError"
    assert saved.read_bytes() == before
    raw["pid"] = 124
    third = context.write_context("local-0/v00", target)
    assert third["recorded"] and third["path"] != first["path"]
    assert saved.read_bytes() == before


def test_capture_error_remains_unknown_without_creating_journal(tmp_path, monkeypatch):
    def fail(_node):
        raise OSError("synthetic diagnostic read failure")
    monkeypatch.setattr(context, "collect_context", fail)
    target = tmp_path / "replica.sqlite"
    failed = context.write_context("node", target)
    assert failed == context.unavailable(True, "OSError")
    assert failed["path"] is None and failed["sha256"] is None and not target.exists()


def test_oversize_context_fails_before_any_file_write(tmp_path, monkeypatch):
    monkeypatch.setattr(context, "collect_context", lambda node:
        dict(pid=12, process_start_ticks=4, huge="x" * (2 * 1024 * 1024)))
    assert context.write_context("node", tmp_path / "replica.sqlite")["recorded"] is False
    assert list(tmp_path.iterdir()) == []
