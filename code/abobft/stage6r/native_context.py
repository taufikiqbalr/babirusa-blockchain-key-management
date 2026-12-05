"""Per-worker public build context, collected once before journal/network work.

This is diagnostic provenance, not a native-fault detector or prevention fix.
No key, environment dump, process memory or database content is collected.
"""
from __future__ import annotations

import faulthandler
from hashlib import sha256
import json
import os
from pathlib import Path
import platform
import resource
import sys
import time

SCHEMA = "stage6r/native-context/v1"
SCOPE = ("Unsigned worker-start build provenance collected before journal replay and TCP startup; "
         "not original crash memory, a backtrace, fault attribution or native-crash prevention")


def file_fingerprint(path):
    path = Path(path)
    try:
        before = path.stat()
        digest = sha256()
        with path.open("rb") as stream:
            for block in iter(lambda: stream.read(1024 * 1024), b""):
                digest.update(block)
        after = path.stat()
        if (before.st_size, before.st_mtime_ns, before.st_ino) != (
                after.st_size, after.st_mtime_ns, after.st_ino):
            raise ValueError("native file changed while fingerprinting")
        return dict(path=str(path.resolve()), recorded=True, bytes=after.st_size,
                    sha256=digest.hexdigest(), error=None)
    except (OSError, ValueError) as exc:
        return dict(path=str(path), recorded=False, bytes=None, sha256=None,
                    error=type(exc).__name__)


def _versions_and_modules():
    import _sqlite3
    import _ssl
    import cryptography
    from cryptography.hazmat.bindings import _rust
    from cryptography.hazmat.backends.openssl.backend import backend
    import sqlite3
    import ssl
    versions = dict(python=sys.version, sqlite_runtime=sqlite3.sqlite_version,
                    sqlite_threadsafety=sqlite3.threadsafety,
                    stdlib_ssl=ssl.OPENSSL_VERSION, cryptography=cryptography.__version__,
                    cryptography_backend_ssl=backend.openssl_version_text())
    modules = dict(python_executable=sys.executable, sqlite_extension=_sqlite3.__file__,
                   stdlib_ssl_extension=_ssl.__file__, cryptography_extension=_rust.__file__)
    return versions, modules


def collect_context(node_id):
    versions, modules = _versions_and_modules()
    stat = Path("/proc/self/stat").read_text()
    start_ticks = int(stat[stat.rfind(")") + 2:].split()[19])
    maps = Path("/proc/self/maps").read_text()
    if len(maps.encode()) > 1024 * 1024:
        raise ValueError("native mappings exceed bounded diagnostic size")
    source = {name: module.__file__ for name in
              ("abobft.common", "abobft.stage2.voting", "abobft.stage6o.voting")
              if (module := sys.modules.get(name)) is not None and getattr(module, "__file__", None)}
    return dict(schema=SCHEMA, node_id=node_id, pid=os.getpid(), ppid=os.getppid(),
                process_start_ticks=start_ticks, collected_wall_ms=time.time() * 1000,
                platform=platform.platform(), versions=versions,
                native_files={name: file_fingerprint(path) for name, path in modules.items()},
                source_files={name: file_fingerprint(path) for name, path in source.items()},
                process_maps=maps, faulthandler_enabled=faulthandler.is_enabled(),
                core_limits=list(resource.getrlimit(resource.RLIMIT_CORE)),
                stack_limits=list(resource.getrlimit(resource.RLIMIT_STACK)), scope=SCOPE)


def unavailable(enabled, error=None):
    return dict(enabled=enabled, recorded=False, path=None, sha256=None, error=error, scope=SCOPE)


def write_context(node_id, db_path):
    """Keep generations separate; never overwrite an earlier worker's evidence."""
    try:
        raw = collect_context(node_id)
        encoded = (json.dumps(raw, sort_keys=True, indent=2, allow_nan=False) + "\n").encode()
        if len(encoded) > 2 * 1024 * 1024:
            raise ValueError("native context exceeds bounded diagnostic size")
        folder = Path(db_path).parent
        folder.mkdir(parents=True, exist_ok=True)
        path = folder / f"native_context_{raw['pid']}_{raw['process_start_ticks']}.json"
        with path.open("xb") as stream:
            stream.write(encoded)
        return dict(enabled=True, recorded=True, path=path.name,
                    sha256=sha256(encoded).hexdigest(), error=None, scope=SCOPE)
    except (OSError, ValueError, TypeError, ImportError, AttributeError) as exc:
        # A missing diagnostic is explicit and cannot change consensus validity.
        # The experiment separately requires capture coverage before claiming it.
        return unavailable(True, type(exc).__name__)
