"""Public signed-prefix audits with archived slots restored only on copies."""
from __future__ import annotations
from hashlib import sha256
import json
from pathlib import Path
import sqlite3
import tempfile

from abobft.stage5.audit import audit_case
from .compaction import materialize_audit_database


def audit_prefix(case,directory):
    directory=Path(directory)
    raw_hashes={};materialized={}
    with tempfile.TemporaryDirectory(prefix='stage5c-public-audit-') as temporary:
        destination=Path(temporary)
        for path in sorted(directory.glob('*.config.json')):
            (destination/path.name).write_bytes(path.read_bytes())
            config=json.loads(path.read_text())
            for node in config['addresses']:
                relative=Path(node.replace('/','_'))/'replica.sqlite'
                source=directory/relative
                raw_hashes[node]=sha256(source.read_bytes()).hexdigest()
                materialized[node]=materialize_audit_database(source,destination/relative)
                with sqlite3.connect((destination/relative).resolve().as_uri()+'?mode=ro',uri=True) as db:
                    tables={row[0] for row in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
                    compact=config.get('stage5c',{}).get('compact_runtime',False)
                    if ('sealed_slots' in tables) is not compact:
                        raise RuntimeError('executed storage layout differs from assigned kernel')
                    archived=db.execute('SELECT COUNT(*) FROM sealed_slots').fetchone()[0] if compact else 0
                    materialized[node].update(kernel='compact' if compact else 'original',
                        archived_slots=archived,
                        original_live_slots=materialized[node]['materialized_slots']-archived)
        result=audit_case(case,destination)
    for node,expected in raw_hashes.items():
        source=directory/node.replace('/','_')/'replica.sqlite'
        if sha256(source.read_bytes()).hexdigest()!=expected:
            raise RuntimeError('public audit modified original journal')
    result.update(raw_journal_sha256=raw_hashes,materialization=materialized,
        journal_hash_scope='base auditor hashes temporary materialized copies; raw hashes recorded separately',
        original_journals_unchanged=True)
    return result


def audit_controller(case,directory):
    if case['controller']=='old':
        from abobft.stage5b.adaptive_controller import audit_measured_controller
        return audit_measured_controller(directory)
    from .controller import audit_controller as audit_cooperative
    return audit_cooperative(directory)
