"""Assigned storage layout must match each retained replica journal."""
import json
import sqlite3

import pytest

from abobft.stage5c import audit


@pytest.mark.parametrize("assigned,executed", [(True,False),(False,True),(True,True),(False,False)])
def test_prefix_audit_rejects_misassigned_storage_layout(tmp_path,monkeypatch,assigned,executed):
    (tmp_path/'local.config.json').write_text(json.dumps(dict(
        addresses={'n0':['127.0.0.1',1]},stage5c=dict(compact_runtime=assigned))))
    path=tmp_path/'n0/replica.sqlite';path.parent.mkdir()
    with sqlite3.connect(path) as db:
        db.execute('CREATE TABLE state(id INTEGER PRIMARY KEY,value TEXT)')
        db.execute('INSERT INTO state VALUES(1,?)',(json.dumps(dict(slots={},history=[])),))
        if executed:
            db.execute('CREATE TABLE sealed_slots(slot_key TEXT,configuration TEXT,sequence INTEGER,'
                'payload TEXT,payload_sha256 TEXT,decision_digest TEXT)')
    monkeypatch.setattr(audit,'audit_case',lambda case,directory:dict(completed=True))
    if assigned!=executed:
        with pytest.raises(RuntimeError,match='assigned kernel'):audit.audit_prefix({},tmp_path)
    else:
        result=audit.audit_prefix({},tmp_path)
        assert result['original_journals_unchanged']
        assert result['materialization']['n0']['kernel']==('compact' if assigned else 'original')
