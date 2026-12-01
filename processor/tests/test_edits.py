"""E6 edits: the resolution policy, and the real SQL on PostgreSQL (if NIDH_PG_DSN is set)."""
import asyncio
import os
import re
import uuid
from datetime import datetime, timezone

import pytest

from app.edits import Edit, InvalidEdit, check_edit, decide, is_edit

RID = uuid.uuid4()


def edit(hlc, fac="F0001", expected=1, batch="SYN-B00001", eid=None):
    return Edit(eid or uuid.uuid4(), RID, fac, batch, hlc, expected)


def msg(**kw):
    m = {"op": "edit", "edit_id": str(uuid.uuid4()), "record_id": str(RID), "facility_id": "F0001",
         "batch_no": "SYN-B00009", "hlc": 1764489600000000, "expected_version": 1}
    m.update(kw)
    return m


def test_valid_edit_message():
    e = check_edit(msg(), {"F0001"})
    assert is_edit(msg()) and e.batch_no == "SYN-B00009" and e.expected_version == 1


@pytest.mark.parametrize("bad", [{"edit_id": "x"}, {"facility_id": "F9999"}, {"batch_no": "REAL-1"},
                                 {"hlc": "soon"}, {"expected_version": 0}, {"hlc": -1}])
def test_invalid_edits(bad):
    with pytest.raises(InvalidEdit):
        check_edit(msg(**bad), {"F0001"})


def test_no_conflict_applies_even_with_a_smaller_hlc():
    assert decide(2, 500, "F0002", edit(100, expected=2)) == "apply"   # it saw version 2


def test_conflict_larger_hlc_wins():
    assert decide(2, 100, "F0001", edit(200, expected=1)) == "apply"
    assert decide(2, 200, "F0001", edit(100, expected=1)) == "lose"


def test_conflict_equal_hlc_facility_breaks_the_tie():
    assert decide(2, 100, "F0001", edit(100, "F0002", expected=1)) == "apply"
    assert decide(2, 100, "F0002", edit(100, "F0001", expected=1)) == "lose"


def test_order_of_arrival_does_not_change_the_winner():
    a, b = edit(100, "F0001", batch="SYN-A"), edit(200, "F0002", batch="SYN-B")
    for first, second in ((a, b), (b, a)):
        state = {"version": 1, "hlc": None, "by": None, "batch": "SYN-ORIG"}
        for e in (first, second):
            if decide(state["version"], state["hlc"], state["by"], e) == "apply":
                state = {"version": state["version"] + 1, "hlc": e.hlc, "by": e.facility_id,
                         "batch": e.batch_no}
        assert state["batch"] == "SYN-B"


# ---------------------------------------------------------------- real SQL (PostgreSQL)
DSN = os.getenv("NIDH_PG_DSN")


@pytest.mark.skipif(not DSN, reason="NIDH_PG_DSN not set")
def test_apply_edits_sql_on_postgres():
    psycopg = pytest.importorskip("psycopg")
    from app.store import Store

    schema = re.sub(r"--[^\n]*", "", open(os.path.join(os.path.dirname(__file__), "..", "..",
                                                       "db", "schema.sql")).read())
    keep = ("facilities", "children", "vaccination_records", "record_history")
    stmts = []
    for st in schema.split(";"):
        s = st.strip()
        if any(re.search(rf"\b(TABLE|ON)\s+(IF NOT EXISTS\s+)?{t}\b", s) for t in keep):
            s = re.sub(r"\bSTRING\b", "TEXT", s); s = re.sub(r"\bBYTES\b", "BYTEA", s)
            s = re.sub(r",\s*INDEX [^\n]*?\)(\s*USING HASH)?(?=\s*(,|\)\s*$))", "", s)
            stmts.append(s)

    async def go():
        c = await psycopg.AsyncConnection.connect(DSN, autocommit=True)
        await c.execute("SELECT pg_terminate_backend(pid) FROM pg_stat_activity "
                        "WHERE datname = current_database() AND pid <> pg_backend_pid()")
        await c.execute("DROP SCHEMA public CASCADE; CREATE SCHEMA public")
        await c.execute(";\n".join(stmts))
        await c.execute("INSERT INTO facilities VALUES ('F0001','D001','a'), ('F0002','D001','b')")
        await c.execute("INSERT INTO children (child_id) VALUES ('SYN-0000000001')")
        await c.execute("INSERT INTO vaccination_records (record_id, child_id, facility_id, district_id, "
                        "vaccine_code, dose_no, batch_no, device_ts, source) VALUES (%s, 'SYN-0000000001', "
                        "'F0001', 'D001', 'PENTA', 1, 'SYN-ORIG', now(), 'tablet')", (RID,))
        await c.close()
        st = Store(DSN)
        st.dsn = DSN
        await st.connect()
        loser = edit(100, "F0001", batch="SYN-LOSE")
        winner = edit(200, "F0002", batch="SYN-WIN")
        r1 = await st.apply_edits([winner, loser])            # both built on version 1
        r2 = await st.apply_edits([winner])                   # replay: skipped
        r3 = await st.apply_edits([Edit(uuid.uuid4(), uuid.uuid4(), "F0001", "SYN-X", 1, 1)])
        cur = await st.conn.execute("SELECT batch_no, version, updated_by FROM vaccination_records")
        final = await cur.fetchone()
        cur = await st.conn.execute("SELECT outcome, count(*) FROM record_history GROUP BY 1 ORDER BY 1")
        hist = await cur.fetchall()
        await st.conn.commit()
        return r1, r2, r3, final, hist

    r1, r2, r3, final, hist = asyncio.run(go())
    assert r1["applied"] == 1 and r1["lost_conflict"] == 1
    assert r2["repeated"] == 1 and r3["unknown_record"] == 1
    assert final == ("SYN-WIN", 2, "F0002")
    assert hist == [("applied", 1), ("lost_conflict", 1)]
