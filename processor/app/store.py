"""Database side of the processor: one transaction per batch, safe to repeat."""
from __future__ import annotations

import asyncio
import os
import json
import logging
import random
import uuid

import psycopg
from psycopg import errors
from psycopg.types.json import Jsonb

from .edits import Edit, decide
from .validate import Row

log = logging.getLogger("processor.store")

INSERT_COLS = ("record_id", "child_id", "facility_id", "district_id", "vaccine_code", "dose_no",
               "batch_no", "device_ts", "received_at", "clock_skew_flag", "skew_seconds", "source",
               "administered_at")


class Reject:
    def __init__(self, reject_id: uuid.UUID, record_id: uuid.UUID | None, reason: str,
                 detail: str, raw: dict | str):
        self.reject_id, self.record_id, self.reason = reject_id, record_id, reason
        self.detail, self.raw = detail, raw

    def as_message(self) -> dict:
        return {"reject_id": str(self.reject_id),
                "record_id": str(self.record_id) if self.record_id else None,
                "reason": self.reason, "detail": self.detail, "raw": self.raw}



def encrypt_phone(phone):
    """The caregiver's phone is stored encrypted (M1 data model); only the SMS sender holds the
    key to read it. Synthetic numbers only in this prototype."""
    if not phone:
        return None
    return _fernet().encrypt(phone.encode())


_FERNET = None


def _fernet():
    global _FERNET
    if _FERNET is None:
        from cryptography.fernet import Fernet
        key = os.getenv("PHONE_KEY")
        if not key:
            raise RuntimeError("PHONE_KEY is not set")
        _FERNET = Fernet(key.encode())
    return _FERNET


class Store:
    def __init__(self, dsn: str):
        self.dsn = dsn
        self.conn: psycopg.AsyncConnection | None = None
        self.facilities: set[str] = set()

    async def connect(self) -> None:
        """Connect to any live CockroachDB node (the DSN lists all three), retrying."""
        attempt = 0
        while True:
            attempt += 1
            try:
                self.conn = await psycopg.AsyncConnection.connect(self.dsn, connect_timeout=5)
                async with self.conn.cursor() as cur:
                    await cur.execute("SELECT facility_id FROM facilities")
                    self.facilities = {r[0] for r in await cur.fetchall()}
                await self.conn.commit()
                log.info("connected to CockroachDB; %d facilities loaded", len(self.facilities))
                return
            except Exception as exc:
                log.warning("database not ready (%s); retry %d", exc, attempt)
                await asyncio.sleep(min(2 * attempt, 10))

    async def write(self, rows: list[Row], rejects: list[Reject],
                    offset_ids: dict[uuid.UUID, uuid.UUID]) -> tuple[set, int, list[Reject]]:
        """Insert a batch in ONE transaction.

        Returns (record_ids_inserted, retries_skipped, duplicate_dose_rejects).
        Retries automatically on serialization conflicts (SQLSTATE 40001) and on lost
        connections (a node was killed: reconnect to another node and try again).
        Any other database error is raised so the caller can isolate the bad record.
        """
        attempt = 0
        while True:
            attempt += 1
            try:
                return await self._write_once(rows, rejects, offset_ids)
            except errors.SerializationFailure:
                await self.conn.rollback()
                wait = min(0.05 * 2 ** attempt, 2) * random.random()
                log.info("serialization conflict (40001); retry %d after %.2fs", attempt, wait)
                await asyncio.sleep(wait)
            except (psycopg.OperationalError, psycopg.InterfaceError) as exc:
                log.warning("lost database connection (%s); reconnecting", exc)
                try:
                    await self.conn.close()
                except Exception:
                    pass
                await self.connect()

    async def _write_once(self, rows, rejects, offset_ids):
        dup_rejects: list[Reject] = []
        stored: set = set()
        retries = 0
        async with self.conn.cursor() as cur:
            if rows:
                # children first (the foreign key needs them); existing children are left alone
                children = {r.child_id: r for r in rows}
                await cur.executemany(
                    "INSERT INTO children (child_id, birth_date, home_facility, caregiver_phone, "
                    "sms_consent) VALUES (%s, %s, %s, %s, %s) ON CONFLICT (child_id) DO NOTHING",
                    [(c.child_id, c.child_birth_date, c.facility_id,
                      encrypt_phone(c.caregiver_phone), c.sms_consent) for c in children.values()])

                placeholders = ", ".join(["(" + ", ".join(["%s"] * len(INSERT_COLS)) + ")"] * len(rows))
                params = [getattr(r, col) for r in rows for col in INSERT_COLS]
                await cur.execute(
                    f"INSERT INTO vaccination_records ({', '.join(INSERT_COLS)}) VALUES {placeholders} "
                    "ON CONFLICT DO NOTHING RETURNING record_id", params)
                stored = {r[0] for r in await cur.fetchall()}

                # Rows not stored hit a unique rule. Which one?
                missing = [r for r in rows if r.record_id not in stored]
                if missing:
                    await cur.execute("SELECT record_id FROM vaccination_records WHERE record_id = ANY(%s)",
                                      [[r.record_id for r in missing]])
                    already = {r[0] for r in await cur.fetchall()}
                    for r in missing:
                        if r.record_id in already:
                            retries += 1                    # same record sent again: harmless
                        else:                               # new record_id, same child + vaccine + dose
                            dup_rejects.append(Reject(
                                offset_ids[r.record_id], r.record_id, "duplicate_dose",
                                f"{r.child_id} already has {r.vaccine_code} dose {r.dose_no}",
                                {"child_id": r.child_id, "vaccine_code": r.vaccine_code,
                                 "dose_no": r.dose_no, "facility_id": r.facility_id}))

            all_rejects = rejects + dup_rejects
            if all_rejects:
                await cur.executemany(
                    "INSERT INTO rejects (reject_id, record_id, reason, detail, raw_payload) "
                    "VALUES (%s, %s, %s, %s, %s) ON CONFLICT (reject_id) DO NOTHING",
                    [(j.reject_id, j.record_id, j.reason, j.detail, Jsonb(json.loads(json.dumps(j.raw, default=str))))
                     for j in all_rejects])
        await self.conn.commit()
        return stored, retries, dup_rejects

    # ------------------------------------------------------------ edits (E6)
    async def apply_edits(self, edits: list[Edit]) -> dict:
        """Apply edits one at a time, each in its own serializable transaction (retried on
        40001). Returns counts: applied, lost_conflict, repeated, unknown_record."""
        counts = {"applied": 0, "lost_conflict": 0, "repeated": 0, "unknown_record": 0}
        for edit in edits:
            for attempt in range(1, 11):
                try:
                    outcome = await self._apply_edit(edit)
                    await self.conn.commit()
                    counts[outcome] += 1
                    break
                except errors.SerializationFailure:
                    await self.conn.rollback()
                    await asyncio.sleep(min(0.05 * 2 ** attempt, 2) * random.random())
                except (psycopg.OperationalError, psycopg.InterfaceError) as exc:
                    log.warning("lost database connection during an edit (%s); reconnecting", exc)
                    try:
                        await self.conn.close()
                    except Exception:
                        pass
                    await self.connect()
            else:
                raise RuntimeError(f"edit {edit.edit_id} kept conflicting")
        return counts

    async def _apply_edit(self, edit: Edit) -> str:
        async with self.conn.cursor() as cur:
            await cur.execute("SELECT 1 FROM record_history WHERE edit_id = %s", (edit.edit_id,))
            if await cur.fetchone():
                return "repeated"
            await cur.execute(
                "SELECT version, updated_hlc, updated_by, batch_no FROM vaccination_records "
                "WHERE record_id = %s FOR UPDATE", (edit.record_id,))
            row = await cur.fetchone()
            if row is None:
                return "unknown_record"
            version, hlc, by, old_batch = row[0], int(row[1]) if row[1] is not None else None, row[2], row[3]
            old = {"batch_no": old_batch, "version": version, "hlc": hlc, "by": by}
            if decide(version, hlc, by, edit) == "apply":
                await cur.execute(
                    "UPDATE vaccination_records SET batch_no = %s, version = version + 1, "
                    "updated_hlc = %s, updated_by = %s WHERE record_id = %s",
                    (edit.batch_no, edit.hlc, edit.facility_id, edit.record_id))
                outcome, new_version = "applied", version + 1
            else:
                outcome, new_version = "lost_conflict", version
            await cur.execute(
                "INSERT INTO record_history (record_id, version, old_values, new_values, edit_hlc, "
                "facility_id, outcome, edit_id) VALUES (%s, %s, %s, %s, %s, %s, %s, %s)",
                (edit.record_id, new_version, Jsonb(old),
                 Jsonb({"batch_no": edit.batch_no, "expected_version": edit.expected_version}),
                 edit.hlc, edit.facility_id, outcome, edit.edit_id))
            return outcome

