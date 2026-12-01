"""Edits of existing vaccination records, with conflict resolution (experiment E6).

An edit arrives through the same ingestion API as a record, marked "op": "edit":

    {"op": "edit", "edit_id": "<uuid>", "record_id": "<uuid of the record>",
     "facility_id": "F0001", "batch_no": "SYN-B12345",
     "hlc": 1764489600123000, "expected_version": 1}

The message key is the record_id, so an edit always lands in the same partition as the record
it changes, after it. Only batch_no is editable in this prototype (enough to show the rule).

RESOLUTION POLICY (stated for Annex C):
  1. If expected_version equals the stored version, there is no conflict: apply the edit.
  2. Otherwise two edits were made from the same version (a conflict). Last writer wins on the
     logical timestamp: the edit with the larger (hlc, facility_id) is kept. facility_id breaks
     ties, so every node and every replay reaches the same answer.
  3. Nothing is thrown away: every edit gets a row in record_history, 'applied' or
     'lost_conflict', with the old and new values.
  4. An edit is applied at most once: a repeated edit_id is skipped.

hlc is a hybrid logical clock value: physical time in microseconds, raised to one more than
the largest value the tablet has seen, so it never goes backwards.
"""
from __future__ import annotations

import re
import uuid
from dataclasses import dataclass

BATCH_RE = re.compile(r"^SYN-[A-Z0-9-]{1,30}$")
FACILITY_RE = re.compile(r"^F\d{4}$")


class InvalidEdit(ValueError):
    pass


@dataclass(frozen=True)
class Edit:
    edit_id: uuid.UUID
    record_id: uuid.UUID
    facility_id: str
    batch_no: str
    hlc: int
    expected_version: int


def is_edit(msg: dict) -> bool:
    return msg.get("op") == "edit"


def check_edit(msg: dict, known_facilities: set[str] | None = None) -> Edit:
    try:
        edit_id = uuid.UUID(str(msg.get("edit_id")))
        record_id = uuid.UUID(str(msg.get("record_id")))
    except ValueError:
        raise InvalidEdit("edit_id and record_id must be UUIDs")
    facility = str(msg.get("facility_id", ""))
    if not FACILITY_RE.match(facility) or (known_facilities and facility not in known_facilities):
        raise InvalidEdit(f"unknown facility {facility!r}")
    batch = str(msg.get("batch_no", ""))
    if not BATCH_RE.match(batch):
        raise InvalidEdit("batch_no must be a synthetic batch number (SYN-...)")
    try:
        hlc = int(msg["hlc"])
        expected = int(msg["expected_version"])
    except (KeyError, TypeError, ValueError):
        raise InvalidEdit("hlc and expected_version must be integers")
    if hlc <= 0 or expected < 1:
        raise InvalidEdit("hlc must be positive and expected_version at least 1")
    return Edit(edit_id, record_id, facility, batch, hlc, expected)


def decide(stored_version: int, stored_hlc: int | None, stored_by: str | None, edit: Edit) -> str:
    """Return 'apply' or 'lose' for an edit against the stored record."""
    if edit.expected_version == stored_version:
        return "apply"                                       # no conflict
    current = (stored_hlc or 0, stored_by or "")
    return "apply" if (edit.hlc, edit.facility_id) > current else "lose"
