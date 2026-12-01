# E6 concurrent edits: 100/100 match the policy (PASS)

**Policy:** if an edit's expected_version equals the stored version it is applied; otherwise last writer wins on (hlc, facility_id), facility_id breaking ties. Every edit is kept in record_history ('applied' or 'lost_conflict'); a re-sent edit (same edit_id) is skipped.

- Records with two concurrent edits: 100 (equal hlc: 10)
- Edit batches sent: 23, of which re-sent: 3
- Final state matches the policy: **100 / 100**

| record | equal hlc | expected batch_no | stored | version | history |
| --- | --- | --- | --- | --- | --- |
| 59f41fd7 | False | SYN-E6-000-A | SYN-E6-000-A | 2 | applied, lost_conflict |
| 0aaa07cf | False | SYN-E6-001-B | SYN-E6-001-B | 3 | applied, applied |
| b3c1f795 | False | SYN-E6-002-A | SYN-E6-002-A | 2 | applied, lost_conflict |
| cee6036d | False | SYN-E6-003-B | SYN-E6-003-B | 3 | applied, applied |
| 6278d520 | False | SYN-E6-004-B | SYN-E6-004-B | 3 | applied, applied |
| 4a46a02b | False | SYN-E6-005-A | SYN-E6-005-A | 2 | applied, lost_conflict |
| b2d068f3 | False | SYN-E6-006-B | SYN-E6-006-B | 2 | applied, lost_conflict |
| 94bcc2dc | False | SYN-E6-007-A | SYN-E6-007-A | 2 | applied, lost_conflict |
| ad1f54f5 | False | SYN-E6-008-A | SYN-E6-008-A | 2 | applied, lost_conflict |
| de93fc01 | False | SYN-E6-009-B | SYN-E6-009-B | 3 | applied, applied |
| c5cf3d0c | False | SYN-E6-010-A | SYN-E6-010-A | 3 | applied, applied |
| 3e55cc0e | False | SYN-E6-011-B | SYN-E6-011-B | 3 | applied, applied |
| ca6b3620 | True | SYN-E6-012-B | SYN-E6-012-B | 3 | applied, applied |
| 49bb9a5f | False | SYN-E6-013-A | SYN-E6-013-A | 3 | applied, applied |
| 2da07976 | False | SYN-E6-014-B | SYN-E6-014-B | 3 | applied, applied |

## Exact queries

```sql
SELECT record_id, facility_id FROM vaccination_records WHERE version = 1 AND updated_hlc IS NULL ORDER BY received_at DESC LIMIT %s;
SELECT record_id, batch_no, version, updated_hlc, updated_by FROM vaccination_records WHERE record_id = ANY(%s);
SELECT record_id, edit_id, outcome FROM record_history WHERE record_id = ANY(%s);
```
