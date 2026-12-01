"""E6 concurrent edits (Annex A3 / Annex C "Conflicts").

  1. Picks N stored records (default 100, each a different child) that have not been edited.
  2. For each, two tablets at two facilities edit the same field (batch_no) from the SAME
     version, at the same moment: edit A and edit B, sent in parallel, in random order.
     About 10% get exactly the same hlc, so the facility tie-break is exercised too.
     A share of the edit batches is sent twice (a tablet retry), which must change nothing.
  3. Waits until the processors' queue lag is 0, then checks every record against the policy:
       winner = the edit with the larger (hlc, facility_id); the record must hold the winner's
       batch_no; both edits must appear in record_history (one 'applied' as the final value);
       a re-sent edit must not create a third history row.
  4. Writes results/<run>/e6_conflicts.md and .json with the exact queries.

Usage:  docker compose run --rm --entrypoint python generator -m app.e6_conflicts --run-id e6-edits
"""
from __future__ import annotations

import argparse
import asyncio
import json
import os
import random
import time
import urllib.parse
import urllib.request
import uuid

import httpx
import psycopg

DSN = os.getenv("DATABASE_URL",
                "postgresql://root@roach-0:26257,roach-1:26257,roach-2:26257/nidh?sslmode=disable")

Q_PICK = ("SELECT record_id, facility_id FROM vaccination_records "
          "WHERE version = 1 AND updated_hlc IS NULL ORDER BY received_at DESC LIMIT %s")
Q_FINAL = ("SELECT record_id, batch_no, version, updated_hlc, updated_by "
           "FROM vaccination_records WHERE record_id = ANY(%s)")
Q_HISTORY = ("SELECT record_id, edit_id, outcome FROM record_history WHERE record_id = ANY(%s)")


def winner(a: dict, b: dict) -> dict:
    """The stated policy: last writer wins on (hlc, facility_id)."""
    return a if (a["hlc"], a["facility_id"]) > (b["hlc"], b["facility_id"]) else b


def make_pair(record_id: str, n: int, tie: bool, facilities: int) -> tuple[dict, dict]:
    base = int(time.time() * 1_000_000)
    fa, fb = random.sample(range(1, facilities + 1), 2)
    hlc_a = base + random.randint(0, 5_000)
    hlc_b = hlc_a if tie else base + random.randint(0, 5_000)
    if not tie and hlc_b == hlc_a:
        hlc_b += 1

    def edit(fac, hlc, tag):
        return {"op": "edit", "edit_id": str(uuid.uuid4()), "record_id": record_id,
                "facility_id": f"F{fac:04d}", "batch_no": f"SYN-E6-{n:03d}-{tag}",
                "hlc": hlc, "expected_version": 1}
    return edit(fa, hlc_a, "A"), edit(fb, hlc_b, "B")


def wait_for_drain(prometheus: str, timeout: float = 300) -> None:
    url = f"{prometheus}/api/v1/query?query={urllib.parse.quote('sum(processor_lag_messages)')}"
    zeros, end = 0, time.monotonic() + timeout
    while time.monotonic() < end:
        try:
            with urllib.request.urlopen(url, timeout=5) as r:
                res = json.loads(r.read())["data"]["result"]
            lag = float(res[0]["value"][1]) if res else 0.0
        except Exception:
            time.sleep(20)
            return
        zeros = zeros + 1 if lag == 0 else 0
        if zeros >= 3:
            return
        time.sleep(5)


async def send(client, device, edits):
    body = {"device_id": device, "batch_id": str(uuid.uuid4()), "records": edits}
    for attempt in range(8):
        try:
            r = await client.post("/v1/batches", json=body, headers={"X-Device-Id": device})
            if r.status_code == 200:
                return True
        except httpx.HTTPError:
            pass
        await asyncio.sleep(min(30, 2 ** attempt) * random.uniform(0.5, 1))
    return False


async def run(args) -> dict:
    folder = os.path.join(args.results, args.run_id)
    os.makedirs(folder, exist_ok=True)
    with psycopg.connect(DSN, autocommit=True) as conn:
        picked = conn.execute(Q_PICK, (args.records,)).fetchall()
    if len(picked) < args.records:
        raise SystemExit(f"only {len(picked)} unedited records found; run a generator load first")
    pairs, ties = [], set(random.sample(range(args.records), max(1, args.records // 10)))
    for n, (rid, _fac) in enumerate(picked):
        pairs.append(make_pair(str(rid), n, n in ties, args.facilities))
    print(f"E6: {len(pairs)} records x 2 concurrent edits ({len(ties)} with equal hlc)", flush=True)

    resent = 0
    async with httpx.AsyncClient(base_url=args.url, timeout=20.0) as client:
        jobs = []
        for i in range(0, len(pairs), 10):                 # 10 records per batch
            chunk = pairs[i:i + 10]
            a_batch = [a for a, _ in chunk]
            b_batch = [b for _, b in chunk]
            batches = [("SYN-TAB-E6A", a_batch), ("SYN-TAB-E6B", b_batch)]
            random.shuffle(batches)                         # who arrives first is random
            jobs += [send(client, dev, b) for dev, b in batches]
            if random.random() < args.resend_share:         # a tablet retry of an edit batch
                jobs.append(send(client, *batches[0]))
                resent += 1
        ok = await asyncio.gather(*jobs)
    print(f"  sent {len(jobs)} edit batches ({resent} re-sent), {sum(ok)} acknowledged", flush=True)

    wait_for_drain(args.prometheus)
    ids = [uuid.UUID(a["record_id"]) for a, _ in pairs]
    with psycopg.connect(DSN, autocommit=True) as conn:
        final = {str(r[0]): r for r in conn.execute(Q_FINAL, (ids,)).fetchall()}
        hist: dict[str, list] = {}
        for rid, eid, outcome in conn.execute(Q_HISTORY, (ids,)).fetchall():
            hist.setdefault(str(rid), []).append((str(eid), outcome))

    rows, matches = [], 0
    for a, b in pairs:
        w = winner(a, b)
        f = final.get(a["record_id"])
        h = hist.get(a["record_id"], [])
        edit_ids = {e for e, _ in h}
        ok = (f is not None and f[1] == w["batch_no"] and str(f[4]) == w["facility_id"]
              and edit_ids == {a["edit_id"], b["edit_id"]} and len(h) == 2)
        matches += ok
        rows.append({"record_id": a["record_id"], "tie": a["hlc"] == b["hlc"],
                     "expected": w["batch_no"], "stored": f[1] if f else None,
                     "version": f[2] if f else None, "history": sorted(o for _, o in h), "ok": ok})
    result = {
        "run_id": args.run_id, "records": len(pairs), "ties": len(ties), "edit_batches": len(jobs),
        "re_sent_batches": resent, "matches_policy": matches, "pass": matches == len(pairs),
        "policy": "last writer wins on (hlc, facility_id); losing edit kept in record_history",
        "examples": rows[:5], "failures": [r for r in rows if not r["ok"]][:10],
    }
    with open(os.path.join(folder, "e6_conflicts.json"), "w") as fh:
        json.dump({**result, "all": rows}, fh, indent=1, default=str)
    md = [f"# E6 concurrent edits: {result['matches_policy']}/{result['records']} match the policy "
          f"({'PASS' if result['pass'] else 'FAIL'})", "",
          "**Policy:** if an edit's expected_version equals the stored version it is applied; "
          "otherwise last writer wins on (hlc, facility_id), facility_id breaking ties. "
          "Every edit is kept in record_history ('applied' or 'lost_conflict'); a re-sent edit "
          "(same edit_id) is skipped.", "",
          f"- Records with two concurrent edits: {result['records']} (equal hlc: {result['ties']})",
          f"- Edit batches sent: {result['edit_batches']}, of which re-sent: {result['re_sent_batches']}",
          f"- Final state matches the policy: **{result['matches_policy']} / {result['records']}**", "",
          "| record | equal hlc | expected batch_no | stored | version | history |",
          "| --- | --- | --- | --- | --- | --- |"]
    md += [f"| {r['record_id'][:8]} | {r['tie']} | {r['expected']} | {r['stored']} | {r['version']} | "
           f"{', '.join(r['history'])} |" for r in rows[:15]]
    md += ["", "## Exact queries", "", "```sql", Q_PICK + ";", Q_FINAL + ";", Q_HISTORY + ";", "```"]
    with open(os.path.join(folder, "e6_conflicts.md"), "w") as fh:
        fh.write("\n".join(md) + "\n")
    print("\n".join(md[:8]))
    return result


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--run-id", required=True)
    ap.add_argument("--records", type=int, default=100)
    ap.add_argument("--resend-share", type=float, default=0.3)
    ap.add_argument("--facilities", type=int, default=160)
    ap.add_argument("--url", default=os.getenv("GENERATOR_URL", "http://nginx:80"))
    ap.add_argument("--prometheus", default=os.getenv("PROMETHEUS_URL", "http://prometheus:9090"))
    ap.add_argument("--results", default=os.getenv("RESULTS_DIR", "/results"))
    raise SystemExit(0 if asyncio.run(run(ap.parse_args()))["pass"] else 1)


if __name__ == "__main__":
    main()
