"""E3: simulated dashboard users (Annex A3): 200 concurrent virtual users (national / 100) for
10 minutes while E1 ingestion continues; 70% hot summary queries, 30% facility-level queries.

Each virtual user is a different synthetic account (officer_d001..d150 or analyst_001..100),
so the per-user rate limit in Nginx is respected, and waits 1-3 s between requests ("think time").
  hot summary:   officers -> their district (cached); analysts -> national or a district (cached)
  facility-level: officers -> a facility in their own district; analysts -> any facility (live query)

Writes results/<run>/reads.csv (one row per request) and reads_summary.json.
Usage:  docker compose run --rm --entrypoint python generator -m app.dashboard_users --run-id e3-reads
"""
from __future__ import annotations

import argparse
import asyncio
import csv
import json
import os
import random
import time
from collections import defaultdict

import httpx

from .data import facility_district


def pct(values, p):
    if not values:
        return None
    values = sorted(values)
    return round(values[min(len(values) - 1, int(p / 100 * len(values)))], 1)


def facilities_of(district: int, n_facilities: int) -> list[str]:
    return [facility_district(n)[0] for n in range(1, n_facilities + 1)
            if facility_district(n)[1] == f"D{district:03d}"] or ["F0001"]


async def user(i: int, args, client, out, deadline):
    officer = i % 2 == 0
    district = (i // 2) % 150 + 1
    name = f"officer_d{district:03d}" if officer else f"analyst_{(i // 2) % 100 + 1:03d}"
    headers = {"X-User": name}
    await asyncio.sleep(random.uniform(0, 3))
    while time.monotonic() < deadline:
        if random.random() < args.hot_share:
            kind = "summary"
            if officer:
                path = f"/v1/coverage/districts/D{district:03d}"
            elif random.random() < 0.5:
                path = "/v1/coverage/national"
            else:
                path = f"/v1/coverage/districts/D{random.randint(1, 150):03d}"
        else:
            kind = "facility"
            fac = random.choice(facilities_of(district, args.facilities)) if officer \
                else f"F{random.randint(1, args.facilities):04d}"
            path = f"/v1/coverage/facilities/{fac}"
        started = time.perf_counter()
        try:
            resp = await client.get(path, headers=headers)
            code = resp.status_code
            source = resp.json().get("source", "") if code == 200 else ""
        except httpx.HTTPError as exc:
            code, source = f"error:{type(exc).__name__}", ""
        ms = (time.perf_counter() - started) * 1000
        out.append((round(time.time(), 3), name, kind, path, code, source, round(ms, 1)))
        await asyncio.sleep(random.uniform(1, 3))


async def run(args) -> dict:
    folder = os.path.join(args.results, args.run_id)
    os.makedirs(folder, exist_ok=True)
    out: list[tuple] = []
    limits = httpx.Limits(max_connections=args.users + 20, max_keepalive_connections=args.users)
    deadline = time.monotonic() + args.minutes * 60
    print(f"E3 readers: {args.users} virtual users for {args.minutes:g} min "
          f"({args.hot_share:.0%} summary / {1 - args.hot_share:.0%} facility queries)", flush=True)
    async with httpx.AsyncClient(base_url=args.url, timeout=20.0, limits=limits) as client:
        tasks = [asyncio.create_task(user(i, args, client, out, deadline)) for i in range(args.users)]

        async def progress():
            while time.monotonic() < deadline:
                await asyncio.sleep(30)
                recent = [r for r in out if r[0] > time.time() - 30]
                ok = [r[6] for r in recent if r[4] == 200]
                print(f"  last 30 s: {len(recent) / 30:.1f} req/s, p95 {pct(ok, 95)} ms, "
                      f"non-200 {sum(1 for r in recent if r[4] != 200)}", flush=True)
        rep = asyncio.create_task(progress())
        await asyncio.gather(*tasks)
        rep.cancel()

    with open(os.path.join(folder, "reads.csv"), "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["unix_time", "user", "kind", "path", "status", "source", "latency_ms"])
        w.writerows(out)
    by_kind = defaultdict(list)
    status = defaultdict(int)
    for r in out:
        status[str(r[4])] += 1
        if r[4] == 200:
            by_kind[r[2]].append(r[6])
    summary = {
        "run_id": args.run_id, "virtual_users": args.users, "minutes": args.minutes,
        "requests": len(out), "requests_per_s": round(len(out) / (args.minutes * 60), 1),
        "http_status": dict(status),
        "cache_hit_share_of_summaries": round(
            sum(1 for r in out if r[2] == "summary" and r[5] == "cache")
            / max(1, sum(1 for r in out if r[2] == "summary" and r[4] == 200)), 3),
        "latency_ms": {k: {"n": len(v), "p50": pct(v, 50), "p95": pct(v, 95), "p99": pct(v, 99)}
                       for k, v in by_kind.items()},
    }
    with open(os.path.join(folder, "reads_summary.json"), "w") as f:
        json.dump(summary, f, indent=1)
    print(json.dumps(summary, indent=1))
    return summary


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--run-id", required=True)
    ap.add_argument("--users", type=int, default=200)
    ap.add_argument("--minutes", type=float, default=10)
    ap.add_argument("--hot-share", type=float, default=0.70)
    ap.add_argument("--facilities", type=int, default=160, help="3,200 / k")
    ap.add_argument("--url", default=os.getenv("GENERATOR_URL", "http://nginx:80"))
    ap.add_argument("--results", default=os.getenv("RESULTS_DIR", "/results"))
    asyncio.run(run(ap.parse_args()))


if __name__ == "__main__":
    main()
