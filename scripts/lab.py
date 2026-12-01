"""Shared helpers for the Milestone 4 scripts (standard library only; run from the repo folder).

  docker(...)          run a docker command and return its output
  prom(query)          one Prometheus instant query -> float (or None)
  Sampler              background thread: health metrics every 2 s and `docker stats` every 10 s
  start_generator(...) start a generator run in the background (docker compose run ...)
  reconcile(run_id)    run the Annex C reconcile and return its JSON result
"""
from __future__ import annotations

import csv
import json
import os
import subprocess
import threading
import time
import urllib.parse
import urllib.request
from datetime import datetime, timedelta, timezone

EAT = timezone(timedelta(hours=3))
PROMETHEUS = os.getenv("PROMETHEUS_URL", "http://localhost:9090")
RESULTS = os.getenv("RESULTS_DIR", "results")


def now_iso() -> str:
    return datetime.now(EAT).isoformat(timespec="milliseconds")


def docker(*args: str, check: bool = True, timeout: float = 180) -> str:
    out = subprocess.run(["docker", *args], capture_output=True, text=True, timeout=timeout)
    if check and out.returncode != 0:
        raise RuntimeError(f"docker {' '.join(args)} failed: {out.stderr.strip()}")
    return out.stdout.strip()


def sql(query: str, node: str = "roach-0", timeout: float = 60) -> list[list[str]]:
    """Run SQL on a CockroachDB node; returns rows as lists of strings (CSV, header removed)."""
    out = docker("exec", node, "./cockroach", "sql", "--insecure", "-d", "nidh", "--format=csv",
                 "-e", query, timeout=timeout)
    rows = list(csv.reader(out.splitlines()))
    return rows[1:] if rows else []


def prom(query: str) -> float | None:
    url = f"{PROMETHEUS}/api/v1/query?query={urllib.parse.quote(query)}"
    try:
        with urllib.request.urlopen(url, timeout=4) as resp:
            result = json.loads(resp.read())["data"]["result"]
    except Exception:
        return None
    if not result:
        return None
    return float(result[0]["value"][1])


def prometheus_ok() -> bool:
    """True if Prometheus answers from this machine AND has data for the stack."""
    return prom("count(up)") is not None


# Health signals used to measure detection and recovery (Prometheus scrapes every 5 s).
SIGNALS = {
    "db_live_nodes": "min(liveness_livenodes)",
    "db_ranges_unavailable": "sum(ranges_unavailable)",
    "db_ranges_underreplicated": "sum(ranges_underreplicated)",
    "brokers_up": 'count(up{job="redpanda"} == 1)',
    "broker_underreplicated": "sum(redpanda_kafka_under_replicated_replicas)",
    "processors_up": 'count(up{job="processor"} == 1)',
    "apis_up": 'count(up{job="ingest-api"} == 1)',
    "queue_lag": "sum(processor_lag_messages)",
    "inserted_per_s": "sum(rate(processor_records_inserted_total[30s]))",
    "acked_per_s": "sum(rate(ingest_records_acked_total[30s]))",
    "api_errors_per_s": 'sum(rate(ingest_batches_total{outcome!="acked"}[30s]))',
    "batch_p95_s": "histogram_quantile(0.95, sum by (le) (rate(processor_batch_seconds_bucket[30s])))",
}


class Sampler(threading.Thread):
    """Writes metrics.csv (every 2 s) and resources.csv (every 10 s) into the run folder."""

    def __init__(self, folder: str, t0: float | None = None):
        super().__init__(daemon=True)
        os.makedirs(folder, exist_ok=True)
        self.folder, self.stop_flag, self.rows = folder, threading.Event(), []
        self.t0 = t0 if t0 is not None else time.monotonic()   # same clock as the fault timer

    def run(self):
        threading.Thread(target=self._resources, daemon=True).start()
        with open(os.path.join(self.folder, "metrics.csv"), "w", newline="") as f:
            w = csv.writer(f)
            w.writerow(["time", "t_s"] + list(SIGNALS))
            while not self.stop_flag.is_set():
                started = time.monotonic()
                row = {k: prom(q) for k, q in SIGNALS.items()}
                row["time"], row["t_s"] = now_iso(), round(started - self.t0, 1)
                self.rows.append(row)
                w.writerow([row["time"], row["t_s"]] + [row[k] for k in SIGNALS])
                f.flush()
                self.stop_flag.wait(max(0.0, 2 - (time.monotonic() - started)))

    def _resources(self):
        with open(os.path.join(self.folder, "resources.csv"), "w", newline="") as f:
            w = csv.writer(f)
            w.writerow(["time", "container", "cpu_percent", "mem_mib"])
            while not self.stop_flag.is_set():
                try:
                    out = docker("stats", "--no-stream", "--format",
                                 "{{.Name}};{{.CPUPerc}};{{.MemUsage}}", timeout=30)
                except Exception:
                    out = ""
                stamp = now_iso()
                for line in out.splitlines():
                    name, cpu, mem = (line.split(";") + ["", ""])[:3]
                    w.writerow([stamp, name, cpu.rstrip("%"), _mib(mem.split("/")[0].strip())])
                f.flush()
                self.stop_flag.wait(10)

    def stop(self):
        self.stop_flag.set()


def _mib(text: str) -> float | str:
    units = {"B": 1 / 2**20, "KiB": 1 / 1024, "MiB": 1, "GiB": 1024, "kB": 1 / 1024, "MB": 1, "GB": 1024}
    for u in sorted(units, key=len, reverse=True):
        if text.endswith(u):
            try:
                return round(float(text[: -len(u)]) * units[u], 1)
            except ValueError:
                return text
    return text


def summarise_resources(folder: str) -> dict:
    """Mean and max CPU % and memory per container from resources.csv."""
    stats: dict[str, dict] = {}
    with open(os.path.join(folder, "resources.csv")) as f:
        for row in csv.DictReader(f):
            try:
                cpu, mem = float(row["cpu_percent"]), float(row["mem_mib"])
            except ValueError:
                continue
            s = stats.setdefault(row["container"], {"cpu": [], "mem": []})
            s["cpu"].append(cpu)
            s["mem"].append(mem)
    return {name: {"cpu_mean": round(sum(v["cpu"]) / len(v["cpu"]), 1), "cpu_max": max(v["cpu"]),
                   "mem_mean_mib": round(sum(v["mem"]) / len(v["mem"]), 1), "mem_max_mib": max(v["mem"])}
            for name, v in sorted(stats.items()) if v["cpu"]}


def start_generator(profile: str, run_id: str, *extra: str) -> subprocess.Popen:
    """Start a generator run in the background; its output goes to results/<run_id>/generator.out."""
    folder = os.path.join(RESULTS, run_id)
    os.makedirs(folder, exist_ok=True)
    out = open(os.path.join(folder, "generator.out"), "w")
    return subprocess.Popen(["docker", "compose", "run", "--rm", "generator", profile,
                             "--run-id", run_id, *extra], stdout=out, stderr=subprocess.STDOUT)


def reconcile(run_id: str, drain_timeout: int = 1800) -> dict:
    # E2 needed ~10 min to drain its backlog; allow 30 min so a slow drain is never
    # mistaken for lost records.
    # margin 5 s (not 60): in a chain the previous run's last records are stored just before
    # this run starts and would otherwise be counted as phantoms of this run.
    subprocess.run(["docker", "compose", "run", "--rm", "reconcile", run_id,
                    "--drain-timeout", str(drain_timeout), "--margin-s", "5"])
    path = os.path.join(RESULTS, run_id, "reconcile.json")
    if os.path.exists(path):
        with open(path) as f:
            return json.load(f)
    return {"pass": None, "error": "reconcile.json not found"}


def write_json(folder: str, name: str, data: dict) -> None:
    os.makedirs(folder, exist_ok=True)
    with open(os.path.join(folder, name), "w") as f:
        json.dump(data, f, indent=1, default=str)
