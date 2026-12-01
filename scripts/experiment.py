"""Milestone 4 experiments: one command per experiment, all evidence saved in results/<run_id>/.

  python scripts/experiment.py e1 --run-id e1-run1          E1 baseline, 10 min (run 3 times)
  python scripts/experiment.py e2 --run-id e2               E2 campaign burst + step-stress, 40 min
  python scripts/experiment.py e3 --run-id e3               E3 200 dashboard users + E1 load, 10 min
  python scripts/experiment.py e4 F1 --run-id e4-f1         E4 one fault: 5 min load, fault, 5 min
  python scripts/experiment.py e5 db --run-id e5-db         E5 rolling restart (db | api | broker | processor)
  python scripts/experiment.py e6 --run-id e6               E6 re-sends, 500-record replay x3, 100 conflicts
  python scripts/experiment.py d1 --repeat 20               Annex C durability test D1
  python scripts/experiment.py session F3                   supervised session: 3 min baseline, fault, recovery
  python scripts/experiment.py optimise                     facility index: plan before/after (then re-run E3)

Every run saves: generator summary + logs (sent.log, ack.log, timeline.csv), metrics.csv (health
signals every 2 s from Prometheus), resources.csv (docker stats every 10 s), reconcile.md/json
(Annex C) and experiment.json (this script's summary: timings, detection and recovery times).
Standard library only. Run from the repo folder with the stack up.
"""
from __future__ import annotations

import argparse
import json
import os
import re
import statistics
import subprocess
import sys
import time
import urllib.error
import urllib.request
import uuid
from datetime import datetime

sys.path.insert(0, os.path.dirname(__file__))
import lab  # noqa: E402

NETSHOOT = "nicolaka/netshoot:v0.13"
FAULTS = {
    "F1": "hard-stop one database node (docker kill roach-2), restart after the fault window",
    "F2": "hard-stop one broker (docker kill redpanda-2), restart after the fault window",
    "F3": "kill a processor mid-batch (docker kill processor-1), restart after the fault window",
    "F4": "500 ms delay + 5% packet loss from both processors to the database, 2 minutes",
    "F5": "isolate one database node (roach-2) from the other two, 2 minutes",
    "F6": "restart the ingestion APIs one after the other during a burst (2x load)",
}


# ---------------------------------------------------------------- helpers
def log(events: list, what: str, **extra) -> None:
    e = {"time": lab.now_iso(), "t_s": round(time.monotonic() - T0, 1), "event": what, **extra}
    events.append(e)
    print(f"[{e['t_s']:6.0f} s] {what} {extra if extra else ''}", flush=True)


def ip(container: str) -> str:
    return lab.docker("inspect", "-f", "{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}",
                      container)


def netshoot(container: str, script: str) -> str:
    """Run shell commands inside a container's network namespace (needs NET_ADMIN)."""
    return lab.docker("run", "--rm", "--net", f"container:{container}", "--cap-add", "NET_ADMIN",
                      NETSHOOT, "sh", "-c", script, timeout=120)


def wait_until(check, timeout: float, every: float = 2) -> float | None:
    start = time.monotonic()
    while time.monotonic() - start < timeout:
        if check():
            return time.monotonic() - start
        time.sleep(every)
    return None


def healthy(container: str) -> bool:
    out = lab.docker("inspect", "-f", "{{.State.Running}} {{if .State.Health}}{{.State.Health.Status}}"
                     "{{else}}none{{end}}", container, check=False)
    running, health = (out.split() + ["", ""])[:2]
    return running == "true" and health in ("healthy", "none")


# ---------------------------------------------------------------- faults
def inject(fault: str, events: list) -> dict:
    """Start the fault; returns what is needed to end it."""
    if fault in ("F1", "F2", "F3"):
        target = {"F1": "roach-2", "F2": "redpanda-2", "F3": "processor-1"}[fault]
        lab.docker("kill", target)
        log(events, "fault_start", fault=fault, action=f"docker kill {target}")
        return {"target": target}
    if fault == "F4":
        roach = [ip(f"roach-{i}") for i in range(3)]
        filters = " ; ".join(f"tc filter add dev eth0 parent 1:0 protocol ip prio 1 u32 "
                             f"match ip dst {a}/32 flowid 1:3" for a in roach)
        script = ("tc qdisc add dev eth0 root handle 1: prio bands 3 "
                  "priomap 1 1 1 1 1 1 1 1 1 1 1 1 1 1 1 1 ; "
                  "tc qdisc add dev eth0 parent 1:3 handle 30: netem delay 500ms loss 5% ; " + filters)
        for p in ("processor-1", "processor-2"):
            netshoot(p, script)
        log(events, "fault_start", fault=fault, action="tc netem 500ms 5% loss processor -> roach-0/1/2")
        return {"targets": ["processor-1", "processor-2"]}
    if fault == "F5":
        others = [ip("roach-0"), ip("roach-1")]
        rules = " ; ".join(f"$IPT -A INPUT -s {a} -j DROP ; $IPT -A OUTPUT -d {a} -j DROP" for a in others)
        script = ("IPT=iptables ; iptables -L >/dev/null 2>&1 || IPT=iptables-legacy ; " + rules)
        try:
            netshoot("roach-2", script)
            method = "iptables DROP roach-2 <-> roach-0, roach-1 (clients can still reach roach-2)"
        except RuntimeError as exc:
            net = lab.docker("inspect", "-f", "{{range $k, $v := .NetworkSettings.Networks}}{{$k}}{{end}}",
                             "roach-2")
            lab.docker("network", "disconnect", net, "roach-2")
            method = f"docker network disconnect (iptables failed: {exc})"
            return_info = {"method": "disconnect", "network": net}
            log(events, "fault_start", fault=fault, action=method)
            return return_info
        log(events, "fault_start", fault=fault, action=method)
        return {"method": "iptables"}
    if fault == "F6":
        log(events, "fault_start", fault=fault, action="docker restart ingest-api-1")
        lab.docker("restart", "ingest-api-1")
        wait_until(lambda: healthy("ingest-api-1"), 90)
        log(events, "api_1_back")
        lab.docker("restart", "ingest-api-2")
        log(events, "restarted ingest-api-2")
        wait_until(lambda: healthy("ingest-api-2"), 90)
        log(events, "api_2_back")
        return {}
    raise ValueError(fault)


def end_fault(fault: str, info: dict, events: list) -> None:
    if fault in ("F1", "F2", "F3"):
        lab.docker("start", info["target"])
    elif fault == "F4":
        for p in info["targets"]:
            netshoot(p, "tc qdisc del dev eth0 root")
    elif fault == "F5":
        if info.get("method") == "disconnect":
            lab.docker("network", "connect", "--alias", "roach-2", info["network"], "roach-2")
        else:
            netshoot("roach-2", "IPT=iptables ; iptables -L >/dev/null 2>&1 || IPT=iptables-legacy ; "
                                "$IPT -F INPUT ; $IPT -F OUTPUT")
    if fault != "F6":
        log(events, "fault_end", fault=fault)


# ---------------------------------------------------------------- detection / recovery
def is_alarm(fault: str, r: dict, base: dict) -> bool:
    v = lambda k, d=0.0: d if r.get(k) is None else r[k]          # noqa: E731
    db_bad = v("db_live_nodes", 3) < 3 or v("db_ranges_underreplicated") > 0 or v("db_ranges_unavailable") > 0
    lag_bad = v("queue_lag") > max(200, 3 * base["lag"])
    return {
        "F1": db_bad, "F5": db_bad or lag_bad,
        "F2": v("brokers_up", 3) < 3 or v("broker_underreplicated") > 0,
        "F3": v("processors_up", 2) < 2,
        "F4": lag_bad or v("batch_p95_s") > max(0.5, 2 * base["p95"]),
        "F6": v("apis_up", 2) < 2 or v("api_errors_per_s") > 0,
    }[fault]


def is_healthy(r: dict, base: dict) -> bool:
    v = lambda k, d=0.0: d if r.get(k) is None else r[k]          # noqa: E731
    return (v("db_live_nodes", 0) >= 3 and v("db_ranges_underreplicated") == 0
            and v("db_ranges_unavailable") == 0 and v("brokers_up", 0) >= 3
            and v("broker_underreplicated") == 0 and v("processors_up", 0) >= 2
            and v("apis_up", 0) >= 2 and v("queue_lag") <= max(200, 3 * base["lag"]))


def analyse(rows: list[dict], fault: str, t_start: float, t_end: float) -> dict:
    """Detection = first sample after the fault where monitoring shows it.
    Recovery = first time after the fault ended that every health signal is normal for 3
    samples in a row (Prometheus scrapes every 5 s, samples every 2 s: resolution about 5 s)."""
    before = [r for r in rows if 60 <= r["t_s"] < t_start]
    base = {"lag": statistics.median([r["queue_lag"] or 0 for r in before]) if before else 0,
            "p95": statistics.median([r["batch_p95_s"] or 0 for r in before]) if before else 0,
            "acked": statistics.median([r["acked_per_s"] or 0 for r in before]) if before else 0}
    # An alarm counts only if it holds for 2 samples in a row (~4 s): on a busy laptop a single
    # scrape can time out and look like a node is down for one sample.
    detect = None
    after_fault = [r for r in rows if r["t_s"] >= t_start]
    for a, b in zip(after_fault, after_fault[1:]):
        if is_alarm(fault, a, base) and is_alarm(fault, b, base):
            detect = a["t_s"] - t_start
            break
    false_alarms = sum(1 for a, b in zip(before, before[1:])
                       if is_alarm(fault, a, base) and is_alarm(fault, b, base))
    after = [r for r in rows if r["t_s"] >= t_end]
    recover, streak = None, 0
    for r in after:
        streak = streak + 1 if is_healthy(r, base) else 0
        if streak == 3:
            recover = r["t_s"] - 4 - t_end
            break
    during = [r for r in rows if t_start <= r["t_s"] < t_end + 30]
    return {
        "baseline": base,
        "alarm_pairs_before_fault": false_alarms,     # should be 0; >0 = noisy baseline
        "detection_s": round(detect, 1) if detect is not None else None,
        "recovery_after_fault_end_s": round(recover, 1) if recover is not None else None,
        "outage_to_recovery_s": round(recover + (t_end - t_start), 1) if recover is not None else None,
        "min_acked_per_s_during": min((r["acked_per_s"] or 0 for r in during), default=None),
        "max_queue_lag_during": max((r["queue_lag"] or 0 for r in during), default=None),
        "max_batch_p95_s_during": max((r["batch_p95_s"] or 0 for r in during), default=None),
    }


# ---------------------------------------------------------------- experiments
def require_prometheus() -> None:
    if not lab.prometheus_ok():
        print("\n*** STOP: Prometheus cannot be reached at " + lab.PROMETHEUS + " ***\n"
              "The health timeline (metrics.csv) would be empty. Fix it first:\n"
              "  docker restart prometheus grafana\n"
              "  curl.exe -s -m 5 http://localhost:9090/-/ready      (must say Ready)\n")
        sys.exit(2)


def require_new_run_id(run_id: str) -> None:
    if os.path.exists(os.path.join(lab.RESULTS, run_id, "sent.log")):
        print(f"\n*** STOP: results/{run_id}/ already holds a run. Use a new --run-id "
              f"(for example {run_id}-2); re-using it would mix two runs' logs. ***\n")
        sys.exit(2)


def run_with_load(args, profile: str, gen_args: list, during=None) -> dict:
    """Common frame: sampler + generator (+ something during the run) + reconcile."""
    require_prometheus()
    require_new_run_id(args.run_id)
    folder = os.path.join(lab.RESULTS, args.run_id)
    sampler = lab.Sampler(folder, t0=T0)
    sampler.start()
    events: list = []
    log(events, "load_start", profile=profile, args=" ".join(gen_args))
    gen = lab.start_generator(profile, args.run_id, *gen_args)
    extra = {}
    try:
        extra = during(events, sampler) if during else {}
    except Exception as exc:                 # never leave the load running into the next run
        log(events, "step_failed", error=str(exc)[:300])
        extra = {"step_error": str(exc)[:300]}
    finally:
        gen.wait()
    log(events, "load_end", exit_code=gen.returncode)
    time.sleep(10)
    sampler.stop()
    rec = lab.reconcile(args.run_id)
    summary_path = os.path.join(folder, "summary.json")
    gen_summary = json.load(open(summary_path)) if os.path.exists(summary_path) else {}
    result = {"experiment": args.cmd, "run_id": args.run_id, "events": events, **extra,
              "generator": gen_summary, "reconcile": {k: rec.get(k) for k in (
                  "pass", "lost", "phantom", "duplicate_record_id_rows", "duplicate_child_vaccine_dose",
                  "acknowledged_distinct")},
              "resources": lab.summarise_resources(folder)}
    lab.write_json(folder, "experiment.json", result)
    print(f"\n== {args.run_id}: acknowledged {gen_summary.get('records_acknowledged')}, "
          f"HTTP {gen_summary.get('http_status')}, latency {gen_summary.get('latency_ms')}, "
          f"reconcile {'PASS' if rec.get('pass') else 'FAIL'} (lost {rec.get('lost')}, "
          f"duplicates {rec.get('duplicate_child_vaccine_dose')})")
    print(f"   evidence in results/{args.run_id}/ (experiment.json, metrics.csv, resources.csv, ...)")
    return result


def e1(args):
    return run_with_load(args, "e1", [])


def e2(args):
    return run_with_load(args, "e2-step", ["--drain-s", "600"])


def e3(args):
    def readers(events, sampler):
        log(events, "readers_start", users=args.users)
        p = subprocess.Popen(["docker", "compose", "run", "--rm", "--entrypoint", "python", "generator",
                              "-m", "app.dashboard_users", "--run-id", args.run_id,
                              "--users", str(args.users), "--minutes", str(args.minutes)])
        p.wait()
        log(events, "readers_end")
        path = os.path.join(lab.RESULTS, args.run_id, "reads_summary.json")
        return {"reads": json.load(open(path)) if os.path.exists(path) else {}}
    return run_with_load(args, "e1", ["--minutes", str(args.minutes)], readers)


def e4(args, before=300.0, after=300.0):
    fault = args.fault.upper()
    window = 0 if fault == "F6" else args.fault_s
    total_min = (before + window + after) / 60
    gen_args = ["--minutes", f"{total_min:.2f}"]
    if fault == "F6":
        gen_args += ["--rate", "1222"]                     # a burst: 2x the national mean

    def fault_job(events, sampler):
        time.sleep(before)
        t_start = time.monotonic() - T0
        try:
            info = inject(fault, events)
        except Exception as exc:
            log(events, "fault_inject_failed", error=str(exc)[:300])
            info = None
        if fault != "F6":
            time.sleep(window)
            if info is not None:
                try:
                    end_fault(fault, info, events)
                except Exception as exc:
                    log(events, "fault_end_failed", error=str(exc)[:300])
        t_end = time.monotonic() - T0
        time.sleep(after)
        return {"fault": fault, "description": FAULTS[fault],
                "timing": analyse(sampler.rows, fault, t_start, t_end)}
    print(f"E4 {fault}: {FAULTS[fault]}\n  {before / 60:.0f} min load, fault, {after / 60:.0f} min recovery")
    res = run_with_load(args, "steady", gen_args, fault_job)
    t = res.get("timing", {})
    print(f"   detection {t.get('detection_s')} s after the fault, recovery "
          f"{t.get('recovery_after_fault_end_s')} s after it ended")
    return res


def session(args):
    return e4(args, before=180.0, after=180.0)


def e5(args):
    comp = args.component

    def rolling(events, sampler):
        time.sleep(120)
        if comp == "db":
            for i in range(3):
                node = f"roach-{i}"
                log(events, "drain", node=node)
                lab.docker("exec", node, "./cockroach", "node", "drain", "--self", "--insecure",
                           "--host=localhost:26257", check=False, timeout=180)
                lab.docker("restart", node)
                log(events, "restarted", node=node)
                waited = wait_until(lambda: (lab.prom("min(liveness_livenodes)") or 0) >= 3 and
                                    (lab.prom("sum(ranges_underreplicated)") or 0) == 0, 300, 5)
                log(events, "healthy_again", node=node, waited_s=waited)
                time.sleep(20)
        elif comp == "broker":
            ids = broker_ids()
            for host, bid in sorted(ids.items()):
                log(events, "maintenance_on", broker=host)
                lab.docker("exec", "redpanda-0", "rpk", "cluster", "maintenance", "enable", str(bid),
                           "--wait", check=False, timeout=240)
                lab.docker("restart", host)
                wait_until(lambda: healthy(host), 180, 3)
                lab.docker("exec", "redpanda-0", "rpk", "cluster", "maintenance", "disable", str(bid),
                           check=False)
                log(events, "restarted", broker=host)
                time.sleep(20)
        else:
            names = {"api": ["ingest-api-1", "ingest-api-2"],
                     "processor": ["processor-1", "processor-2"]}[comp]
            for c in names:
                lab.docker("restart", c)
                log(events, "restarted", container=c)
                wait_until(lambda: healthy(c), 120, 2)
                time.sleep(20)
        log(events, "rolling_restart_done", component=comp)
        return {"component": comp}
    return run_with_load(args, "e1", [], rolling)


def e6(args):
    def conflicts(events, sampler):
        time.sleep(120)
        log(events, "concurrent_edits_start")
        subprocess.run(["docker", "compose", "run", "--rm", "--entrypoint", "python", "generator",
                        "-m", "app.e6_conflicts", "--run-id", args.run_id])
        path = os.path.join(lab.RESULTS, args.run_id, "e6_conflicts.json")
        data = json.load(open(path)) if os.path.exists(path) else {}
        log(events, "concurrent_edits_done", passed=data.get("pass"))
        return {"conflicts": {k: data.get(k) for k in ("records", "ties", "matches_policy", "pass",
                                                        "re_sent_batches", "policy")}}
    res = run_with_load(args, "e6", [], conflicts)
    skipped = lab.prom("sum(processor_retries_skipped_total)")
    print(f"   repeats skipped by the processors so far: {skipped}")
    return res


# ---------------------------------------------------------------- D1 durability
def murmur2(data: bytes) -> int:
    """Kafka's murmur2, as used by the default partitioner (aiokafka / Java client)."""
    length, seed, m, r = len(data), 0x9747B28C, 0x5BD1E995, 24
    h = (seed ^ length) & 0xFFFFFFFF
    for i in range(length // 4):
        k = int.from_bytes(data[i * 4:i * 4 + 4], "little")
        k = (k * m) & 0xFFFFFFFF
        k ^= k >> r
        k = (k * m) & 0xFFFFFFFF
        h = (h * m) & 0xFFFFFFFF
        h ^= k
    rest = length % 4
    tail = data[length - rest:]
    if rest == 3:
        h ^= tail[2] << 16
    if rest >= 2:
        h ^= tail[1] << 8
    if rest >= 1:
        h ^= tail[0]
        h = (h * m) & 0xFFFFFFFF
    h ^= h >> 13
    h = (h * m) & 0xFFFFFFFF
    h ^= h >> 15
    return h


def partition_for(key: str, partitions: int = 6) -> int:
    return (murmur2(key.encode()) & 0x7FFFFFFF) % partitions


def broker_ids() -> dict[str, int]:
    out = lab.docker("exec", "redpanda-0", "rpk", "cluster", "info")
    return {m.group(2): int(m.group(1)) for m in re.finditer(r"^(\d+)\*?\s+(redpanda-\d)\s", out, re.M)}


def partition_leaders() -> dict[int, int]:
    out = lab.docker("exec", "redpanda-0", "rpk", "topic", "describe", "vaccinations", "-p")
    return {int(m.group(1)): int(m.group(2)) for m in re.finditer(r"^(\d+)\s+(\d+)\s", out, re.M)}


def d1(args):
    from send_test_batch import EAT, make_record
    run_id = args.run_id or "d1"
    folder = os.path.join(lab.RESULTS, run_id)
    os.makedirs(folder, exist_ok=True)
    sent = open(os.path.join(folder, "sent.log"), "a")
    ack = open(os.path.join(folder, "ack.log"), "a")
    for f, head in ((sent, "time\trecord_id\tbatch_id\tattempt\tdevice_id\n"),
                    (ack, "time\trecord_id\tbatch_id\tinstance\tlatency_ms\n")):
        if f.tell() == 0:
            f.write(head)
    rows = []
    ids_by_host = {v: k for k, v in broker_ids().items()}
    for n in range(1, args.repeat + 1):
        rec = make_record()
        rid = rec["record_id"]
        batch = {"device_id": "SYN-TAB-D1", "batch_id": str(uuid.uuid4()),
                 "device_clock": datetime.now(EAT).isoformat(), "records": [rec]}
        sent.write(f"{lab.now_iso()}\t{rid}\t{batch['batch_id']}\t1\tSYN-TAB-D1\n"); sent.flush()
        req = urllib.request.Request(f"{args.url}/v1/batches", data=json.dumps(batch).encode(),
                                     headers={"Content-Type": "application/json", "X-Device-Id": "SYN-TAB-D1"})
        t = time.perf_counter()
        with urllib.request.urlopen(req, timeout=20) as resp:
            body = json.loads(resp.read())
        ms = (time.perf_counter() - t) * 1000
        ack.write(f"{lab.now_iso()}\t{rid}\t{batch['batch_id']}\t{body.get('instance')}\t{ms:.0f}\n"); ack.flush()
        # the node that handled it: the Redpanda leader of the record's partition (default),
        # or the ingestion API instance that answered (--target api)
        if args.target == "api":
            victim = body.get("instance")
        else:
            part = partition_for(rid)
            victim = ids_by_host[partition_leaders()[part]]
        lab.docker("kill", victim)                         # SIGKILL right after the acknowledgement
        killed_at = time.monotonic()
        lab.docker("start", victim)
        wait_until(lambda: healthy(victim), 180, 2)
        found_after = wait_until(lambda: bool(lab.sql(
            f"SELECT 1 FROM vaccination_records WHERE record_id = '{rid}'")), 120, 2)
        ok = found_after is not None
        rows.append({"n": n, "record_id": rid, "killed": victim, "ack_ms": round(ms),
                     "present": ok, "seconds_until_stored": round(time.monotonic() - killed_at, 1)})
        print(f"  D1 {n:2d}/{args.repeat}: ack {ms:4.0f} ms, killed {victim:12s} -> "
              f"{'present' if ok else 'MISSING'} ({rows[-1]['seconds_until_stored']} s)", flush=True)
        time.sleep(3)
    sent.close(); ack.close()
    passed = sum(r["present"] for r in rows)
    result = {"test": "D1 durability (Annex C)", "target": args.target, "repeats": len(rows),
              "present": passed, "pass": passed == len(rows), "rows": rows}
    lab.write_json(folder, "d1.json", result)
    md = [f"# D1 durability: {passed}/{len(rows)} records present after killing the node that "
          f"handled them ({'PASS' if result['pass'] else 'FAIL'})", "",
          f"Target: {'Redpanda leader of the record partition' if args.target != 'api' else 'ingestion API instance'}, "
          "killed with `docker kill` (SIGKILL) immediately after the 200, then restarted.", "",
          "| # | killed | ack ms | present | seconds until stored |", "| --- | --- | --- | --- | --- |"]
    md += [f"| {r['n']} | {r['killed']} | {r['ack_ms']} | {r['present']} | {r['seconds_until_stored']} |"
           for r in rows]
    md += ["", "Check query: `SELECT 1 FROM vaccination_records WHERE record_id = '<id>'` on roach-0."]
    with open(os.path.join(folder, "d1.md"), "w") as f:
        f.write("\n".join(md) + "\n")
    print("\n".join(md[:1]))
    return result


# ---------------------------------------------------------------- optimisation
FACILITY_QUERY = ("SELECT vaccine_code, dose_no, count(*) FROM vaccination_records "
                  "WHERE facility_id = 'F0001' AND device_ts > now() - 30 * INTERVAL '1 day' "
                  "GROUP BY 1, 2 ORDER BY 1, 2")


def optimise(args):
    """Save the facility query plan, create idx_facility_time (db/optimise.sql), save it again."""
    folder = os.path.join(lab.RESULTS, "optimise")
    os.makedirs(folder, exist_ok=True)
    out = {}
    for stage in ("before", "after"):
        if stage == "after":
            ddl = open(os.path.join(os.path.dirname(__file__), "..", "db", "optimise.sql")).read()
            ddl = " ".join(l.split("--")[0] for l in ddl.splitlines()).strip()
            t = time.perf_counter()
            lab.sql(ddl, timeout=900)
            out["index_build_s"] = round(time.perf_counter() - t, 1)
            print(f"  index created in {out['index_build_s']} s")
        plan = "\n".join(r[0] for r in lab.sql("EXPLAIN ANALYZE " + FACILITY_QUERY) if r)
        with open(os.path.join(folder, f"explain_{stage}.txt"), "w") as f:
            f.write(plan)
        times = []
        for _ in range(5):
            t = time.perf_counter()
            lab.sql(FACILITY_QUERY)
            times.append((time.perf_counter() - t) * 1000)
        out[stage] = {"full_scan": "FULL SCAN" in plan.upper(),
                      "median_ms_incl_docker_exec": round(statistics.median(times))}
        print(f"  {stage}: full scan = {out[stage]['full_scan']}, "
              f"median {out[stage]['median_ms_incl_docker_exec']} ms (includes ~docker exec overhead)")
    lab.write_json(folder, "optimise.json", out)
    print("  plans saved in results/optimise/. Now re-run E3 (--run-id e3-after) and compare "
          "facility p95 in reads_summary.json")
    return out


# ---------------------------------------------------------------- main
T0 = time.monotonic()


def main():
    global T0
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)
    for name in ("e1", "e2", "e6"):
        sub.add_parser(name).add_argument("--run-id", required=True)
    p = sub.add_parser("e3")
    p.add_argument("--run-id", required=True)
    p.add_argument("--users", type=int, default=200)
    p.add_argument("--minutes", type=float, default=10)
    for name in ("e4", "session"):
        p = sub.add_parser(name)
        p.add_argument("fault", choices=list(FAULTS) + [f.lower() for f in FAULTS])
        p.add_argument("--run-id")
        p.add_argument("--fault-s", type=float, default=120)
    p = sub.add_parser("e5")
    p.add_argument("component", choices=["db", "api", "broker", "processor"])
    p.add_argument("--run-id", required=True)
    sub.add_parser("optimise")
    p = sub.add_parser("d1")
    p.add_argument("--repeat", type=int, default=20)
    p.add_argument("--target", choices=["broker", "api"], default="broker")
    p.add_argument("--run-id")
    p.add_argument("--url", default="http://localhost:8080")
    args = ap.parse_args()
    if args.cmd in ("e4", "session") and not args.run_id:
        args.run_id = f"{args.cmd}-{args.fault.lower()}-{datetime.now():%H%M}"
    T0 = time.monotonic()
    {"e1": e1, "e2": e2, "e3": e3, "e4": e4, "session": session, "e5": e5, "e6": e6,
     "d1": d1, "optimise": optimise}[args.cmd](args)


if __name__ == "__main__":
    main()
