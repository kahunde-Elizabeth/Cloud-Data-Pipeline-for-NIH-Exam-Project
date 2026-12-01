"""Separate two runs that were saved under the same run id, then reconcile each one.

sent.log and ack.log are appended to, so running the same --run-id twice (for example the
E5/E6 chain at night and again in the morning) mixes both runs. The reconcile window then
spans both runs and everything written in between counts as "phantom". This script splits the
logs at the largest time gap (> 30 min): the earlier run goes to <run_id>-earlier/, the later
run stays in <run_id>/ (whose summary.json and metrics.csv already belong to the later run).
The original files are kept as sent.log.both / ack.log.both.

    python scripts/split_runs.py e5-db e5-broker e6
"""
import os
import shutil
import sys
from datetime import datetime

sys.path.insert(0, os.path.dirname(__file__))
import lab  # noqa: E402


def stamp(line: str):
    try:
        return datetime.fromisoformat(line.split("\t", 1)[0])
    except ValueError:
        return None                                  # header line


def split(run_id: str) -> None:
    folder = os.path.join(lab.RESULTS, run_id)
    sent_path, ack_path = os.path.join(folder, "sent.log"), os.path.join(folder, "ack.log")
    if os.path.exists(sent_path + ".both"):
        print(f"{run_id}: already split")
        return
    lines = open(sent_path).read().splitlines(keepends=True)
    times = sorted(t for t in (stamp(l) for l in lines) if t)
    gaps = [(b - a, b) for a, b in zip(times, times[1:])]
    gap, cutoff = max(gaps) if gaps else (None, None)
    if not gap or gap.total_seconds() < 1800:
        print(f"{run_id}: only one run found, nothing to split")
        return
    earlier = os.path.join(lab.RESULTS, run_id + "-earlier")
    os.makedirs(earlier, exist_ok=True)
    for path in (sent_path, ack_path):
        shutil.copyfile(path, path + ".both")
        old, new = [], []
        for line in open(path).read().splitlines(keepends=True):
            t = stamp(line)
            if t is None:
                old.append(line); new.append(line)
            else:
                (old if t < cutoff else new).append(line)
        with open(os.path.join(earlier, os.path.basename(path)), "w") as f:
            f.writelines(old)
        with open(path, "w") as f:
            f.writelines(new)
    print(f"{run_id}: split at {cutoff.isoformat()} (gap {gap}); earlier run -> {run_id}-earlier/")
    for rid in (run_id + "-earlier", run_id):
        res = lab.reconcile(rid)
        print(f"   {rid}: reconcile {'PASS' if res.get('pass') else 'FAIL'} "
              f"(lost {res.get('lost')}, phantom {res.get('phantom')}, "
              f"duplicates {res.get('duplicate_child_vaccine_dose')})")


if __name__ == "__main__":
    for rid in sys.argv[1:]:
        split(rid)
