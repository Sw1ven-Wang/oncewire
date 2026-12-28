"""Record peaks from one-second samples without retaining request or pod metadata."""
import json
import os
from pathlib import Path
import subprocess as sp
import sys
import time

from lab import NODE, STATE, run, room, verify

def peak(data, key, value):
    data[key] = max(data.get(key, 0), value)


def sample(s, root, client):
    mem = room()
    s["availableMinMiB"] = min(s.get("availableMinMiB", mem), mem)
    stat = dict(l.split() for l in (root/"memory.stat").read_text().splitlines())
    peak(s, "worksetMiB", round((int((root/"memory.current").read_text())-int(stat["inactive_file"]))/2**20, 2))
    s["cgroupPeakMiB"] = round(int((root/"memory.peak").read_text())/2**20, 2)
    s["oomKills"] = int(dict(l.split() for l in (root/"memory.events").read_text().splitlines())["oom_kill"])
    cri = json.loads(run("docker","exec",NODE,"crictl","stats","-o","json"))
    for row in cri["stats"]:
        labels = row["attributes"]["labels"]
        name = labels.get("io.kubernetes.pod.name")
        value = row.get("memory", {}).get("workingSetBytes", {}).get("value")
        if value is not None:
            peak(s["podMiB"], name, round(int(value)/2**20,2))
        peak(s["restarts"], name, row["attributes"]["metadata"].get("attempt",0))
    for line in run("docker","top",NODE,"-eo","pid,comm,rss").splitlines()[1:]:
        name, rss = line.split(maxsplit=1)[1].rsplit(maxsplit=1)
        peak(s["processKiB"], name, int(rss))
    # RSS includes shared pages. Sum of clients is deliberately conservative.
    total = 0
    # Chromium creates a separate session. Follow parent PIDs across it.
    rows = [line.split(maxsplit=2) for line in run("ps","-e","-o","pid=,ppid=,comm=,rss=").splitlines()]
    family = {str(client)}
    while True:
        old = len(family)
        family.update(pid for pid, parent, _ in rows if parent in family)
        if len(family) == old:
            break
    for pid, _, rest in rows:
        if pid in family:
            cmd, rss = rest.rsplit(maxsplit=1)
            total += int(rss)
            peak(s["clientKiB"],cmd,int(rss))
    peak(s,"clientTotalKiB",total)
    s["samples"] += 1


def main(args):
    verify()
    pid = run("docker","inspect","-f","{{.State.Pid}}",NODE)
    path = Path("/proc",pid,"cgroup").read_text().strip().split("::")[-1]
    root = (Path("/sys/fs/cgroup") / path.lstrip("/")).parent
    if root.name != "docker-" + (STATE/"node").read_text() + ".scope":
        raise SystemExit("wrong node cgroup")
    out = Path(os.environ.get("EVIDENCE", STATE/"recovery.jsonl")).with_suffix(".memory.jsonl")
    stats = dict(start=int(time.time()*1000), podMiB={}, restarts={}, processKiB={}, clientKiB={}, samples=0)
    proc = sp.Popen(args, start_new_session=True)
    try:
        while proc.poll() is None:
            t = time.monotonic()
            sample(stats,root,proc.pid)
            try:
                proc.wait(timeout=max(.01, 1-time.monotonic()+t))
            except sp.TimeoutExpired:
                pass
    finally:
        if proc.poll() is None:
            # Only stop the client, so an active DB fault still runs its cleanup.
            proc.terminate()
            proc.wait()
        stats.update(end=int(time.time()*1000),code=proc.returncode)
        with out.open("a") as f:
            print(json.dumps(stats, separators=(",", ":")),file=f)
    raise SystemExit(proc.returncode)


if __name__ == "__main__":
    main(sys.argv[1:])
