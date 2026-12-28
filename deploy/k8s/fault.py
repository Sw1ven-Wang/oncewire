"""Inject a fault only into a verified container in this checkout's kind node."""
import datetime
import json
import re
import select
import subprocess as sp
import sys
import threading
import time

from lab import NODE, NS, STATE, kube, run, verify


def emit(**obj):
    print(json.dumps(obj, separators=(",", ":")), flush=True)


def pods():
    return {p["metadata"]["name"]: p for p in json.loads(kube("get", "pods", "-o", "json"))["items"]}


def state(p):
    return (p.get("status", {}).get("containerStatuses") or [{}])[0]


def ready(p):
    return bool(state(p).get("ready")) and not p.get("metadata", {}).get("deletionTimestamp")


def guard(p):
    name, uid = p["metadata"]["name"], p["metadata"]["uid"]
    cid = state(p)["containerID"].removeprefix("containerd://")
    info = json.loads(run("docker", "exec", NODE, "crictl", "inspect", cid))
    labels = info["status"]["labels"]
    if (labels["io.kubernetes.pod.uid"] != uid or labels["io.kubernetes.pod.namespace"] != NS
            or labels["io.kubernetes.pod.name"] != name or not re.fullmatch("[a-f0-9]{64}", cid)):
        raise SystemExit("wrong container")
    pid = info["info"]["pid"]
    if not isinstance(pid, int) or pid < 2:
        raise SystemExit("bad PID")
    return [str(pid), cid, uid.replace("-", "_"), name]


def inject(identity, action):
    # Revalidate the live cgroup and command line in the node's PID namespace.
    script = r"""
    set -eu
    p="/proc/$1"
    grep -Fq "$2" "$p/cgroup"
    grep -Fq "pod$3.slice" "$p/cgroup"
    args=$(tr '\000' ' ' < "$p/cmdline")
    case "$4:$5" in
      db-0:STOP|db-0:CONT)
        case "$args" in "mysqld --innodb-buffer-pool-size=128M "*) ;; *) exit 3;; esac
        kill -"$5" "$1";;
      tinode-[012]-0:*)
        slot=${4%-0}
        test "$args" = "./tinode --config=/etc/tinode/$slot.conf --static_data=/opt/tinode/static --cluster_self=$slot "
        case "$5" in
          KILL|TERM) date +%s%3N; kill -"$5" "$1";;
          -I|-D)
            test "$(readlink "$p/ns/net")" != "$(readlink /proc/1/ns/net)"
            nsenter --target "$1" --net iptables "$5" OUTPUT -p tcp --dport 3306 -j REJECT;;
          *) exit 2;;
        esac;;
      *) exit 2;;
    esac
    """
    return run("docker", "exec", NODE, "sh", "-ec", script, "--", *identity, action)


def epoch(iso):
    return round(datetime.datetime.fromisoformat(iso.replace("Z", "+00:00")).timestamp() * 1000)


def logs(name, old, identity):
    # Keep the opened CRI file across removal of the old Pod. --pid stops
    # tail in the node as soon as the original process exits.
    path = f"/var/log/pods/{NS}_{name}_{old['metadata']['uid']}/tinode/{state(old)['restartCount']}.log"
    return sp.Popen(["docker", "exec", NODE, "tail", "-n0", "-f", "-s.02",
                     "--pid=" + identity[0], path], text=True, stdout=sp.PIPE)


def follow(proc, seen):
    for line in proc.stdout:
        for event in ("Signal received", "drain: access", "drain: master", "Cluster shut down",
                      "drain: HTTP deadline", "drain: websocket deadline", "drain: proxy reply deadline",
                      "drain: master RPC deadline", "drain: master shutdown deadline"):
            if event in line:
                seen.add(event)
                emit(event=event, at=epoch(line.split()[0]))
    emit(event="processGone", at=round(time.time()*1000))


def check_exit(identity):
    # Read the old CRI record before requesting removal of a killed Pod.
    for _ in range(12):
        status = json.loads(run("docker", "exec", NODE, "crictl", "inspect", identity[1]))["status"]
        if status["state"] == "CONTAINER_EXITED":
            if status["exitCode"] != 137 or status["reason"] == "OOMKilled":
                raise SystemExit("unexpected exit")
            emit(event="exit137", at=epoch(status["finishedAt"]))
            return 137
        time.sleep(.01)
    raise SystemExit("no SIGKILL evidence")


def trace(start):
    # Parse just the structured markers. Keep all other log content in the Pod.
    for i in range(3):
        lines = kube("logs", f"tinode-{i}-0", "--timestamps", "--since=110s").splitlines()
        for line in lines:
            at = epoch(line.split()[0])
            if at < start:
                continue
            match = re.search(r"recovery: (lost tinode-|ring |saved |writable )(\w+)$", line)
            if match:
                key, val = match.groups()
                if key == "writable ":
                    emit(event="writable" if val == "true" else "blocked", node=i, at=at)
                elif key == "lost tinode-":
                    emit(event="lost", node=i, at=at, peer=int(val))
                elif key == "ring ":
                    emit(event="ring", node=i, at=at, members=int(val))
                else:
                    emit(event="saved", node=i, at=at, seq=int(val))
            elif "is listening on [:12000]" in line:
                emit(event="listening", node=i, at=at)
            elif "cluster: connected to tinode-" in line:
                emit(event="connected", node=i, at=at, peer=int(line.split("connected to tinode-")[1][0]))


def main(mode, target):
    verify()
    paired = re.fullmatch(r"(absent|same|new)(term|kill)", mode)
    if (not paired and mode not in ("delete", "kill", "db", "cut")) or target not in ("0", "1", "2"):
        raise SystemExit("unknown fault")
    absent = mode.startswith("absent")
    same = mode.startswith("same") or mode == "kill"
    crash = mode.endswith("kill")
    replace = absent or mode.startswith("new") or mode == "delete"
    name = "db-0" if mode == "db" else "tinode-" + target + "-0"
    before = pods()
    if not all(ready(before[n]) for n in ("db-0", "tinode-0-0", "tinode-1-0", "tinode-2-0")):
        raise SystemExit("cluster not ready")
    old = before[name]
    identity = guard(old)
    if (same or crash) and state(old)["restartCount"]:
        raise SystemExit("recreate the Pod before repeating a crash")
    seen = set()
    stream = logs(name, old, identity) if same or replace else None
    if stream:
        monitor = threading.Thread(target=follow, args=(stream,seen), daemon=True)
        monitor.start()
        time.sleep(.2)
        if stream.poll() is not None:
            raise SystemExit("failed to follow the old container")
    initial = old["status"]["podIP"]
    restore = exitcode = None
    cordoned = False
    try:
        if absent:
            if kube("get","node",NODE,"-o","jsonpath={.spec.unschedulable}") == "true":
                raise SystemExit("node already cordoned")
            kube("cordon", NODE)
            cordoned = True
        zero = time.monotonic()
        start = round(time.time()*1000)
        emit(event="start", at=start, mode=mode, target=name, oldIP=initial)
        if crash:
            emit(event="killed", at=int(inject(identity, "KILL")))
            exitcode = check_exit(identity)
        if replace:
            kube("delete", "pod", name, "--wait=false")
        elif mode == "sameterm":
            inject(identity,"TERM")
        elif mode in ("db", "cut"):
            inject(identity, "STOP" if mode == "db" else "-I")
            restore = time.monotonic() + (30 if mode == "db" else 10)
        emit(event="sent", at=round(time.time()*1000))
        stable = None
        peers = {}
        while time.monotonic() - zero < 110:
            if restore and time.monotonic() >= restore:
                inject(identity, "CONT" if mode == "db" else "-D")
                restore = None
                emit(event="restore", at=round(time.time()*1000))
            current = pods()
            p = current.get(name, {})
            s = state(p)
            ip = p.get("status", {}).get("podIP")
            changed = p.get("metadata", {}).get("uid", old["metadata"]["uid"]) != old["metadata"]["uid"]
            mask = "".join("1" if ready(current.get("tinode-" + str(i) + "-0", {})) else "0" for i in range(3))
            emit(event="sample", at=round(time.time()*1000), ready=mask, ip=ip, restarts=s.get("restartCount"))
            if cordoned and changed and select.select([sys.stdin], [], [], 0)[0]:
                if sys.stdin.readline().strip() != "recovered" or ip or p["spec"].get("nodeName"):
                    raise SystemExit("replacement was not held pending")
                emit(event="uncordon", at=round(time.time()*1000))
                kube("uncordon", NODE)
                cordoned = False
            if (same or replace) and (changed or s.get("restartCount")==1) and ip and len(peers) < 2:
                for i in range(3):
                    peer = "tinode-" + str(i) + "-0"
                    if peer == name or peer in peers:
                        continue
                    lines = kube("logs", peer, "--timestamps", "--since=110s").splitlines()
                    matches = [epoch(x.split()[0]) for x in lines if "cluster: connected to " + name[:-2] + " " in x]
                    if matches and matches[-1] > start:
                        peers[peer] = min(x for x in matches if x > start) - start
            hit = (changed if replace else not changed and s.get("restartCount") == 1
                   if same else restore is None)
            if hit and ready(p) and mask == "111":
                stable = stable or time.monotonic()
                if time.monotonic()-stable >= (1 if not (same or replace) or len(peers) == 2 else 6):
                    if same:
                        term = s.get("lastState", {}).get("terminated", {})
                        exitcode = term.get("exitCode")
                        if (exitcode != (137 if crash else 0) or term.get("reason") == "OOMKilled"
                                or ip != initial or s.get("containerID") == state(old)["containerID"]):
                            raise SystemExit("unexpected restart")
                    if stream:
                        monitor.join(timeout=1)
                        if stream.poll() != 0:
                            raise SystemExit("old log monitor failed")
                    if paired or (STATE / "profile").read_text().startswith("trace "):
                        trace(start)
                    emit(event="done", at=round(time.time()*1000), newIP=ip, uidChanged=changed,
                         exit=exitcode, peerConnectMs=peers, signalSeen="Signal received" in seen,
                         drainSeen="drain: access" in seen)
                    return
            else:
                stable = None
            time.sleep(max(0, min(.65, restore-time.monotonic() if restore else .65)))
        raise SystemExit("recovery timed out")
    finally:
        if cordoned:
            kube("uncordon", NODE)
        if restore:
            inject(identity, "CONT" if mode == "db" else "-D")
        if stream:
            stream.terminate()
            stream.wait()


if __name__ == "__main__":
    main(*sys.argv[1:])
