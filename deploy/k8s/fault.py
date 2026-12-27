"""Inject a fault only into a verified container in this checkout's kind node."""
import datetime
import json
import re
import subprocess as sp
import sys
import threading
import time

from lab import NODE, NS, kube, run, verify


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
      tinode-[012]:*)
        test "$args" = "./tinode --config=/etc/tinode/$4.conf --static_data=/opt/tinode/static --cluster_self=$4 "
        case "$5" in
          KILL) kill -KILL "$1";;
          -I|-D)
            test "$(readlink "$p/ns/net")" != "$(readlink /proc/1/ns/net)"
            nsenter --target "$1" --net iptables "$5" OUTPUT -p tcp --dport 3306 -j REJECT;;
          *) exit 2;;
        esac;;
      *) exit 2;;
    esac
    """
    run("docker", "exec", NODE, "sh", "-ec", script, "--", *identity, action)


def epoch(iso):
    return round(datetime.datetime.fromisoformat(iso.replace("Z", "+00:00")).timestamp() * 1000)


def logs(name, old, identity):
    # Keep the opened CRI file across removal of the old Pod. --pid stops
    # tail in the node as soon as the original process exits.
    path = f"/var/log/pods/{NS}_{name}_{old['metadata']['uid']}/tinode/{state(old)['restartCount']}.log"
    return sp.Popen(["docker", "exec", NODE, "tail", "-n0", "-f", "-s.02",
                     "--pid=" + identity[0], path], text=True, stdout=sp.PIPE)


def follow(proc):
    for line in proc.stdout:
        for event in ("Signal received", "drain: access", "drain: master", "Cluster shut down",
                      "drain: HTTP deadline", "drain: websocket deadline", "drain: proxy reply deadline",
                      "drain: master RPC deadline", "drain: master shutdown deadline"):
            if event in line:
                emit(event=event, at=epoch(line.split()[0]))
    emit(event="processGone", at=round(time.time()*1000))


def main(mode, target):
    verify()
    if mode not in ("delete", "kill", "db", "cut") or target not in ("0", "1", "2"):
        raise SystemExit("unknown fault")
    name = "db-0" if mode == "db" else "tinode-" + target
    before = pods()
    if not all(ready(before[n]) for n in ("db-0", "tinode-0", "tinode-1", "tinode-2")):
        raise SystemExit("cluster not ready")
    old = before[name]
    identity = guard(old)
    if mode == "kill" and state(old)["restartCount"]:
        raise SystemExit("recreate the Pod before repeating a crash")
    stream = logs(name, old, identity) if mode == "delete" else None
    if stream:
        threading.Thread(target=follow, args=(stream,), daemon=True).start()
        time.sleep(.18)
    initial = old["status"]["podIP"]
    zero = time.monotonic()
    start = round(time.time()*1000)
    emit(event="start", at=start, mode=mode, target=name, oldIP=initial)
    restore = None
    try:
        if mode == "delete":
            kube("delete", "pod", name, "--wait=false")
        elif mode == "kill":
            inject(identity, "KILL")
        else:
            inject(identity, "STOP" if mode == "db" else "-I")
            restore = time.monotonic() + (30 if mode == "db" else 10)
        emit(event="sent", at=round(time.time()*1000))
        stable = None
        peers = {}
        while time.monotonic() - zero < 90:
            if restore and time.monotonic() >= restore:
                inject(identity, "CONT" if mode == "db" else "-D")
                restore = None
                emit(event="restore", at=round(time.time()*1000))
            current = pods()
            p = current.get(name, {})
            s = state(p)
            ip = p.get("status", {}).get("podIP")
            changed = p.get("metadata", {}).get("uid", old["metadata"]["uid"]) != old["metadata"]["uid"]
            mask = "".join("1" if ready(current.get("tinode-" + str(i), {})) else "0" for i in range(3))
            emit(event="sample", at=round(time.time()*1000), ready=mask, ip=ip, restarts=s.get("restartCount"))
            if mode == "delete" and changed and ip and len(peers) < 2:
                for i in range(3):
                    peer = "tinode-" + str(i)
                    if peer == name or peer in peers:
                        continue
                    lines = kube("logs", peer, "--timestamps", "--since=100s").splitlines()
                    matches = [epoch(x.split()[0]) for x in lines if "cluster: connected to " + name + " " in x]
                    if matches and matches[-1] > start:
                        peers[peer] = matches[-1] - start
            hit = (changed if mode == "delete" else not changed and s.get("restartCount") == 1
                   if mode == "kill" else restore is None)
            if hit and ready(p) and mask == "111":
                stable = stable or time.monotonic()
                if time.monotonic()-stable >= (1 if mode != "delete" or len(peers) == 2 else 6):
                    term = s.get("lastState", {}).get("terminated", {})
                    if mode == "kill" and (term.get("exitCode") != 137 or term.get("reason") == "OOMKilled"
                                          or s.get("containerID") == state(old)["containerID"]):
                        raise SystemExit("unexpected termination")
                    emit(event="done", at=round(time.time()*1000), newIP=ip, uidChanged=changed,
                         exit=term.get("exitCode"), peerConnectMs=peers)
                    return
            else:
                stable = None
            time.sleep(max(0, min(.65, restore-time.monotonic() if restore else .65)))
        raise SystemExit("recovery timed out")
    finally:
        if restore:
            inject(identity, "CONT" if mode == "db" else "-D")
        if stream:
            stream.terminate()
            stream.wait()


if __name__ == "__main__":
    main(*sys.argv[1:])
