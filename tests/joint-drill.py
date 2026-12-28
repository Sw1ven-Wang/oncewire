"""Run one observed drill, or the three controls followed by three joint trials."""
import os
from pathlib import Path
import select
import signal
import subprocess as sp
import sys
import tempfile
import time

sys.path.insert(0, "deploy/k8s")
import fault
import lab
import roll


def pause():
    # Discard neither the consumer nor its local state. Guard the old process
    # even on CONT, including the EOF path when the browser driver exits.
    pod = fault.pods()["notify"]
    container = pod["spec"]["containers"][0]
    if not fault.ready(pod) or "livenessProbe" in container or "readinessProbe" not in container:
        raise SystemExit("unsafe worker probes")
    identity = fault.guard(pod)

    def send(action):
        script = r"""
        set -eu
        p=/proc/$1
        grep -Fq "$2" "$p/cgroup"
        grep -Fq "pod$3.slice" "$p/cgroup"
        test "$4" = notify
        test "$(tr '\000' ' ' < "$p/cmdline")" = "./tinode --config=/etc/tinode/local.conf "
        case "$5" in STOP|CONT) kill -"$5" "$1";; *) exit 2;; esac
        date +%s%3N
        if test "$5" = STOP; then
          grep -q '^State:.*T ' "$p/status"
        fi
        """
        return int(lab.run("docker", "exec", lab.NODE, "sh", "-ec", script, "--", *identity, action))

    try:
        fault.emit(event="paused", at=send("STOP"))
        if not select.select([sys.stdin], [], [], 90)[0] or sys.stdin.readline().strip() != "resume":
            raise SystemExit("worker hold interrupted")
        held = fault.pods()["notify"]
        stopped = not fault.ready(held) and fault.guard(held) == identity
    finally:
        resumed = send("CONT")
    fault.emit(event="resumed", at=resumed, sameUnreadyWorker=stopped)


def client(scenario):
    # observe.py sends TERM on a resource limit. Unwind subprocess.run so
    # the driver stops and its closed pipe releases the guarded consumer.
    def abort(*_):
        raise SystemExit("observer stopped the drill")
    signal.signal(signal.SIGTERM, abort)
    with tempfile.TemporaryDirectory(dir=lab.STATE) as tmp:
        probe = Path(tmp) / "offsets"
        sp.run(["go", "-C", "chat", "build", "-p", "2", "-o", probe, "../tests/joint-kafka.go"], check=True)
        cmd = [lab.KUBE, "--cache-dir", lab.STATE/"cache", "--context", "kind-"+lab.NAME,
               "-n", lab.NS, "port-forward", "--address=127.0.0.1", "pod/kafka", "6557:9092"]
        forward = sp.Popen(cmd, stdout=sp.PIPE, text=True)
        try:
            if not select.select([forward.stdout], [], [], 10)[0] or "Forwarding from" not in forward.stdout.readline():
                raise SystemExit("Kafka forward failed")
            env = dict(os.environ, KAFKA_PROBE=str(probe))
            sp.run(["node", "tests/joint-drill.mjs", scenario], check=True, env=env, timeout=140)
            sp.run(["node", "tests/joint-audit.mjs", env["EVIDENCE"]], check=True)
        finally:
            forward.terminate()
            forward.wait()


def run(scenario):
    if scenario not in ("quota", "pause", "replace", "joint", "all"):
        raise SystemExit("use quota, pause, replace, joint or all")
    if (lab.STATE/"profile").read_text().split() != ["all", "im-"+roll.NEXT+"-fault"]:
        raise SystemExit("deploy/k8s/lab.sh deploy all required")
    if not Path("tests/node_modules/playwright").is_dir():
        sp.run(["npm", "ci", "--prefix", "tests", "--no-audit", "--no-fund"], check=True)
    go = lab.TOOLS/"go1.26.10/bin"
    os.environ["PATH"] = str(go) + os.pathsep + os.environ["PATH"]
    directory = Path(os.getenv("EVIDENCE_DIR", lab.STATE/("joint-"+str(time.time_ns()))))
    directory.mkdir(parents=True, exist_ok=True)
    scenarios = ["quota","pause","replace","joint","joint","joint"] if scenario == "all" else [scenario]
    for i, case in enumerate(scenarios, 1):
        lab.room()
        path = directory/f"{i}-{case}.jsonl"
        if path.exists() or path.with_suffix(".memory.jsonl").exists():
            raise SystemExit("choose an unused evidence directory")
        print(path, flush=True)
        os.environ["EVIDENCE"] = str(path)
        sp.run([sys.executable, "-B", lab.HERE/"observe.py", sys.executable, "-B", __file__, "--client", case],
               check=True)


if __name__ == "__main__":
    lab.verify()
    if sys.argv[1:] == ["--pause"]:
        pause()
    elif sys.argv[1:2] == ["--client"]:
        client(sys.argv[2])
    else:
        run(sys.argv[1] if len(sys.argv)>1 else "joint")
