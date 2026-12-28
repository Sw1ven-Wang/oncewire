"""Local, disposable, single-node lab. Never use the operator's kubectl context."""
import hashlib
import json
import os
from pathlib import Path
import secrets
import shutil
import subprocess as sp
import sys
import time

HERE = Path("deploy/k8s")
STATE = Path(".run/k8s").resolve()
CFG = STATE / "kubeconfig"
NAME = "im-dev-recovery"
NODE = NAME + "-control-plane"
NS = "im-dev"
BRIDGE = "054cbb9"
LEGACY = "aa95478"
SLOTS = tuple(f"tinode-{n}" for n in range(3))
STATE.mkdir(parents=True, mode=0o700, exist_ok=True)
os.umask(0o077)
os.environ.update(KUBECONFIG=str(CFG), KIND_EXPERIMENTAL_PROVIDER="docker",
                  KIND_EXPERIMENTAL_DOCKER_NETWORK=NAME)
TOOLS = Path.home() / ".local/toolchains"
KIND = TOOLS / "kind-v0.33.0/kind"
KUBE = TOOLS / "kubectl-v1.37.0/kubectl"
IMAGES = STATE / "images"
OWNER = STATE / "node"


def run(*cmd, data=None, **kw):
    return sp.check_output(cmd, input=data, text=True, **kw).strip()


def tool(path, url, digest):
    if not path.exists():
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_suffix(".part")
        run("curl", "-fsSL", "--retry", "2", "-o", tmp, url)
        if hashlib.sha256(tmp.read_bytes()).hexdigest() != digest:
            raise SystemExit("download checksum mismatch")
        tmp.chmod(0o755)
        tmp.replace(path)
    if hashlib.sha256(path.read_bytes()).hexdigest() != digest:
        raise SystemExit(f"unexpected {path.name} checksum")


def install():
    tool(KIND, "https://github.com/kubernetes-sigs/kind/releases/download/v0.33.0/kind-linux-amd64",
         "aee6151561422756b764a4ae28e7f44cda5af5a9eead3cc9985112b1de8d8e0d")
    tool(KUBE, "https://dl.k8s.io/release/v1.37.0/bin/linux/amd64/kubectl",
         "6129359f4e1f3848a5572ccb0b26cf28b8ca08cef38c95a765b2f64a2c961a2f")


def kube(*args, **kw):
    return run(KUBE, "--cache-dir", STATE / "cache", "--context", "kind-" + NAME,
               "-n", NS, *args, env={**os.environ, "HOME": str(STATE)}, **kw)


def verify():
    if not OWNER.exists() or OWNER.read_text() != run("docker", "inspect", "-f", "{{.Id}}", NODE):
        raise SystemExit("lab node does not belong to this checkout")


def room():
    mem = int(next(s for s in Path("/proc/meminfo").read_text().splitlines()
                   if s.startswith("MemAvailable:")).split()[1]) // 1024
    if mem < 1639 or shutil.disk_usage(".").free < 11 * 2**30:
        raise SystemExit("insufficient available memory or disk space")
    return mem


def remember(image):
    with IMAGES.open("a") as f:
        print(image, run("docker", "image", "inspect", image, "-f", "{{.Id}}"), file=f)


def present(image):
    return sp.call(["docker", "image", "inspect", image], stdout=sp.DEVNULL, stderr=sp.DEVNULL) == 0


def pull(image):
    if not present(image):
        run("docker", "pull", image)
        remember(image)


def create():
    install()
    if OWNER.exists():
        verify()
        return
    if room() < 3000:
        raise SystemExit("need 3000 MiB before starting kind")
    if run("docker", "network", "ls", "--filter", f"name=^{NAME}$", "-q") or CFG.exists():
        raise SystemExit("lab network or kubeconfig already exists")
    image = next(s.split()[1] for s in (HERE / "kind.yaml").read_text().splitlines()
                 if s.strip().startswith("image:"))
    pull(image)
    run(KIND, "create", "cluster", "--name", NAME, "--kubeconfig", CFG,
        "--config", HERE / "kind.yaml", "--wait", "110s")
    OWNER.write_text(run("docker", "inspect", "-f", "{{.Id}}", NODE))
    CFG.chmod(0o600)
    kube("create", "namespace", NS)


def clean():
    if OWNER.exists():
        verify()
        run(KIND, "delete", "cluster", "--name", NAME, "--kubeconfig", CFG)
        OWNER.unlink()
        CFG.unlink(missing_ok=True)
        (STATE / "profile").unlink(missing_ok=True)
        if run("docker", "network", "ls", "--filter", f"name=^{NAME}$", "-q"):
            run("docker", "network", "rm", NAME)
    if IMAGES.exists():
        for line in reversed(IMAGES.read_text().splitlines()):
            tag, digest = line.split()
            if present(tag) and run("docker", "image", "inspect", tag, "-f", "{{.Id}}") == digest:
                run("docker", "image", "rm", tag)
        IMAGES.unlink()


def pipe(producer, consumer):
    with sp.Popen(producer, stdout=sp.PIPE) as proc:
        sp.run(consumer, stdin=proc.stdout, stdout=sp.DEVNULL, check=True)
        if proc.wait() != 0:
            raise SystemExit("image pipeline failed")


def release(mode):
    if mode in ("bridge", "bridge-all"):
        return BRIDGE
    if mode == "legacy":
        return LEGACY
    if mode == "base":
        return "05d8853"
    return run("git", "log", "-1", "--format=%h", "--", "chat", "webapp",
               "deploy/Dockerfile", ".dockerignore", ":(exclude,glob)chat/**/*_test.go")


def build(mode):
    rev = release(mode)
    fixture = mode in ("all", "bridge-all")
    flags = "mysql faultinject" if fixture else "mysql incompatible" if mode == "incompatible" else "mysql"
    stamp = "im-" + rev + ("-fault" if fixture else "-bad" if mode == "incompatible" else "")
    image = "im-dev:recovery-" + stamp[3:]
    if not present(image):
        pipe(["git", "archive", rev, "chat", "webapp", "deploy/Dockerfile", ".dockerignore"],
             ["docker", "build", "-f", "deploy/Dockerfile", "--build-arg", "BUILD_ID=" + stamp,
              "--build-arg", "GO_TAGS=" + flags, "-t", image, "-"])
        remember(image)
    return image, stamp


def load(image):
    pull(image)
    full = "docker.io/" + ("" if "/" in image else "library/") + image
    ctr = ["docker", "exec", "-i", NODE, "ctr", "-n", "k8s.io", "images"]
    if full not in run(*ctr, "ls", "-q").splitlines():
        pipe(["docker", "image", "save", "--platform=linux/amd64", image],
             ctr + ["import", "--platform=linux/amd64", "--digests", "-"])


def address(slot, peer):
    return ("" if peer == slot else peer + "-0.rpc.im-dev.svc.cluster.local") + ":12000"


def settings():
    old = kube("get", "secret", "settings", "--ignore-not-found", "-o", "json")
    if old:
        # Retain the original credentials and logical node names across the
        # one-time, offline change from the former three-replica StatefulSet.
        import base64
        secret = json.loads(old)
        for slot in SLOTS:
            key = slot + ".conf"
            cfg = json.loads(base64.b64decode(secret["data"][key]))
            for peer in cfg["cluster_config"]["nodes"]:
                peer["addr"] = address(slot, peer["name"])
            secret["data"][key] = base64.b64encode(json.dumps(cfg).encode()).decode()
        kube("replace", "-f", "-", data=json.dumps(secret), stderr=sp.DEVNULL)
        return
    password = secrets.token_hex(24)
    files = {"db-password": password}
    for name in ("local", "tinode-0", "tinode-1", "tinode-2"):
        path = "tinode.conf" if name == "local" else "tinode-cluster.conf"
        cfg = json.loads((HERE.parent / path).read_text())
        cfg["store_config"]["adapters"]["mysql"]["Passwd"] = password
        for peer in cfg.get("cluster_config", {}).get("nodes", []):
            # Bind all interfaces inside this Pod. Only peers need DNS.
            peer["addr"] = address(name, peer["name"])
        files[name + ".conf"] = json.dumps(cfg)
    kube("create", "-f", "-", data=json.dumps(dict(apiVersion="v1", kind="Secret",
         metadata={"name": "settings"}, stringData=files)), stderr=sp.DEVNULL)


def apply(name, image, tcp=False, floor=""):
    content = (HERE / (name + ".yaml")).read_text().replace("__IMAGE__", image)
    if tcp:
        for path in ("startup", "ready", "live"):
            content = content.replace("httpGet: {path: /" + path + ", port: internal}",
                                      "tcpSocket: {port: http}")
    for slot in SLOTS if name == "chat" else ("",):
        kube("apply", "-f", "-", data=content.replace("__SLOT__", slot).replace("__FLOOR__", floor))


def config(name, data):
    kube("apply", "-f", "-", data=json.dumps(dict(apiVersion="v1", kind="ConfigMap",
         metadata={"name": name}, data=data)))


def stop():
    for obj, app in (("deployment/gateway", "gateway"), ("statefulset", "tinode")):
        targets = [obj] if app == "gateway" else ["statefulset/" + s for s in (*SLOTS, "tinode")]
        existing = kube("get", *targets, "--ignore-not-found", "-o", "name").splitlines()
        if existing:
            kube("scale", *existing, "--replicas=0")
            if kube("get","pod","-l","app="+app,"-o","name"):
                kube("wait", "pod", "-l", "app=" + app, "--for=delete", "--timeout=70s")
    kube("delete", "statefulset/tinode", "--ignore-not-found")


def deploy(mode):
    if mode not in ("normal", "base", "off", "control", "all", "trace", "legacy", "bridge", "bridge-all", "next"):
        raise SystemExit("unknown profile")
    room()
    rolling = mode in ("bridge", "bridge-all", "next")
    image, stamp = build(mode)
    for item in ("mysql:8.4", "nginx:1.28-alpine", image):
        load(item)
    stop()
    settings()
    apply("storage", image)
    kube("wait", "--for=create", "pod/db-0", "--timeout=30s")
    kube("wait", "--for=condition=ready", "pod/db-0", "--timeout=100s")
    if not kube("get", "job", "init-db", "--ignore-not-found", "-o", "name"):
        apply("init", image)
    kube("wait", "--for=condition=complete", "job/init-db", "--timeout=100s")
    switches = {"ONCEWIRE_DRAIN": "0" if mode in ("off", "base") else "1",
                "ONCEWIRE_PROBES": "1" if rolling or mode in ("normal", "all", "trace", "legacy") else "0"}
    if mode == "trace" or rolling:
        switches["ONCEWIRE_RECOVERY_TRACE"] = "1"
    optional = ["pod/notify", "pod/receiver", "pod/redis", "pod/kafka"]
    if mode in ("all", "bridge-all"):
        if room() < 3000:
            raise SystemExit("need 3000 MiB for Redis and Kafka smoke test")
        for item in ("redis:7.4.12-alpine", "apache/kafka:4.1.2"):
            load(item)
        switches.update(ONCEWIRE_RATE_MODE="redis", ONCEWIRE_RATE_REDIS_ADDR="redis:6379",
                        ONCEWIRE_NOTIFY_MODE="kafka", ONCEWIRE_NOTIFY_BROKERS="kafka:9092",
                        ONCEWIRE_NOTIFY_TEST_URL="http://receiver:6062")
    config("switches", switches)
    if mode in ("all", "bridge-all"):
        apply("optional", image)
        kube("wait", "--for=condition=ready", *optional, "--timeout=90s")
    elif kube("get", "pod/kafka", "--ignore-not-found", "-o", "name"):
        kube("delete", *optional, "--ignore-not-found")
    config("gateway", {"nginx.conf": (HERE / "nginx.conf").read_text()})
    apply("discovery", image)
    apply("chat", image, switches["ONCEWIRE_PROBES"] == "0", "1" if rolling else "")
    apply("gateway", image)
    kube("rollout", "status", "deployment/gateway", "--timeout=80s")
    (STATE / "profile").write_text(mode + " " + stamp)
    check()


def check():
    mode, stamp = (STATE / "profile").read_text().split()
    for i in range(3):
        kube("wait", "--for=condition=ready", f"pod/tinode-{i}-0", "--timeout=100s")
        if run("curl", "-fsS", "--retry", "8", "--retry-all-errors", "--max-time", "3",
               "-b", f"im_start={i}", "http://127.0.0.1:6551/build-id.txt") != stamp:
            raise SystemExit("unexpected build at gateway")
    print(mode, stamp, room(), "MiB available")
    print(kube("get", "pods", "-o", "wide"))


def backup():
    # Quiesce writers before exporting either half. Leave the lab stopped.
    mode, stamp = (STATE / "profile").read_text().split()
    stop()
    if mode in ("all", "bridge-all"):
        kube("delete", "pod/notify", "--ignore-not-found")
    out = STATE / ("snapshot-" + str(time.time_ns()))
    out.mkdir()
    pod = {"apiVersion": "v1", "kind": "Pod", "metadata": {"name": "export"},
           "spec": {"restartPolicy": "Never", "terminationGracePeriodSeconds": 1, "containers": [{
               "name": "export", "image": "im-dev:recovery-" + stamp[3:],
               "imagePullPolicy": "Never", "command": ["sleep", "600"],
               "volumeMounts": [{"name": "uploads", "mountPath": "/data/uploads", "readOnly": True}]}],
               "volumes": [{"name": "uploads", "persistentVolumeClaim": {"claimName": "uploads"}}]}}
    kube("create", "-f", "-", data=json.dumps(pod))
    try:
        kube("wait", "--for=condition=ready", "pod/export", "--timeout=60s")
        db = ["exec", "db-0", "--", "sh", "-ec"]
        auth = 'MYSQL_PWD="$MYSQL_ROOT_PASSWORD" '
        version = kube(*db, auth + "mysql -N -B tinode -e 'SELECT value FROM kvmeta WHERE \x60key\x60=\"version\"'")
        if version not in ("119", "120"):
            raise SystemExit("unexpected schema")
        (out / "version").write_text(version + "\n")
        for file, command in (("tinode.sql", [*db, auth + "mysqldump --single-transaction --databases tinode"]),
                              ("uploads.tar", ["exec","export","--","tar","-cf","-","-C","/data/uploads","."])):
            with (out/file).open("wb") as f:
                sp.run([KUBE,"--cache-dir",STATE/"cache","--context","kind-"+NAME,
                        "-n",NS,*command], env={**os.environ,"HOME":str(STATE)}, stdout=f, check=True)
        run("tar","-tf",out/"uploads.tar")
        if "Dump completed" not in run("tail","-1",out/"tinode.sql"):
            raise SystemExit("incomplete dump")
        hashes = run("sha256sum","version","tinode.sql","uploads.tar",cwd=out)
        (out/"SHA256SUMS").write_text(hashes+"\n")
        print(out.relative_to(Path.cwd()))
    finally:
        kube("delete", "pod/export", "--ignore-not-found")


def quick(rolling=False):
    check()
    if rolling:
        mode, _ = (STATE/"profile").read_text().split()
        if mode not in ("bridge", "next"):
            raise SystemExit("roll-quick requires bridge or next")
        run(HERE/"lab.sh","roll","prepare")
        os.environ.setdefault("EVIDENCE",str(STATE/"rolling.jsonl"))
        args = ["tests/k8s-roll.mjs","up" if mode=="bridge" else "down","quick"]
    else:
        args = ["tests/k8s-recovery.mjs","delete-access,delete-owner"]
    created = not Path("tests/node_modules").exists()
    try:
        if created:
            run("npm","ci","--prefix","tests","--no-audit","--no-fund")
        sp.run([sys.executable,"-B",HERE/"observe.py","node",*args], check=True)
    finally:
        if created and Path("tests/node_modules").exists():
            shutil.rmtree("tests/node_modules")


def main(args):
    if not args:
        raise SystemExit("use run | create | deploy [normal|base|control|off|all|trace|legacy|bridge|bridge-all|next] | check | quick | roll-quick | backup | clean")
    if args == ["run"]:
        if OWNER.exists() or IMAGES.exists():
            raise SystemExit("run requires a fresh lab")
        try:
            create()
            deploy("normal")
            quick()
        finally:
            clean()
    elif args == ["create"]:
        create()
    elif args == ["clean"]:
        clean()
    else:
        verify()
        if args[0] == "kubectl":
            print(kube(*args[1:], data=sys.stdin.read() if "-i" in args else None))
        elif args[0] == "deploy":
            deploy(args[1] if len(args) > 1 else "normal")
        elif args == ["check"]:
            check()
        elif args in (["quick"], ["roll-quick"]):
            quick(args==["roll-quick"])
        elif args == ["backup"]:
            backup()
        else:
            raise SystemExit("unknown command")


if __name__ == "__main__":
    main(sys.argv[1:])
