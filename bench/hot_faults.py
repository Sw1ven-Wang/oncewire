#!/usr/bin/env python3
"""只给临时项目注入故障。需要 Node 24、Docker Compose 和仓库构建工具。"""
import argparse
import datetime
import json
import os
from pathlib import Path
import secrets
import subprocess
import tempfile
import time

from hot_group import capacity, peak_rss, read


def now():
    return datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="milliseconds")


def run_case(mode, case, size, work, build, out):
    capacity()
    lab = ["scripts/lab.sh", mode]
    config = json.loads(Path("deploy/tinode-cluster.conf" if mode == "cluster" else "deploy/tinode.conf").read_text())
    config["store_config"]["adapters"]["mysql"]["group_batch_size"] = size
    config["limits"]["user_msg_rate"] = 0
    config["publish_metrics"] = True
    conf = work / f"{mode}-{case}-{size}.conf"
    conf.write_text(json.dumps(config))
    conf.chmod(0o644)
    os.environ.update(CONF=str(conf), SKIP_BUILD="1", EXPECTED_BUILD=build)
    subprocess.run([*lab, "up"], stdout=subprocess.DEVNULL, check=True)
    cmd = ["node", "tests/hot-group.mjs", mode, case, str(size)]
    row = dict(mode=mode, case=case, limit=size, command=" ".join(cmd), start=now(), build=build,
               sql_timeout=config["store_config"]["adapters"]["mysql"]["sql_timeout"],
               limits=config["limits"], publish_metrics=True)
    project = os.environ["PROJECT"]
    row["port"] = int(os.environ["HTTP_PORT"])
    with subprocess.Popen(cmd, stdout=subprocess.PIPE, text=True) as p:
        try:
            started = time.monotonic()
            while p.poll() is None:
                if time.monotonic() - started > 120:
                    raise TimeoutError(case)
                capacity()
                time.sleep(.25)
            row.update(json.loads(p.stdout.read()))
        except BaseException:
            p.kill()
            raise
        finally:
            if case == "pause":
                unpause(project)
    names = ["db", "tinode"] if mode == "mod" else ["db", "tinode-0", "tinode-1", "tinode-2", "gateway"]
    row.update(stop=now(), exit=p.returncode)
    row["peak_rss_kib"] = {name: peak_rss(f"{project}-{name}-1") for name in names}
    row["peak_rss_kib"]["node"] = row.pop("node_kib")
    with out.open("a") as f:
        print(json.dumps(row, separators=(",", ":")), file=f)
    print(mode, case, size, row["exit"], flush=True)
    if p.returncode:
        raise RuntimeError("用例未通过，检查原始记录")


def unpause(project):
    db = f"{project}-db-1"
    if read("docker", "inspect", "-f", "{{.State.Paused}}", db) == "true":
        subprocess.run(["docker", "unpause", db], stdout=subprocess.DEVNULL, check=True)
    # 暂停期间 Compose 的探针可能已连续失败。等一次健康检查成功再换配置。
    until = time.monotonic() + 30
    while read("docker", "inspect", "-f", "{{.State.Health.Status}}", db) != "healthy":
        if time.monotonic() >= until:
            raise TimeoutError("数据库已恢复运行，健康检查仍未通过")
        time.sleep(.5)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--port", type=int, default=6510)
    parser.add_argument("--case", choices=("all", "pause", "protocol"), default="all")
    args = parser.parse_args()
    if not 6500 <= args.port <= 6596:
        parser.error("需要 6500–6599 内四个连续的端口")
    os.chdir(Path(__file__).resolve().parents[1])
    capacity()
    if read("git", "status", "--porcelain", "--", "chat", "deploy", "webapp", "scripts", "bench", "tests"):
        parser.error("先提交源码、脚本和配置")
    build = "im-" + read("git", "rev-parse", "HEAD") + "-fault"
    key = secrets.token_hex(6)
    image = f"im-dev:hot-fault-{key}"
    project = f"im-dev-hot-fault-{key}"
    if (read("docker", "volume", "ls", "-q", "--filter", f"name=^{project}")
            or read("docker", "ps", "-aq", "--filter", f"label=com.docker.compose.project={project}")
            or read("docker", "image", "ls", "-q", image)):
        parser.error("临时项目名冲突")
    for var in ("MSG_RATE", "CONF", "INIT_FLAGS", "GO_TAGS", "SKIP_BUILD"):
        os.environ.pop(var, None)
    os.environ.update(PROJECT=project, IMAGE=image, HTTP_PORT=str(args.port),
                      **{f"PORT{i}": str(args.port + i + 1) for i in range(3)})
    Path(".run").mkdir(exist_ok=True)
    out = Path(f".run/hot-fault-{key}.jsonl")
    print(f"{build}，输出 {out}", flush=True)
    with tempfile.TemporaryDirectory(dir=".run") as tmp:
        subprocess.run(["scripts/lab.sh", "fault", "build"], check=True)
        try:
            for mode in ("mod", "cluster"):
                if mode == "cluster" and args.case == "pause":
                    continue
                try:
                    if args.case != "pause":
                        run_case(mode, "protocol", 16, Path(tmp).resolve(), build, out)
                    if mode == "mod" and args.case != "protocol":
                        for size in (1, 16):
                            run_case(mode, "pause", size, Path(tmp).resolve(), build, out)
                finally:
                    subprocess.run(["scripts/lab.sh", mode, "compose", "down", "-v"], check=True)
        finally:
            subprocess.run(["docker", "image", "rm", image], check=True, stdout=subprocess.DEVNULL)


if __name__ == "__main__":
    main()
