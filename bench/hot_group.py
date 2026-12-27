#!/usr/bin/env python3
"""用独立项目测量单机或三节点的热门群。需要 Linux、Python 3.10+ 和仓库构建工具。"""
import argparse
from collections import Counter
import datetime
import json
import os
from pathlib import Path
import re
import secrets
import shlex
import shutil
import subprocess
import sys
import tempfile
import time
from typing import NamedTuple


class Case(NamedTuple):
    label: str
    round: int = 1
    observe: bool = True
    groups: int = 1
    members: int = 100
    senders: int = 100
    rate: int = 200
    limit: int = 1
    ordinary: int = 0


def cases(mode, rates=None, limits=None, rounds=None):
    if mode == "quick":
        yield Case("quick")
        yield Case("quick", limit=8)
        return
    if mode == "compare":
        # 两个版本逐次交替，更多版本轮换先后。复用一组 120 个账号和五个群。
        full = rates is None and limits is None and rounds is None
        limits = limits or (1, 4, 8, 16)
        for n in range(rounds or 3):
            for i, rate in enumerate(rates or (80, 120, 140, 200)):
                offset = 0 if len(limits) == 2 else (n + i) % len(limits)
                for limit in limits[offset:] + limits[:offset]:
                    yield Case("compare", n + 1, False, rate=rate, limit=limit, ordinary=20)
        if full:
            for limit in limits:
                yield Case("stages", limit=limit, ordinary=20)
        return
    for n in (25, 50, 100):
        yield Case("receivers", members=n, senders=25)
    for n in range(1, 4):
        yield Case("overhead", n, False)
        yield Case("overhead", n)
        yield Case("groups", n, groups=20)


def parse_metrics(*bodies):
    """每轮重建聊天进程，按桶合计各节点的全程计数，不对桶内插值。"""
    stages, reasons, sizes, copies = {}, Counter(), Counter(), []
    for line in "\n".join(bodies).splitlines():
        if line.startswith("tinode_publish_stage_seconds_"):
            suffix = line.split("{", 1)[0].removeprefix("tinode_publish_stage_seconds_")
            stage = re.search(r'stage="([^"]+)"', line)[1]
            dest = stages.setdefault(stage, {"buckets": Counter()})
            value = float(line.split()[-1])
            if suffix == "bucket":
                dest["buckets"][re.search(r'le="([^"]+)"', line)[1]] += int(value)
            else:
                dest[suffix] = dest.get(suffix, 0) + (int(value) if suffix == "count" else value)
        elif line.startswith("tinode_publish_503_total{"):
            reasons[re.search(r'reason="([^"]+)"', line)[1]] += int(float(line.split()[-1]))
        elif line.startswith("tinode_message_batch_size_bucket{"):
            bound = re.search(r'le="(\d+)"', line)
            if bound:
                sizes[int(bound[1])] += int(float(line.split()[-1]))
        elif line.startswith("tinode_broadcast_deliveries_total "):
            copies.append(int(float(line.split()[-1])))
    if len(copies) != len(bodies):
        raise ValueError("每个节点都应有一个广播入队计数")
    sizes = {n: sizes[n] - sizes.get(n - 1, 0) for n in sorted(sizes)}
    return dict(stages=stages, reasons=reasons, queued_copies=sum(copies), copies_by_node=copies,
                batch_sizes={k: v for k, v in sizes.items() if v})


def check_counts(row):
    problems = []
    if "ordinary" in row:
        other = row["ordinary"]
        if (row["sent"] != row["rate"] * row["seconds"]
                or sum(other["codes"].values()) != other["rate"] * row["seconds"]):
            problems.append("sample")
    if not row["rows_match"] or not row["row_counts_match"]:
        problems.append("MySQL")
    if row["disconnected"] or row["unknown"] or set(row["codes_total"]) - {"202", "503"}:
        problems.append("ctrl")
    wanted = row.get("wanted_total", row["accepted_total"] * row["members"])
    if any(row["audit_total"].values()) or row["queued_copies"] != wanted:
        problems.append("data")
    sizes = row["batch_sizes"]
    transactions = sum(sizes.values())
    if (sum(int(k) * v for k, v in sizes.items()) != row["accepted_total"]
            or any(int(k) > row.get("group_batch_size", 1) or v <= 0 for k, v in sizes.items())):
        problems.append("batches")
    if row["publish_metrics"]:
        if sum(row["reasons"].values()) != row["codes_total"].get("503", 0):
            problems.append("503")
        for stage in ("topic_queue", "service", "db_conn", "db_begin", "db_lock",
                      "db_write", "db_commit", "broadcast"):
            expected = row["accepted_total"] if stage in ("topic_queue", "broadcast") else transactions
            if stage == "broadcast":
                expected *= row.get("broadcast_nodes", 1)
            if row["stages"].get(stage, {}).get("count") != expected:
                problems.append(stage)
    elif row["stages"] or row["reasons"]:
        problems.append("配置未生效")
    return problems


def read(*args):
    return subprocess.check_output(args, text=True).strip()


def capacity():
    free = int(re.search(r"MemAvailable:\s+(\d+)", Path("/proc/meminfo").read_text())[1])
    if free < 1.2 * 1024**2 or shutil.disk_usage(".").free < 10 * 1024**3:
        raise RuntimeError("剩余内存或磁盘不足")


def peak_rss(box):
    pid = read("docker", "inspect", "-f", "{{.State.Pid}}", box)
    status = Path(f"/proc/{pid}/status").read_text()
    return int(re.search(r"VmHWM:\s+(\d+)", status)[1])


def run_client(cmd, password, work):
    with tempfile.TemporaryFile(dir=work) as output:
        with subprocess.Popen(cmd, stdout=output, env=dict(os.environ, BENCH_PASSWORD=password)) as p:
            try:
                while True:
                    done, status, usage = os.wait4(p.pid, os.WNOHANG)
                    if done:
                        p.returncode = os.waitstatus_to_exitcode(status)
                        break
                    capacity()
                    time.sleep(.25)
            except BaseException:
                p.terminate()
                raise
        if p.returncode:
            raise RuntimeError(f"压测程序异常退出 {p.returncode}")
        output.seek(0)
        result = json.load(output)
    if "delivery_issues" in result:
        result["delivery_issues"] = result["delivery_issues"][:20]
    return result, usage.ru_maxrss


def selection(value):
    numbers = tuple(map(int, value.split(",")))
    if min(numbers) < 1 or len(set(numbers)) != len(numbers):
        raise argparse.ArgumentTypeError("请用逗号分隔互不重复的正整数")
    return numbers


def parse_args(argv):
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("mode", choices=("quick", "diagnose", "compare"), nargs="?", default="quick")
    cli.add_argument("--port", type=int, default=6502)
    cli.add_argument("--rates", type=selection, help="compare 每秒发送条数，如 80,200")
    cli.add_argument("--limits", type=selection, help="compare 批量上限，如 1,8")
    cli.add_argument("--rounds", type=int, help="compare 各组合轮数，默认 3")
    cli.add_argument("--cluster", action="store_true", help="compare 轮流直连三个节点，另占端口 +1 至 +3")
    args = cli.parse_args(argv)
    if args.mode != "compare" and (args.cluster or args.rates or args.limits or args.rounds is not None):
        cli.error("档位、上限、轮数和三节点选项只适用于 compare")
    if args.limits and max(args.limits) > 16:
        cli.error("批量上限应在 1–16 内")
    if args.rounds is not None and args.rounds < 1:
        cli.error("轮数应为正整数")
    if not 6500 <= args.port <= (6596 if args.cluster else 6599):
        cli.error("所用端口应在 6500–6599 内")
    return args


def main():
    args = parse_args(sys.argv[1:])
    os.chdir(Path(__file__).resolve().parents[1])
    capacity()
    if read("git", "status", "--porcelain", "--", "chat", "deploy", "webapp", "scripts", "bench"):
        cli.error("先提交源码、脚本和配置")
    build = "im-" + read("git", "describe", "--always", "--dirty", "--exclude", "*")
    if "dirty" in build:
        cli.error("请在干净提交上构建")
    warm, duration = (3, 10) if args.mode == "quick" else (10, 30)
    key = secrets.token_hex(6)
    project, image = f"im-dev-hot-{key}", f"im-dev:hot-{key}"
    if (read("docker", "volume", "ls", "-q", "--filter", f"name=^{project}_")
            or read("docker", "ps", "-aq", "--filter", f"label=com.docker.compose.project={project}")
            or read("docker", "image", "ls", "-q", image)):
        cli.error("临时项目名冲突")
    for var in ("MSG_RATE", "CONF", "INIT_FLAGS", "GO_TAGS", "SKIP_BUILD"):
        os.environ.pop(var, None)
    os.environ.update(PROJECT=project, IMAGE=image, HTTP_PORT=str(args.port), EXPECTED_BUILD=build)
    lab = ["scripts/lab.sh", "cluster" if args.cluster else "mod"]
    ports = [args.port]
    nodes = ["tinode"]
    if args.cluster:
        ports = [args.port + n + 1 for n in range(3)]
        nodes = [f"tinode-{n}" for n in range(3)]
        os.environ.update({f"PORT{n}": str(port) for n, port in enumerate(ports)})
    url = ",".join(f"http://127.0.0.1:{port}" for port in ports)
    db = f"{project}-db-1"
    services = ["db", *nodes] + (["gateway"] if args.cluster else [])
    Path(".run").mkdir(exist_ok=True)
    out = Path(f".run/hot-group-{key}.jsonl")
    print(f"{build}，输出 {out}", flush=True)
    password = secrets.token_hex(16)
    config = json.loads(Path("deploy/tinode-cluster.conf" if args.cluster else "deploy/tinode.conf").read_text())
    with tempfile.TemporaryDirectory(dir=".run") as root:
        work = Path(root).resolve()
        subprocess.run(["go", "-C", "bench", "build", "-o", work / "bench", "."], check=True)
        try:
            subprocess.run([*lab, "build"], check=True)
            for index, case in enumerate(cases(args.mode, args.rates, args.limits, args.rounds)):
                capacity()
                # 不同的文件挂载令 Compose 每轮只替换服务端，保留同一 MySQL 和数据卷。
                config["publish_metrics"] = case.observe
                config["store_config"]["adapters"]["mysql"]["group_batch_size"] = case.limit
                conf = work / f"run-{index}.conf"
                conf.write_text(json.dumps(config))
                conf.chmod(0o644)
                os.environ.update(CONF=str(conf), SKIP_BUILD="1")
                subprocess.run([*lab, "up"], stdout=subprocess.DEVNULL, check=True)
                cmd = [work / "bench", "-url", url, "-db", db, "-cohort", work / "cohort.json",
                       "-scenario", "shared", "-users", "120" if case.ordinary else "100",
                       "-ordinary-rate", str(case.ordinary), "-members", str(case.members),
                       "-senders", str(case.senders), "-groups", str(case.groups), "-bytes", "200",
                       "-rate", str(case.rate), "-warm", f"{warm}s", "-time", f"{duration}s", "-label", case.label]
                row, rss = run_client(cmd, password, work)
                row.update(parse_metrics(*(read("docker", "exec", f"{project}-{node}-1", "wget", "-qO-",
                                                "http://127.0.0.1:6061/metrics") for node in nodes)))
                peaks = {name: peak_rss(f"{project}-{name}-1") for name in services}
                row.update(build=build, round=case.round, publish_metrics=case.observe, group_batch_size=case.limit,
                           command=shlex.join(["python3", "bench/hot_group.py", *sys.argv[1:]]), ports=ports,
                           client_args=shlex.join(cmd[7:]), limits=config["limits"],
                           peak_rss_kib=dict(bench=rss, **peaks),
                           stop=datetime.datetime.now().astimezone().isoformat(timespec="milliseconds"))
                row["issues"] = check_counts(row)
                with out.open("a") as f:
                    print(json.dumps(row, separators=(",", ":")), file=f)
                print(case, row["codes"], "P95", row["ack_ms"]["P95"], row["issues"], flush=True)
                if row["issues"]:
                    raise RuntimeError("对账失败，已保留该轮记录")
        finally:
            subprocess.run([*lab, "compose", "down", "-v"], check=True)
            subprocess.run(["docker", "image", "rm", image], check=True, stdout=subprocess.DEVNULL)


if __name__ == "__main__":
    main()
