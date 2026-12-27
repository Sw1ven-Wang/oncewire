#!/usr/bin/env python3
"""独立三节点项目。quick 跑同账号对照，faults 加故障和浏览器，perf 交替压测，tail 轮换 AOF。"""
import argparse
from collections import Counter
from datetime import datetime, timezone
import json
import math
import os
from pathlib import Path
import re
import secrets
import shlex
import subprocess
import sys
import tempfile
import time

from hot_group import capacity, check_counts, parse_metrics, peak_rss, read

NODES = [f"tinode-{i}" for i in range(3)]
LAB = ["scripts/lab.sh", "cluster"]
TICKS = os.sysconf("SC_CLK_TCK")


def now():
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


def run(*cmd):
    subprocess.run(cmd, check=True, stdout=subprocess.DEVNULL)


def box(service):
    return f"{os.environ['PROJECT']}-{service}-1"


def ticks(pid):
    stat = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()
    return int(stat[11]) + int(stat[12])


def measure(command, services, work, *, pressure=False):
    # /proc 的 VmHWM 记录主进程峰值。CPU 以一个逻辑核为 100%，每半秒采一次。
    pids = dict(zip(services, read("docker", "inspect", "-f", "{{.State.Pid}}",
                                  *map(box, services)).splitlines()))
    peaks, cpu, peak_cpu = Counter(), Counter(), Counter()
    io, psi = [], Path("/proc/pressure/io")
    with tempfile.TemporaryFile(dir=work) as output:
        with subprocess.Popen(command, stdout=output) as p:
            pids["client"] = p.pid
            previous, start = {}, time.monotonic()
            last = start
            try:
                while True:
                    capacity()
                    done, status, usage = os.wait4(p.pid, os.WNOHANG)
                    if done:
                        p.returncode = os.waitstatus_to_exitcode(status)
                        peaks["client"] = usage.ru_maxrss
                        cpu["client"] = usage.ru_utime + usage.ru_stime
                        break
                    when = time.monotonic()
                    if pressure and psi.exists():
                        # Host-wide IO pressure. Keep wall time to align with the planned sends.
                        totals = re.findall(r"total=(\d+)", psi.read_text())
                        io.append([time.time_ns()//1000000, *map(int, totals)])
                    for name, pid in pids.items():
                        try:
                            current = ticks(pid)
                            if name == "redis":
                                status_text = Path(f"/proc/{pid}/status").read_text()
                                rss = re.search(r"VmHWM:\s+(\d+)", status_text)
                                if rss:
                                    peaks[name] = max(peaks[name], int(rss[1]))
                        except (FileNotFoundError, ProcessLookupError):
                            continue
                        if name in previous:
                            delta = (current - previous[name]) / TICKS
                            cpu[name] += delta
                            peak_cpu[name] = max(peak_cpu[name], delta * 100 / (when-last))
                        previous[name] = current
                    last = when
                    time.sleep(.5)
            except BaseException:
                p.terminate()
                raise
        output.seek(0)
        row = {"issues": [f"exit {p.returncode}"]} if p.returncode else json.load(output)
    elapsed = time.monotonic() - start
    for service in services:
        try:
            peaks[service] = max(peaks[service], peak_rss(box(service)))
        except (FileNotFoundError, subprocess.CalledProcessError):
            row.setdefault("issues", []).append(f"{service} stopped")
    row.update(elapsed_s=round(elapsed, 3), peak_rss_kib=dict(peaks),
               cpu_pct={k: round(100 * v / elapsed, 2) for k, v in cpu.items()},
               peak_cpu_pct={k: round(v, 2) for k, v in peak_cpu.items()})
    if pressure:
        row["host_io_pressure"] = io
    return row


def counters(bodies):
    counts, buckets = Counter(), Counter()
    for line in "\n".join(bodies).splitlines():
        if not line.startswith("tinode_"):
            continue
        key, value = line[7:].split()
        if key.startswith('rate_redis_seconds_bucket{'):
            buckets[key.split('"')[1]] += int(float(value))
        elif key.startswith(("rate_unavailable_total", "throttled_total", "rate_admitted_total",
                             "publish_enqueued_total", "messages_saved_total")):
            counts[key] += int(float(value))
    def upper(q):
        total = buckets.get("+Inf", 0)
        if not total:
            return None
        return next((round(float(k)*1000, 5) for k in sorted(buckets, key=float)
                     if k != "+Inf" and buckets[k] >= math.ceil(q*total)), ">100")
    return dict(counters=counts, redis_buckets=buckets, redis_ms_upper={"P95": upper(.95), "P99": upper(.99)})


def redis_command(*args):
    env = dict(os.environ, REDISCLI_AUTH=os.environ["ONCEWIRE_RATE_REDIS_PASSWORD"])
    return subprocess.check_output(["docker", "exec", "-e", "REDISCLI_AUTH", box("redis"),
                                    "redis-cli", "--raw", *args], env=env, text=True).strip()


def persistence():
    fields = ("aof_enabled", "aof_current_size", "aof_delayed_fsync", "aof_rewrites",
              "aof_rewrite_scheduled", "aof_rewrite_in_progress")
    return {k: int(v) for k, _, v in (line.partition(":") for line in
            redis_command("INFO", "persistence").splitlines()) if k in fields}


def storage(variant):
    # Only the disposable project's Redis is changed. Never rewrite its config.
    mysql = read("docker", "exec", box("db"), "bash", "-ec",
                 'MYSQL_PWD=$MYSQL_ROOT_PASSWORD mysql -uroot -BN -e '
                 '"SELECT @@innodb_flush_log_at_trx_commit,@@sync_binlog,@@log_bin"')
    state = dict(zip(("flush_at_commit", "sync_binlog", "log_bin"), map(int, mysql.split())))
    if variant == "local":
        return state
    enabled = variant == "aof"
    if redis_command("CONFIG", "SET", "appendonly", "yes" if enabled else "no") != "OK":
        raise RuntimeError("无法设置实验用 Redis 的 AOF")
    for _ in range(100):
        before = persistence()
        if before["aof_enabled"] == enabled and not (before["aof_rewrite_in_progress"]
                                                     or before["aof_rewrite_scheduled"]):
            break
        time.sleep(.1)
    else:
        raise RuntimeError("等待 AOF 状态超时")
    state.update(before=before, appendfsync=redis_command("CONFIG", "GET", "appendfsync").splitlines()[-1],
                 same_device=read("docker", "exec", box("redis"), "stat", "-c", "%d", "/data") ==
                             read("docker", "exec", box("db"), "stat", "-c", "%d", "/var/lib/mysql"))
    return state


def benchmark(work, services, rate, groups, shared, variant=None):
    # 100 个账号保持不变。热门群和互不重叠的 20 个群各记自己的实例及末序号。
    cohort = work / f"group-{groups}.json"
    if not cohort.exists() and (work / "group-20.json").exists():
        users = json.loads((work / "group-20.json").read_text())["Users"]
        cohort.write_text(json.dumps({"Users": users}))
    urls = ",".join(f"http://127.0.0.1:{os.environ[f'PORT{i}']}" for i in range(3))
    args = ["-scenario", "shared", "-users", "100", "-members", str(100//groups),
            "-senders", "100", "-groups", str(groups), "-bytes", "200", "-rate", str(rate),
            "-warm", "10s", "-time", "30s", "-label", "global-rate"]
    if groups != 1:
        args.append("-separate")
    if variant:
        state = storage(variant)
        args.extend(["-ack-tail", "20"])
    row = measure([work / "bench", "-url", urls, "-cohort", cohort, "-db", box("db"), *args],
                  services, work, pressure=bool(variant))
    if variant:
        if shared:
            state["after"] = persistence()
        row.update(variant=variant, storage=state)
    if row.get("issues"):
        return dict(row, client_args=shlex.join(args))
    bodies = [read("docker", "exec", box(node), "wget", "-qO-", "http://127.0.0.1:6061/metrics")
              for node in NODES]
    row.update(parse_metrics(*bodies), **counters(bodies), client_args=shlex.join(args),
               group_batch_size=8, publish_metrics=bool(variant))
    if variant:
        # All members of the one hot group subscribe on three nodes. Each proxy
        # runs its own broadcast, but only the master queues and commits the data.
        row["broadcast_nodes"] = len(NODES)
        row["broadcast_by_node"] = [parse_metrics(b)["stages"]["broadcast"]["count"] for b in bodies]
    counts = row["counters"]
    row["issues"] = check_counts(row)
    if variant and row["broadcast_by_node"] != [row["accepted_total"]] * len(NODES):
        row["issues"].append("broadcast_by_node")
    if variant and (sum(b["N"] for b in row["ack_by_second_ms"].values()) != row["codes"].get("202", 0)
                    or len(row["slowest_us"]) != 20):
        row["issues"].append("ack_tail")
    if sum(v for k, v in counts.items() if k.startswith("rate_unavailable_total")):
        row["issues"].append("rate_unavailable")
    if row["redis_buckets"]["+Inf"] != (sum(row["codes_total"].values()) if shared else 0):
        row["issues"].append("redis_count")
    if counts["publish_enqueued_total"] != counts["rate_admitted_total"] or (
            counts['messages_saved_total{result="success"}'] != row["accepted_total"]):
        row["issues"].append("admission")
    return row


FAULTS = ("quota", "short", "pause", "restart", "mixed", "browser", "memory", "errors")


def cases(mode):
    if mode == "tail":
        # Six permutations. Each mode appears twice in each position.
        choices = ("local", "aof", "noaof")
        for n, order in enumerate(("012", "120", "201", "021", "210", "102"), 1):
            for k in order:
                yield k != "0", n, 1, 200, choices[int(k)]
    elif mode == "perf":
        for groups, rate in ((20, 80), (20, 400), (1, 200)):
            for n in range(1, 4):
                for shared in (False, True):
                    yield shared, n, groups, rate, "perf"
    else:
        yield False, 1, 0, 0, "quota"
        yield True, 1, 0, 0, "quota"
        if mode == "faults":
            for case in FAULTS[1:]:
                yield True, 1, 0, 0, case


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("mode", choices=("quick", "faults", "perf", "tail"), nargs="?", default="quick")
    cli.add_argument("--port", type=int, default=6540)
    cli.add_argument("--only", action="append", choices=FAULTS)
    args = cli.parse_args()
    if args.only and args.mode != "faults":
        cli.error("--only 只用于故障复测")
    if not 6500 <= args.port <= 6596:
        cli.error("三个直连端口及入口应在 6500–6599 内")
    os.chdir(Path(__file__).resolve().parents[1])
    capacity()
    if read("git", "status", "--porcelain", "--", "chat", "webapp", "deploy", "scripts", "bench", "tests"):
        cli.error("请先提交源码、配置和测试")
    build = "im-" + read("git", "describe", "--always", "--dirty", "--exclude", "*")
    if "dirty" in build:
        cli.error("请在干净提交上构建")
    key = secrets.token_hex(6)
    project, image = f"im-dev-rate-{key}", f"im-dev:rate-{key}"
    if (read("docker", "volume", "ls", "-q", "--filter", f"name=^{project}_")
            or read("docker", "ps", "-aq", "--filter", f"label=com.docker.compose.project={project}")
            or read("docker", "image", "ls", "-q", image)):
        cli.error("项目名冲突")
    for var in ("MSG_RATE", "CONF", "INIT_FLAGS", "GO_TAGS", "SKIP_BUILD", "RATE_REDIS"):
        os.environ.pop(var, None)
    os.environ.update(PROJECT=project, IMAGE=image, HTTP_PORT=str(args.port), EXPECTED_BUILD=build,
                      ONCEWIRE_RATE_REDIS_PASSWORD=secrets.token_hex(18), BENCH_PASSWORD=secrets.token_hex(16))
    os.environ.update({f"PORT{i}": str(args.port+i+1) for i in range(3)})
    config = json.loads(Path("deploy/tinode-cluster.conf").read_text())
    Path(".run").mkdir(exist_ok=True)
    out = Path(f".run/global-rate-{args.mode}-{key}.jsonl")
    print(build, out, flush=True)
    with tempfile.TemporaryDirectory(dir=".run") as temp:
        work = Path(temp).resolve()
        if args.mode in ("perf", "tail"):
            run("go", "-C", "bench", "build", "-o", work / "bench", ".")
        if args.mode == "faults" and (not args.only or "browser" in args.only):
            run("npm", "--prefix", "tests", "ci", "--no-audit", "--no-fund")
        run(*LAB, "build")
        try:
            selected = [item for item in cases(args.mode) if not args.only or item[-1] in args.only]
            for index, (shared, n, groups, rate, case) in enumerate(selected):
                capacity()
                if index:
                    run(*LAB, "compose", "stop", "gateway", *NODES)
                config.update(publish_metrics=case != "perf", trace_publish=1 if case=="quota" else 0)
                conf = work / f"{index}.conf"
                conf.write_text(json.dumps(config))
                conf.chmod(0o644)
                os.environ.update(CONF=str(conf), SKIP_BUILD="1", RATE_REDIS=str(int(shared)))
                run(*LAB, "up")
                settings = read("scripts/check-rate.sh").splitlines()
                if len(settings) != 3 or any(f"redis={int(shared)} " not in line for line in settings):
                    raise RuntimeError("限流配置未生效")
                services = ["db", "gateway", *NODES] + (["redis"] if shared else [])
                begin = now()
                if args.mode in ("perf", "tail"):
                    row = benchmark(work, services, rate, groups, shared, case if args.mode == "tail" else None)
                else:
                    row = measure(["node", "tests/global-rate.mjs", case], services, work)
                row.update(build=build, round=n, mode="redis" if shared else "local", case=case,
                           command=shlex.join(["python3", "-B", "bench/global_rate.py", *sys.argv[1:]]),
                           begin=begin, stop=now(), limits=config["limits"], settings=settings)
                with out.open("a") as f:
                    print(json.dumps(row, separators=(",", ":")), file=f)
                print(case, row["mode"], n, rate, row.get("codes"), row.get("ack_ms"), row.get("issues"), flush=True)
                if row.get("issues"):
                    raise RuntimeError("对账失败，已保留记录")
        finally:
            os.environ["RATE_REDIS"] = "1"
            run(*LAB, "compose", "down", "-v", "--remove-orphans")
            run("docker", "image", "rm", image)


if __name__ == "__main__":
    main()
