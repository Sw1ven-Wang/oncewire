#!/usr/bin/env python3
"""三节点私聊通知实验。每次使用新项目，结果逐项写入 .run。"""
import argparse
from collections import Counter
from contextlib import contextmanager
import json
import os
from pathlib import Path
import secrets
import shlex
import subprocess
import sys
import tempfile
import threading
import time

from global_rate import LAB, NODES, box, capacity, measure, now, read, run

FAULTS = ['correctness', 'policy', 'capacity', 'web', 'device_gone', 'disconnect', 'permanent',
          'kafka', 'notify', 'published', 'planned', 'claim', 'volume',
          'old-slow', 'new-slow', 'old-transient', 'new-transient', 'provider-long']
SERVICES = ['db', 'gateway', 'kafka', 'receiver', 'notify', *NODES]


def experiments(opt):
    if opt.mode == 'perf':
        # Rotate both the configuration order and rate order.
        rates = opt.rate or (200, 600)
        for n in range(opt.rounds):
            for rate in (rates if n % 2 == 0 else reversed(rates)):
                for version in (('off', 'on', 'empty'), ('on', 'off', 'empty'),
                                ('empty', 'on', 'off'), ('empty', 'off', 'on'))[n]:
                    if not opt.paired or version != 'empty':
                        yield version, rate, n + 1
    elif opt.mode == 'throughput':
        for limit in (8, 32, 48, 0):
            for delay in ((20, 60, 120, 240, 500) if not limit else (120,)):
                yield f'queued-{limit}-{delay}', 200, 1
        yield 'live-0-120', 200, 1
    elif opt.mode == 'backlog':
        for case in ['seed', 'backlog', 'catchup']:
            yield case, 200, 1
    else:
        for case in (opt.only or (['quick', 'correctness'] if opt.mode == 'quick' else FAULTS)):
            yield case, 0, 1


def mysql():
    return ['docker', 'exec', '-i', box('db'), 'bash', '-ec',
            'MYSQL_PWD=$MYSQL_ROOT_PASSWORD exec mysql -uroot -BN --unbuffered performance_schema']


# Classify on the server. Never export SQL text, keys, connection IDs or payloads.
ROLE = """CASE
 WHEN EXISTS(SELECT 1 FROM data_locks x WHERE x.THREAD_ID={t}.THREAD_ID AND
 x.OBJECT_NAME IN ('topics','messages','msgdedup') AND x.LOCK_TYPE='TABLE') THEN 'chat'
 WHEN {t}.PROCESSLIST_INFO LIKE '%INSERT INTO notify_outbox%' THEN 'chat'
 WHEN {t}.PROCESSLIST_INFO LIKE '%SET publishedat=%' THEN 'mark'
 WHEN {t}.PROCESSLIST_INFO LIKE '%FROM notify_outbox%FOR UPDATE%' AND
 {t}.PROCESSLIST_INFO LIKE '%instance%' THEN 'plan'
 WHEN {t}.PROCESSLIST_INFO LIKE '%SET plannedat=%' OR {t}.PROCESSLIST_INFO LIKE '%INSERT INTO notify_tasks%' THEN 'plan'
 WHEN {t}.PROCESSLIST_INFO LIKE '%expiresat<=%' OR {t}.PROCESSLIST_INFO LIKE '%purgeat<=%' OR
 {t}.PROCESSLIST_INFO LIKE '%SET reason=%expired%' THEN 'sweep'
 WHEN {t}.PROCESSLIST_INFO LIKE '%SET purgeat=%' OR {t}.PROCESSLIST_INFO LIKE '%finishedat=%' OR
 {t}.PROCESSLIST_INFO LIKE '%purgeat IS NULL%FOR UPDATE%' THEN 'complete'
 WHEN {t}.PROCESSLIST_INFO LIKE '%notify_tasks%SKIP LOCKED%' THEN 'claim'
 WHEN {t}.PROCESSLIST_INFO LIKE '%kvmeta%' THEN 'lease'
 WHEN {t}.PROCESSLIST_INFO LIKE '%COMMIT%' THEN 'commit'
 WHEN EXISTS(SELECT 1 FROM data_locks x WHERE x.THREAD_ID={t}.THREAD_ID AND
 x.OBJECT_NAME='notify_tasks' AND x.LOCK_TYPE='TABLE') THEN 'tasks'
 WHEN EXISTS(SELECT 1 FROM data_locks x WHERE x.THREAD_ID={t}.THREAD_ID AND
 x.OBJECT_NAME='notify_outbox' AND x.LOCK_TYPE='TABLE') THEN 'outbox'
 ELSE 'other' END"""
SAMPLE = f"""SELECT w.REQUESTING_ENGINE_TRANSACTION_ID,w.BLOCKING_ENGINE_TRANSACTION_ID,
 {ROLE.format(t='r')},{ROLE.format(t='b')},l.OBJECT_NAME,l.INDEX_NAME,l.LOCK_MODE
 FROM data_lock_waits w STRAIGHT_JOIN data_locks l ON l.ENGINE_LOCK_ID=w.REQUESTING_ENGINE_LOCK_ID
 STRAIGHT_JOIN threads r ON r.THREAD_ID=w.REQUESTING_THREAD_ID
 STRAIGHT_JOIN threads b ON b.THREAD_ID=w.BLOCKING_THREAD_ID; SELECT 'end';\n"""


@contextmanager
def lock_sample(active):
    summary = {}
    if not active:
        yield summary
        return
    with subprocess.Popen(mysql(), text=True, stdin=subprocess.PIPE, stdout=subprocess.PIPE) as p:
        seen = {}
        stop = threading.Event()

        def sample():
            n = 0
            while not stop.is_set():
                p.stdin.write(SAMPLE)
                p.stdin.flush()
                for line in p.stdout:
                    if line.strip() == 'end':
                        break
                    waiter, blocker, *details = line.strip().split('\t')
                    seen.setdefault((waiter, blocker), '/'.join(details))
                else:
                    return
                n += 1
                stop.wait(.002)
            summary.update(samples=n, pairs=dict(Counter(seen.values())))

        thread = threading.Thread(target=sample)
        thread.start()
        try:
            yield summary
        finally:
            stop.set()
            thread.join()
            p.stdin.close()
            if p.wait() or not summary:
                raise RuntimeError('锁采样失败')


def main():
    os.chdir(Path(__file__).resolve().parents[1])
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument('mode', nargs='?', default='quick', choices=['quick', 'perf', 'backlog', 'faults', 'throughput'])
    cli.add_argument('--only', action='append', choices=FAULTS)
    cli.add_argument('--port', type=int, default=6530)
    cli.add_argument('--rate', type=int, action='append', help='仅 perf，按每秒消息数选择补测档位')
    cli.add_argument('--rounds', type=int, default=4, choices=range(1, 5))
    cli.add_argument('--paired', action='store_true', help='仅比较开关两组，均有设备')
    cli.add_argument('--locks', action='store_true', help='额外打开 performance_schema 采样锁等待')
    opt = cli.parse_args()
    if (opt.locks or opt.paired or opt.rounds != 4) and opt.mode != 'perf':
        cli.error('轮数、两组比较和锁采样仅用于 perf')
    if opt.rate and (opt.mode != 'perf' or any(r < 1 or r > 1000 for r in opt.rate)):
        cli.error('--rate 仅支持 perf，范围 1–1000')
    if opt.only and opt.mode != 'faults':
        cli.error('--only 只用于 faults')
    if not 6500 <= opt.port <= 6596:
        cli.error('四个端口需在 6500–6599')
    capacity()
    if read('git', 'status', '--porcelain', '--', 'chat', 'webapp', 'deploy', 'scripts', 'bench', 'tests'):
        cli.error('请先提交源码、配置和测试')
    build = 'im-' + read('git', 'describe', '--always', '--dirty', '--exclude', '*')
    if 'dirty' in build:
        cli.error('请在干净提交上构建')
    key = secrets.token_hex(6)
    project, image = 'im-dev-s2-' + key, 'im-dev:s2-' + key
    if (read('docker', 'volume', 'ls', '-q', '--filter', f'name=^{project}_')
            or read('docker', 'ps', '-aq', '--filter', f'label=com.docker.compose.project={project}')
            or read('docker', 'image', 'ls', '-q', image)):
        cli.error('项目名冲突')
    for name in list(os.environ):
        if name.startswith('ONCEWIRE_NOTIFY_') or name in ('CONF', 'NOTIFY_CONF', 'INIT_FLAGS', 'SKIP_BUILD', 'RATE_REDIS'):
            del os.environ[name]
    os.environ.update(PROJECT=project, IMAGE=image, HTTP_PORT=str(opt.port), MSG_RATE='0',
                      NOTIFY_KAFKA='1', NOTIFY_FIXTURE='1', NOTIFY_LOCKS=str(int(opt.locks)), GO_TAGS='mysql faultinject',
                      BASE='http://127.0.0.1:' + str(opt.port), EXPECTED_BUILD=build)
    os.environ.update({f'PORT{i}': str(opt.port+i+1) for i in range(3)})
    Path('.run').mkdir(exist_ok=True)
    out = Path(f'.run/notify-{opt.mode}-{key}.jsonl')
    print(build, out, flush=True)
    launched = now()
    with tempfile.TemporaryDirectory(dir='.run') as temp:
        work = Path(temp).resolve()
        os.environ.update(NOTIFY_COHORT=str(work / 'cohort'))
        selected = list(experiments(opt))
        if any(case == 'web' for case, _, _ in selected):
            run('npm', '--prefix', 'tests', 'ci', '--no-audit', '--no-fund')
        try:
            run(*LAB, 'build')
            os.environ['SKIP_BUILD'] = '1'
            previous = None
            last_limit = None
            for case, rate, n in selected:
                capacity()
                enabled = case != 'off' and not case.startswith('old-')
                if opt.mode == 'throughput':
                    scenario, limit, delay = case.split('-')
                    os.environ['ONCEWIRE_NOTIFY_CONCURRENCY'] = '' if limit == '0' else limit
                    if previous is not None and last_limit != limit:
                        run(*LAB, 'compose', 'up', '-d', '--no-deps', 'notify')
                    last_limit = limit
                if enabled != previous or opt.mode == 'perf':
                    if previous is not None:
                        run(*LAB, 'compose', 'stop', 'gateway', *NODES)
                    os.environ['ONCEWIRE_NOTIFY_MODE'] = 'kafka' if enabled else 'off'
                    run(*LAB, 'up')
                    if opt.mode == 'perf' and previous is None:
                        subprocess.run(mysql(), input="SET GLOBAL innodb_monitor_enable='module_trx';",
                                       text=True, check=True)
                    settings = read('scripts/check-notify.sh').splitlines()
                    if len(settings) != 3 or any(f'enabled={int(enabled)}' not in x for x in settings):
                        raise RuntimeError('通知开关不一致')
                    if enabled and previous is not None:
                        time.sleep(10)
                    previous = enabled
                cmd = ['node', 'tests/notify-cases.mjs', case]
                if rate:
                    cmd = ['node', 'tests/notify-load.mjs', case, str(rate), '12']
                if opt.mode == 'throughput':
                    cmd = ['node', 'tests/notify-load.mjs', scenario, str(rate), '6', delay]
                if case == 'seed':
                    run('docker', 'pause', box('kafka'))
                if case == 'provider-long':
                    cmd = ['node', 'tests/notify-outage.mjs']
                begin = now()
                with lock_sample(opt.locks) as sample:
                    row = measure(cmd, SERVICES, work, pressure=opt.mode == 'perf')
                if sample:
                    row['lock_sample'] = sample
                row.update(build=build, case=case, round=n, settings=settings, limit=0,
                           command=shlex.join(['python3', '-B', 'bench/notifications.py', *sys.argv[1:]]),
                           client=shlex.join(cmd), launch=launched, begin=begin, stop=now())
                with out.open('a') as f:
                    print(json.dumps(row, separators=(',', ':')), file=f)
                print(case, n, rate, row.get('ack_ms', row.get('online')), row.get('issues'), flush=True)
                if row.get('issues'):
                    raise RuntimeError('实验失败，保留本轮记录')
        finally:
            for service in ('kafka', 'notify'):
                subprocess.run(['docker', 'unpause', box(service)], capture_output=True)
            run(*LAB, 'compose', 'down', '-v', '--remove-orphans')
            if read('docker', 'image', 'ls', '-q', image):
                run('docker', 'image', 'rm', image)


if __name__ == '__main__':
    main()
