#!/usr/bin/env python3
"""三节点私聊通知实验。每次使用新项目，结果逐项写入 .run。"""
import argparse
import json
import os
from pathlib import Path
import secrets
import shlex
import subprocess
import sys
import tempfile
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
        for n in range(4):
            for rate in (rates if n % 2 == 0 else reversed(rates)):
                for version in (('off', 'on', 'empty'), ('on', 'off', 'empty'),
                                ('empty', 'on', 'off'), ('empty', 'off', 'on'))[n]:
                    yield version, rate, n + 1
    elif opt.mode == 'backlog':
        for case in ['seed', 'backlog', 'catchup']:
            yield case, 200, 1
    else:
        for case in (opt.only or (['quick', 'correctness'] if opt.mode == 'quick' else FAULTS)):
            yield case, 0, 1


def main():
    os.chdir(Path(__file__).resolve().parents[1])
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument('mode', nargs='?', default='quick', choices=['quick', 'perf', 'backlog', 'faults'])
    cli.add_argument('--only', action='append', choices=FAULTS)
    cli.add_argument('--port', type=int, default=6530)
    cli.add_argument('--rate', type=int, action='append', help='仅 perf，按每秒消息数选择补测档位')
    opt = cli.parse_args()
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
                      NOTIFY_KAFKA='1', NOTIFY_FIXTURE='1', GO_TAGS='mysql faultinject',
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
            for case, rate, n in selected:
                capacity()
                enabled = case != 'off' and not case.startswith('old-')
                if enabled != previous or opt.mode == 'perf':
                    if previous is not None:
                        run(*LAB, 'compose', 'stop', 'gateway', *NODES)
                    os.environ['ONCEWIRE_NOTIFY_MODE'] = 'kafka' if enabled else 'off'
                    run(*LAB, 'up')
                    settings = read('scripts/check-notify.sh').splitlines()
                    if len(settings) != 3 or any(f'enabled={int(enabled)}' not in x for x in settings):
                        raise RuntimeError('通知开关不一致')
                    if enabled and previous is not None:
                        time.sleep(10)
                    previous = enabled
                cmd = ['node', 'tests/notify-cases.mjs', case]
                if rate:
                    cmd = ['node', 'tests/notify-load.mjs', case, str(rate), '12']
                if case == 'seed':
                    run('docker', 'pause', box('kafka'))
                if case == 'provider-long':
                    cmd = ['node', 'tests/notify-outage.mjs']
                begin = now()
                row = measure(cmd, SERVICES, work)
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
