#!/usr/bin/env python3
"""Measure the Single or Multi baselines that set each language's throughput targets.

Usage: baseline_campaign.py --out DIR [--worktree REPO] [--preflight|--dry-run]
Per cell: C once, then the language once; no reruns or medians (doc/perf/PERF_POLICY.md §1,
template §2.1 "새 크기 처리량 목표"). Timeouts are recorded as hangs. A rerun resumes from the
existing JSON files; a cell that only has an .attempted marker is recorded as a hang, not rerun.
"""
import argparse
import json
import os
import re
import shutil
import signal
import subprocess
import sys
import time
from pathlib import Path

DEFAULT_SIZES = [64, 256, 1024, 4096, 16384, 65536]
DEFAULT_PATTERNS = ['PAIR', 'PUBSUB', 'DEALER_DEALER', 'DEALER_ROUTER', 'ROUTER_ROUTER',
                    'DEALER_ROUTER_REQREP', 'ROUTER_ROUTER_REQREP']
DEFAULT_TRANSPORTS = ['tcp', 'ws', 'wss', 'tls', 'inproc', 'ipc']
# Multi defaults follow bindings/c/perf/run_benchmarks_multi.sh: PATTERNS :58, TRANSPORTS :59,
# sizes :60 (DEFAULT_MULTI_MSG_SIZES) and STREAM sizes :794 (STREAM_MSG_SIZES).
MULTI_PATTERNS = ['DEALER_DEALER', 'DEALER_ROUTER_SENDSEND', 'ROUTER_ROUTER_SENDSEND',
                  'DEALER_ROUTER_REQREP', 'ROUTER_ROUTER_REQREP', 'PUBSUB', 'STREAM']
MULTI_SIZES = [64, 256, 1024, 4096, 16384, 65536]
MULTI_STREAM_SIZES = [64, 256, 1024, 65536]
MULTI_TRANSPORTS = ['tcp', 'tls', 'ws', 'wss']
DEFAULT_LANGS = ['cpp', 'java', 'node', 'dotnet', 'python', 'go', 'rust']
# Shared Multi STREAM client (doc/perf/PERF_POLICY.md §3). base_cmd hands these runners the client in the
# campaign's C build via PERF_STREAM_CLIENT; every other runner reads the standard bindings/c/build path.
ENV_STREAM_CLIENT_LANGS = frozenset(('cpp', 'rust'))
STREAM_CLIENT_PATH = Path('perf/perf_stream_client')
PERF_PATH = re.compile(r'(^|/)bindings/[^/]+/perf/')
# Compiler/linker/build tools that must not run next to a measurement (doc/perf/PERF_POLICY.md, machine conditions).
BUILD_COMMANDS = {'cc1plus', 'cc1', 'rustc', 'ninja', 'javac', 'csc', 'tsc', 'collect2', 'ld', 'lld', 'mold'}
GATE_BUSY_CORES = 1.0     # other processes may use less than one core while a measurement starts
GATE_SAMPLE_SECONDS = 3.0
GATE_POLL_SECONDS = 5.0   # pause between gate samples while another process still uses the machine

TOOLCHAIN = [('python3', ['--version']), ('java', ['-version']), ('node', ['--version']),
             ('dotnet', ['--version']), ('go', ['version']), ('cargo', ['--version']),
             ('rustc', ['--version']), ('gcc', ['--version']), ('cmake', ['--version'])]
THROUGHPUT_STATUSES = ('complete', 'latency_invalid')
UNSUPPORTED_RESULT = re.compile(
    r'^UNSUPPORTED,|^- unsupported: [1-9][0-9]*[ \t]*$'
    r'|^[ \t]*Testing [^:\s]+: unsupported Done[ \t]*$'
    r'|^SKIP,current,[^,]+,ipc,windows_ipc_unsupported[ \t]*$',
    re.M,
)


def csv_values(value, convert=str):
    return [convert(x.strip()) for x in value.split(',') if x.strip()]


def result_dir(args, lang, pattern, transport, size):
    root = args.out / 'multi' if args.suite == 'multi' else args.out
    return root / lang / pattern / transport / str(size)


def core_path(args):
    base = Path.home() / '.cache/zlink/core/release' / args.core_version / 'linux-x64'
    if args.core_dir:
        return args.core_dir.resolve()
    candidates = sorted(p for p in base.iterdir() if p.is_dir()) if base.is_dir() else []
    if len(candidates) != 1:
        raise SystemExit(f'--core-dir required: expected one directory under {base}, found {len(candidates)}')
    return candidates[0]


def runtime_path(args):
    return core_path(args) / 'lib' / f'libzlink.so.{args.core_version}'


def env_for(args, lang, runtime):
    e = os.environ.copy()
    core = runtime.parent.parent
    e.update({
        'ZLINK_CORE_SOURCE': 'release', 'ZLINK_CORE_VERSION': args.core_version,
        'ZLINK_CORE_RELEASE_VERSION': args.core_version, 'ZLINK_CORE_ALLOW_VERSION_MISMATCH': '1',
        'ZLINK_CORE_RELEASE_MODE': '1', 'ZLINK_CORE_PACKAGE_PREFIX': str(core),
        'ZLINK_CORE_PREFIX': str(core), 'CORE_LIB_DIR': str(core / 'lib'),
        'ZLINK_LIBRARY_PATH': str(runtime),
        'LD_LIBRARY_PATH': str(core / 'lib') + (':' + e['LD_LIBRARY_PATH'] if e.get('LD_LIBRARY_PATH') else ''),
        'CARGO_TARGET_DIR': e.get('CARGO_TARGET_DIR') or str(args.out / 'rust-target'),
        'CGO_CFLAGS': '-I' + str(core / 'include'),
        'CGO_LDFLAGS': '-L' + str(core / 'lib') + ' -Wl,-rpath,' + str(core / 'lib'),
    })
    if lang == 'python':
        # Python's --core-version selector rejects ZLINK_LIBRARY_PATH by design.
        e.pop('ZLINK_LIBRARY_PATH', None)
        e['PYTHONPATH'] = str(args.worktree / 'bindings/python/src') + (':' + e['PYTHONPATH'] if e.get('PYTHONPATH') else '')
    return e


def base_cmd(args, lang, role, pattern, transport, size):
    target = lang if role == 'lang' else 'c'
    root = args.worktree
    out = args.out / 'runner-artifacts' / target
    if args.suite == 'multi':
        out = args.out / 'runner-artifacts' / 'multi' / target
    suite = '_multi' if args.suite == 'multi' else ''
    argv = ['--pattern', pattern, '--transports', transport, '--msg-sizes', str(size),
            '--runs', '1', '--duration', str(args.duration), '--results-dir', str(out),
            '--results-tag', f'baseline-{lang}-{pattern}-{transport}-{size}']
    # One C build directory feeds both the C cells and the shared STREAM client
    # handed to the C++ and Rust runners. The C Multi runner accepts no other
    # build directory: it rejects any --build-dir but bindings/c/build and, with
    # --core-version, builds in bindings/c/build-release-<version> (main checks
    # that --c-build-dir is not given with --suite multi).
    c_build = args.c_build_dir or root / f'bindings/c/build-release-{args.core_version}'
    if target == 'c':
        runner = root / f'bindings/c/perf/run_benchmarks{suite}.sh'
        if args.suite == 'multi':
            # The C runner incrementally builds the selected pattern's targets.
            # The campaign changes patterns cell by cell, so reusing the first
            # pattern's build would leave later targets missing.
            return [str(runner), *argv, '--core-version', args.core_version]
        return [str(runner), *argv, '--build-dir', str(c_build), '--reuse-build', '--core-version', args.core_version]
    argv += ['--core-version', args.core_version]
    if args.suite == 'multi' and target in ('cpp', 'java', 'node', 'dotnet', 'python'):
        argv += ['--reuse-build']
    elif target in ('cpp', 'java', 'node', 'dotnet'):
        argv += ['--reuse-build']
    if target == 'go' and (root/f'bindings/go/perf/build/{"multi/perf_multi" if args.suite == "multi" else "single/perf_single"}').is_file():
        argv += ['--reuse-build']
    rust_target = Path(os.environ.get('CARGO_TARGET_DIR', str(args.out/'rust-target')))
    rust_binary = 'perf_multi_dealer_dealer_server' if args.suite == 'multi' else 'perf_pair'
    if target == 'rust' and (rust_target/'release'/rust_binary).is_file():
        argv += ['--reuse-build']
    runner = root/f'bindings/{target}/perf/run_benchmarks{suite}.sh'
    if args.suite == 'multi' and target in ENV_STREAM_CLIENT_LANGS and pattern == 'STREAM':
        return ['env', f'PERF_STREAM_CLIENT={c_build / STREAM_CLIENT_PATH}', str(runner), *argv]
    return [str(runner), *argv]


def descendants(pid):
    children = {}
    for ent in os.scandir('/proc'):
        if not ent.name.isdigit():
            continue
        try:
            stat = Path('/proc', ent.name, 'stat').read_text()
            ppid = int(stat.rsplit(')', 1)[1].split()[1])
            children.setdefault(ppid, []).append(int(ent.name))
        except (OSError, ValueError, IndexError):
            continue
    result, stack = set(), [pid]
    while stack:
        for child in children.get(stack.pop(), []):
            if child not in result:
                result.add(child)
                stack.append(child)
    return result


def parse_cpu_set(text):
    cpus = set()
    for part in filter(None, (text or '').split(',')):
        low, _, high = part.partition('-')
        cpus.update(range(int(low), int(high or low) + 1))
    return cpus


def allowed_cpus(pid):
    try:
        for line in Path('/proc', pid, 'status').read_text().splitlines():
            if line.startswith('Cpus_allowed_list:'):
                return parse_cpu_set(line.split(':', 1)[1].strip())
    except (OSError, ValueError):
        pass
    return set()


def gate_matches(excluded, ignore_cpus=frozenset()):
    found = []
    for ent in os.scandir('/proc'):
        if not ent.name.isdigit() or int(ent.name) in excluded:
            continue
        try:
            argv = [x.decode(errors='replace') for x in Path('/proc', ent.name, 'cmdline').read_bytes().split(b'\0') if x]
        except OSError:
            continue
        # A measurement is anything started from a binding perf folder (runner scripts such as
        # run_comparison.py, JVM/.NET hosts given perf paths) or a perf_* executable (ELF
        # benchmarks have no script suffix), plus the pyzmq reference benchmark.
        if any(PERF_PATH.search(x) or os.path.basename(x).startswith(('perf_', 'pyzmq_bench'))
               for x in argv) or (argv and os.path.basename(argv[0]) in BUILD_COMMANDS):
            # A sibling measurement pinned entirely inside the ignored cpuset belongs to a parallel line.
            cpus = allowed_cpus(ent.name)
            if ignore_cpus and cpus and cpus <= ignore_cpus:
                continue
            found.append(ent.name)
    return found


def load_state():
    load = float(Path('/proc/loadavg').read_text().split()[0])
    dstate = 0
    for ent in os.scandir('/proc'):
        if ent.name.isdigit():
            try:
                if Path('/proc', ent.name, 'stat').read_text().rsplit(')', 1)[1].split()[0] == 'D':
                    dstate += 1
            except (OSError, IndexError):
                pass
    return load, dstate, max(0.0, load - dstate)


def cpu_snapshot():
    cpus = {}
    for line in Path('/proc/stat').read_text().splitlines():
        if line.startswith('cpu') and line[3:4].isdigit():
            cols = line.split()
            values = [int(x) for x in cols[1:9]]
            cpus[int(cols[0][3:])] = (sum(values), values[3] + values[4])
    return cpus


def busy_cores(ignore_cpus=frozenset(), seconds=GATE_SAMPLE_SECONDS):
    """CPUs used by other processes over a short /proc/stat sample, excluding ignore_cpus."""
    before = cpu_snapshot()
    time.sleep(seconds)
    after = cpu_snapshot()
    busy = 0.0
    for cpu, (total, idle) in after.items():
        if cpu in ignore_cpus or cpu not in before:
            continue
        delta = total - before[cpu][0]
        if delta > 0:
            busy += (delta - (idle - before[cpu][1])) / delta
    return busy


def env_int(env, key, default):
    try:
        return int(env.get(key) or default)
    except ValueError:
        return default


def case_timeout_seconds(args, pattern, transport, size, env):
    if args.timeout is not None:
        return args.timeout
    if args.suite == 'single':
        return 120
    if pattern != 'PUBSUB':
        return 300
    duration = max(1, args.duration)
    latency = max(1, env_int(env, 'PERF_MULTI_LATENCY_DURATION_SECONDS', duration))
    paced = 2 * latency
    # C/C++ budget for one size, including both 60s drains.
    secure_large = transport in ('tls', 'wss') and size >= 131072
    native = (max(240, 12 * duration + 60) if secure_large else max(45, 3 * duration + 20))
    native += paced + 120
    # Rust's 64 KiB threshold also covers the large-payload budgets of Go/Python.
    script = max(90, 6 * duration + paced + 150) if size >= 65536 else 3 * duration + paced + 140
    node = max(45, 3 * duration + paced + 20) + 120
    connect_ms = env_int(env, 'PERF_MULTI_CONNECT_READY_TIMEOUT_MS',
                         env_int(env, 'PERF_CONNECT_READY_TIMEOUT_MS', 10000))
    java = duration + paced + 120 + (connect_ms + 999) // 1000
    # .NET can spend six phase waits, one catch-up wait, and one result wait in sequence.
    multi_override = env_int(env, 'PERF_MULTI_TIMEOUT_SECONDS', 0)
    dotnet_result = (multi_override or 60) + paced
    dotnet_phase = dotnet_result if multi_override else duration + paced + 75
    dotnet = 6 * dotnet_phase + latency + dotnet_result
    ready_ms = max(env_int(env, 'PERF_MULTI_SERVER_READY_TIMEOUT_MS', 10000),
                   env_int(env, 'PERF_SERVER_READY_TIMEOUT_MS', 10000))
    shutdown_ms = max(env_int(env, 'PERF_MULTI_SERVER_SHUTDOWN_TIMEOUT_MS', 5000),
                      env_int(env, 'PERF_SERVER_SHUTDOWN_TIMEOUT_MS', 5000))
    overhead = (ready_ms + connect_ms + 2 * shutdown_ms + 999) // 1000 + 60
    return max(native, script, node, java, dotnet, multi_override,
               env_int(env, 'PERF_TIMEOUT_SECONDS', 0)) + overhead


def gated_run(cmd, cwd, env, timeout, output):
    excluded = descendants(os.getpid()) | {os.getpid()}
    # Validation only, not policy: BASELINE_GATE_IGNORE_CPUS lists the cpus (and SMT siblings) of a
    # sibling measurement line so the concurrency check in doc/perf/PERF_POLICY.md can run two
    # lines at once. Parallel measurement itself is not allowed by the policy yet.
    ignore_cpus = parse_cpu_set(os.environ.get('BASELINE_GATE_IGNORE_CPUS', ''))
    while True:
        load, dstate, effective = load_state()
        busy = busy_cores(ignore_cpus)
        matches = gate_matches(excluded, ignore_cpus)
        if busy < GATE_BUSY_CORES and not matches:
            output.write(f'GATE attempt=1 start_load1={load:.2f} dstate={dstate} eff_load={effective:.2f} busy_cores={busy:.2f} matching_processes=0\n')
            output.flush()
            break
        output.write(f'WAIT attempt=1 load1={load:.2f} dstate={dstate} eff_load={effective:.2f} busy_cores={busy:.2f} matching_processes={len(matches)}\n')
        output.flush()
        time.sleep(GATE_POLL_SECONDS)
    proc = subprocess.Popen(cmd, cwd=cwd, env=env, stdout=output, stderr=subprocess.STDOUT,
                            start_new_session=True)
    try:
        rc = proc.wait(timeout=timeout)
    except subprocess.TimeoutExpired:
        # The runner starts perf binaries as children; stop the whole group so none of them
        # keeps running into the next cell (the old `timeout` wrapper signalled the group too).
        os.killpg(proc.pid, signal.SIGTERM)
        try:
            proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            os.killpg(proc.pid, signal.SIGKILL)
            proc.wait()
        rc = 124
    load, dstate, effective = load_state()
    output.write(f'GATE attempt=1 end_load1={load:.2f} dstate={dstate} eff_load={effective:.2f} exit={rc}\n')
    output.flush()
    return rc


def parse(log, rc=0):
    content = Path(log).read_text(errors='replace') if Path(log).exists() else ''
    values = {}
    invalid_latency = None
    for line in content.splitlines():
        if line.startswith('RESULT,'):
            cols = line.split(',')
            if len(cols) == 7:
                if cols[2] in ('PUBSUB', 'MULTI_PUBSUB') and cols[5] == 'latency':
                    invalid_latency = cols[6] if cols[6].startswith('invalid:') else None
                try:
                    values[cols[5]] = float(cols[6])
                except ValueError:
                    pass
    runtime = None
    for line in content.splitlines():
        if line.startswith('META,core_runtime,'):
            runtime = line.split(',', 2)[2].strip()
        elif 'Perf runtime libzlink:' in line:
            runtime = line.split('Perf runtime libzlink:', 1)[1].strip()
        elif 'Go package runtime:' in line:
            runtime = line.split('Go package runtime:', 1)[1].strip()
        elif 'Rust perf runtime:' in line:
            # bindings/rust/perf/core_runtime.sh:41 (the Multi runner prints this form).
            runtime = line.split('Rust perf runtime:', 1)[1].strip()
    start = re.search(r'GATE attempt=1 start_load1=([0-9.]+)', content)
    end = re.search(r'GATE attempt=1 end_load1=([0-9.]+)', content)
    status = '미지원' if UNSUPPORTED_RESULT.search(content) else 'failed'
    if rc != 0:
        status = 'hang' if rc == 124 else 'failed'
        values.clear()
    elif values.get('throughput') is not None:
        if invalid_latency:
            status = 'latency_invalid'
        elif values.get('latency') is not None:
            status = 'complete'
    if status == 'latency_invalid':
        values['latency'] = None
    return {'throughput': values.get('throughput'), 'latency': values.get('latency'),
            'start_load': float(start.group(1)) if start else None,
            'end_load': float(end.group(1)) if end else None, 'runtime': runtime, 'status': status}


def read_result(path):
    info = json.loads(path.read_text())
    log = path.with_suffix('.log')
    rc = info.get('returncode', 0)
    if log.exists() and (rc != 0 or info.get('status') in ('미지원', 'failed')):
        parsed = parse(log, rc)
        info.update(status=parsed['status'], throughput=parsed['throughput'],
                    latency=parsed['latency'])
    return info


def execute(args, runtime, lang, role, pattern, transport, size):
    d = result_dir(args, lang, pattern, transport, size)
    d.mkdir(parents=True, exist_ok=True)
    log, done, marker = d/f'{role}.log', d/f'{role}.json', d/f'{role}.attempted'
    if done.exists():
        return read_result(done)
    if marker.exists():
        info = {'status': 'hang', 'reason': 'prior attempt incomplete; not rerun', 'runtime': None}
        done.write_text(json.dumps(info, indent=2) + '\n')
        return info
    marker.write_text(time.strftime('%Y-%m-%dT%H:%M:%S%z') + '\n')
    cmd = base_cmd(args, lang, role, pattern, transport, size)
    with log.open('w') as output:
        output.write('COMMAND ' + json.dumps(cmd) + '\n')
        output.flush()
        env = env_for(args, lang, runtime)
        timeout = case_timeout_seconds(args, pattern, transport, size, env)
        rc = gated_run(cmd, args.worktree, env, timeout, output)
    info = parse(log, rc)
    info.update({'returncode': rc, 'runtime_expected': str(runtime), 'role': role})
    done.write_text(json.dumps(info, indent=2) + '\n')
    return info


def fmt(x, n=1):
    return '—' if x is None else f'{x:,.{n}f}'


def load_info(args, lang, pat, tr, size, role):
    p = result_dir(args, lang, pat, tr, size) / f'{role}.json'
    return read_result(p) if p.exists() else {}


def throughput_ratio(c, language):
    if c.get('status') not in THROUGHPUT_STATUSES or language.get('status') not in THROUGHPUT_STATUSES:
        return None
    baseline, measured = c.get('throughput'), language.get('throughput')
    return measured / baseline * 100 if baseline and measured is not None else None


def ratio_for(args, lang, pat, tr, size):
    c = load_info(args, lang, pat, tr, size, 'c')
    a = load_info(args, lang, pat, tr, size, 'lang')
    return throughput_ratio(c, a)


def write_report(args):
    multi = args.suite == 'multi'
    suite_label = 'Multi' if multi else 'Single'
    report_path = args.out / ('multi/report.md' if multi else 'report.md')
    lines = [f'# {suite_label} 기준값 캠페인 결과', '', '## 실행 설정', '',
             f'- worktree: `{args.worktree}`', f'- Core version: `{args.core_version}`',
             f'- Core runtime: `{runtime_path(args)}`',
             '- 각 칸은 C 1회 직후 언어 1회, runs 1. timeout은 hang으로 기록하며 재실행하지 않음.', '']
    for lang in args.langs:
        runtimes = set()
        for pat in args.patterns:
            for tr in args.transports:
                for size in args.sizes:
                    if multi and pat == 'STREAM' and size not in MULTI_STREAM_SIZES:
                        continue
                    x = load_info(args, lang, pat, tr, size, 'lang').get('runtime')
                    if x:
                        runtimes.add(x)
        lines += [f'## {lang}', '', f'- 확인된 runtime: {", ".join(f"`{x}`" for x in sorted(runtimes)) if runtimes else "사전 확인 전"}', '']
        for pat in args.patterns:
            lines += [f'### {pat}', '', '| Transport | Size | C msg/s | 언어 msg/s | 언어/C % | C latency ms | 언어 latency ms | latency 배수 | 시작 부하 C/언어 | 끝 부하 C/언어 | 상태 |',
                      '|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|']
            for tr in args.transports:
                for size in args.sizes:
                    c = load_info(args, lang, pat, tr, size, 'c')
                    a = load_info(args, lang, pat, tr, size, 'lang')
                    rv = throughput_ratio(c, a)
                    cl, al = c.get('latency'), a.get('latency')
                    lat = al/cl if al is not None and cl else None
                    state = f'{a.get("status", "미완료")}/C:{c.get("status", "미완료")}'
                    if multi and pat == 'STREAM' and size not in MULTI_STREAM_SIZES:
                        c = a = {'status': '해당 없음'}
                        state, rv, cl, al, lat = '해당 없음', None, None, None, None
                    lines.append(f'| {tr} | {size} | {fmt(c.get("throughput"))} | {fmt(a.get("throughput"))} | {fmt(rv)}% | {fmt(cl,3)} | {fmt(al,3)} | {fmt(lat,2)}× | {fmt(c.get("start_load"),2)}/{fmt(a.get("start_load"),2)} | {fmt(c.get("end_load"),2)}/{fmt(a.get("end_load"),2)} | {state} |')
            lines.append('')
        latency_summary = 'latency 배수 평균' if multi else '6칸 latency 배수 평균'
        lines += [f'### {lang} 구간 요약 (inproc 포함, 판정 제외)', '', f'| Pattern | Transport | ≤1KiB 비율 평균 | ≥4KiB 비율 최소 | {latency_summary} | 메모 |', '|---|---|---:|---:|---:|---|']
        for pat in args.patterns:
            for tr in args.transports:
                pat_sizes = [s for s in args.sizes if not (multi and pat == 'STREAM' and s not in MULTI_STREAM_SIZES)]
                small = [ratio_for(args, lang, pat, tr, s) for s in pat_sizes if s <= 1024]
                large = [ratio_for(args, lang, pat, tr, s) for s in pat_sizes if s >= 4096]
                vals = []
                for s in pat_sizes:
                    c = load_info(args, lang, pat, tr, s, 'c')
                    a = load_info(args, lang, pat, tr, s, 'lang')
                    if c.get('latency') and a.get('latency'):
                        vals.append(a['latency']/c['latency'])
                avgsmall = sum(small)/len(small) if small and all(x is not None for x in small) else None
                ming = min(large) if large and all(x is not None for x in large) else None
                avglat = sum(vals)/len(vals) if len(vals) == len(pat_sizes) and vals else None
                lines.append(f'| {pat} | {tr} | {fmt(avgsmall)}% | {fmt(ming)}% | {fmt(avglat,2)}× | {"판정 제외" if tr == "inproc" else ""} |')
        lines += ['', f'### {lang} 분류별 요약 (inproc 제외)', '', '| 분류 | ≤1KiB 최소 / 중앙값 | ≥4KiB 최소 / 중앙값 |', '|---|---:|---:|']
        groups = ([('단순', ['DEALER_DEALER', 'PUBSUB', 'STREAM']),
                   ('routed echo', ['DEALER_ROUTER_SENDSEND', 'ROUTER_ROUTER_SENDSEND']),
                   ('request/reply', ['DEALER_ROUTER_REQREP', 'ROUTER_ROUTER_REQREP'])] if multi else
                  [('단순', ['PAIR', 'PUBSUB', 'DEALER_DEALER']), ('routed', ['DEALER_ROUTER', 'ROUTER_ROUTER']),
                   ('req-reply', ['DEALER_ROUTER_REQREP', 'ROUTER_ROUTER_REQREP'])])
        for cat, pats in groups:
            band_vals = []
            for band in ([s for s in args.sizes if s <= 1024], [s for s in args.sizes if s >= 4096]):
                vals = []
                for pat in pats:
                    if pat not in args.patterns:
                        continue
                    for tr in args.transports:
                        if tr == 'inproc' or not band:
                            continue
                        # Multi STREAM has no 4096/16384 cells; judge it on the sizes it runs.
                        arr = [ratio_for(args, lang, pat, tr, s) for s in band
                               if not (multi and pat == 'STREAM' and s not in MULTI_STREAM_SIZES)]
                        if not arr:
                            continue
                        v = (sum(arr)/len(arr) if all(x is not None for x in arr) else None) if band[0] <= 1024 else (min(arr) if all(x is not None for x in arr) else None)
                        if v is not None:
                            vals.append(v)
                vals.sort()
                med = (vals[len(vals)//2] if len(vals)%2 else (vals[len(vals)//2-1]+vals[len(vals)//2])/2) if vals else None
                band_vals.append(f'{fmt(min(vals) if vals else None)}% / {fmt(med)}%')
            lines.append(f'| {cat} | {band_vals[0]} | {band_vals[1]} |')
        lines.append('')
    report_path.parent.mkdir(parents=True, exist_ok=True)
    report_path.write_text('\n'.join(lines) + '\n', encoding='utf-8')


def selected_cells(args, langs=None):
    for lang in langs or args.langs:
        for pat in args.patterns:
            for tr in args.transports:
                for size in args.sizes:
                    if args.suite == 'multi' and pat == 'STREAM' and size not in MULTI_STREAM_SIZES:
                        continue
                    yield lang, pat, tr, size


def write_toolchain(args):
    """Record which toolchains the inherited environment resolved to, for reproduction."""
    lines = [f'PATH={os.environ.get("PATH", "")}']
    for name in ('CARGO_HOME', 'RUSTUP_HOME', 'DOTNET_ROOT', 'JAVA_HOME', 'CARGO_TARGET_DIR'):
        lines.append(f'{name}={os.environ.get(name, "")}')
    for tool, flags in TOOLCHAIN:
        path = shutil.which(tool)
        if not path:
            lines.append(f'{tool}: not found')
            continue
        try:
            out = subprocess.run([path, *flags], capture_output=True, text=True, timeout=30)
            first = (out.stdout or out.stderr).strip().splitlines()
            lines.append(f'{tool}: {os.path.realpath(path)} :: {first[0] if first else "(no output)"}')
        except (OSError, subprocess.TimeoutExpired) as exc:
            lines.append(f'{tool}: {path} :: {exc}')
    (args.out / 'toolchain.txt').write_text('\n'.join(lines) + '\n')


def run_preflight(args, runtime):
    for lang in args.langs:
        preflight_pattern = MULTI_PATTERNS[0] if args.suite == 'multi' else 'PAIR'
        for tr in (('tcp',) if args.suite == 'multi' else ('tcp', 'wss')):
            if args.suite == 'single' and tr not in args.transports:
                continue
            d = result_dir(args, lang, preflight_pattern, tr, 64)
            c = execute(args, runtime, lang, 'c', preflight_pattern, tr, 64)
            a = execute(args, runtime, lang, 'lang', preflight_pattern, tr, 64)
            ratio = throughput_ratio(c, a)
            print(f'PREFLIGHT {lang} {preflight_pattern} {tr} 64 c={c.get("status")}:{fmt(c.get("throughput"))} lang={a.get("status")}:{fmt(a.get("throughput"))} ratio={fmt(ratio)}%', flush=True)
            failed_roles = [role for role, info in [('c', c), ('lang', a)]
                            if info.get('status') not in THROUGHPUT_STATUSES
                            or info.get('runtime') != str(runtime)]
            if failed_roles:
                stamp = time.strftime('%Y%m%d-%H%M%S')
                for role in failed_roles:
                    failed = args.out/'failed-preflight'/lang/tr/stamp/role
                    failed.mkdir(parents=True, exist_ok=True)
                    for suffix in ('log', 'json', 'attempted'):
                        src = d/f'{role}.{suffix}'
                        if src.exists():
                            shutil.move(str(src), str(failed/src.name))
                print(f'PREFLIGHT_FAILED {lang} {tr}; inspect {d}', flush=True)
                return 1
        write_report(args)
    return 0


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument('--out', required=True, type=Path, help='result folder')
    ap.add_argument('--worktree', type=Path, default=Path(__file__).resolve().parents[2])
    ap.add_argument('--core-dir', type=Path)
    ap.add_argument('--core-version', default='1.26.0')
    ap.add_argument('--langs', default=','.join(DEFAULT_LANGS))
    ap.add_argument('--suite', choices=('single', 'multi'), default='single')
    ap.add_argument('--patterns')
    ap.add_argument('--transports')
    ap.add_argument('--sizes')
    ap.add_argument('--duration', type=int, default=5)
    ap.add_argument('--timeout', type=int)
    ap.add_argument('--c-build-dir', type=Path)
    ap.add_argument('--preflight', action='store_true')
    ap.add_argument('--dry-run', action='store_true')
    args = ap.parse_args()
    args.out = args.out.expanduser().resolve()
    args.worktree = args.worktree.expanduser().resolve()
    args.c_build_dir = args.c_build_dir.expanduser().resolve() if args.c_build_dir else None
    if args.suite == 'multi' and args.c_build_dir:
        ap.error('--c-build-dir is Single only; the C Multi runner fixes its build directory')
    args.langs = csv_values(args.langs)
    args.patterns = csv_values(args.patterns) if args.patterns else (MULTI_PATTERNS if args.suite == 'multi' else DEFAULT_PATTERNS)
    args.transports = csv_values(args.transports) if args.transports else (MULTI_TRANSPORTS if args.suite == 'multi' else DEFAULT_TRANSPORTS)
    args.sizes = csv_values(args.sizes, int) if args.sizes else (MULTI_SIZES if args.suite == 'multi' else DEFAULT_SIZES)
    runtime = runtime_path(args)
    if args.dry_run:
        for lang, pat, tr, size in selected_cells(args):
            for role in ('c', 'lang'):
                cmd = base_cmd(args, lang, role, pat, tr, size)
                print(f'CELL {lang} {pat} {tr} {size} role={role} cwd={args.worktree}\n  {" ".join(cmd)}')
        return
    if (args.suite == 'multi' and 'STREAM' in args.patterns
            and set(args.langs) - ENV_STREAM_CLIENT_LANGS):
        stream_client = args.worktree / 'bindings/c/build' / STREAM_CLIENT_PATH
        if not stream_client.is_file() or not os.access(stream_client, os.X_OK):
            print(
                f'{stream_client}: missing or not executable; see doc/perf/PERF_POLICY.md §3 작업 폴더 표준 경로; '
                'link bindings/c/build to the C build dir',
                file=sys.stderr,
            )
            raise SystemExit(2)
    args.out.mkdir(parents=True, exist_ok=True)
    write_toolchain(args)
    if args.preflight:
        raise SystemExit(run_preflight(args, runtime))
    for lang in args.langs:
        for _, pat, tr, size in selected_cells(args, [lang]):
            # execute() returns the stored JSON when a role already finished (resume).
            c = execute(args, runtime, lang, 'c', pat, tr, size)
            a = execute(args, runtime, lang, 'lang', pat, tr, size)
            ratio = throughput_ratio(c, a)
            print(f'CELL {lang} {pat} {tr} {size} c={c.get("status")} lang={a.get("status")} ratio={fmt(ratio)}%', flush=True)
        write_report(args)
        print(f'LANG_COMPLETE {lang}', flush=True)
    write_report(args)
    print('CAMPAIGN_COMPLETE', flush=True)


if __name__ == '__main__':
    main()
