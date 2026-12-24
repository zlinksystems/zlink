#!/usr/bin/env python3
"""Runs each selected test alone, with a long limit, and keeps the stacks of what hangs or dies.

  run_tests.py targets                                programs the selected tests need
  run_tests.py run <tests.json> <group> <out dir>      runs one group

Every test runs as it is ("stock"), then with the named change of each mode below. Diagnosis only.
"""
import json
import os
import pathlib
import re
import resource
import signal
import subprocess
import sys
import time

P = 'test_cpp_framework_'
GROUPS = {
    'bind': [P + n for n in (
        'same_node_duplicate_bind', 'remote_duplicate_bind_replacement', 'bind_missing_authority',
        'bind_stale_location', 'same_node_duplicate_bind_reject',
        'same_node_duplicate_bind_bound_standard_error',
        'same_node_duplicate_bind_bound_nonstandard_error', 'startup_dependencies', 'metric_provider')],
    'host': [P + n for n in (
        'host_lifecycle', 'relocated_actor_shutdown', 'relocated_aggregate_shutdown',
        'relocation_missing_source', 'm6c_runtime', 'mesh_snapshot_semantics',
        'same_owner_actor_control', 'shared_serial_turn', 'preparation_terminal_order')],
    'spot': [P + n for n in (
        'spot_host_relocation', 'actor_join_relocation_policy', 'spot_subscribe',
        'instance_spot_activation', 'dispatch_failure_flow', 'spot_handler_failure_flow',
        'store_location_resolvers', 'location_runtime')],
    'rest': [P + n for n in (
        'execution', 'deferred_coroutine_gate', 'state_lane', 'serial_executor_layers',
        'poll_interval_wait', 'envelope_allocations', 'reply_codec_cost', 'actor_handoff_alloc',
        'route_mesh_placement_conformance', 'message_flow', 'telemetry_retire_preserves_pending',
        'telemetry_captured_snapshots', 'telemetry_failure_roles')]
        + [P + f'spot_close_conformance_shard_{i}' for i in range(8)]
        + ['test_cpp_stream_connector', 'test_connector_lifecycle_refused']
        + [P + 'udp_token_fallback_' + n for n in (
            'udp_kind6', 'udp_kind6_prefix', 'udp_compress', 'tls_contract', 'tls_udp_replay',
            'tls_reliable_replay', 'tls_udp_after_close', 'tls_reliable_after_close',
            'wss_udp_replay', 'wss_reliable_replay', 'wss_udp_after_close',
            'wss_reliable_after_close')],
}
PROGRAMS = ['connector/test_connector_lifecycle', 'test_cpp_stream_connector',
            'zlink_cpp_framework_mesh_node_vertical_test'] + [P + n for n in (
                'actor_gateway', 'actor_join_relocation_policy', 'client_server_runtime',
                'dispatch_failure_flow', 'envelope_allocations', 'execution', 'host_lifecycle',
                'instance_spot_activation', 'location_runtime', 'm6c_runtime', 'message_flow',
                'metric_provider', 'poll_interval_wait', 'preparation_terminal_order',
                'reply_codec_cost', 'route_mesh_placement_conformance', 'same_node_duplicate_bind',
                'serial_executor_layers', 'shared_serial_turn', 'spot_close_conformance',
                'spot_host_relocation', 'spot_subscribe', 'startup_dependencies', 'state_lane',
                'store_location_resolvers', 'udp_token_fallback')]
# Changes besides the std::function one, for the tests that have such a candidate.
EXTRA = {
    P + 'serial_executor_layers': {'hold-gate': {'ZLINK_TRIAGE': 'hold-gate'}},
    'test_connector_lifecycle_refused': {'close-reservation': {'ZLINK_TRIAGE': 'close-reservation'}},
    'test_cpp_stream_connector': {'close-reservation': {'ZLINK_TRIAGE': 'close-reservation'}},
}
FN_MOVE = {'fn-move-empties': {'ZLINK_TRIAGE_FN_MOVE': '1'}}
LIMIT = 180
EARLY_STACK = 45
CASE_LIMIT = 30
BUDGET = 110 * 60
HERE = pathlib.Path(__file__).resolve().parent


def load(path):
    tests = {}
    for test in json.load(open(path))['tests']:
        properties = {p['name']: p['value'] for p in test.get('properties', [])}
        tests[test['name']] = (test.get('command'), properties)
    return tests


def selected(tests):
    names = [n for group in GROUPS.values() for n in group]
    unknown = [n for n in names if n not in tests]
    if unknown:
        raise SystemExit(f'not registered: {unknown}')
    return names


def modes(name):
    result = {'stock': {}}
    if 'udp_token_fallback' in name:
        core = next(pathlib.Path('.artifacts/framework-cpp-ci/install/zlink-core').glob('*/lib')).resolve()
        found = {'DYLD_LIBRARY_PATH': str(core), 'TRIAGE_DYLD_LIBRARY_PATH': str(core)}
        return {**result, 'dylib-found': found, 'dylib-found+fn-move-empties': {**found, **FN_MOVE['fn-move-empties']}}
    result.update(FN_MOVE)
    for key, value in EXTRA.get(name, {}).items():
        result[key] = value
        result[key + '+fn-move-empties'] = {**value, **FN_MOVE['fn-move-empties']}
    return result


def descendants(pid):
    table = subprocess.run(['ps', '-axo', 'pid=,ppid='], capture_output=True, text=True).stdout
    children = {}
    for line in table.splitlines():
        child, parent = map(int, line.split())
        children.setdefault(parent, []).append(child)
    found, queue = [], [pid]
    while queue:
        current = queue.pop()
        found.append(current)
        queue += children.get(current, [])
    return found


def execute(command, environment, cwd, limit, stem, early=None):
    """Returns (status, seconds). The output goes to <stem>.log, stacks to <stem>.stack-*."""
    log = open(f'{stem}.log', 'wb')
    started = time.monotonic()
    process = subprocess.Popen(command, env={**os.environ, **environment}, cwd=cwd, stdout=log,
                               stderr=subprocess.STDOUT, stdin=subprocess.DEVNULL, start_new_session=True)
    points = ([('early', early)] if early else []) + [('late', limit)]
    for label, at in points:
        try:
            code = process.wait(max(0.0, at - (time.monotonic() - started)))
        except subprocess.TimeoutExpired:
            for pid in descendants(process.pid):
                subprocess.run(['bash', str(HERE / 'stacks.sh'), 'attach', str(pid),
                                f'{stem}.stack-{label}-{pid}.txt'], stdout=subprocess.DEVNULL)
            if label != 'late':
                continue
            for pid in reversed(descendants(process.pid)):
                try:
                    os.kill(pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
            process.wait()
            return 'HANG', time.monotonic() - started
        seconds = time.monotonic() - started
        if code < 0:
            return 'CRASH ' + signal.Signals(-code).name, seconds
        return ('pass' if code == 0 else f'fail {code}'), seconds
    raise AssertionError


def summary_line(path):
    text = pathlib.Path(path).read_text(errors='replace')
    keep = [l for l in text.splitlines()
            if re.search(r'^\[  FAILED  \] \S+\.\S+ \(|: Failure$|libc\+\+abi|dyld|failed|passed=0', l)]
    return ' / '.join(line[-160:] for line in keep[:3]).replace('|', ' ')


def split_cases(command, environment, cwd, stem, results, name, mode, deadline):
    """A hung or dead gtest case hides the ones after it, so run every case alone."""
    listing = subprocess.run(command + ['--gtest_list_tests'], env={**os.environ, **environment}, cwd=cwd,
                             capture_output=True, text=True, timeout=60).stdout
    suite, cases = '', []
    for line in listing.splitlines():
        if re.match(r'^\S+\.(\s|$)', line):
            suite = line.split()[0]
        elif line.startswith('  ') and suite:
            cases.append(suite + line.split()[0])
    started = time.monotonic()
    for index, case in enumerate(cases):
        if time.monotonic() - started > 420 or time.monotonic() > deadline:
            results.append((name, mode, f'(split stopped at {index}/{len(cases)})', '', 0.0, ''))
            break
        path = f'{stem}.case-{index:03}'
        status, seconds = execute(command + [f'--gtest_filter={case}'], environment, cwd, CASE_LIMIT, path)
        if status == 'pass':
            os.unlink(path + '.log')
            continue
        results.append((name, mode, case, status, seconds, summary_line(path + '.log')))
    results.append((name, mode, f'(split ran {len(cases)} cases)', '', 0.0, ''))


def run(tests, group, out):
    out.mkdir(parents=True, exist_ok=True)
    soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
    if soft != resource.RLIM_INFINITY and soft < 10240:
        resource.setrlimit(resource.RLIMIT_NOFILE, (10240, hard))
    results, splits = [], []
    deadline = time.monotonic() + BUDGET
    for name in GROUPS[group]:
        command, properties = tests[name]
        cwd = properties.get('WORKING_DIRECTORY')
        registered = dict(e.split('=', 1) for e in properties.get('ENVIRONMENT', []))
        if not command or not os.path.exists(command[0]):
            results.append((name, '-', '', 'NOT BUILT', 0.0, ''))
            continue
        for mode, change in modes(name).items():
            environment = {**registered, **change}
            attempts = 1
            while attempts <= 3:
                stem = str(out / f'{name}.{mode}.{attempts}')
                status, seconds = execute(command, environment, cwd, LIMIT, stem, EARLY_STACK)
                results.append((name, mode, f'run {attempts}', status, seconds, summary_line(stem + '.log')))
                print(name, mode, attempts, status, f'{seconds:.1f}s', flush=True)
                if status.startswith('CRASH') and attempts == 1 and 'udp_token' not in name:
                    subprocess.run(['bash', str(HERE / 'stacks.sh'), 'run', '120', f'{stem}.stack-crash.txt',
                                    *command], env={**os.environ, **environment}, cwd=cwd,
                                   stdout=subprocess.DEVNULL)
                if status == 'HANG' or seconds > 40:
                    break
                attempts += 1
            text = pathlib.Path(stem + '.log').read_text(errors='replace')
            if status != 'pass' and '[ RUN      ]' in text:
                splits.append((command, environment, cwd, str(out / f'{name}.{mode}'), results, name, mode))
            write(results, out)
    for split in splits:
        split_cases(*split, deadline)
        write(results, out)


ALONE = {'queue-only': {'ZLINK_TRIAGE_FN_MOVE_QUEUE': '1'}}
LANE = {'lane-only': {'ZLINK_TRIAGE_FN_MOVE_LANE': '1'},
        'queue+lane': {'ZLINK_TRIAGE_FN_MOVE_LANE': '1', 'ZLINK_TRIAGE_FN_MOVE_QUEUE': '1'}}
MOVED = GROUPS['bind'] + GROUPS['host'] + GROUPS['spot'] + [
    n for n in GROUPS['rest'] if 'spot_close' in n or n in (
        P + 'execution', P + 'deferred_coroutine_gate', P + 'state_lane',
        P + 'route_mesh_placement_conformance')]
SHARD = P + 'spot_close_conformance_shard_0'
# name, gtest filter, modes, repetitions, seconds
DETAIL = [
    (P + 'preparation_terminal_order', None, {'stock': {}, **ALONE}, 30, 10),
    (SHARD, 'ZLinkFrameworkSpotCloseConformance.ShutdownDeadlineCancelsClosingCleanup',
     {'fn-move-empties': {**FN_MOVE['fn-move-empties'], 'ZLINK_CPP_HOST_STOP_TRACE': '1'}}, 40, 30),
    (SHARD, 'ZLinkFrameworkSpotCloseConformance.CommandDeadlineUtcConversionPreservesRange', {'stock': {}}, 3, 30),
    (SHARD, 'ZLinkFrameworkSpotReincarnateConformance.*', FN_MOVE, 5, 120),
    (P + 'actor_handoff_alloc', None, {'stock': {}}, 40, 30),
    (P + 'poll_interval_wait', None, {'stock': {}}, 20, 30),
    (P + 'location_runtime', None, FN_MOVE, 10, 60),
]


def run_second(tests, group, out):
    """Second batch: which file holds the cause, and how often the unsteady ones fail."""
    out.mkdir(parents=True, exist_ok=True)
    results, splits = [], []
    if group == 'detail':
        plan = DETAIL
    else:
        part = MOVED[0::2] if group == 'queue-a' else MOVED[1::2]
        plan = [(n, None, {**ALONE, **(LANE if n == P + 'state_lane' else {})}, 3, 60) for n in part]
    for name, case, choice, count, limit in plan:
        command, properties = tests[name]
        cwd = properties.get('WORKING_DIRECTORY')
        registered = dict(e.split('=', 1) for e in properties.get('ENVIRONMENT', []))
        command = list(command)
        if case:
            registered = {k: v for k, v in registered.items() if not k.startswith('GTEST_')}
            command = [command[0], f'--gtest_filter={case}']
        label = f'{name}:{case.split(".")[1].replace("*", "all")}' if case else name
        for mode, change in choice.items():
            environment = {**registered, **change}
            for attempt in range(1, count + 1):
                stem = str(out / f'{label.replace(":", ".")}.{mode}.{attempt}')
                status, seconds = execute(command, environment, cwd, limit, stem)
                results.append((label, mode, f'run {attempt}', status, seconds, summary_line(stem + '.log')))
                print(label, mode, attempt, status, f'{seconds:.1f}s', flush=True)
                if status == 'HANG' and count <= 3:
                    break
            for flow in pathlib.Path(cwd).glob('*.flow'):
                flow.replace(out / f'{label.replace(":", ".")}.{mode}.{flow.name}')
            if group != 'detail' and status != 'pass' and '[ RUN      ]' in pathlib.Path(stem + '.log').read_text(errors='replace'):
                splits.append((command, environment, cwd, str(out / f'{name}.{mode}'), results, name, mode))
            write(results, out)
    for split in splits:
        split_cases(*split, time.monotonic() + 1200)
        write(results, out)


def write(results, out):
    lines = ['| test | mode | run | result | seconds | first lines |', '|---|---|---|---|---|---|']
    lines += [f'| {n} | {m} | {c} | {s} | {t:.1f} | {d} |' for n, m, c, s, t, d in results]
    (out / 'results.md').write_text('\n'.join(lines) + '\n')


def main():
    if sys.argv[1] == 'targets':
        print('\n'.join(PROGRAMS))
        return
    tests = load(sys.argv[2])
    selected(tests)
    (run if sys.argv[3] in GROUPS else run_second)(tests, sys.argv[3], pathlib.Path(sys.argv[4]).resolve())


if __name__ == '__main__':
    main()
