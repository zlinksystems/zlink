"""Regression tests for baseline campaign result handling."""

import importlib.util
import io
import json
import os
import re
import subprocess
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

import baseline_campaign as campaign

BINDINGS = Path(__file__).resolve().parents[1]
THROUGHPUT = 'RESULT,current,PUBSUB,tcp,64,throughput,100\n'
INVALID_LATENCY = (
    'RESULT,current,PUBSUB,tcp,64,latency,invalid:paced_drain_timeout\n'
)


class BaselineCampaignTest(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.args = SimpleNamespace(
            out=Path(temp.name),
            suite='multi',
            duration=60,
            timeout=None,
            worktree=Path(temp.name),
            core_version='1.26.0',
            core_dir=Path(temp.name),
            c_build_dir=None,
            langs=['java'],
            patterns=['PUBSUB'],
            transports=['tcp'],
            sizes=[64],
        )
        self.cell = ('java', 'PUBSUB', 'tcp', 64)
        self.directory = campaign.result_dir(self.args, *self.cell)
        self.directory.mkdir(parents=True)
        self.log = self.directory / 'lang.log'

    def test_multi_stream_requires_standard_client_before_measurement(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            (root / 'bindings/c/build/perf').mkdir(parents=True)
            args = [
                'baseline_campaign.py', '--out', str(root / 'out'), '--worktree', str(root),
                '--core-dir', str(root), '--suite', 'multi', '--langs', 'java',
                '--patterns', 'STREAM', '--transports', 'tcp', '--sizes', '64',
            ]
            with patch('sys.argv', args), patch.object(campaign, 'runtime_path', return_value=root), patch.object(
                campaign, 'execute', return_value={'status': 'complete', 'throughput': 1, 'runtime': str(root)}
            ) as execute, patch('sys.stderr', new_callable=io.StringIO) as stderr:
                with self.assertRaises(SystemExit) as raised:
                    campaign.main()
            self.assertEqual(raised.exception.code, 2)
            self.assertIn('bindings/c/build/perf/perf_stream_client', stderr.getvalue())
            self.assertIn('PERF_POLICY.md §3 작업 폴더 표준 경로', stderr.getvalue())
            self.assertIn('link bindings/c/build to the C build dir', stderr.getvalue())
            execute.assert_not_called()

    def test_multi_stream_accepts_executable_standard_client(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            client = root / 'bindings/c/build/perf/perf_stream_client'
            client.parent.mkdir(parents=True)
            client.write_text('client')
            client.chmod(0o755)
            args = [
                'baseline_campaign.py', '--out', str(root / 'out'), '--worktree', str(root),
                '--core-dir', str(root), '--suite', 'multi', '--langs', 'java',
                '--patterns', 'STREAM', '--transports', 'tcp', '--sizes', '64',
            ]
            with patch('sys.argv', args), patch.object(campaign, 'runtime_path', return_value=root), patch.object(
                campaign, 'execute', return_value={'status': 'complete', 'throughput': 1}
            ) as execute, patch.object(campaign, 'write_toolchain'), patch.object(
                campaign, 'write_report'
            ), patch.object(campaign, 'gated_run'), patch('builtins.print'):
                campaign.main()
            execute.assert_called()

    def test_multi_stream_preflight_requires_standard_client_before_measurement(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            (root / 'bindings/c/build/perf').mkdir(parents=True)
            args = [
                'baseline_campaign.py', '--out', str(root / 'out'), '--worktree', str(root),
                '--core-dir', str(root), '--suite', 'multi', '--langs', 'java',
                '--patterns', 'STREAM', '--preflight',
            ]
            with patch('sys.argv', args), patch.object(campaign, 'runtime_path', return_value=root), patch.object(
                campaign, 'execute'
            ) as execute, patch('sys.stderr', new_callable=io.StringIO) as stderr:
                with self.assertRaises(SystemExit) as raised:
                    campaign.main()
            self.assertEqual(raised.exception.code, 2)
            self.assertIn('perf_stream_client', stderr.getvalue())
            execute.assert_not_called()

    def test_only_explicit_unsupported_results_are_classified_as_unsupported(self):
        for message, expected in (
            ('    Testing tcp: unsupported Done\n- unsupported: 0\n', '미지원'),
            ('UNSUPPORTED,current,PUBSUB,tcp\n', '미지원'),
            ('- unsupported: 10\n', '미지원'),
            ('Error: --clean is not supported by Python perf.\n', 'failed'),
            ('Error: unsupported pattern: PUBSUB\n', 'failed'),
            ('SKIP,current,PUBSUB,tcp,memory_guard:clients=100\n', 'failed'),
        ):
            with self.subTest(message=message):
                self.log.write_text(message)
                self.assertEqual(campaign.parse(self.log)['status'], expected)

    def test_resume_recovers_invalid_latency_and_uses_its_throughput_in_report(self):
        self.log.write_text(THROUGHPUT + INVALID_LATENCY)
        (self.directory / 'lang.json').write_text(
            json.dumps({'status': '미지원', 'throughput': 100, 'latency': None, 'returncode': 0})
        )
        (self.directory / 'c.json').write_text(
            json.dumps({'status': 'complete', 'throughput': 200, 'latency': 0.1})
        )
        with patch.object(campaign, 'gated_run') as run:
            info = campaign.execute(self.args, Path('/core'), 'java', 'lang', 'PUBSUB', 'tcp', 64)
            run.assert_not_called()
        self.assertEqual(info['status'], 'latency_invalid')
        self.assertIsNone(info['latency'])
        self.assertEqual(campaign.ratio_for(self.args, *self.cell), 50)
        campaign.write_report(self.args)
        report = (self.args.out / 'multi/report.md').read_text()
        self.assertIn('50.0%', report)
        self.assertIn('latency_invalid/C:complete', report)

    def test_invalid_latency_without_throughput_and_hangs_are_not_usable(self):
        self.log.write_text(INVALID_LATENCY)
        self.assertEqual(campaign.parse(self.log)['status'], 'failed')
        self.log.write_text(THROUGHPUT + INVALID_LATENCY)
        (self.directory / 'lang.json').write_text(
            json.dumps({'status': 'hang', 'throughput': 100, 'returncode': 124})
        )
        (self.directory / 'c.json').write_text(
            json.dumps({'status': 'complete', 'throughput': 200, 'latency': 0.1})
        )
        self.assertIsNone(campaign.ratio_for(self.args, *self.cell))

    def test_fresh_results_respect_runner_exit(self):
        for returncode, expected in ((1, 'failed'), (0, 'latency_invalid'), (124, 'hang')):
            with self.subTest(returncode=returncode):
                role = 'lang'
                for suffix in ('json', 'attempted'):
                    (self.directory / f'{role}.{suffix}').unlink(missing_ok=True)

                def run_case(_cmd, _cwd, _env, _timeout, output):
                    output.write(THROUGHPUT + INVALID_LATENCY)
                    return returncode

                with patch.object(campaign, 'gated_run', side_effect=run_case):
                    result = campaign.execute(
                        self.args, Path('/core'), 'java', role, 'PUBSUB', 'tcp', 64
                    )
                self.assertEqual(result['status'], expected)
                self.assertEqual(result['throughput'], 100 if returncode == 0 else None)
                stored = json.loads((self.directory / f'{role}.json').read_text())
                self.assertEqual(stored['status'], expected)
                self.assertEqual(campaign.read_result(self.directory / f'{role}.json')['status'], expected)

    def test_active_drain_cap_produces_no_throughput(self):
        for result_lines in ('', THROUGHPUT + INVALID_LATENCY):
            with self.subTest(result_lines=result_lines):
                for suffix in ('json', 'attempted'):
                    (self.directory / f'lang.{suffix}').unlink(missing_ok=True)

                def run_case(_cmd, _cwd, _env, _timeout, output):
                    output.write(result_lines + 'Error: PUBSUB active drain timed out\n')
                    return 1

                with patch.object(campaign, 'gated_run', side_effect=run_case):
                    result = campaign.execute(
                        self.args, Path('/core'), 'java', 'lang', 'PUBSUB', 'tcp', 64
                    )
                self.assertEqual(result['returncode'], 1)
                self.assertEqual(result['status'], 'failed')
                self.assertIsNone(result['throughput'])
                self.assertIsNone(result['latency'])

    def test_empty_multi_latency_keeps_active_throughput(self):
        for pattern in campaign.MULTI_PATTERNS:
            with self.subTest(pattern=pattern):
                self.log.write_text(
                    f'RESULT,current,{pattern},tcp,64,throughput,100\n'
                    f'RESULT,current,{pattern},tcp,64,latency,invalid:no_latency_samples\n'
                )
                result = campaign.parse(self.log)
                self.assertEqual(result['status'], 'latency_invalid')
                self.assertEqual(result['throughput'], 100)
                self.assertIsNone(result['latency'])

    def test_pubsub_budget_uses_one_settle_and_one_latency_window(self):
        # Six sequential phase waits, one result wait and 90s of process overhead.
        for override in (None, 1000):
            env = {'PERF_MULTI_LATENCY_DURATION_SECONDS': '30'}
            if override:
                env['PERF_MULTI_TIMEOUT_SECONDS'] = str(override)
            result = (override or 60) + 30.5
            phase = result if override else self.args.duration + 30.5 + 75
            self.assertEqual(
                campaign.case_timeout_seconds(self.args, 'PUBSUB', 'tcp', 64, env),
                6 * phase + result + 90,
            )

    def test_pubsub_timeout_covers_sequential_dotnet_waits(self):
        runner = (BINDINGS / 'dotnet/perf/multi/run_benchmarks.sh').read_text(encoding='utf-8')
        forwarding = re.search(r'^forward_one_way_phases\(\) \{.*?^}', runner, re.M | re.S).group()
        assignments = [
            line for line in runner.splitlines()
            if line.startswith(('RESULT_TIMEOUT_SECONDS=', 'CASE_TIMEOUT_SECONDS='))
        ]
        # Capture each wait's actual argument while supplying the control tokens.
        probe = r'''exec 3>&1
wait_for_phase_token() {
    printf '%s\n' "$3" >&3
    printf '%s\n' "$2"
}
wait_for_client_done_line() { printf '%s\n' "$3"; }
write_control_line() { :; }
forward_one_way_phases
printf '%s\n' "$(( CASE_TIMEOUT_SECONDS * 1000 ))"
'''
        for transport, size, override in (('tcp', 64, None), ('wss', 131072, '1000')):
            with self.subTest(transport=transport, override=override):
                env = {'PERF_MULTI_LATENCY_DURATION_SECONDS': '60'}
                if override is not None:
                    env['PERF_MULTI_TIMEOUT_SECONDS'] = override
                shell_env = dict(env, DURATION=str(self.args.duration),
                                 LATENCY_DURATION=env['PERF_MULTI_LATENCY_DURATION_SECONDS'],
                                 pattern='PUBSUB', size=str(size))
                waits = subprocess.check_output(
                    ['bash', '-e', '-c', '\n'.join([*assignments, forwarding, probe])],
                    env=shell_env, text=True,
                )
                self.assertEqual(len(waits.splitlines()), 7)
                runner_budget = sum(map(int, waits.splitlines())) / 1000
                self.assertGreater(
                    campaign.case_timeout_seconds(self.args, 'PUBSUB', transport, size, env),
                    runner_budget,
                )

    def test_pubsub_timeout_covers_large_tls_runner_budget(self):
        spec = importlib.util.spec_from_file_location(
            'c_multi_runner', BINDINGS / 'c/perf/run_comparison.py',
        )
        runner = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(runner)
        self.args.duration = 600
        env = {'PERF_MULTI_LATENCY_DURATION_SECONDS': '1'}
        server = Mock(
            stdin=io.StringIO(),
            stdout=io.StringIO('READY,tls://127.0.0.1:5555\n'),
            stderr=io.StringIO(),
            returncode=None,
        )
        server.poll.side_effect = lambda: server.returncode
        server.wait.side_effect = lambda **_: setattr(server, 'returncode', 0) or 0
        with patch.dict(os.environ, dict(env, PERF_DURATION_SECONDS=str(self.args.duration)), clear=True), (
            patch.object(runner.subprocess, 'Popen', return_value=server)
        ), patch.object(runner, 'run_command_with_metrics', return_value={}) as run:
            runner.run_sizes_test_split('server', 'client', 'current', 'tls', [131072], 'PUBSUB')
        run.assert_called_once()
        runner_budget = run.call_args.args[2]
        secure = campaign.case_timeout_seconds(self.args, 'PUBSUB', 'tls', 131072, env)
        plain = campaign.case_timeout_seconds(self.args, 'PUBSUB', 'tcp', 131072, env)
        self.assertGreater(secure, runner_budget + 60)
        self.assertGreater(secure, plain)


if __name__ == '__main__':
    unittest.main()
