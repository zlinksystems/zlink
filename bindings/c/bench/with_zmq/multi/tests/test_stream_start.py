import importlib.util
import os
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch


spec = importlib.util.spec_from_file_location(
    "comparison", Path(__file__).resolve().parents[1] / "run_comparison.py"
)
comparison = importlib.util.module_from_spec(spec)
spec.loader.exec_module(comparison)


class QueueLimitTests(unittest.TestCase):
    @patch.object(comparison, "run_single_test")
    def test_measured_limits_must_match_probe(self, run):
        limits = {"server": [128, 256], "client": [256, 128]}

        def measure(*args, **kwargs):
            kwargs["limits"].update(limits, server=[129, 256])
            return {"parsed": {"tcp|64|throughput": 100.0}}

        run.side_effect = measure
        self.assertEqual(
            comparison.collect_data(
                "zlink", "MULTI_DEALER_DEALER", 1, ["tcp"], 0,
                msg_sizes=[64], limits=limits, announce=False, show_progress=False,
            ),
            ({}, [("MULTI_DEALER_DEALER", "zlink", "tcp", 64, "applied_hwm_changed")]),
        )
        self.assertEqual(limits["server"], [128, 256])

    def test_unattached_limit_is_ignored(self):
        unattached = "AUTO_HWM_DETAIL,pattern=PUBSUB,sndhwm=4096000,rcvhwm=4096000"
        starts, ends = {}, {}
        comparison.capture_limits(unattached, "server", starts, ends, {}, "MULTI_PUBSUB")
        self.assertEqual(starts, {})
        comparison.capture_limits("ZLINK_START_HWM,1048576,1048576", "server", starts, ends, {}, "MULTI_PUBSUB")
        comparison.capture_limits("ZLINK_MIXED_HWM,4096000,4096000", "server", starts, ends, {}, "MULTI_PUBSUB")
        self.assertEqual(starts, {"server": [1048576, 1048576]})
        self.assertNotEqual(starts, ends)


@unittest.skipIf(os.name == "nt", "requires a platform with selectable subprocess pipes")
class StreamStartTests(unittest.TestCase):
    def test_control_records_after_debug_output_in_same_pipe_write(self):
        with tempfile.TemporaryDirectory() as root:
            server = Path(root) / "server"
            client = Path(root) / "client"
            server.write_text(
                f"#!{sys.executable}\n"
                "import os, sys\n"
                "print('READY,tcp://127.0.0.1:12345', flush=True)\n"
                "assert sys.stdin.readline() == 'START,64\\n'\n"
                '''os.write(1, b"server debug\\nSERVER_START_READY,64\\n")\n'''
                "sys.stdin.readline()\n",
                encoding="utf-8",
            )
            client.write_text(
                f"#!{sys.executable}\n"
                "import os, sys\n"
                '''os.write(1, b"client debug\\nCLIENT_READY,64\\n")\n'''
                "assert sys.stdin.readline() == 'START,64\\n'\n"
                "print('RESULT,current,MULTI_STREAM,tcp,64,throughput,1')\n"
                "print('RESULT,current,MULTI_STREAM,tcp,64,latency,1')\n",
                encoding="utf-8",
            )
            server.chmod(0o755)
            client.chmod(0o755)
            outcome = comparison.run_split_server_client_test(
                str(server), str(client), "zlink", "tcp", "MULTI_STREAM", 64, {64},
                2.0, 2000, 2000,
            )
            self.assertFalse(outcome["timed_out"], outcome)
            self.assertEqual(outcome["returncode"], 0, outcome)
            self.assertEqual(outcome["parsed"], {
                "tcp|64|throughput": 1.0,
                "tcp|64|latency": 1.0,
            })

    def test_one_way_phase_feedback_and_invalid_latency(self):
        self.run_one_way("4,5", "")

    def test_limit_that_changes_during_the_run_fails(self):
        self.run_one_way("4,6", "applied_hwm_changed")

    @patch.object(comparison, "read_layout", return_value=("test", 8, 20, 3, 9))
    def run_one_way(self, client_end, error, _layout):
        with tempfile.TemporaryDirectory() as root:
            server = Path(root) / "server"
            client = Path(root) / "client"
            server.write_text(
                f"#!{sys.executable}\n"
                "import sys\n"
                "import os\n"
                "assert os.environ['PERF_MULTI_SNDHWM'] == '2'\n"
                "assert os.environ['PERF_MULTI_RCVHWM'] == '3'\n"
                "print('LIBZMQ_HWM,2,3')\n"
                "print('READY,tcp://127.0.0.1:12345', flush=True)\n"
                "assert sys.stdin.readline() == 'START,64\\n'\n"
                "print('PHASE_DRAINED,64,100', flush=True)\n"
                "print('RESULT,libzmq,DEALER_DEALER,tcp,64,throughput,20')\n"
                "print('RESULT,libzmq,DEALER_DEALER,tcp,64,bandwidth,0.00128')\n"
                "for metric in ('latency', 'latency_p95', 'latency_p99'):\n"
                "    print(f'RESULT,libzmq,DEALER_DEALER,tcp,64,{metric},invalid:paced_drain_timeout')\n"
                "print('PHASE_COMPLETE,64,80', flush=True)\n"
                "assert sys.stdin.readline() == 'STOP\\n'\n"
                "print('LIBZMQ_END_HWM,2,3')\n",
                encoding="utf-8",
            )
            client.write_text(
                f"#!{sys.executable}\n"
                "import sys\n"
                "import os\n"
                "assert os.environ['PERF_MULTI_SNDHWM'] == '4'\n"
                "assert os.environ['PERF_MULTI_RCVHWM'] == '5'\n"
                "print('LIBZMQ_HWM,4,5')\n"
                "print('CLIENT_READY,64', flush=True)\n"
                "assert sys.stdin.readline() == 'START,64\\n'\n"
                "assert sys.stdin.readline() == 'PHASE_PACED,64,100\\n'\n"
                "assert sys.stdin.readline() == 'PHASE_COMPLETE,64,80\\n'\n"
                "print('CLIENT_DONE,64', flush=True)\n"
                f"print('LIBZMQ_END_HWM,{client_end}')\n",
                encoding="utf-8",
            )
            server.chmod(0o755)
            client.chmod(0o755)

            outcome = comparison.run_split_server_client_test(
                str(server), str(client), "libzmq", "tcp", "MULTI_DEALER_DEALER",
                64, {64}, 2.0, 2000, 2000,
                limits={"server": [161, 249], "client": [320, 479]},
            )
            self.assertEqual(outcome["error"], error, outcome)
            self.assertFalse(outcome["timed_out"], outcome)
            self.assertEqual(outcome["returncode"], 0, outcome)
            self.assertEqual(outcome["parsed"], {
                "tcp|64|throughput": 20.0,
                "tcp|64|bandwidth": 0.00128,
                "tcp|64|latency": "invalid:paced_drain_timeout",
                "tcp|64|latency_p95": "invalid:paced_drain_timeout",
                "tcp|64|latency_p99": "invalid:paced_drain_timeout",
            })


if __name__ == "__main__":
    unittest.main()
