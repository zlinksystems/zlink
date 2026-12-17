import importlib.util
import os
from pathlib import Path
import sys
import tempfile
import unittest


spec = importlib.util.spec_from_file_location(
    "comparison", Path(__file__).resolve().parents[1] / "run_comparison.py"
)
comparison = importlib.util.module_from_spec(spec)
spec.loader.exec_module(comparison)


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
                2.0, 2000, 2000, 0, 1,
            )
            self.assertFalse(outcome["timed_out"], outcome)
            self.assertEqual(outcome["returncode"], 0, outcome)
            self.assertEqual(outcome["parsed"], {
                "tcp|64|throughput": 1.0,
                "tcp|64|latency": 1.0,
            })


if __name__ == "__main__":
    unittest.main()
