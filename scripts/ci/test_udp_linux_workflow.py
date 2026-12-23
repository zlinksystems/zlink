"""Checks the path filters of udp-linux.yml: a push to main must cover every pull request path (#85)."""

import re
import subprocess
import unittest
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
WORKFLOW = REPO / ".github" / "workflows" / "udp-linux.yml"


def paths(event):
    text = WORKFLOW.read_text(encoding="utf-8")
    body = re.search(rf"^  {event}:\n((?:    .*\n)+)", text, re.M).group(1)
    return re.findall(r'^      - "(.+)"$', body, re.M)


class PathFilterTest(unittest.TestCase):
    def test_push_covers_every_pull_request_path(self):
        pull_request = paths("pull_request")
        self.assertTrue(pull_request)
        self.assertEqual([], [path for path in pull_request if path not in paths("push")])

    def test_every_path_matches_a_tracked_file(self):
        # A renamed file would silently stop selecting the workflow.
        patterns = [f":(glob){path}" for path in paths("push")]
        listed = subprocess.run(["git", "ls-files", "--error-unmatch", "--", *patterns], cwd=REPO,
                                capture_output=True, text=True)
        self.assertEqual("", listed.stderr)


if __name__ == "__main__":
    unittest.main()
