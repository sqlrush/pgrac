#!/usr/bin/env python3
"""Exercise the pre-push hook using a temporary repository and local remote."""

import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

SCRIPTS = Path(__file__).resolve().parent


class PushPrivacyTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.repo = Path(tmp.name) / "work"
        self.repo.mkdir()
        self.run_git("init", "-q", "-b", "main")
        self.run_git("config", "user.name", "Fixture")
        self.run_git("config", "user.email", "fixture@example.invalid")
        self.run_git("config", "core.hooksPath", str(SCRIPTS / "hooks"))
        self.run_git("init", "--bare", "-q", str(Path(tmp.name) / "remote.git"))
        self.run_git("remote", "add", "origin", str(Path(tmp.name) / "remote.git"))
        self.commit("usage.txt", "Public user instructions.", "Initial instructions")
        self.run_git("push", "-q", "origin", "main")

    def run_git(self, *args, ok=True):
        result = subprocess.run(["git", *args], cwd=self.repo, capture_output=True)
        self.assertEqual(result.returncode == 0, ok, result.stderr.decode(errors="replace"))
        return result

    def commit(self, name, text, subject):
        path = self.repo / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text)
        self.run_git("add", "--", name)
        self.run_git("commit", "-qm", subject)

    def test_removed_intermediate_content_still_blocks_new_branch(self):
        self.commit("usage.txt", "docs/" + "plans/example.md", "Update text")
        self.commit("usage.txt", "Clean text.", "Replace text")
        result = self.run_git("push", "origin", "HEAD:refs/heads/preview", ok=False)
        self.assertIn(b"private directory", result.stderr)
        self.assertFalse(self.run_git("ls-remote", "origin", "refs/heads/preview").stdout)

    def test_message_and_filename_are_checked(self):
        self.commit("work/" + "QUEUE" + "-CC.md", "", "See E-rul" + "ing-0000-example.md")
        result = self.run_git("push", "origin", "main", ok=False)
        self.assertIn(b"message", result.stderr)
        self.assertIn(b"path", result.stderr)

    def test_standalone_decision_filename_is_checked(self):
        self.commit("usage.txt", "See rul" + "ing-review.md", "Update instructions")
        result = self.run_git("push", "origin", "main", ok=False)
        self.assertIn(b"coordination filename", result.stderr)

    def test_tree_and_annotated_tag(self):
        subprocess.run([sys.executable, str(SCRIPTS / "check-push-privacy.py"), "--tree", "HEAD"],
                       cwd=self.repo, check=True, capture_output=True)
        self.run_git("tag", "-a", "preview", "-m", "See ." + "artifacts/example")
        result = self.run_git("push", "origin", "refs/tags/preview", ok=False)
        self.assertIn(b"annotation", result.stderr)
        self.commit("example.bin", "a\0b see pgrac-" + "design", "Fixture content")
        result = subprocess.run([sys.executable, str(SCRIPTS / "check-push-privacy.py"), "--tree", "HEAD"],
                                cwd=self.repo, capture_output=True)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn(b"example.bin", result.stderr)


if __name__ == "__main__":
    unittest.main()
