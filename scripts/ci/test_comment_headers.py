#!/usr/bin/env python3
"""Contract tests for scripts/ci/check-comment-headers.sh.

Author: SqlRush <sqlrush@gmail.com>
Portions Copyright (c) 2026, pgrac contributors
"""

import os
import subprocess
import tempfile
import unittest
from pathlib import Path

SCRIPT = Path(__file__).resolve().parent / "check-comment-headers.sh"


class CommentHeadersTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.repo = Path(tmp.name) / "work"
        self.repo.mkdir()
        self.run_git("init", "-q", "-b", "main")
        self.run_git("config", "user.name", "Fixture")
        self.run_git("config", "user.email", "fixture@example.invalid")
        self.commit_files(
            {
                "src/test/regress/expected/insert_1.out": (
                    "ERROR:  row is too big: size 8160, maximum size 7760\n"
                ),
                "src/test/regress/expected/sub/nested.out": "nested output\n",
                "src/test/regress/expected/insert_1.out.bak": "backup output\n",
                "src/test/isolation/expected/sample.out": "isolation output\n",
                "src/test/regress/sql/insert.sql": "SELECT 1;\n",
                "src/backend/access/heap/heapam.c": "/* upstream heap */\n",
            },
            "chore: seed fixture files",
        )
        # Create refs/remotes/origin/main so check-comment-headers.sh diffs against it.
        base_sha = self.run_git("rev-parse", "HEAD").stdout.strip()
        self.run_git("update-ref", "refs/remotes/origin/main", base_sha)

    def run_git(self, *args):
        result = subprocess.run(
            ["git", *args],
            cwd=self.repo,
            text=True,
            capture_output=True,
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        return result

    def commit_files(self, files, message):
        for rel, content in files.items():
            path = self.repo / rel
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(content, encoding="utf-8")
        self.run_git("add", *files.keys())
        self.run_git("commit", "-q", "-m", message)

    def run_check(self):
        env = dict(os.environ)
        env.pop("GITHUB_BASE_REF", None)
        return subprocess.run(
            ["bash", str(SCRIPT)],
            cwd=self.repo,
            env=env,
            text=True,
            capture_output=True,
        )

    def test_regress_expected_out_is_exempt(self):
        self.commit_files(
            {
                "src/test/regress/expected/insert_1.out": (
                    "ERROR:  row is too big: size 8160, maximum size 7752\n"
                )
            },
            "test: update regress expected output",
        )
        res = self.run_check()
        self.assertEqual(res.returncode, 0, res.stdout + res.stderr)
        self.assertIn("#   errors:   0", res.stdout)

    def test_regress_sql_still_requires_marker(self):
        self.commit_files(
            {"src/test/regress/sql/insert.sql": "SELECT 2;\n"},
            "test: modify regress sql without marker",
        )
        res = self.run_check()
        self.assertNotEqual(res.returncode, 0, res.stdout)
        self.assertIn("file=src/test/regress/sql/insert.sql", res.stdout)

    def test_nested_expected_out_is_not_exempt(self):
        self.commit_files(
            {"src/test/regress/expected/sub/nested.out": "changed nested\n"},
            "test: modify nested out without marker",
        )
        res = self.run_check()
        self.assertNotEqual(res.returncode, 0, res.stdout)
        self.assertIn("file=src/test/regress/expected/sub/nested.out", res.stdout)

    def test_expected_non_out_suffix_is_not_exempt(self):
        self.commit_files(
            {"src/test/regress/expected/insert_1.out.bak": "changed backup\n"},
            "test: modify non-out file without marker",
        )
        res = self.run_check()
        self.assertNotEqual(res.returncode, 0, res.stdout)
        self.assertIn("file=src/test/regress/expected/insert_1.out.bak", res.stdout)

    def test_other_suite_expected_out_is_not_exempt(self):
        self.commit_files(
            {"src/test/isolation/expected/sample.out": "changed isolation output\n"},
            "test: modify isolation expected out without marker",
        )
        res = self.run_check()
        self.assertNotEqual(res.returncode, 0, res.stdout)
        self.assertIn("file=src/test/isolation/expected/sample.out", res.stdout)

    def test_exempt_out_does_not_mask_other_modified_file(self):
        self.commit_files(
            {
                "src/test/regress/expected/insert_1.out": (
                    "ERROR:  row is too big: size 8160, maximum size 7752\n"
                ),
                "src/backend/access/heap/heapam.c": "/* modified without marker */\n",
            },
            "test: modify exempt out and unmarked pg source together",
        )
        res = self.run_check()
        self.assertNotEqual(res.returncode, 0, res.stdout)
        self.assertNotIn("file=src/test/regress/expected/insert_1.out", res.stdout)
        self.assertIn("file=src/backend/access/heap/heapam.c", res.stdout)
        self.assertIn("#   errors:   1", res.stdout)

    def test_modified_pg_source_still_enforces_marker(self):
        self.commit_files(
            {"src/backend/access/heap/heapam.c": "/* modified without marker */\n"},
            "fix: modify heap without marker",
        )
        res = self.run_check()
        self.assertNotEqual(res.returncode, 0, res.stdout)
        self.assertIn("file=src/backend/access/heap/heapam.c", res.stdout)

    def test_modified_pg_source_with_marker_passes(self):
        self.commit_files(
            {"src/backend/access/heap/heapam.c": "/* PGRAC: modified heap */\n"},
            "fix: modify heap with marker",
        )
        res = self.run_check()
        self.assertEqual(res.returncode, 0, res.stdout + res.stderr)

    def test_new_cluster_file_without_author_still_fails(self):
        self.commit_files(
            {"src/backend/cluster/new_helper.c": "/* missing author */\n"},
            "feat: add cluster file without author",
        )
        res = self.run_check()
        self.assertNotEqual(res.returncode, 0, res.stdout)
        self.assertIn("file=src/backend/cluster/new_helper.c", res.stdout)


if __name__ == "__main__":
    unittest.main()
