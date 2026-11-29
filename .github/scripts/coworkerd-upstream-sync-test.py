#!/usr/bin/env python3
"""Exercise upstream sync with real Git histories and an in-memory GitHub API."""

import importlib.util
import os
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch


spec = importlib.util.spec_from_file_location(
    "upstream_sync", Path(__file__).with_name("coworkerd-upstream-sync.py")
)
sync = importlib.util.module_from_spec(spec)
sys.modules[spec.name] = sync
spec.loader.exec_module(sync)

BASE = "fork-default"
FIRST = "v1.20261129.1"
NEXT = "v1.20261130.1"


def git(*args, check=True):
    return subprocess.run(
        ["git", *args], check=check, capture_output=True, text=True,
    )


class UpstreamSyncTest(unittest.TestCase):
    def setUp(self):
        temp = self.enter_context_compat(TemporaryDirectory())
        cwd = Path.cwd()
        self.addCleanup(os.chdir, cwd)
        os.chdir(temp)
        self.enter_context_compat(patch.dict(os.environ, {"GIT_CONFIG_NOSYSTEM": "1",
                                                          "GIT_CONFIG_GLOBAL": "/dev/null"}))
        git("init", "--bare", "-b", BASE, "fork.git")
        git("init", "--bare", "-b", "upstream", "upstream.git")
        git("init", "-b", BASE, "checkout")
        git("config", "--file", "checkout/.git/config", "user.name", "Git fixture")
        git("config", "--file", "checkout/.git/config", "user.email", "fixture@example.test")
        os.chdir("checkout")
        git("remote", "add", "origin", "../fork.git")
        git("config", f"url.{Path(temp) / 'upstream.git'}.insteadOf",
            f"https://github.com/{sync.UPSTREAM}.git")
        self.write("shared", "common")
        git("branch", "upstream")
        self.base = self.write("fork-only", "fork")
        git("push", "origin", BASE)
        self.pull = None
        self.tag = None
        self.requests = []
        self.enter_context_compat(patch.object(sync, "github_api", self.github_api))
        self.enter_context_compat(patch.object(sync, "set_draft", self.set_draft))

    def enter_context_compat(self, context):
        value = context.__enter__()
        self.addCleanup(context.__exit__, None, None, None)
        return value

    def write(self, path, content):
        Path(path).write_text(content + "\n")
        git("add", "--", path)
        git("commit", "-m", f"Change {path}")
        return git("rev-parse", "HEAD").stdout.strip()

    def release(self, name, path, content):
        git("switch", "upstream")
        head = self.write(path, content)
        git("tag", "-a", name, "-m", name)
        git("push", "../upstream.git", f"refs/tags/{name}")
        git("switch", BASE)
        self.tag = name
        return head

    def github_api(self, endpoint, *args, data=None):
        self.requests.append((endpoint, args))
        if endpoint == f"repos/{sync.UPSTREAM}/releases/latest":
            return {"tag_name": self.tag}
        pulls_url = f"repos/{sync.FORK}/pulls"
        if endpoint == pulls_url + "?state=open&per_page=100":
            if self.pull:
                self.pull["head"]["sha"] = sync.remote_head(self.pull["head"]["ref"])
            return [[], [self.pull] if self.pull else []]
        if endpoint == pulls_url and args == ("--method", "POST"):
            self.assertIsNone(self.pull)
            self.pull = {
                "number": 17, "state": "open", "html_url": "https://example.test/pull/17",
                "base": {"ref": data["base"]},
                "head": {"ref": data["head"], "repo": {"full_name": sync.FORK},
                         "sha": sync.remote_head(data["head"])},
                "body": data["body"], "draft": data["draft"],
            }
            return self.pull
        if endpoint == pulls_url + "/17":
            self.pull["head"]["sha"] = sync.remote_head(self.pull["head"]["ref"])
            if args == ("--method", "PATCH"):
                self.pull.update(data)
            return self.pull
        self.fail(f"Unexpected GitHub API request {endpoint} {args}")

    def set_draft(self, number, draft):
        self.assertEqual(number, 17)
        self.pull["draft"] = draft

    def push_manual_change(self, branch):
        git("fetch", "origin", f"refs/heads/{branch}")
        git("switch", "-c", "manual-publication", "FETCH_HEAD")
        head = self.write("manual-edit", "changed during publishing")
        git("push", "origin", f"{head}:refs/heads/{branch}")
        git("switch", BASE)
        return head

    def conflicting_release(self):
        self.base = self.write("shared", "fork changes the same line")
        git("push", "origin", BASE)
        return self.release(FIRST, "shared", "upstream changes the same line")

    def test_clean_merge_and_already_merged_noop(self):
        upstream = self.release(FIRST, "upstream-only", "upstream")
        plan = sync.prepare(BASE)
        self.assertEqual(plan.upstream, upstream)
        self.assertEqual(plan.commits, 1)
        self.assertEqual(git("show", "-s", "--format=%P", plan.head).stdout.split(),
                         [self.base, upstream])
        self.assertIsNone(sync.remote_head(plan.branch))
        self.assertEqual(git("status", "--porcelain").stdout, "")
        sync.publish(plan)
        self.assertEqual(sync.remote_head(plan.branch), plan.head)
        self.assertFalse(self.pull["draft"])
        self.assertIn(FIRST, self.pull["body"])
        git("push", "origin", f"{plan.head}:refs/heads/{BASE}")
        self.assertIsNone(sync.prepare(BASE))

    def test_conflict_opens_one_draft_and_repeat_preserves_head_and_notes(self):
        self.conflicting_release()
        plan = sync.prepare(BASE)
        self.assertEqual(plan.conflicts, ["shared"])
        self.assertEqual(git("rev-list", "--count", f"{self.base}..{plan.head}").stdout.strip(), "1")
        self.assertEqual(git("diff", self.base, plan.head).stdout, "")
        sync.publish(plan)
        self.assertTrue(self.pull["draft"])
        self.assertIn('"shared"', self.pull["body"])
        self.pull["body"] += "\n\nReview note from a maintainer."
        self.requests.clear()
        again = sync.prepare(BASE)
        self.assertEqual(again.head, plan.head)
        sync.publish(again)
        self.assertTrue(self.pull["body"].endswith("Review note from a maintainer."))
        self.assertFalse(any("--method" in args for _, args in self.requests))

    def test_resolved_draft_becomes_ready_and_next_release_keeps_manual_history(self):
        self.conflicting_release()
        plan = sync.prepare(BASE)
        sync.publish(plan)
        git("switch", "-c", "human", plan.head)
        self.assertEqual(git("merge", "--no-ff", FIRST, check=False).returncode, 1)
        resolved = self.write("shared", "manually resolved")
        git("push", "origin", f"{resolved}:refs/heads/{plan.branch}")
        git("switch", BASE)
        resolution = sync.prepare(BASE)
        self.assertEqual(resolution.head, resolved)
        sync.publish(resolution)
        self.assertFalse(self.pull["draft"])

        self.pull["body"] += "\n\nKernel validation failed on the earlier head."
        upstream = self.release(NEXT, "second-release", "next release")
        later = sync.prepare(BASE)
        sync.publish(later)
        self.assertEqual(later.pull_number, 17)
        self.assertTrue(sync.is_ancestor(resolved, later.head))
        self.assertTrue(sync.is_ancestor(upstream, later.head))
        self.assertIn("Kernel validation failed on the earlier head.", self.pull["body"])
        self.assertIn(NEXT, self.pull["body"])

    def test_new_conflict_returns_existing_ready_pr_to_draft_without_pushing(self):
        self.release(FIRST, "upstream-only", "upstream")
        ready = sync.prepare(BASE)
        sync.publish(ready)
        self.base = self.write("shared", "new fork edit")
        git("push", "origin", BASE)
        self.release(NEXT, "shared", "new upstream edit")
        conflict = sync.prepare(BASE)
        self.assertEqual(conflict.conflicts, ["shared"])
        self.assertEqual(conflict.head, ready.head)
        sync.publish(conflict)
        self.assertTrue(self.pull["draft"])
        self.assertIn(NEXT, self.pull["body"])
        self.assertEqual(sync.remote_head(conflict.branch), ready.head)

    def test_interrupted_new_pr_reuses_the_pushed_head(self):
        self.release(FIRST, "upstream-only", "upstream")
        first = sync.prepare(BASE)
        git("push", "origin", f"{first.head}:refs/heads/{first.branch}")
        retry = sync.prepare(BASE)
        self.assertEqual(retry.head, first.head)
        sync.publish(retry)
        self.assertEqual(self.pull["number"], 17)

    def test_default_movement_stops_publication(self):
        self.release(FIRST, "upstream-only", "upstream")
        plan = sync.prepare(BASE)
        self.write("later-fork-edit", "another fork change")
        git("push", "origin", BASE)
        with self.assertRaisesRegex(RuntimeError, "fork ref changed"):
            sync.publish(plan)
        self.assertIsNone(sync.remote_head(plan.branch))
        self.assertIsNone(self.pull)


    def test_default_rename_stops_publication_even_at_same_commit(self):
        self.release(FIRST, "upstream-only", "upstream")
        plan = sync.prepare(BASE)
        git("push", "origin", f"{self.base}:refs/heads/renamed")
        git("--git-dir=../fork.git", "symbolic-ref", "HEAD", "refs/heads/renamed")
        with self.assertRaisesRegex(RuntimeError, "fork ref changed"):
            sync.publish(plan)
        self.assertIsNone(sync.remote_head(plan.branch))

    def test_manual_update_after_planning_is_not_replaced(self):
        self.release(FIRST, "upstream-only", "upstream")
        first = sync.prepare(BASE)
        sync.publish(first)
        self.release(NEXT, "second-release", "next release")
        plan = sync.prepare(BASE)
        git("switch", "-c", "human", first.head)
        manual = self.write("human-note", "reviewer's edit")
        git("push", "origin", f"{manual}:refs/heads/{first.branch}")
        with self.assertRaisesRegex(RuntimeError, "fork ref changed"):
            sync.publish(plan)
        self.assertEqual(sync.remote_head(first.branch), manual)
        self.assertIn(FIRST, self.pull["body"])


    def test_manual_push_after_bot_push_leaves_draft_and_body_intact(self):
        self.conflicting_release()
        first = sync.prepare(BASE)
        sync.publish(first)
        self.release(NEXT, "shared", "fork changes the same line")
        clean = sync.prepare(BASE)
        self.assertFalse(clean.conflicts)
        previous_body = self.pull["body"]

        def push_before_read(endpoint, *args, data=None):
            if endpoint.endswith("/pulls/17") and not args:
                self.assertEqual(sync.remote_head(clean.branch), clean.head)
                self.push_manual_change(clean.branch)
            return self.github_api(endpoint, *args, data=data)

        with patch.object(sync, "github_api", push_before_read):
            with self.assertRaisesRegex(RuntimeError, "changed during publication"):
                sync.publish(clean)
        self.assertTrue(self.pull["draft"])
        self.assertEqual(self.pull["body"], previous_body)

    def test_stale_pr_api_head_does_not_allow_conflict_metadata(self):
        self.release(FIRST, "upstream-only", "upstream")
        ready = sync.prepare(BASE)
        sync.publish(ready)
        self.write("shared", "fork changes the same line")
        git("push", "origin", BASE)
        self.release(NEXT, "shared", "upstream changes the same line")
        conflict = sync.prepare(BASE)
        self.assertEqual(conflict.conflicts, ["shared"])
        previous_body = self.pull["body"]

        def return_stale_head(endpoint, *args, data=None):
            pull = self.github_api(endpoint, *args, data=data)
            if endpoint.endswith("/pulls/17") and not args:
                self.push_manual_change(conflict.branch)
            return pull

        with patch.object(sync, "github_api", return_stale_head):
            with self.assertRaisesRegex(RuntimeError, "head moved during publication"):
                sync.publish(conflict)
        self.assertFalse(self.pull["draft"])
        self.assertEqual(self.pull["body"], previous_body)

    def test_manual_push_after_body_update_blocks_ready_transition(self):
        self.conflicting_release()
        sync.publish(sync.prepare(BASE))
        self.release(NEXT, "shared", "fork changes the same line")
        clean = sync.prepare(BASE)

        def push_after_edit(endpoint, *args, data=None):
            pull = self.github_api(endpoint, *args, data=data)
            if endpoint.endswith("/pulls/17") and args == ("--method", "PATCH"):
                self.push_manual_change(clean.branch)
            return pull

        with patch.object(sync, "github_api", push_after_edit):
            with self.assertRaisesRegex(RuntimeError, "head moved during publication"):
                sync.publish(clean)
        self.assertTrue(self.pull["draft"])


if __name__ == "__main__":
    unittest.main()
