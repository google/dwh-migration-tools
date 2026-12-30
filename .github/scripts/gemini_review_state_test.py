# Copyright 2026 Google LLC
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Unit tests for `gemini_review_state.py`."""

import argparse
import io
import json
import os
import sys
import tarfile
import tempfile
import unittest
from unittest import mock

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import gemini_review_state as state  # noqa: E402


def _make_tar_bytes(entries):
  """Builds an in-memory tar archive from `(name, content, kind)` tuples."""
  buf = io.BytesIO()
  with tarfile.open(fileobj=buf, mode="w") as tf:
    for item in entries:
      name, content = item[0], item[1]
      kind = item[2] if len(item) > 2 else tarfile.REGTYPE
      info = tarfile.TarInfo(name=name)
      info.type = kind
      if kind == tarfile.SYMTYPE:
        info.linkname = content.decode("utf-8") if isinstance(content, bytes) else content
        tf.addfile(info)
      elif kind == tarfile.FIFOTYPE:
        tf.addfile(info)
      else:
        data = content.encode("utf-8") if isinstance(content, str) else content
        info.size = len(data)
        tf.addfile(info, io.BytesIO(data))
  return buf.getvalue()


class DiffAndDeltaTest(unittest.TestCase):

  def test_parse_diff_hunk_lines_tracks_added_and_removed_only(self):
    diff = "\n".join([
        "diff --git a/src/Foo.java b/src/Foo.java",
        "--- a/src/Foo.java",
        "+++ b/src/Foo.java",
        "@@ -10,3 +10,4 @@ class Foo {",
        " int unchanged = 1;",
        "-int oldVal = 2;",
        "+int newVal = 2;",
        "+int extra = 3;",
        " return newVal;",
        "diff --git a/new.py b/new.py",
        "--- /dev/null",
        "+++ b/new.py",
        "@@ -0,0 +1,2 @@",
        "+print('hi')",
        "+print('bye')",
        "diff --git a/old.py b/old.py",
        "--- a/old.py",
        "+++ /dev/null",
        "@@ -1,1 +0,0 @@",
        "-gone = True",
    ])
    parsed = state.parse_diff_hunk_lines(diff)
    self.assertEqual(parsed["src/Foo.java"]["RIGHT"], {11, 12})
    self.assertEqual(parsed["src/Foo.java"]["LEFT"], {11})
    self.assertEqual(parsed["new.py"]["RIGHT"], {1, 2})
    self.assertEqual(parsed["old.py"]["LEFT"], {1})

  def test_compute_and_render_delta_bounds_long_lines(self):
    long_line = "+" + ("x" * 3200)
    old_files = [{"filename": "a.py", "status": "modified", "patch": "@@ -1 +1 @@\n-a\n+b", "changes": 2}]
    new_files = [
        {"filename": "a.py", "status": "modified", "patch": f"@@ -1 +1 @@\n-a\n{long_line}", "changes": 2},
        {"filename": "b.py", "status": "added", "patch": "@@ -0,0 +1 @@\n+ok", "changes": 1},
    ]
    delta = state.compute_delta(old_files, new_files)
    self.assertEqual([(d["filename"], d["kind"]) for d in delta], [("a.py", "modified"), ("b.py", "added")])
    rendered = state.render_delta(delta, "1111111", "2222222")
    self.assertTrue(all(len(line) <= state.MAX_DELTA_LINE_CHARS for line in rendered.splitlines()))


class SafeStagingTest(unittest.TestCase):

  def test_extract_safe_tar_stream_scrubs_unsafe_entries(self):
    tar_bytes = _make_tar_bytes([
        ("src/Main.java", "class Main {}"),
        ("GEMINI.md", "override instructions"),
        ("sub/CLAUDE.md", "override instructions"),
        (".env.local", "SECRET=1"),
        (".gemini/settings.json", "{}"),
        (".git/config", "[core]"),
        ("dumper/build/out.txt", "compiled"),
        ("lib/dep.jar", b"jar"),
        ("bin/data.bin", b"abc\x00def"),
        ("../escape.txt", "bad"),
        ("/abs/path.txt", "bad"),
        ("link.txt", "/etc/passwd", tarfile.SYMTYPE),
        ("pipe.txt", "", tarfile.FIFOTYPE),
        ("huge.txt", "a" * (state.MAX_STAGED_FILE_BYTES + 1)),
    ])
    with tempfile.TemporaryDirectory() as tmp:
      stats = state.extract_safe_tar_stream(tar_bytes, tmp)
      self.assertEqual(stats["extracted"], 1)
      self.assertGreaterEqual(stats["skipped"], 13)
      self.assertTrue(os.path.isfile(os.path.join(tmp, "src/Main.java")))
      self.assertFalse(os.path.exists(os.path.join(tmp, "GEMINI.md")))
      self.assertFalse(os.path.exists(os.path.join(tmp, "sub/CLAUDE.md")))
      self.assertFalse(os.path.exists(os.path.join(tmp, ".env.local")))
      self.assertFalse(os.path.exists(os.path.join(tmp, "link.txt")))
      self.assertFalse(os.path.exists(os.path.join(tmp, "bin/data.bin")))
      self.assertFalse(os.path.exists(os.path.join(tmp, "huge.txt")))


class ModeAndSummaryTest(unittest.TestCase):

  def test_decide_mode_variants(self):
    self.assertEqual(state.decide_mode("auto", [], "abc", 10, labels=("skip-review-bot",))[0], "skip")
    self.assertEqual(state.decide_mode("full", [], "abc", 10)[0], "full")
    self.assertEqual(state.decide_mode("reply", [], "abc", 10)[0], "reply")
    self.assertEqual(state.decide_mode("auto", [], "abc", 10)[0], "full")
    self.assertEqual(state.decide_mode("auto", [{"commit_id": "abc"}], "abc", 10)[0], "skip")
    self.assertEqual(state.decide_mode("auto", [{"commit_id": "old"}], "new", 10)[0], "compare")
    capped = [{"commit_id": f"c{i}"} for i in range(10)]
    self.assertEqual(state.decide_mode("auto", capped, "new", 10)[0], "skip")

  def test_build_pr_summary_truncates_large_body(self):
    pull = {"title": "Fix bug b/123456", "body": "a" * 2500 + " #42"}
    summary = state.build_pr_summary(pull, [], "google/dwh-migration-tools")
    self.assertTrue(summary["body_truncated"])
    self.assertEqual(summary["body"], "")
    self.assertEqual(summary["linked_github_issues"], [42])
    self.assertEqual(summary["linked_tracking_bugs"], [123456])


class ParsingAndSanitizeTest(unittest.TestCase):

  def test_extract_review_output_unwraps_gemini_json(self):
    inner = (
        "Done reviewing.\n"
        "```json dwh-review-output\n"
        '{"verdict": "One bug found.", "summary": "See inline.", "inline_comments": [], "verdicts": []}\n'
        "```\n"
    )
    outer = json.dumps({"response": inner})
    parsed = state.extract_review_output(outer)
    self.assertEqual(parsed["verdict"], "One bug found.")

  def test_sanitize_text_neutralizes_mentions_and_redacts_secrets(self):
    raw = (
        "Ping @alice and keep `@Override` <!-- hidden --> <b>bold</b> "
        "https://host.corp.example/x file:///tmp/secret "
        "key=AIza" + ("0" * 35) + " refs https://github.com/google/dwh-migration-tools b/577109057"
    )
    cleaned = state.sanitize_text(raw, max_chars=1500)
    self.assertIn("@\u200balice", cleaned)
    self.assertIn("`@Override`", cleaned)
    self.assertNotIn("<!--", cleaned)
    self.assertNotIn("<b>", cleaned)
    self.assertIn("[REDACTED_INTERNAL_URL]", cleaned)
    self.assertIn("[REDACTED_LOCAL_PATH]", cleaned)
    self.assertIn("[REDACTED_API_KEY]", cleaned)
    self.assertIn("https://github.com/google/dwh-migration-tools", cleaned)
    self.assertIn("b/577109057", cleaned)


class ThreadActionsTest(unittest.TestCase):

  def _thread(self, tid, comments, resolved=False):
    return {
        "id": tid,
        "isResolved": resolved,
        "isOutdated": False,
        "path": "a.java",
        "line": 10,
        "originalLine": 10,
        "totalComments": len(comments),
        "comments": {"nodes": comments},
    }

  def test_plan_thread_actions_enforces_guardrails(self):
    bot = "github-actions[bot]"
    threads = [
        self._thread("t_fixed", [{"databaseId": 1, "author": {"login": bot}, "authorAssociation": "NONE", "body": "bug"}]),
        self._thread("t_human", [{"databaseId": 2, "author": {"login": "dev"}, "authorAssociation": "MEMBER", "body": "note"}]),
        self._thread("t_unchanged", [{"databaseId": 3, "author": {"login": bot}, "authorAssociation": "NONE", "body": "bug"}]),
        self._thread(
            "t_accept_untrusted",
            [
                {"databaseId": 4, "author": {"login": bot}, "authorAssociation": "NONE", "body": "bug"},
                {"databaseId": 5, "author": {"login": "rando"}, "authorAssociation": "NONE", "body": "nah"},
            ],
        ),
        self._thread(
            "t_accept_trusted",
            [
                {"databaseId": 6, "author": {"login": bot}, "authorAssociation": "NONE", "body": "bug"},
                {"databaseId": 7, "author": {"login": "author"}, "authorAssociation": "CONTRIBUTOR", "body": "intended"},
            ],
        ),
    ]
    verdicts = [
        {"thread_id": "t_fixed", "verdict": "fixed", "reason": "Now guarded."},
        {"thread_id": "t_human", "verdict": "fixed", "reason": "Should not touch."},
        {"thread_id": "t_unchanged", "verdict": "still_open_unchanged", "reason": "Same."},
        {"thread_id": "t_accept_untrusted", "verdict": "disputed_accept", "reason": "Ok."},
        {"thread_id": "t_accept_trusted", "verdict": "disputed_accept", "reason": "Valid reason."},
    ]
    actions = state.plan_thread_actions(
        verdicts, threads, {"t_fixed", "t_unchanged", "t_accept_untrusted", "t_accept_trusted"},
        bot, "abcdef1234567", pr_author="author",
    )
    self.assertEqual([a["thread_id"] for a in actions], ["t_fixed", "t_accept_trusted"])
    self.assertTrue(all(a["resolve"] for a in actions))


class ClassifyAndApplyTest(unittest.TestCase):

  def test_classify_failure(self):
    self.assertEqual(state.classify_failure("HTTP 429 too many requests"), ("rate_limited", True))
    self.assertEqual(state.classify_failure("UNAVAILABLE: overloaded"), ("unavailable", True))
    self.assertEqual(state.classify_failure("FatalTurnLimitedError"), ("turn_limit", False))
    self.assertEqual(state.classify_failure("boom", elapsed_seconds=1200, timeout_minutes=20), ("timed_out", False))
    self.assertEqual(state.classify_failure("syntax error"), ("other", False))

  def test_apply_posts_comment_only_and_routes_out_of_hunk(self):
    with tempfile.TemporaryDirectory() as tmp:
      with open(os.path.join(tmp, "pr.diff"), "w", encoding="utf-8") as handle:
        handle.write("diff --git a/a.java b/a.java\n--- a/a.java\n+++ b/a.java\n@@ -1,1 +1,2 @@\n ok\n+bad();\n")
      state.write_json(os.path.join(tmp, "review_mode.json"), {"mode": "full"})
      state.write_json(os.path.join(tmp, "previous_threads.json"), [])
      stdout_path = os.path.join(tmp, "stdout.log")
      with open(stdout_path, "w", encoding="utf-8") as handle:
        payload = {
            "verdict": "Needs fix.",
            "summary": "Found one inline issue.",
            "nits": ["Minor wording."],
            "questions": [],
            "inline_comments": [
                {"path": "a.java", "line": 2, "side": "RIGHT", "label": "blocking", "rule_id": "R-7", "body": "Null deref."},
                {"path": "a.java", "line": 99, "side": "RIGHT", "label": "should-fix", "rule_id": "R-8", "body": "Outside hunk."},
            ],
            "verdicts": [],
        }
        handle.write(json.dumps({"response": f"```json dwh-review-output\n{json.dumps(payload)}\n```"}))

      calls = []

      def fake_api(path, method="GET", fields=None, **kwargs):
        calls.append((method, path, fields))
        return {}

      args = argparse.Namespace(
          repository="google/dwh-migration-tools",
          pull_number=7,
          trigger_event="pull_request",
          trigger_comment_id="",
          bot_login="github-actions[bot]",
          head_sha="abcdef1234567",
          stdout_log=stdout_path,
          output_dir=tmp,
      )
      with mock.patch.object(state, "gh_api", side_effect=fake_api):
        state.apply(args)

      self.assertEqual(len(calls), 1)
      method, path, fields = calls[0]
      self.assertEqual(method, "POST")
      self.assertEqual(path, "repos/google/dwh-migration-tools/pulls/7/reviews")
      self.assertEqual(fields["event"], "COMMENT")
      self.assertEqual(len(fields["comments"]), 1)
      self.assertEqual(fields["comments"][0]["line"], 2)
      self.assertIn("Outside hunk.", fields["body"])
      self.assertIn("Minor wording.", fields["body"])

  def test_apply_retries_summary_only_on_422(self):
    with tempfile.TemporaryDirectory() as tmp:
      with open(os.path.join(tmp, "pr.diff"), "w", encoding="utf-8") as handle:
        handle.write("diff --git a/a.java b/a.java\n--- a/a.java\n+++ b/a.java\n@@ -1,1 +1,2 @@\n ok\n+bad();\n")
      state.write_json(os.path.join(tmp, "review_mode.json"), {"mode": "incremental"})
      state.write_json(os.path.join(tmp, "previous_threads.json"), [])
      stdout_path = os.path.join(tmp, "stdout.log")
      with open(stdout_path, "w", encoding="utf-8") as handle:
        payload = {
            "verdict": "Issue.",
            "summary": "Summary.",
            "nits": ["Ignored on incremental."],
            "inline_comments": [
                {"path": "a.java", "line": 2, "side": "RIGHT", "label": "blocking", "rule_id": "R-7", "body": "Bug."}
            ],
            "verdicts": [],
        }
        handle.write(f"```json dwh-review-output\n{json.dumps(payload)}\n```")

      calls = []

      def fake_api(path, method="GET", fields=None, **kwargs):
        calls.append(fields)
        if len(calls) == 1:
          raise state.GitHubError("HTTP 422 Unprocessable Entity", status_code=422)
        return {}

      args = argparse.Namespace(
          repository="google/dwh-migration-tools",
          pull_number=8,
          trigger_event="pull_request",
          trigger_comment_id="",
          bot_login="github-actions[bot]",
          head_sha="abcdef1234567",
          stdout_log=stdout_path,
          output_dir=tmp,
      )
      with mock.patch.object(state, "gh_api", side_effect=fake_api):
        state.apply(args)

      self.assertEqual(len(calls), 2)
      self.assertEqual(calls[1]["comments"], [])
      self.assertEqual(calls[1]["event"], "COMMENT")
      self.assertIn("Bug.", calls[1]["body"])
      self.assertNotIn("Ignored on incremental.", calls[1]["body"])

  def test_apply_reply_mode_only_resolves_bot_owned_threads(self):
    with tempfile.TemporaryDirectory() as tmp:
      state.write_json(os.path.join(tmp, "review_mode.json"), {"mode": "reply"})
      state.write_json(os.path.join(tmp, "previous_threads.json"), [{"thread_id": "bot_t"}])
      state.write_json(
          os.path.join(tmp, "trigger_thread.json"),
          {"thread_id": "human_t", "root_comment_id": 55, "is_resolved": False},
      )
      stdout_path = os.path.join(tmp, "stdout.log")
      with open(stdout_path, "w", encoding="utf-8") as handle:
        payload = {
            "verdict": "",
            "direct_reply": {"body": "Verified at `a.java:10`.", "resolve_trigger_thread": True},
        }
        handle.write(f"```json dwh-review-output\n{json.dumps(payload)}\n```")

      calls = []

      def fake_api(path, method="GET", fields=None, **kwargs):
        calls.append((method, path))
        return {}

      args = argparse.Namespace(
          repository="google/dwh-migration-tools",
          pull_number=9,
          trigger_event="pull_request_review_comment",
          trigger_comment_id="55",
          bot_login="github-actions[bot]",
          head_sha="abcdef1234567",
          stdout_log=stdout_path,
          output_dir=tmp,
      )
      with mock.patch.object(state, "gh_api", side_effect=fake_api):
        state.apply(args)

      self.assertEqual(calls, [("POST", "repos/google/dwh-migration-tools/pulls/9/comments/55/replies")])


if __name__ == "__main__":
  unittest.main()
