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

"""Deterministic state and posting logic for Gemini GitHub Actions PR reviews.

Subcommands used by `.github/workflows/gemini_review.yml`:
* `prepare`: fetches PR metadata, reviews, threads, and diff via `gh`, stages a
  scrubbed read-only PR head tree under `.gemini/pr_head/`, and writes bounded,
  fence-safe context files for Gemini CLI.
* `apply`: parses Gemini CLI's `dwh-review-output` JSON block directly from
  `gemini-artifacts/stdout.log`, validates inline comments against unified diff
  hunks, sanitizes outbound text, posts one atomic `COMMENT`-only review (or a
  direct thread/PR reply in `reply` mode), and updates bot-owned threads.
* `classify`: classifies model step failures and flags retryable transient
  errors (HTTP 429/503 or transport errors).
* `before-retry`: skips retry if the failed attempt already posted its review
  or reply, and clears stale logs otherwise.
* `telemetry`: emits counts-only run metadata to `$GITHUB_STEP_SUMMARY` and a
  JSON artifact (no code or comment text).

SECURITY:
* Never checks out, builds, or executes pull request code.
* Uses `git -c core.hooksPath=/dev/null` and a safe `tarfile` filter accepting
  regular text files only (no symlinks, FIFOs, binaries, `..`, `.git`,
  `.gemini`, `GEMINI.md`, `CLAUDE.md`, or `.env*`).
* Uses only the Python standard library, `gh`, and `git`.
"""

import argparse
import base64
import calendar
import hashlib
import io
import json
import os
import posixpath
import random
import re
import shutil
import subprocess
import sys
import tarfile
import tempfile
import time

MODE_SKIP = "skip"
MODE_FULL = "full"
MODE_INCREMENTAL = "incremental"
MODE_REPLY = "reply"

VERDICT_FIXED = "fixed"
VERDICT_STILL_OPEN_UNCHANGED = "still_open_unchanged"
VERDICT_STILL_OPEN_CHANGED = "still_open_changed"
VERDICT_DISPUTED_ACCEPT = "disputed_accept"
VERDICT_DISPUTED_REJECT = "disputed_reject"
VERDICTS = frozenset({
    VERDICT_FIXED,
    VERDICT_STILL_OPEN_UNCHANGED,
    VERDICT_STILL_OPEN_CHANGED,
    VERDICT_DISPUTED_ACCEPT,
    VERDICT_DISPUTED_REJECT,
})

# Hidden markers used to recognize this bot's own comments and reviews.
CAP_MARKER = "<!-- dwh-review-bot:auto-review-limit -->"
REVIEW_MARKER_FMT = "<!-- dwh-review-bot:review sha={sha} mode={mode} -->"
REPLY_MARKER_FMT = "<!-- dwh-review-bot:reply sha={sha} -->"
FOLLOWUP_MARKER_FMT = "<!-- dwh-review-bot:followup:{verdict} -->"
OUTPUT_BLOCK_TAG = "dwh-review-output"

TRUSTED_ASSOCIATIONS = frozenset({"OWNER", "MEMBER", "COLLABORATOR"})
DEFAULT_MAX_AUTO_REVIEWS = 10
COMPARE_MAX_FILES = 300
MAX_DELTA_CHARS = 150_000
MAX_DELTA_LINE_CHARS = 1_500
MAX_PREVIOUS_THREADS = 30
MAX_PROMPT_THREAD_COMMENTS = 6
MAX_OVERFLOW_FINDINGS = 30
MAX_RESOLVED_FINDINGS = 30
MAX_COMMENT_CHARS = 2_000
MAX_INLINE_BODY_CHARS = 1_500
MAX_SUMMARY_CHARS = 3_000
MAX_REPLY_CHARS = 1_000
MAX_REASON_CHARS = 500
MAX_INLINE_FULL = 30
MAX_INLINE_INCREMENTAL = 10
MAX_PR_TITLE_CHARS = 500
MAX_PR_SUMMARY_FILES = 50
MAX_PR_BODY_JSON_CHARS = 1_700
LARGE_PR_MAX_LINES = 2_500
LARGE_PR_MAX_FILES = 25

MAX_STAGED_FILE_BYTES = 512 * 1024
MAX_STAGED_FILES = 2_500
REST_FALLBACK_MAX_FILES = 100
SKIP_LABEL = "skip-review-bot"

NO_DELTA_TEXT = "No incremental delta: not an incremental review."

GEMINI_STDERR_LOG = os.path.join("gemini-artifacts", "stderr.log")
GEMINI_STDOUT_LOG = os.path.join("gemini-artifacts", "stdout.log")
MAX_ERROR_CHARS = 200_000
SUBPROCESS_TIMEOUT_SECONDS = 60
GIT_TIMEOUT_SECONDS = 120

FAILURE_RATE_LIMITED = "rate_limited"
FAILURE_UNAVAILABLE = "unavailable"
FAILURE_NETWORK = "network_error"
FAILURE_TURN_LIMIT = "turn_limit"
FAILURE_TIMED_OUT = "timed_out"
FAILURE_OTHER = "other"
RETRYABLE_FAILURES = frozenset({
    FAILURE_RATE_LIMITED,
    FAILURE_UNAVAILABLE,
    FAILURE_NETWORK,
})

_TRANSPORT_ERRORS = r"\b(?:fetch failed|ECONNRESET|ETIMEDOUT|socket hang up)\b"
_FAILURE_PATTERNS = (
    (
        FAILURE_TURN_LIMIT,
        re.compile(
            r"(?i:FatalTurnLimitedError|max(imum)?[ _]?session[ _]?turns"
            r"|turn limit)"
        ),
    ),
    (
        FAILURE_RATE_LIMITED,
        re.compile(
            r"(?i:\b(?:HTTP|code|status)\b[\"':\s=]*429\b|too many requests"
            r"|rate limit exceeded|quota exceeded)|\bRESOURCE_EXHAUSTED\b"
        ),
    ),
    (
        FAILURE_UNAVAILABLE,
        re.compile(
            r"(?i:\b(?:HTTP|code|status)\b[\"':\s=]*503\b|service unavailable"
            r"|model is overloaded|currently experiencing high demand)"
            r"|\bUNAVAILABLE\b"
        ),
    ),
    (
        FAILURE_NETWORK,
        re.compile(
            r"(?i:TypeError:\s*fetch failed sending request"
            r"|Error when talking to Gemini API[\s\S]{0,200}?"
            + _TRANSPORT_ERRORS
            + ")"
        ),
    ),
)
_TERMINAL_NETWORK_RE = re.compile(f"(?i:{_TRANSPORT_ERRORS})")

_REPO_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]*/[A-Za-z0-9][A-Za-z0-9._-]*$")
_SHA_RE = re.compile(r"^[0-9a-f]{7,40}$")
_GITHUB_ISSUE_RE = re.compile(
    r"(?<![A-Za-z0-9_/])#(\d+)\b|github\.com/([^/\s]+/[^/\s]+)/issues/(\d+)"
)
_TRACKING_BUG_RE = re.compile(r"(?<![A-Za-z0-9_-])b/(\d+)\b")
_RULE_ID_RE = re.compile(r"^[A-Z]{1,6}-\d+$")

_SCRUB_BASENAMES = frozenset({
    "gemini.md",
    "claude.md",
    "claude.local.md",
})
_SCRUB_SUFFIXES = (".jar", ".zip", ".class", ".tar", ".gz", ".tgz", ".png",
                   ".jpg", ".jpeg", ".gif", ".ico", ".pdf", ".woff", ".woff2")
_SCRUB_DIR_NAMES = frozenset({".git", ".gemini", "build", "node_modules"})

_REDACT_PATTERNS = (
    (
        re.compile(
            r"-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----"
            r"[\s\S]*?"
            r"-----END [A-Z0-9 ]*PRIVATE KEY-----"
        ),
        "[REDACTED_PRIVATE_KEY]",
    ),
    (re.compile(r"\bAIza[0-9A-Za-z\-_]{35}\b"), "[REDACTED_API_KEY]"),
    (re.compile(r"\b(?:ghp|gho|ghs|ghu|ghr)_[A-Za-z0-9]{20,}\b"), "[REDACTED_TOKEN]"),
    (re.compile(r"\bgithub_pat_[A-Za-z0-9_]{20,}\b"), "[REDACTED_TOKEN]"),
    (re.compile(r"(?i)\bBearer\s+[A-Za-z0-9\-._~+/]+=*"), "Bearer [REDACTED]"),
    (re.compile(r"file://[^\s)>\"']+"), "[REDACTED_LOCAL_PATH]"),
    (
        re.compile(
            r"https?://(?:localhost|127\.0\.0\.1|[A-Za-z0-9.-]*\.(?:corp|internal|local))\b[^\s)>\"']*",
            re.IGNORECASE,
        ),
        "[REDACTED_INTERNAL_URL]",
    ),
)

_MENTION_RE = re.compile(r"(?<![A-Za-z0-9._%+-])@([A-Za-z0-9](?:[A-Za-z0-9-]*[A-Za-z0-9])?)")
_CODE_SPAN_RE = re.compile(r"(```[\s\S]*?```|`[^`\n]*`)")
_HTML_COMMENT_RE = re.compile(r"<!--.*?-->", re.DOTALL)
_HTML_TAG_RE = re.compile(r"</?[A-Za-z][^>]*>")
_DIFF_FILE_HEADER_RE = re.compile(r"^diff --git a/(.*) b/(.*)$")
_HUNK_HEADER_RE = re.compile(r"^@@ -(\d+)(?:,(\d+))? \+(\d+)(?:,(\d+))? @@")
_INLINE_LABELS = frozenset({"blocking", "should-fix"})
_LABEL_SEVERITY_PREFIX = {
    "blocking": "**[blocking]**",
    "should-fix": "**[should-fix]**",
}

THREADS_QUERY = """
query($owner: String!, $repo: String!, $number: Int!, $cursor: String) {
  repository(owner: $owner, name: $repo) {
    pullRequest(number: $number) {
      reviewThreads(first: 100, after: $cursor) {
        pageInfo { hasNextPage endCursor }
        nodes {
          id
          isResolved
          isOutdated
          path
          line
          originalLine
          root: comments(first: 1) {
            nodes { databaseId author { login } authorAssociation body createdAt }
          }
          tail: comments(last: 50) {
            totalCount
            nodes { databaseId author { login } authorAssociation body createdAt }
          }
        }
      }
    }
  }
}
"""

RESOLVE_MUTATION = """
mutation($threadId: ID!) {
  resolveReviewThread(input: {threadId: $threadId}) { thread { id isResolved } }
}
"""


class GitHubError(Exception):
  """Raised when a GitHub API call fails."""

  def __init__(self, message, status_code=None):
    super().__init__(message)
    self.status_code = status_code


# ------------------------------------------------------------------------------
# GitHub API helpers
# ------------------------------------------------------------------------------


def _extract_status_code(stderr):
  match = re.search(r"HTTP\s+(\d{3})\b", stderr or "")
  return int(match.group(1)) if match else None


def gh_api(path, method="GET", fields=None, paginate=False, accept=None, raw=False):
  """Calls the GitHub REST or GraphQL API via `gh api`."""
  cmd = ["gh", "api", "--method", method, path]
  if accept:
    cmd += ["-H", f"Accept: {accept}"]
  if paginate:
    cmd += ["--paginate", "--slurp"]
  input_text = None
  payload = {k: v for k, v in (fields or {}).items() if v is not None}
  if payload:
    if path == "graphql" or method == "GET":
      for name, value in payload.items():
        if isinstance(value, str):
          cmd += ["-f", f"{name}={value}"]
        else:
          cmd += ["-F", f"{name}={json.dumps(value)}"]
    else:
      cmd += ["--input", "-"]
      input_text = json.dumps(payload)
  try:
    result = subprocess.run(
        cmd,
        input=input_text,
        capture_output=True,
        text=True,
        check=False,
        timeout=SUBPROCESS_TIMEOUT_SECONDS,
    )
  except subprocess.TimeoutExpired as error:
    raise GitHubError(
        f"gh api {method} {path} timed out after {SUBPROCESS_TIMEOUT_SECONDS}s"
    ) from error
  if result.returncode != 0:
    stderr = result.stderr.strip()
    raise GitHubError(
        f"gh api {method} {path} failed: {stderr}",
        status_code=_extract_status_code(stderr),
    )
  if raw:
    return result.stdout
  data = json.loads(result.stdout) if result.stdout.strip() else None
  if paginate and isinstance(data, list) and all(isinstance(p, list) for p in data):
    data = [item for page in data for item in page]
  if isinstance(data, dict) and data.get("errors"):
    raise GitHubError(f"gh api {path} returned errors: {data['errors']}")
  return data


def fetch_review_threads(owner, repo, number):
  """Fetches all GraphQL review threads on a pull request."""
  threads = []
  cursor = None
  while True:
    data = gh_api(
        "graphql",
        method="POST",
        fields={
            "query": THREADS_QUERY,
            "owner": owner,
            "repo": repo,
            "number": number,
            "cursor": cursor,
        },
    )
    conn = data["data"]["repository"]["pullRequest"]["reviewThreads"]
    threads.extend(normalize_thread(node) for node in conn["nodes"])
    if not conn["pageInfo"]["hasNextPage"]:
      return threads
    cursor = conn["pageInfo"]["endCursor"]


def fetch_compare_files(repository, base_ref, sha):
  """Returns changed files from `compare`, or `None` if unavailable/truncated."""
  if not base_ref or not sha:
    return None
  try:
    data = gh_api(f"repos/{repository}/compare/{base_ref}...{sha}")
  except GitHubError as error:
    print(f"::warning::Could not compare {base_ref}...{sha}: {error}")
    return None
  files = (data or {}).get("files")
  if not isinstance(files, list) or len(files) >= COMPARE_MAX_FILES:
    return None
  return files


def normalize_thread(node):
  """Normalizes a GraphQL reviewThread node into a flat dict."""
  root_nodes = (node.get("root") or {}).get("nodes") or []
  tail = node.get("tail") or {}
  tail_nodes = tail.get("nodes") or []
  total = tail.get("totalCount")
  if total is None:
    total = len(tail_nodes)
  if root_nodes and (
      not tail_nodes
      or tail_nodes[0].get("databaseId") != root_nodes[0].get("databaseId")
  ):
    comments = root_nodes + tail_nodes
  else:
    comments = tail_nodes or root_nodes
  return {
      "id": node["id"],
      "isResolved": bool(node.get("isResolved")),
      "isOutdated": bool(node.get("isOutdated")),
      "path": node.get("path"),
      "line": node.get("line"),
      "originalLine": node.get("originalLine"),
      "totalComments": total,
      "comments": {"nodes": comments},
  }


def is_same_login(login, bot_login):
  """Compares GitHub logins ignoring case and optional `[bot]` suffix."""
  left = (login or "").strip().lower().removesuffix("[bot]")
  right = (bot_login or "").strip().lower().removesuffix("[bot]")
  return bool(left) and left == right


# ------------------------------------------------------------------------------
# Diff parsing and delta computation
# ------------------------------------------------------------------------------


def _strip_diff_prefix(raw_path, prefix):
  cleaned = raw_path.strip()
  if cleaned == "/dev/null":
    return None
  if cleaned.startswith('"') and cleaned.endswith('"'):
    cleaned = cleaned[1:-1]
  if cleaned.startswith(prefix):
    cleaned = cleaned[len(prefix):]
  return cleaned or None


def parse_diff_hunk_lines(diff_text):
  """Parses a unified diff into valid inline comment line numbers per file.

  Returns:
    Dict mapping repo-relative path to `{"RIGHT": set[int], "LEFT": set[int]}`
    containing only added (`+`) and removed (`-`) lines so comments stay on
    commentable diff hunks.
  """
  result = {}
  old_path = None
  new_path = None
  old_line = None
  new_line = None

  for line in (diff_text or "").splitlines():
    header = _DIFF_FILE_HEADER_RE.match(line)
    if header:
      old_path = _strip_diff_prefix(header.group(1), "")
      new_path = _strip_diff_prefix(header.group(2), "")
      old_line = None
      new_line = None
      continue
    if line.startswith("--- "):
      old_path = _strip_diff_prefix(line[4:], "a/")
      continue
    if line.startswith("+++ "):
      new_path = _strip_diff_prefix(line[4:], "b/")
      continue
    hunk = _HUNK_HEADER_RE.match(line)
    if hunk:
      old_line = int(hunk.group(1))
      new_line = int(hunk.group(3))
      continue
    if old_line is None or new_line is None:
      continue
    if line.startswith("\\"):
      continue
    if line.startswith("+"):
      if new_path:
        result.setdefault(new_path, {"RIGHT": set(), "LEFT": set()})["RIGHT"].add(
            new_line
        )
      new_line += 1
    elif line.startswith("-"):
      if old_path:
        result.setdefault(old_path, {"RIGHT": set(), "LEFT": set()})["LEFT"].add(
            old_line
        )
      old_line += 1
    else:
      old_line += 1
      new_line += 1
  return result


def file_fingerprint(file_entry):
  """Returns a hash representing a file's diff content for delta checks."""
  digest = hashlib.sha256()
  for key in ("status", "previous_filename", "patch"):
    digest.update(str(file_entry.get(key) or "").encode("utf-8"))
    digest.update(b"\0")
  if file_entry.get("patch") is None:
    digest.update(
        f"{file_entry.get('sha')}:{file_entry.get('changes')}".encode("utf-8")
    )
  return digest.hexdigest()


def compute_delta(old_files, new_files):
  """Computes changed/added/removed files between two compare file lists."""
  old_map = {f["filename"]: f for f in old_files if isinstance(f, dict) and f.get("filename")}
  new_map = {f["filename"]: f for f in new_files if isinstance(f, dict) and f.get("filename")}
  delta = []
  for filename in sorted(new_map):
    new_entry = new_map[filename]
    old_entry = old_map.get(filename)
    if old_entry is None:
      delta.append({
          "filename": filename,
          "kind": "added",
          "patch": new_entry.get("patch"),
          "changes": new_entry.get("changes") or 0,
      })
    elif file_fingerprint(old_entry) != file_fingerprint(new_entry):
      delta.append({
          "filename": filename,
          "kind": "modified",
          "patch": new_entry.get("patch"),
          "changes": new_entry.get("changes") or 0,
      })
  for filename in sorted(old_map):
    if filename not in new_map:
      delta.append({
          "filename": filename,
          "kind": "removed",
          "patch": old_map[filename].get("patch"),
          "changes": old_map[filename].get("changes") or 0,
      })
  return delta


def _wrap_line(line, limit=MAX_DELTA_LINE_CHARS):
  if len(line) <= limit:
    return [line]
  return [line[i:i + limit] for i in range(0, len(line), limit)]


def code_fence(text):
  """Returns a backtick fence longer than any backtick run in `text`."""
  longest = max((len(m.group(0)) for m in re.finditer(r"`+", text or "")), default=0)
  return "`" * max(3, longest + 1)


def render_delta(delta, old_sha, new_sha):
  """Renders incremental changes with every line bounded for safe injection."""
  if not delta:
    return NO_DELTA_TEXT
  parts = [
      f"Changes since previous reviewed commit `{old_sha}` (now at `{new_sha}`):",
      "",
  ]
  for entry in delta:
    parts.append(f"### `{entry['filename']}` ({entry['kind']})")
    patch = entry.get("patch")
    if patch:
      bounded_lines = []
      for raw in patch.splitlines():
        bounded_lines.extend(_wrap_line(raw))
      body = "\n".join(bounded_lines)
      fence = code_fence(body)
      parts.append(f"{fence}diff")
      parts.append(body)
      parts.append(fence)
    else:
      parts.append("(Patch omitted by GitHub API; inspect `.gemini/pr_head/`.)")
    parts.append("")
  return "\n".join(parts).strip()


def count_delta_lines(delta):
  """Counts added/removed lines in a delta list."""
  total = 0
  for entry in delta:
    patch = entry.get("patch")
    if patch:
      total += sum(
          1
          for line in patch.splitlines()
          if (line.startswith("+") and not line.startswith("+++"))
          or (line.startswith("-") and not line.startswith("---"))
      )
    else:
      total += int(entry.get("changes") or 0)
  return total


# ------------------------------------------------------------------------------
# Safe PR head staging (zero execution of untrusted code)
# ------------------------------------------------------------------------------


def _normalize_staged_path(raw_path):
  """Validates a relative archive path; returns normalized path or `None`."""
  if not raw_path or raw_path.startswith("/") or "\\" in raw_path:
    return None
  normalized = posixpath.normpath(raw_path)
  if normalized in ("", ".") or normalized.startswith("/") or normalized == "..":
    return None
  if normalized.startswith("../"):
    return None
  parts = normalized.split("/")
  for part in parts:
    lower = part.lower()
    if lower in _SCRUB_DIR_NAMES or lower.startswith(".env"):
      return None
  base_lower = parts[-1].lower()
  if base_lower in _SCRUB_BASENAMES:
    return None
  if any(base_lower.endswith(suffix) for suffix in _SCRUB_SUFFIXES):
    return None
  return normalized


def _is_binary_bytes(data):
  return b"\x00" in data[:8192]


def extract_safe_tar_stream(tar_bytes, dest_dir):
  """Extracts regular text files safely from a tar byte stream.

  Rejects symlinks, hardlinks, FIFOs, devices, traversal paths, instruction
  files (`GEMINI.md`, `CLAUDE.md`, `.env*`), `.git/`, `.gemini/`, `build/`,
  binary files, and files over `MAX_STAGED_FILE_BYTES`.

  Returns:
    Dict with `extracted` and `skipped` file counts.
  """
  dest_root = os.path.realpath(dest_dir)
  os.makedirs(dest_root, exist_ok=True)
  extracted = 0
  skipped = 0
  with tarfile.open(fileobj=io.BytesIO(tar_bytes), mode="r:*") as tf:
    for member in tf.getmembers():
      if member.isdir():
        continue
      if not member.isreg():
        skipped += 1
        continue
      rel = _normalize_staged_path(member.name)
      if rel is None:
        skipped += 1
        continue
      if member.size > MAX_STAGED_FILE_BYTES or extracted >= MAX_STAGED_FILES:
        skipped += 1
        continue
      file_obj = tf.extractfile(member)
      if file_obj is None:
        skipped += 1
        continue
      data = file_obj.read(MAX_STAGED_FILE_BYTES + 1)
      if len(data) > MAX_STAGED_FILE_BYTES or _is_binary_bytes(data):
        skipped += 1
        continue
      target = os.path.realpath(os.path.join(dest_root, rel))
      if not target.startswith(dest_root + os.sep):
        skipped += 1
        continue
      os.makedirs(os.path.dirname(target), exist_ok=True)
      with open(target, "wb") as out_file:
        out_file.write(data)
      extracted += 1
  return {"extracted": extracted, "skipped": skipped}


def stage_pr_head_via_git(repository, pull_number, head_sha, dest_dir):
  """Stages PR head via `git -c core.hooksPath=/dev/null fetch` + `archive`."""
  if not _REPO_RE.match(repository) or not _SHA_RE.match(head_sha or ""):
    raise ValueError("Invalid repository or head_sha")
  remote_url = f"https://github.com/{repository}.git"
  git_prefix = ["git", "-c", "core.hooksPath=/dev/null"]
  with tempfile.TemporaryDirectory(prefix="dwh-pr-git-") as tmp_git:
    subprocess.run(
        [*git_prefix, "init", "--bare", tmp_git],
        check=True,
        capture_output=True,
        text=True,
        timeout=GIT_TIMEOUT_SECONDS,
    )
    fetch_refs = [f"refs/pull/{pull_number}/head", head_sha]
    fetched_sha = None
    for ref in fetch_refs:
      proc = subprocess.run(
          [*git_prefix, "--git-dir", tmp_git, "fetch", "--no-tags", "--depth=1", remote_url, ref],
          capture_output=True,
          text=True,
          check=False,
          timeout=GIT_TIMEOUT_SECONDS,
      )
      if proc.returncode != 0:
        continue
      rev = subprocess.run(
          [*git_prefix, "--git-dir", tmp_git, "rev-parse", "FETCH_HEAD"],
          capture_output=True,
          text=True,
          check=False,
          timeout=GIT_TIMEOUT_SECONDS,
      )
      candidate = rev.stdout.strip()
      if rev.returncode == 0 and candidate.startswith(head_sha):
        fetched_sha = candidate
        break
    if not fetched_sha:
      raise RuntimeError(f"Could not fetch exact commit {head_sha}")
    archive = subprocess.run(
        [*git_prefix, "--git-dir", tmp_git, "archive", "--format=tar", fetched_sha],
        capture_output=True,
        check=True,
        timeout=GIT_TIMEOUT_SECONDS,
    )
    return extract_safe_tar_stream(archive.stdout, dest_dir)


def stage_pr_head_via_rest(repository, head_sha, files, dest_dir):
  """Fallback staging via REST contents API for changed files only."""
  dest_root = os.path.realpath(dest_dir)
  os.makedirs(dest_root, exist_ok=True)
  extracted = 0
  skipped = 0
  for entry in (files or [])[:REST_FALLBACK_MAX_FILES]:
    if not isinstance(entry, dict) or entry.get("status") == "removed":
      continue
    rel = _normalize_staged_path(entry.get("filename") or "")
    if rel is None:
      skipped += 1
      continue
    try:
      data = gh_api(f"repos/{repository}/contents/{rel}?ref={head_sha}")
    except GitHubError:
      skipped += 1
      continue
    if not isinstance(data, dict) or data.get("encoding") != "base64":
      skipped += 1
      continue
    raw = base64.b64decode(data.get("content") or "")
    if len(raw) > MAX_STAGED_FILE_BYTES or _is_binary_bytes(raw):
      skipped += 1
      continue
    target = os.path.realpath(os.path.join(dest_root, rel))
    if not target.startswith(dest_root + os.sep):
      skipped += 1
      continue
    os.makedirs(os.path.dirname(target), exist_ok=True)
    with open(target, "wb") as out_file:
      out_file.write(raw)
    extracted += 1
  return {"extracted": extracted, "skipped": skipped}


def stage_pr_head(repository, pull_number, head_sha, files, dest_dir):
  """Stages scrubbed PR head files, clearing any prior staged directory."""
  if os.path.exists(dest_dir):
    shutil.rmtree(dest_dir)
  os.makedirs(dest_dir, exist_ok=True)
  if not head_sha:
    return {"method": "none", "extracted": 0, "skipped": 0}
  try:
    stats = stage_pr_head_via_git(repository, pull_number, head_sha, dest_dir)
    return {"method": "git_archive", **stats}
  except (OSError, RuntimeError, ValueError, subprocess.SubprocessError, tarfile.TarError) as error:
    print(f"::warning::git archive staging failed ({error}); falling back to REST API.")
    stats = stage_pr_head_via_rest(repository, head_sha, files, dest_dir)
    return {"method": "rest_api", **stats}


# ------------------------------------------------------------------------------
# Review mode and thread helpers
# ------------------------------------------------------------------------------


def is_trusted_reply(comment, bot_login, pr_author):
  """True when a reply comes from the PR author or a repository maintainer."""
  login = (comment.get("author") or {}).get("login")
  if is_same_login(login, bot_login):
    return False
  return is_same_login(login, pr_author) or (
      comment.get("authorAssociation") in TRUSTED_ASSOCIATIONS
  )


def _started_by_bot(thread, bot_login):
  comments = thread["comments"]["nodes"]
  return bool(comments) and is_same_login(
      (comments[0].get("author") or {}).get("login"), bot_login
  )


def select_bot_threads(threads, bot_login):
  """Returns unresolved threads started by `bot_login`."""
  return [
      t for t in threads if not t.get("isResolved") and _started_by_bot(t, bot_login)
  ]


def _truncate(text, limit):
  cleaned = (text or "").strip()
  if len(cleaned) <= limit:
    return cleaned
  return cleaned[:limit - 1] + "..."


def summarize_thread(thread, bot_login, pr_author):
  """Builds the prompt view of a review thread."""
  comments = thread["comments"]["nodes"]
  total = thread.get("totalComments") or len(comments)
  if len(comments) > MAX_PROMPT_THREAD_COMMENTS:
    selected = [comments[0]] + comments[-(MAX_PROMPT_THREAD_COMMENTS - 1):]
  else:
    selected = comments
  omitted = max(0, total - len(selected))
  items = []
  for comment in selected:
    author_login = (comment.get("author") or {}).get("login") or "unknown"
    items.append({
        "author": author_login,
        "author_association": comment.get("authorAssociation") or "NONE",
        "trusted": is_trusted_reply(comment, bot_login, pr_author),
        "body": _truncate(comment.get("body"), MAX_COMMENT_CHARS),
    })
  return {
      "thread_id": thread["id"],
      "path": thread.get("path"),
      "line": thread.get("line") or thread.get("originalLine"),
      "is_outdated": bool(thread.get("isOutdated")),
      "omitted_comments": omitted,
      "comments": items,
  }


def other_bot_findings(threads, bot_login):
  """Compact list of resolved and overflow unresolved bot threads."""
  resolved = []
  open_overflow = []
  open_seen = 0
  for thread in threads:
    if not _started_by_bot(thread, bot_login):
      continue
    first = (thread["comments"]["nodes"][0].get("body") or "").splitlines()
    headline = _truncate(first[0] if first else "", 300)
    entry = {
        "path": thread.get("path"),
        "line": thread.get("line") or thread.get("originalLine"),
        "resolved": bool(thread.get("isResolved")),
        "summary": headline,
    }
    if thread.get("isResolved"):
      if len(resolved) < MAX_RESOLVED_FINDINGS:
        resolved.append(entry)
    else:
      open_seen += 1
      if open_seen > MAX_PREVIOUS_THREADS and len(open_overflow) < MAX_OVERFLOW_FINDINGS:
        open_overflow.append(entry)
  return resolved + open_overflow


def bot_reviews(reviews, bot_login):
  """Returns submitted (non-pending) reviews posted by `bot_login`."""
  return [
      r
      for r in reviews
      if r.get("state") != "PENDING"
      and is_same_login((r.get("user") or {}).get("login"), bot_login)
  ]


def decide_mode(requested_mode, reviews, head_sha, max_auto_reviews, *, labels=()):
  """Decides `skip`, `full`, or `compare` for a review request."""
  if requested_mode == MODE_AUTO_PLACEHOLDER and SKIP_LABEL in labels:
    return MODE_SKIP, f"PR has `{SKIP_LABEL}` label"
  if requested_mode == MODE_FULL:
    return MODE_FULL, "full review requested"
  if requested_mode == MODE_REPLY:
    return MODE_REPLY, "direct mention reply requested"
  if not reviews:
    return MODE_FULL, "no prior bot review on this PR"
  if len(reviews) >= max_auto_reviews:
    return MODE_SKIP, f"reached automatic review limit ({max_auto_reviews})"
  last_sha = reviews[-1].get("commit_id")
  if last_sha and head_sha and last_sha == head_sha:
    return MODE_SKIP, f"commit {head_sha[:7]} was already reviewed"
  return "compare", f"comparing {str(last_sha)[:7]}..{str(head_sha)[:7]}"


MODE_AUTO_PLACEHOLDER = "auto"


def build_pr_summary(pull, files, repository):
  """Builds bounded PR metadata JSON safe for `@{...}` injection."""
  if not isinstance(pull, dict):
    return {
        "title": "",
        "body": "",
        "body_truncated": False,
        "linked_github_issues": [],
        "linked_tracking_bugs": [],
        "files_truncated": False,
        "files": [],
    }
  title = _truncate(pull.get("title") or "", MAX_PR_TITLE_CHARS)
  raw_body = pull.get("body") or ""
  body_truncated = len(json.dumps(raw_body)) > MAX_PR_BODY_JSON_CHARS
  body = "" if body_truncated else raw_body
  issue_text = f"{pull.get('title') or ''}\n{raw_body}"
  gh_issues = []
  for m in _GITHUB_ISSUE_RE.finditer(issue_text):
    if m.group(1):
      gh_issues.append(int(m.group(1)))
    elif m.group(2) and m.group(2).lower() == repository.lower():
      gh_issues.append(int(m.group(3)))
  tracking_bugs = [int(m.group(1)) for m in _TRACKING_BUG_RE.finditer(issue_text)]
  file_items = []
  files_truncated = False
  if isinstance(files, list):
    files_truncated = len(files) > MAX_PR_SUMMARY_FILES
    for entry in files[:MAX_PR_SUMMARY_FILES]:
      if isinstance(entry, dict) and entry.get("filename"):
        file_items.append({
            "filename": entry["filename"],
            "status": entry.get("status") or "",
            "additions": int(entry.get("additions") or 0),
            "deletions": int(entry.get("deletions") or 0),
        })
  return {
      "title": title,
      "body": body,
      "body_truncated": body_truncated,
      "linked_github_issues": sorted(set(gh_issues)),
      "linked_tracking_bugs": sorted(set(tracking_bugs)),
      "files_truncated": files_truncated,
      "files": file_items,
  }


def compute_pr_stats(files, pull=None):
  """Computes total files, changed lines, and `large_pr` boolean."""
  if isinstance(files, list):
    total_files = len(files)
    total_lines = sum(
        int(f.get("additions") or 0) + int(f.get("deletions") or 0)
        for f in files
        if isinstance(f, dict)
    )
  elif isinstance(pull, dict):
    total_files = int(pull.get("changed_files") or 0)
    total_lines = int(pull.get("additions") or 0) + int(pull.get("deletions") or 0)
  else:
    total_files = 0
    total_lines = 0
  return {
      "total_files": total_files,
      "total_changed_lines": total_lines,
      "large_pr": total_lines > LARGE_PR_MAX_LINES or total_files > LARGE_PR_MAX_FILES,
  }


# ------------------------------------------------------------------------------
# Output parsing, sanitization, and review/thread application
# ------------------------------------------------------------------------------


def _unwrap_gemini_stdout(raw_text):
  """Extracts `.response` text from Gemini CLI's JSON stdout when present."""
  cleaned = (raw_text or "").strip()
  if not cleaned:
    return ""
  try:
    decoded = json.loads(cleaned)
  except ValueError:
    return raw_text
  if isinstance(decoded, dict) and isinstance(decoded.get("response"), str):
    return decoded["response"]
  return raw_text


def extract_review_output(raw_text):
  """Extracts the last valid `dwh-review-output` JSON object from model output."""
  text = _unwrap_gemini_stdout(raw_text)
  if not text:
    return None
  tagged = re.findall(
      rf"```json\s+{re.escape(OUTPUT_BLOCK_TAG)}\s*\n(.*?)```",
      text,
      flags=re.DOTALL | re.IGNORECASE,
  )
  candidates = list(reversed(tagged))
  if not candidates:
    generic = re.findall(r"```json\s*\n(.*?)```", text, flags=re.DOTALL | re.IGNORECASE)
    candidates = list(reversed(generic))
  for block in candidates:
    try:
      data = json.loads(block.strip())
    except ValueError:
      continue
    if isinstance(data, dict) and (
        "verdict" in data or "summary" in data or "direct_reply" in data
    ):
      return data
  return None


def _neutralize_mentions(text):
  """Neutralizes `@handle` mentions outside code fences and inline backticks."""
  parts = _CODE_SPAN_RE.split(text)
  out = []
  for idx, part in enumerate(parts):
    if idx % 2 == 1:
      out.append(part)
    else:
      out.append(_MENTION_RE.sub("@\u200b\\1", part))
  return "".join(out)


def sanitize_text(text, *, max_chars=MAX_INLINE_BODY_CHARS, single_line=False):
  """Strips HTML, redacts secrets/internal URLs, and neutralizes `@` mentions."""
  cleaned = _HTML_COMMENT_RE.sub("", str(text or ""))
  cleaned = _HTML_TAG_RE.sub("", cleaned)
  for pattern, replacement in _REDACT_PATTERNS:
    cleaned = pattern.sub(replacement, cleaned)
  cleaned = cleaned.replace("\u2014", "--").replace("\u2013", "--")
  if single_line:
    cleaned = cleaned.splitlines()[0] if cleaned.strip() else ""
    cleaned = re.sub(r"`{2,}", "`", cleaned)
    cleaned = " ".join(cleaned.split())
    cleaned = _MENTION_RE.sub("@\u200b\\1", cleaned)
  else:
    cleaned = _neutralize_mentions(cleaned).strip()
  if len(cleaned) > max_chars:
    cleaned = cleaned[:max_chars - 1] + "..."
  return cleaned


def sanitize_reason(reason):
  """Sanitizes a single-line thread verdict reason."""
  return sanitize_text(reason, max_chars=MAX_REASON_CHARS, single_line=True)


def plan_thread_actions(
    verdicts,
    live_threads,
    allowed_thread_ids,
    bot_login,
    head_sha,
    *,
    pr_author,
):
  """Converts model verdicts into safe replies/resolutions on bot threads."""
  live_by_id = {t["id"]: t for t in live_threads}
  short_sha = (head_sha or "")[:7]
  seen = set()
  actions = []
  for verdict in verdicts or []:
    if not isinstance(verdict, dict):
      continue
    thread_id = verdict.get("thread_id")
    kind = verdict.get("verdict")
    if thread_id in seen or thread_id not in allowed_thread_ids or kind not in VERDICTS:
      continue
    seen.add(thread_id)
    thread = live_by_id.get(thread_id)
    if thread is None or thread.get("isResolved"):
      continue
    comments = thread["comments"]["nodes"]
    if not comments:
      continue
    authors = [(c.get("author") or {}).get("login") for c in comments]
    bot_has_last_word = is_same_login(authors[-1], bot_login)
    trusted_reply = any(
        is_trusted_reply(c, bot_login, pr_author) for c in comments[1:]
    )
    already_rejected = any(
        FOLLOWUP_MARKER_FMT.format(verdict=VERDICT_DISPUTED_REJECT)
        in (c.get("body") or "")
        for c in comments
    )
    reason = sanitize_reason(verdict.get("reason"))
    marker = FOLLOWUP_MARKER_FMT.format(verdict=kind)
    body = None
    resolve = False
    if kind == VERDICT_STILL_OPEN_UNCHANGED:
      continue
    elif kind == VERDICT_STILL_OPEN_CHANGED:
      if bot_has_last_word:
        continue
      body = f"Still applies after `{short_sha}`: {reason}"
    elif kind == VERDICT_FIXED:
      body = f"Addressed in `{short_sha}`: {reason}"
      resolve = True
    elif kind == VERDICT_DISPUTED_ACCEPT:
      if not trusted_reply:
        continue
      body = f"Acknowledged: {reason}"
      resolve = True
    elif kind == VERDICT_DISPUTED_REJECT:
      if bot_has_last_word or not trusted_reply or already_rejected:
        continue
      body = (
          f"This still appears to apply: {reason} "
          "Leaving open for a human reviewer."
      )
    actions.append({
        "thread_id": thread_id,
        "verdict": kind,
        "reply_to": comments[0]["databaseId"],
        "body": f"{body}\n\n{marker}",
        "resolve": resolve,
    })
  return actions


def _format_inline_body(item):
  label = str(item.get("label") or "").strip().lower()
  prefix = _LABEL_SEVERITY_PREFIX.get(label, "**[should-fix]**")
  rule_id = str(item.get("rule_id") or "").strip().upper()
  rule_tag = f" `{rule_id}`" if _RULE_ID_RE.match(rule_id) else ""
  body = sanitize_text(item.get("body"), max_chars=MAX_INLINE_BODY_CHARS)
  text = f"{prefix}{rule_tag} {body}".strip()
  suggestion = item.get("suggestion")
  if isinstance(suggestion, str) and suggestion.strip():
    cleaned_sugg = _HTML_COMMENT_RE.sub("", suggestion)
    for pattern, replacement in _REDACT_PATTERNS:
      cleaned_sugg = pattern.sub(replacement, cleaned_sugg)
    fence = code_fence(cleaned_sugg)
    text = f"{text}\n\n{fence}suggestion\n{cleaned_sugg.rstrip()}\n{fence}"
  return text


def partition_inline_comments(raw_comments, valid_hunk_lines, *, mode):
  """Filters, caps, and splits inline comments into hunk-valid vs overflow."""
  limit = MAX_INLINE_INCREMENTAL if mode == MODE_INCREMENTAL else MAX_INLINE_FULL
  filtered = []
  for item in raw_comments or []:
    if not isinstance(item, dict):
      continue
    label = str(item.get("label") or "").strip().lower()
    if label not in _INLINE_LABELS:
      continue
    path = str(item.get("path") or "").strip()
    line = item.get("line")
    side = str(item.get("side") or "RIGHT").strip().upper()
    if side not in ("RIGHT", "LEFT"):
      side = "RIGHT"
    if not path or not isinstance(line, int) or isinstance(line, bool) or line <= 0:
      continue
    if not str(item.get("body") or "").strip():
      continue
    filtered.append({
        "path": path,
        "line": line,
        "side": side,
        "label": label,
        "rule_id": str(item.get("rule_id") or "").strip().upper(),
        "body": str(item.get("body") or ""),
        "suggestion": item.get("suggestion") if isinstance(item.get("suggestion"), str) else "",
    })

  # Keep all blocking findings even past the cap; cap should-fix findings.
  blocking = [c for c in filtered if c["label"] == "blocking"]
  should_fix = [c for c in filtered if c["label"] == "should-fix"]
  remaining_slots = max(0, limit - len(blocking))
  selected = blocking + should_fix[:remaining_slots]

  inline_payload = []
  outside_hunks = []
  for item in selected:
    valid_for_file = valid_hunk_lines.get(item["path"], {})
    formatted = _format_inline_body(item)
    if item["line"] in valid_for_file.get(item["side"], set()):
      inline_payload.append({
          "path": item["path"],
          "line": item["line"],
          "side": item["side"],
          "body": formatted,
      })
    else:
      outside_hunks.append({
          "path": item["path"],
          "line": item["line"],
          "side": item["side"],
          "body": formatted,
      })
  return inline_payload, outside_hunks


def build_review_summary(output, *, mode, head_sha, outside_hunks, verdict_counts):
  """Builds the sanitized markdown review summary with hidden state marker."""
  verdict_line = sanitize_text(output.get("verdict") or "", max_chars=300, single_line=True)
  summary_text = sanitize_text(output.get("summary") or "", max_chars=MAX_SUMMARY_CHARS)
  parts = ["## Automated PR Review", ""]
  if verdict_line:
    parts.append(f"**Verdict:** {verdict_line}")
  if verdict_counts:
    fixed = verdict_counts.get(VERDICT_FIXED, 0)
    still_open = verdict_counts.get(VERDICT_STILL_OPEN_UNCHANGED, 0) + verdict_counts.get(
        VERDICT_STILL_OPEN_CHANGED, 0
    )
    disputed = verdict_counts.get(VERDICT_DISPUTED_ACCEPT, 0) + verdict_counts.get(
        VERDICT_DISPUTED_REJECT, 0
    )
    parts.append(
        f"**Earlier findings:** {fixed} fixed, {still_open} still open, {disputed} disputed."
    )
  if summary_text:
    parts.extend(["", summary_text])
  if outside_hunks:
    parts.extend(["", "### Additional findings (outside diff hunks)"])
    for item in outside_hunks:
      parts.append(f"- `{item['path']}:{item['line']}` ({item['side']}): {item['body']}")
  if mode != MODE_INCREMENTAL:
    nits = [
        sanitize_text(n, max_chars=250, single_line=True)
        for n in (output.get("nits") or [])
        if str(n or "").strip()
    ]
    if nits:
      parts.extend(["", "### Nits"])
      parts.extend(f"- {n}" for n in nits[:10])
  questions = [
      sanitize_text(q, max_chars=400, single_line=True)
      for q in (output.get("questions") or [])
      if str(q or "").strip()
  ]
  if questions:
    parts.extend(["", "### Open questions"])
    parts.extend(f"- {q}" for q in questions[:5])
  parts.extend(["", REVIEW_MARKER_FMT.format(sha=head_sha, mode=mode)])
  return "\n".join(parts).strip()


# ------------------------------------------------------------------------------
# Failure classification and telemetry
# ------------------------------------------------------------------------------


def extract_terminal_error(text):
  """Returns a concise terminal error snippet from stdout/stderr text."""
  cleaned = (text or "").strip()
  if not cleaned:
    return ""
  tail = cleaned[-4000:]
  return tail


def classify_failure(error_text, stdout_text="", *, elapsed_seconds=None, timeout_minutes=None):
  """Classifies a Gemini CLI failure into a failure type and retry flag."""
  combined = f"{error_text or ''}\n{stdout_text or ''}"
  if (
      elapsed_seconds is not None
      and timeout_minutes is not None
      and elapsed_seconds >= (timeout_minutes * 60) - 30
  ):
    return FAILURE_TIMED_OUT, False
  for kind, pattern in _FAILURE_PATTERNS:
    if pattern.search(combined):
      return kind, kind in RETRYABLE_FAILURES
  if _TERMINAL_NETWORK_RE.search(extract_terminal_error(combined)):
    return FAILURE_NETWORK, True
  return FAILURE_OTHER, False


def compute_backoff_seconds(*, rng=None):
  """Returns a jittered retry backoff between 45 and 75 seconds."""
  generator = rng or random
  return generator.randint(45, 75)


def gemini_token_stats(stdout_text):
  """Extracts token counts from Gemini CLI JSON stdout if available."""
  try:
    decoded = json.loads((stdout_text or "").strip())
  except ValueError:
    return {}
  stats = decoded.get("stats") if isinstance(decoded, dict) else None
  models = stats.get("models") if isinstance(stats, dict) else None
  if not isinstance(models, dict):
    return {}
  totals = {"input": 0, "output": 0, "cached": 0, "thoughts": 0}
  for info in models.values():
    tokens = info.get("tokens") if isinstance(info, dict) else None
    if not isinstance(tokens, dict):
      continue
    totals["input"] += int(tokens.get("input") or tokens.get("prompt") or 0)
    totals["output"] += int(tokens.get("output") or tokens.get("candidates") or 0)
    totals["cached"] += int(tokens.get("cached") or 0)
    totals["thoughts"] += int(tokens.get("thoughts") or 0)
  return totals


def _parse_iso_epoch(timestamp):
  if not timestamp:
    return None
  try:
    parsed = time.strptime(timestamp.replace("Z", "+00:00")[:19], "%Y-%m-%dT%H:%M:%S")
    return calendar.timegm(parsed)
  except ValueError:
    return None


def find_posted_review_or_reply(reviews, issue_comments, bot_login, head_sha, since_epoch):
  """Returns True if `bot_login` posted a review or reply for `head_sha` since `since_epoch`."""
  short_sha = (head_sha or "")[:7]
  review_marker = f"<!-- dwh-review-bot:review sha={head_sha}"
  reply_marker = REPLY_MARKER_FMT.format(sha=short_sha)
  for rev in reviews or []:
    if not is_same_login((rev.get("user") or {}).get("login"), bot_login):
      continue
    if rev.get("state") == "PENDING":
      continue
    ts = _parse_iso_epoch(rev.get("submitted_at"))
    if ts is not None and since_epoch and ts < since_epoch:
      continue
    if rev.get("commit_id") == head_sha or review_marker in (rev.get("body") or ""):
      return True
  for comment in issue_comments or []:
    if not is_same_login((comment.get("user") or {}).get("login"), bot_login):
      continue
    ts = _parse_iso_epoch(comment.get("created_at"))
    if ts is not None and since_epoch and ts < since_epoch:
      continue
    if reply_marker in (comment.get("body") or ""):
      return True
  return False


# ------------------------------------------------------------------------------
# I/O helpers and subcommands
# ------------------------------------------------------------------------------


def write_output(name, value):
  """Writes a key=value pair to `$GITHUB_OUTPUT` when running in Actions."""
  output_path = os.environ.get("GITHUB_OUTPUT")
  if output_path:
    with open(output_path, "a", encoding="utf-8") as handle:
      handle.write(f"{name}={value}\n")
  print(f"{name}={value}")


def write_json(path, data):
  """Writes indented JSON with backticks escaped so it cannot close fences."""
  serialized = json.dumps(data, indent=2).replace("`", "\\u0060")
  with open(path, "w", encoding="utf-8") as handle:
    handle.write(serialized + "\n")


def _write_geminiignore(repo_root="."):
  ignore_path = os.path.join(repo_root, ".geminiignore")
  content = "\n".join([
      ".geminiignore",
      "!.gemini/",
      "!.gemini/context.json",
      "!.gemini/pr_summary.json",
      "!.gemini/pr_body.md",
      "!.gemini/pr.diff",
      "!.gemini/review_mode.json",
      "!.gemini/review_delta.md",
      "!.gemini/trigger_thread.json",
      "!.gemini/previous_threads.json",
      "!.gemini/other_findings.json",
      "!.gemini/pr_head/",
      "!.gemini/pr_head/**",
      "!.github/review-bot/REVIEW.md",
      "",
  ])
  with open(ignore_path, "w", encoding="utf-8") as handle:
    handle.write(content)


def _find_trigger_thread(threads, comment_id_str, bot_login, pr_author):
  if not comment_id_str:
    return None
  try:
    target_id = int(comment_id_str)
  except ValueError:
    return None
  for thread in threads:
    comments = thread["comments"]["nodes"]
    if any(c.get("databaseId") == target_id for c in comments):
      summary = summarize_thread(thread, bot_login, pr_author)
      summary["is_bot_owned"] = _started_by_bot(thread, bot_login)
      summary["is_resolved"] = bool(thread.get("isResolved"))
      summary["root_comment_id"] = comments[0]["databaseId"]
      return summary
  return None


def _post_cap_comment_once(repository, number, max_auto_reviews):
  comments = (
      gh_api(f"repos/{repository}/issues/{number}/comments?per_page=100", paginate=True)
      or []
  )
  if any(CAP_MARKER in (c.get("body") or "") for c in comments):
    return
  body = (
      f"This pull request reached the limit of {max_auto_reviews} automatic "
      "reviews, so new pushes will not trigger automatic reviews. Comment "
      "`@gemini-cli /review` or add the `gemini-review` label to request "
      f"another review.\n\n{CAP_MARKER}"
  )
  gh_api(
      f"repos/{repository}/issues/{number}/comments",
      method="POST",
      fields={"body": body},
  )


def _delete_pending_reviews(repository, number, reviews, bot_login):
  for rev in reviews or []:
    if rev.get("state") != "PENDING" or not is_same_login(
        (rev.get("user") or {}).get("login"), bot_login
    ):
      continue
    rev_id = rev.get("id")
    try:
      gh_api(f"repos/{repository}/pulls/{number}/reviews/{rev_id}", method="DELETE")
      print(f"Deleted stale pending review {rev_id}.")
    except GitHubError as error:
      print(f"::warning::Could not delete stale pending review {rev_id}: {error}")


def prepare(args):
  """Prepares context files, diff, and scrubbed PR head tree for Gemini CLI."""
  os.makedirs(args.output_dir, exist_ok=True)
  repository = args.repository
  if not _REPO_RE.match(repository):
    raise SystemExit(f"Invalid repository: {repository!r}")
  owner, repo = repository.split("/", 1)
  number = args.pull_number
  request_type = args.request_type or "review"
  requested_mode = MODE_REPLY if request_type == "reply" else (args.mode or MODE_FULL)

  try:
    pull = gh_api(f"repos/{repository}/pulls/{number}")
    head_sha = (pull.get("head") or {}).get("sha") or ""
    base_ref = (pull.get("base") or {}).get("ref") or "main"
    pr_author = (pull.get("user") or {}).get("login") or ""
    labels = tuple(
        str(lbl.get("name") or "")
        for lbl in (pull.get("labels") or [])
        if isinstance(lbl, dict)
    )
    all_reviews = (
        gh_api(f"repos/{repository}/pulls/{number}/reviews?per_page=100", paginate=True)
        or []
    )
    reviews = bot_reviews(all_reviews, args.bot_login)
    all_threads = fetch_review_threads(owner, repo, number)
  except (GitHubError, OSError, KeyError, TypeError, ValueError) as error:
    print(f"::warning::Could not fetch PR state: {error}")
    mode = MODE_SKIP
    write_json(os.path.join(args.output_dir, "review_mode.json"), {"mode": mode, "reason": str(error)})
    write_output("mode", mode)
    write_output("head_sha", "")
    write_output("previous_thread_count", 0)
    write_output("prepared_at", int(time.time()))
    return

  open_threads = select_bot_threads(all_threads, args.bot_login)
  prompt_threads = open_threads[:MAX_PREVIOUS_THREADS]
  mode, reason = decide_mode(
      requested_mode, reviews, head_sha, args.max_auto_reviews, labels=labels
  )
  delta_text = NO_DELTA_TEXT
  previous_sha = reviews[-1].get("commit_id") if reviews else None
  changed_files = []
  delta_lines = 0
  new_files = None
  trigger_thread = {}

  if mode == "compare":
    old_files = fetch_compare_files(repository, base_ref, previous_sha)
    new_files = fetch_compare_files(repository, base_ref, head_sha)
    if old_files is None or new_files is None:
      mode, reason = MODE_FULL, "could not compare with previous reviewed commit"
    else:
      delta = compute_delta(old_files, new_files)
      if not delta:
        mode, reason = MODE_SKIP, f"diff unchanged since {previous_sha}"
      else:
        delta_text = render_delta(delta, previous_sha, head_sha)
        changed_files = [{"filename": d["filename"], "kind": d["kind"]} for d in delta]
        delta_lines = count_delta_lines(delta)
        if len(delta_text) > MAX_DELTA_CHARS:
          mode, reason = MODE_FULL, "delta too large for incremental review"
          delta_text = NO_DELTA_TEXT
        else:
          mode, reason = MODE_INCREMENTAL, f"{len(delta)} file(s) changed since {previous_sha}"
  elif mode in (MODE_FULL, MODE_REPLY):
    new_files = fetch_compare_files(repository, base_ref, head_sha)

  if mode == MODE_REPLY:
    if args.trigger_event == "pull_request_review_comment":
      found = _find_trigger_thread(
          all_threads, args.trigger_comment_id, args.bot_login, pr_author
      )
      if found is None:
        mode, reason = MODE_SKIP, f"trigger review comment {args.trigger_comment_id} not found"
      else:
        trigger_thread = found
    else:
      try:
        comment = gh_api(
            f"repos/{repository}/issues/comments/{args.trigger_comment_id}"
        )
      except GitHubError as error:
        print(f"::warning::Could not fetch trigger issue comment: {error}")
        mode, reason = MODE_SKIP, "trigger issue comment not found"
      else:
        trigger_thread = {
            "event": "issue_comment",
            "comment_id": comment.get("id"),
            "author": (comment.get("user") or {}).get("login") or "unknown",
            "body": _truncate(comment.get("body"), MAX_COMMENT_CHARS),
            "is_bot_owned": False,
        }

  if mode == MODE_SKIP:
    if requested_mode == MODE_AUTO_PLACEHOLDER and len(reviews) >= args.max_auto_reviews:
      try:
        _post_cap_comment_once(repository, number, args.max_auto_reviews)
      except GitHubError as error:
        print(f"::warning::Could not post review limit notice: {error}")
    write_json(os.path.join(args.output_dir, "review_mode.json"), {"mode": mode, "reason": reason})
    write_output("mode", mode)
    write_output("head_sha", head_sha)
    write_output("previous_thread_count", 0)
    write_output("prepared_at", int(time.time()))
    return

  _delete_pending_reviews(repository, number, all_reviews, args.bot_login)
  diff_text = gh_api(
      f"repos/{repository}/pulls/{number}",
      accept="application/vnd.github.v3.diff",
      raw=True,
  )
  with open(os.path.join(args.output_dir, "pr.diff"), "w", encoding="utf-8") as handle:
    handle.write(diff_text)

  stage_stats = stage_pr_head(
      repository,
      number,
      head_sha,
      new_files,
      os.path.join(args.output_dir, "pr_head"),
  )
  pr_summary = build_pr_summary(pull, new_files, repository)
  if pr_summary["body_truncated"]:
    with open(os.path.join(args.output_dir, "pr_body.md"), "w", encoding="utf-8") as handle:
      handle.write((pull.get("body") or "") + "\n")

  pr_stats = compute_pr_stats(new_files, pull=pull)
  max_inline = MAX_INLINE_INCREMENTAL if mode == MODE_INCREMENTAL else MAX_INLINE_FULL
  write_json(
      os.path.join(args.output_dir, "context.json"),
      {
          "repository": repository,
          "pull_request_number": number,
          "request_type": request_type,
          "additional_context": _truncate(
              os.environ.get("ADDITIONAL_CONTEXT", ""), 1_000
          ),
      },
  )
  write_json(
      os.path.join(args.output_dir, "review_mode.json"),
      {
          "mode": mode,
          "reason": reason,
          "head_sha": head_sha,
          "previous_review_sha": previous_sha,
          "changed_files": changed_files,
          "max_inline_comments": max_inline,
          "delta_lines": delta_lines,
          "prior_review_count": len(reviews),
          "previous_thread_count": len(prompt_threads),
          "stage_stats": stage_stats,
          **pr_stats,
      },
  )
  with open(os.path.join(args.output_dir, "review_delta.md"), "w", encoding="utf-8") as handle:
    handle.write(delta_text + "\n")
  write_json(os.path.join(args.output_dir, "pr_summary.json"), pr_summary)
  write_json(os.path.join(args.output_dir, "trigger_thread.json"), trigger_thread)
  write_json(
      os.path.join(args.output_dir, "previous_threads.json"),
      [summarize_thread(t, args.bot_login, pr_author) for t in prompt_threads],
  )
  write_json(
      os.path.join(args.output_dir, "other_findings.json"),
      other_bot_findings(all_threads, args.bot_login),
  )
  _write_geminiignore(".")
  print(f"Prepared mode={mode} ({reason}) staged={stage_stats}")
  write_output("mode", mode)
  write_output("head_sha", head_sha)
  write_output("previous_thread_count", len(prompt_threads))
  write_output("prepared_at", int(time.time()))


def _read_file_text(path, max_bytes=None):
  if not os.path.exists(path):
    return ""
  with open(path, "r", encoding="utf-8", errors="replace") as handle:
    return handle.read() if max_bytes is None else handle.read(max_bytes)


def apply(args):
  """Posts sanitized COMMENT-only review or direct reply from stdout.log."""
  result = {
      "status": "",
      "mode": "",
      "inline_posted": 0,
      "outside_hunk_count": 0,
      "verdict_counts": {},
      "replies": 0,
      "resolved": 0,
      "failures": 0,
  }
  repository = args.repository
  owner, repo = repository.split("/", 1)
  number = args.pull_number
  stdout_path = args.stdout_log or GEMINI_STDOUT_LOG
  mode_info = _read_json_or_empty(os.path.join(args.output_dir, "review_mode.json"))
  mode = mode_info.get("mode") or MODE_FULL
  result["mode"] = mode

  output = extract_review_output(_read_file_text(stdout_path))
  if output is None:
    print("::warning::No valid dwh-review-output JSON block found in stdout.log.")
    result["status"] = "no_output"
    write_json(os.path.join(args.output_dir, "apply_result.json"), result)
    return

  previous_threads = _read_json_or_empty(
      os.path.join(args.output_dir, "previous_threads.json")
  )
  allowed_thread_ids = {
      t["thread_id"] for t in previous_threads if isinstance(t, dict) and t.get("thread_id")
  }
  short_sha = (args.head_sha or "")[:7]

  if mode == MODE_REPLY:
    trigger_thread = _read_json_or_empty(
        os.path.join(args.output_dir, "trigger_thread.json")
    )
    direct = output.get("direct_reply") if isinstance(output.get("direct_reply"), dict) else {}
    reply_body = sanitize_text(
        direct.get("body") or output.get("summary") or "",
        max_chars=MAX_REPLY_CHARS,
    )
    if not reply_body:
      result["status"] = "empty_reply"
      write_json(os.path.join(args.output_dir, "apply_result.json"), result)
      return
    full_body = f"{reply_body}\n\n{REPLY_MARKER_FMT.format(sha=short_sha)}"
    if args.trigger_event == "pull_request_review_comment" and trigger_thread.get("root_comment_id"):
      gh_api(
          f"repos/{repository}/pulls/{number}/comments/{trigger_thread['root_comment_id']}/replies",
          method="POST",
          fields={"body": full_body},
      )
      result["replies"] += 1
      thread_id = trigger_thread.get("thread_id")
      if (
          bool(direct.get("resolve_trigger_thread"))
          and thread_id
          and thread_id in allowed_thread_ids
          and not trigger_thread.get("is_resolved")
      ):
        gh_api(
            "graphql",
            method="POST",
            fields={"query": RESOLVE_MUTATION, "threadId": thread_id},
        )
        result["resolved"] += 1
    else:
      gh_api(
          f"repos/{repository}/issues/{number}/comments",
          method="POST",
          fields={"body": full_body},
      )
      result["replies"] += 1
    result["status"] = "replied"
    write_json(os.path.join(args.output_dir, "apply_result.json"), result)
    return

  diff_text = _read_file_text(os.path.join(args.output_dir, "pr.diff"))
  valid_lines = parse_diff_hunk_lines(diff_text)
  inline_payload, outside_hunks = partition_inline_comments(
      output.get("inline_comments") or [],
      valid_lines,
      mode=mode,
  )
  result["outside_hunk_count"] = len(outside_hunks)

  verdicts = output.get("verdicts") if isinstance(output.get("verdicts"), list) else []
  verdict_counts = {}
  for entry in verdicts:
    if isinstance(entry, dict) and entry.get("verdict") in VERDICTS:
      kind = entry["verdict"]
      verdict_counts[kind] = verdict_counts.get(kind, 0) + 1
  result["verdict_counts"] = verdict_counts

  summary_body = build_review_summary(
      output,
      mode=mode,
      head_sha=args.head_sha,
      outside_hunks=outside_hunks,
      verdict_counts=verdict_counts,
  )
  review_payload = {
      "commit_id": args.head_sha,
      "event": "COMMENT",
      "body": summary_body,
      "comments": inline_payload,
  }
  try:
    gh_api(f"repos/{repository}/pulls/{number}/reviews", method="POST", fields=review_payload)
    result["inline_posted"] = len(inline_payload)
  except GitHubError as error:
    if error.status_code == 422 and inline_payload:
      print(
          "::warning::GitHub rejected inline comments with HTTP 422; "
          "retrying as summary-only COMMENT review."
      )
      fallback_body = build_review_summary(
          output,
          mode=mode,
          head_sha=args.head_sha,
          outside_hunks=inline_payload + outside_hunks,
          verdict_counts=verdict_counts,
      )
      gh_api(
          f"repos/{repository}/pulls/{number}/reviews",
          method="POST",
          fields={
              "commit_id": args.head_sha,
              "event": "COMMENT",
              "body": fallback_body,
              "comments": [],
          },
      )
      result["outside_hunk_count"] += len(inline_payload)
      result["inline_posted"] = 0
    else:
      raise

  if allowed_thread_ids and verdicts:
    try:
      pull = gh_api(f"repos/{repository}/pulls/{number}")
      pr_author = (pull.get("user") or {}).get("login") or ""
      live_threads = fetch_review_threads(owner, repo, number)
      actions = plan_thread_actions(
          verdicts,
          live_threads,
          allowed_thread_ids,
          args.bot_login,
          args.head_sha,
          pr_author=pr_author,
      )
      for action in actions:
        try:
          gh_api(
              f"repos/{repository}/pulls/{number}/comments/{action['reply_to']}/replies",
              method="POST",
              fields={"body": action["body"]},
          )
          result["replies"] += 1
          if action["resolve"]:
            gh_api(
                "graphql",
                method="POST",
                fields={"query": RESOLVE_MUTATION, "threadId": action["thread_id"]},
            )
            result["resolved"] += 1
        except GitHubError as err:
          result["failures"] += 1
          print(f"::warning::Could not update thread {action['thread_id']}: {err}")
    except GitHubError as err:
      result["failures"] += 1
      print(f"::warning::Could not apply thread verdicts: {err}")

  result["status"] = "applied"
  write_json(os.path.join(args.output_dir, "apply_result.json"), result)


def _read_json_or_empty(path):
  if not os.path.exists(path):
    return {}
  try:
    with open(path, "r", encoding="utf-8") as handle:
      return json.load(handle)
  except (OSError, ValueError):
    return {}


def classify(args):
  """Classifies a failed model run and decides whether to retry once."""
  stderr_text = _read_file_text(GEMINI_STDERR_LOG)[-MAX_ERROR_CHARS:]
  stdout_text = _read_file_text(GEMINI_STDOUT_LOG)[-MAX_ERROR_CHARS:]
  elapsed = None
  if args.attempt_started_at:
    elapsed = max(0, int(time.time()) - int(args.attempt_started_at))
  failure_type, retryable = classify_failure(
      stderr_text,
      stdout_text,
      elapsed_seconds=elapsed,
      timeout_minutes=args.attempt_timeout_minutes,
  )
  backoff = compute_backoff_seconds() if retryable else 0
  write_output("failure_type", failure_type)
  write_output("retryable", "true" if retryable else "false")
  write_output("backoff_seconds", backoff)


def before_retry(args):
  """Checks whether a review/reply already posted before allowing a retry."""
  try:
    reviews = (
        gh_api(
            f"repos/{args.repository}/pulls/{args.pull_number}/reviews?per_page=100",
            paginate=True,
        )
        or []
    )
    comments = (
        gh_api(
            f"repos/{args.repository}/issues/{args.pull_number}/comments?per_page=100",
            paginate=True,
        )
        or []
    )
    already = find_posted_review_or_reply(
        reviews, comments, args.bot_login, args.head_sha, args.since
    )
  except GitHubError as error:
    print(f"::warning::Could not check existing reviews before retry: {error}")
    write_output("already_posted", "unknown")
    return
  if not already:
    for path in (GEMINI_STDOUT_LOG, GEMINI_STDERR_LOG):
      if os.path.exists(path):
        os.remove(path)
  write_output("already_posted", "true" if already else "false")


def telemetry(args):
  """Writes counts-only telemetry JSON and step summary."""
  mode_info = _read_json_or_empty(os.path.join(args.output_dir, "review_mode.json"))
  apply_info = _read_json_or_empty(os.path.join(args.output_dir, "apply_result.json"))
  started = int(os.environ.get("STARTED_AT") or 0)
  duration = max(0, int(time.time()) - started) if started else 0
  record = {
      "repository": os.environ.get("REPOSITORY", ""),
      "pull_number": os.environ.get("PULL_NUMBER", ""),
      "run_id": os.environ.get("RUN_ID", ""),
      "run_attempt": os.environ.get("RUN_ATTEMPT", ""),
      "trigger": os.environ.get("TRIGGER", ""),
      "requested_mode": os.environ.get("REQUESTED_MODE", ""),
      "resolved_mode": mode_info.get("mode", ""),
      "delta_lines": mode_info.get("delta_lines", 0),
      "total_changed_lines": mode_info.get("total_changed_lines", 0),
      "first_outcome": os.environ.get("FIRST_OUTCOME", ""),
      "first_failure_type": os.environ.get("FIRST_FAILURE_TYPE", ""),
      "already_posted": os.environ.get("ALREADY_POSTED", ""),
      "retry_outcome": os.environ.get("RETRY_OUTCOME", ""),
      "job_status": os.environ.get("JOB_STATUS", ""),
      "apply_status": apply_info.get("status", ""),
      "inline_posted": apply_info.get("inline_posted", 0),
      "outside_hunk_count": apply_info.get("outside_hunk_count", 0),
      "replies": apply_info.get("replies", 0),
      "resolved": apply_info.get("resolved", 0),
      "verdict_counts": apply_info.get("verdict_counts", {}),
      "tokens": gemini_token_stats(_read_file_text(GEMINI_STDOUT_LOG)),
      "duration_seconds": duration,
  }
  if args.output:
    with open(args.output, "w", encoding="utf-8") as handle:
      json.dump(record, handle, indent=2)
      handle.write("\n")
  summary_path = os.environ.get("GITHUB_STEP_SUMMARY")
  if summary_path:
    lines = [
        "### Gemini PR Review Telemetry",
        "",
        f"- Mode: `{record['resolved_mode']}` (requested: `{record['requested_mode']}`)",
        f"- Inline posted: {record['inline_posted']} (outside hunks: {record['outside_hunk_count']})",
        f"- Replies: {record['replies']}, resolved: {record['resolved']}",
        f"- Duration: {record['duration_seconds']}s",
    ]
    with open(summary_path, "a", encoding="utf-8") as handle:
      handle.write("\n".join(lines) + "\n")


def main(argv=None):
  parser = argparse.ArgumentParser(description=__doc__)
  sub = parser.add_subparsers(dest="command", required=True)

  p_prep = sub.add_parser("prepare")
  p_prep.add_argument("--repository", required=True)
  p_prep.add_argument("--pull-number", type=int, required=True)
  p_prep.add_argument("--request-type", default="review")
  p_prep.add_argument("--mode", default="full")
  p_prep.add_argument("--trigger-event", default="pull_request")
  p_prep.add_argument("--trigger-comment-id", default="")
  p_prep.add_argument("--bot-login", default="github-actions[bot]")
  p_prep.add_argument("--max-auto-reviews", type=int, default=DEFAULT_MAX_AUTO_REVIEWS)
  p_prep.add_argument("--output-dir", default=".gemini")
  p_prep.set_defaults(func=prepare)

  p_apply = sub.add_parser("apply")
  p_apply.add_argument("--repository", required=True)
  p_apply.add_argument("--pull-number", type=int, required=True)
  p_apply.add_argument("--trigger-event", default="pull_request")
  p_apply.add_argument("--trigger-comment-id", default="")
  p_apply.add_argument("--bot-login", default="github-actions[bot]")
  p_apply.add_argument("--head-sha", default="")
  p_apply.add_argument("--stdout-log", default="")
  p_apply.add_argument("--output-dir", default=".gemini")
  p_apply.set_defaults(func=apply)

  p_cls = sub.add_parser("classify")
  p_cls.add_argument("--attempt-timeout-minutes", type=int, default=20)
  p_cls.add_argument("--attempt-started-at", default="")
  p_cls.set_defaults(func=classify)

  p_ret = sub.add_parser("before-retry")
  p_ret.add_argument("--repository", required=True)
  p_ret.add_argument("--pull-number", type=int, required=True)
  p_ret.add_argument("--bot-login", default="github-actions[bot]")
  p_ret.add_argument("--head-sha", required=True)
  p_ret.add_argument("--since", type=int, default=0)
  p_ret.set_defaults(func=before_retry)

  p_tel = sub.add_parser("telemetry")
  p_tel.add_argument("--output-dir", default=".gemini")
  p_tel.add_argument("--output", default="")
  p_tel.set_defaults(func=telemetry)

  args = parser.parse_args(argv)
  args.func(args)


if __name__ == "__main__":
  main()
