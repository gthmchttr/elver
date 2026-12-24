#!/usr/bin/env python3
"""Open the issue for a failed nightly run, or add to the one that is open.

Reads RESULTS (the workflow's `toJSON(needs)`), SEED, RUN_URL and GITHUB_REPOSITORY, and uses `gh`
with GH_TOKEN. Does nothing when every job succeeded.
"""

import json
import os
import subprocess
import sys

TITLE = "Nightly run failed"
# Failing does not mean that Elver is broken today, only that it may be after an update.
ADVANCE_NOTICE = {"newest-core", "newest"}


def body(results, seed, run_url):
    """The text to post, or None if there is nothing to report."""
    failed = {job: r["result"] for job, r in results.items() if r["result"] != "success"}
    if not failed:
        return None
    lines = [f"The [nightly run]({run_url}) did not succeed.", ""]
    for job, result in sorted(failed.items()):
        note = " (newest dependency versions; nothing is blocked by this)" if job in ADVANCE_NOTICE else ""
        lines.append(f"- `{job}`: {result}{note}")
    lines += ["", f"Conformance seed: `{seed}`. To repeat it, start the Nightly workflow with this seed."]
    return "\n".join(lines) + "\n"


def gh(*args, stdin=None):
    return subprocess.run(["gh", *args], input=stdin, capture_output=True, check=True, text=True).stdout


def open_issue(repo, run=gh):
    """The number of the open issue this script made, if there is one."""
    # Only the workflow's own issues: anyone can open one with the same title.
    found = json.loads(run(
        "api", f"repos/{repo}/issues?state=open&creator=github-actions%5Bbot%5D&per_page=100"
    ))
    numbers = [i["number"] for i in found if i["title"] == TITLE and "pull_request" not in i]
    return min(numbers, default=None)


def report(repo, text, run=gh):
    number = open_issue(repo, run)
    if number is None:
        run("issue", "create", "--repo", repo, "--title", TITLE, "--body-file", "-", stdin=text)
    else:
        run("issue", "comment", str(number), "--repo", repo, "--body-file", "-", stdin=text)


def main():
    env = os.environ
    text = body(json.loads(env["RESULTS"]), env["SEED"], env["RUN_URL"])
    if text:
        report(env["GITHUB_REPOSITORY"], text)
    return 0


if __name__ == "__main__":
    sys.exit(main())
