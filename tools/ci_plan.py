#!/usr/bin/env python3
"""What the workflow Connectors has to run for a change.

    ci_plan.py plan BASE HEAD [NAME]   prints `jobs`, `measured` and `core` for $GITHUB_OUTPUT
    ci_plan.py passed REPO WORKFLOW SHA    `true` if this commit passed the workflow in a pull request

- A connector that changed is tested with every version of its server. If only code it shares changed,
  with the newest one: the older ones follow every night and before each release.
- What has to be measured is tested once, while it is measured.
- With NAME, for a release: that connector, or every one for `elver` and `all`, with every version, and
  nothing is measured.
- Pull requests are merged by moving main to their last commit. It passed then already, on the same files.
"""

import json
import subprocess
import sys

import affected
import coverage
import service

# A change of how servers are started, or of which there are.
SERVERS = ("tools/service.py", "connectors/index.toml")


def plan(base, head, name="", root=coverage.ROOT):
    everything = sorted(service.services(root))
    if name:
        names = everything if name in ("elver", "all") else [name]
        full, measured = set(names), []
    else:
        names = affected.affected(root, base, head)
        measured = coverage.changed(base, head, root)
        full = set(names)
        if base and base not in affected.ZEROS and affected.commit_exists(root, base):
            paths = affected.changed_paths(root, base, head)
            if not any(p in SERVERS for p in paths):
                full = {p.split("/")[1] for p in paths if p.startswith("connectors/")}
        names = sorted({*names, *measured} - {"core"})
    newest = {job["project"]: job["version"] for job in coverage.jobs(names, root)}
    jobs = []
    for one in names:
        first = True
        kept = None if one in full else {s["versions"][-1] for s in service.services(root)[one]} or {""}
        for job in service.matrix([one], root):
            if kept is None or job["version"] in kept:
                measure = one in measured and job["version"] == newest[one]
                jobs.append({**job, "measure": measure, "first": first})
                first = False
    return jobs, measured


def gh_runs(repo, workflow, sha):
    path = f"repos/{repo}/actions/workflows/{workflow}/runs?head_sha={sha}&event=pull_request&per_page=100"
    return json.loads(subprocess.run(["gh", "api", path], capture_output=True, check=True, text=True).stdout)["workflow_runs"]


def passed(repo, workflow, sha, runs=gh_runs):
    """The newest run counts. If GitHub cannot be asked, the answer is no, and everything runs."""
    try:
        found = [r for r in runs(repo, workflow, sha) if r["head_sha"] == sha]
    except (subprocess.CalledProcessError, ValueError, KeyError):
        return False
    return bool(found) and max(found, key=lambda r: r["run_number"])["conclusion"] == "success"


def main(argv):
    if len(argv) in (4, 5) and argv[1] == "plan":
        try:
            jobs, measured = plan(*argv[2:])
        except affected.GitError as err:
            print(f"ci_plan.py: {err}", file=sys.stderr)
            return 1
        print("jobs=" + json.dumps(jobs, separators=(",", ":")))
        print("measured=" + " ".join(measured))
        print("core=" + str("core" in measured).lower())
    elif len(argv) == 5 and argv[1] == "passed":
        print(str(passed(*argv[2:])).lower())
    else:
        print(__doc__, file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
