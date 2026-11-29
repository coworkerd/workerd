#!/usr/bin/env python3
"""Prepare or publish the daily workerd merge from the fork's default branch."""

import argparse
from dataclasses import asdict, dataclass
from html import escape
import json
import os
from pathlib import Path
import re
import subprocess
import sys
from typing import Optional


FORK = "coworkerd/workerd"
UPSTREAM = "cloudflare/workerd"
BRANCH_PREFIX = "automation/coworkerd-upstream-"
BODY_START = "<!-- coworkerd-upstream-sync:start -->"
BODY_END = "<!-- coworkerd-upstream-sync:end -->"
TITLE = "Merge upstream workerd releases"


@dataclass
class Plan:
    base_ref: str
    base: str
    tag: str
    upstream: str
    commits: int
    branch: str
    old_head: Optional[str]
    head: str
    pull_number: Optional[int]
    conflict_step: Optional[str]
    conflicts: list[str]


def git(*args, check=True, authenticate=False):
    config = ["-c", "core.hooksPath=/dev/null", "-c", "credential.helper="]
    if authenticate:
        config += ["-c", "credential.helper=!gh auth git-credential"]
    return subprocess.run(
        ["git", *config, *args],
        check=check,
        stdout=subprocess.PIPE,
        env={**os.environ, "GIT_TERMINAL_PROMPT": "0"},
    )


def github_api(endpoint, *args, data=None):
    command = ["gh", "api", *args, endpoint]
    if data is not None:
        command.extend(["--input", "-"])
    result = subprocess.run(
        command, input=json.dumps(data) if data is not None else None,
        check=True, capture_output=True, text=True,
    )
    return json.loads(result.stdout)


def set_draft(pull_number, draft):
    command = ["gh", "pr", "ready", "--repo", FORK, str(pull_number)]
    if draft:
        command.append("--undo")
    subprocess.run(command, check=True)


def open_pull(base_ref):
    pages = github_api(f"repos/{FORK}/pulls?state=open&per_page=100", "--paginate", "--slurp")
    candidates = [
        pull for page in pages for pull in page
        if pull["head"].get("repo") and pull["head"]["repo"]["full_name"] == FORK
        and pull["head"]["ref"].startswith(BRANCH_PREFIX)
    ]
    if not candidates:
        return None
    if len(candidates) != 1 or candidates[0]["base"]["ref"] != base_ref:
        raise RuntimeError("Expected one upstream sync PR targeting the current default branch.")
    return candidates[0]


def fetch(remote, ref, name):
    local = f"refs/coworkerd-upstream-sync/{name}"
    git("fetch", "--no-tags", "--no-write-fetch-head", remote, f"+{ref}:{local}")
    return git("rev-parse", f"{local}^{{commit}}").stdout.decode().strip()


def remote_head(branch):
    ref = f"refs/heads/{branch}"
    result = git("ls-remote", "--refs", "origin", ref).stdout.decode().strip()
    return result.split("\t", 1)[0] if result else None


def remote_default():
    result = git("ls-remote", "--symref", "origin", "HEAD").stdout.decode().splitlines()
    symbolic_ref, head = result
    return symbolic_ref.removeprefix("ref: refs/heads/").split("\t", 1)[0], head.split("\t", 1)[0]


def is_ancestor(left, right):
    result = git("merge-base", "--is-ancestor", left, right, check=False)
    if result.returncode not in (0, 1):
        result.check_returncode()
    return result.returncode == 0


def commit(tree, parents, message):
    args = ["-c", "user.name=Team cow-b", "-c", "user.email=cow-b@users.noreply.github.com",
            "commit-tree", tree]
    for parent in parents:
        args.extend(["-p", parent])
    return git(*args, "-m", message, "-m", "Team cow-b").stdout.decode().strip()


def merge(head, other, message):
    if is_ancestor(other, head):
        return head, []
    # The conflict tree is discarded. No upstream files are checked out or executed.
    result = git("merge-tree", "--write-tree", "--name-only", "-z", head, other, check=False)
    tree, *records = result.stdout.split(b"\0")
    if result.returncode == 0:
        return commit(tree.decode(), [head, other], message), []
    if result.returncode != 1:
        result.check_returncode()
    conflicts = records[:records.index(b"")]
    if not conflicts:
        raise RuntimeError("Merge reported a conflict without paths.")
    return head, [os.fsdecode(path) for path in conflicts]


def prepare(base_ref):
    base = fetch("origin", f"refs/heads/{base_ref}", "base")
    tag = github_api(f"repos/{UPSTREAM}/releases/latest")["tag_name"]
    if not re.fullmatch(r"v1\.[0-9]{8}\.[0-9]+", tag):
        raise RuntimeError(f"Unexpected workerd release tag {tag!r}.")
    upstream = fetch(f"https://github.com/{UPSTREAM}.git", f"refs/tags/{tag}", "tag")
    if is_ancestor(upstream, base):
        return None

    pull = open_pull(base_ref)
    branch = pull["head"]["ref"] if pull else f"{BRANCH_PREFIX}{base[:12]}-{tag}"
    ref = f"refs/heads/{branch}"
    old_head = remote_head(branch)
    if pull and old_head != pull["head"]["sha"]:
        raise RuntimeError("The upstream PR head moved. Retry with the current head.")
    if old_head and fetch("origin", ref, "head") != old_head:
        raise RuntimeError("The upstream sync branch moved during fetch.")

    # Keep any manual conflict resolutions as ancestors of future work.
    head, conflicts = merge(old_head or base, base, f"Merge {base_ref} into the upstream sync")
    conflict_step = f"fork default {base_ref}" if conflicts else None
    if not conflicts:
        head, conflicts = merge(head, upstream, f"Merge upstream workerd {tag}")
        conflict_step = f"upstream release {tag}" if conflicts else None
    if conflict_step:
        # Make the initial conflict visible as a draft with an ahead commit and the base tree.
        # Keep the exact existing head on later conflicts.
        head = old_head or commit(
            git("rev-parse", f"{base}^{{tree}}").stdout.decode().strip(),
            [base], f"Track unresolved upstream workerd {tag}",
        )

    commits = int(git("rev-list", "--count", "--no-merges", f"{base}..{upstream}").stdout)
    return Plan(base_ref, base, tag, upstream, commits, branch, old_head, head,
                pull["number"] if pull else None, conflict_step, conflicts)


def update_body(body, plan):
    status = "The trial merge was clean. Kernel validation and maintainer review are pending."
    if plan.conflict_step:
        status = (
            f"The trial merge conflicted while merging {plan.conflict_step}. "
            "Resolve these paths on the PR branch to continue."
        )
    lines = [
        BODY_START, "## Upstream merge attempt", "", status, "",
        "Use **Create a merge commit** to preserve the upstream tag commit in the fork's history. "
        "A squash merge drops that ancestry, so later runs can retry the same release and "
        "encounter the same conflicts.", "",
        f"- Fork default `{plan.base_ref}` at `{plan.base}`",
        f"- Upstream release [{plan.tag}](https://github.com/{UPSTREAM}/releases/tag/{plan.tag}) "
        f"at `{plan.upstream}`",
        f"- Upstream range `{plan.base}..{plan.upstream}` ({plan.commits} non-merge commits)",
        f"- PR head `{plan.head}`",
    ]
    if plan.conflicts:
        paths = [escape(json.dumps(path), quote=False) for path in plan.conflicts]
        lines += ["", "<pre>", *paths, "</pre>"]
    block = "\n".join(lines + ["", "Team cow-b", BODY_END])
    before, start, rest = body.partition(BODY_START)
    if not start:
        return f"{body.rstrip()}\n\n{block}" if body else block
    _, end, after = rest.partition(BODY_END)
    if not end or body.count(BODY_START) != 1 or body.count(BODY_END) != 1:
        raise RuntimeError("The upstream PR description has invalid automation markers.")
    return before + block + after


def require_live_head(plan, pull=None):
    if pull is not None:
        head = pull["head"]
        if (pull["state"] != "open" or pull["base"]["ref"] != plan.base_ref
                or (head.get("repo") or {}).get("full_name") != FORK
                or head["ref"] != plan.branch or head["sha"] != plan.head):
            raise RuntimeError("The upstream PR changed during publication. Run the workflow again.")
    # The PR API can lag behind a Git push. Also check the branch itself before using its metadata.
    if remote_head(plan.branch) != plan.head:
        raise RuntimeError("The upstream PR head moved during publication. Run the workflow again.")


def read_published_pull(endpoint, plan):
    pull = github_api(endpoint)
    require_live_head(plan, pull)
    return pull


def publish(plan):
    if plan is None:
        return
    if not plan.branch.startswith(BRANCH_PREFIX) or plan.branch == plan.base_ref:
        raise RuntimeError("The plan does not name an upstream sync branch.")
    pull = open_pull(plan.base_ref)
    if (pull["number"] if pull else None) != plan.pull_number or (
        pull and pull["head"]["ref"] != plan.branch
    ):
        raise RuntimeError("The upstream PR changed after planning. Run the workflow again.")
    if remote_default() != (plan.base_ref, plan.base) or remote_head(plan.branch) != plan.old_head:
        raise RuntimeError("A fork ref changed after planning. Run the workflow again.")

    endpoint = f"repos/{FORK}/pulls"
    draft = bool(plan.conflicts)
    # Validate the markers before pushing, then reread the description just before updating it.
    if pull:
        update_body(pull["body"] or "", plan)
    if plan.head != plan.old_head:
        git("push", "origin", f"{plan.head}:refs/heads/{plan.branch}", authenticate=True)
    if not pull:
        require_live_head(plan)
        new_pull = github_api(endpoint, "--method", "POST", data={
            "head": plan.branch, "base": plan.base_ref, "title": TITLE, "draft": draft,
            "body": update_body("Refs coworkerd/coworkerd#185.", plan),
        })
        require_live_head(plan, new_pull)
        print(new_pull["html_url"])
        return

    endpoint += f"/{plan.pull_number}"
    current = read_published_pull(endpoint, plan)
    if draft and not current["draft"]:
        set_draft(plan.pull_number, True)
        current = read_published_pull(endpoint, plan)
    new_body = update_body(current["body"] or "", plan)
    if new_body != current["body"]:
        updated = github_api(endpoint, "--method", "PATCH", data={"body": new_body})
        require_live_head(plan, updated)
    if not draft and current["draft"]:
        current = read_published_pull(endpoint, plan)
        if current["draft"]:
            set_draft(plan.pull_number, False)
            read_published_pull(endpoint, plan)
    print(current["html_url"])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=("plan", "publish"))
    parser.add_argument("plan_file", type=Path)
    args = parser.parse_args()
    if args.mode == "plan":
        plan = prepare(os.environ["DEFAULT_BRANCH"])
        args.plan_file.write_text(json.dumps(asdict(plan) if plan else None))
        summary = update_body("", plan) if plan else "The fork already contains the latest upstream release."
        print(summary)
        if os.environ.get("GITHUB_STEP_SUMMARY"):
            with Path(os.environ["GITHUB_STEP_SUMMARY"]).open("a") as destination:
                print(summary, file=destination)
    else:
        data = json.loads(args.plan_file.read_text())
        publish(Plan(**data) if data else None)


if __name__ == "__main__":
    try:
        main()
    except subprocess.CalledProcessError as error:
        print(error.stderr or str(error), file=sys.stderr)
        sys.exit(1)
