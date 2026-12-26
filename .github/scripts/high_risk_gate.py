import json
import os
import re
import subprocess
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from urllib.parse import urlencode
from urllib.request import HTTPRedirectHandler, Request, build_opener


APPROVAL_LABEL = "approved-high-risk"
WORKFLOW_PATH = ".github/workflows/high-risk-gate.yml"
WORKFLOW_NAME = "High-Risk Gate (Commit Approval)"
HIGH_RISK_PATH = re.compile(rb"^(?:sql/|\.github/|AGENTS\.md\Z|config/(?:checkstyle|spotbugs)/)|(?:^|/)db/migration/")
APPROVAL_INVALIDATORS = {"head_ref_force_pushed", "head_ref_deleted", "head_ref_restored", "base_ref_changed", "reopened"}


class GateError(RuntimeError):
    pass


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, *args: object, **kwargs: object) -> None:
        return None


class GitHub:
    def __init__(self, repository: str, token: str) -> None:
        self.url = f"https://api.github.com/repos/{repository}"
        self.headers = {
            "Accept": "application/vnd.github+json",
            "Authorization": f"Bearer {token}",
            "Content-Type": "application/json",
            "X-GitHub-Api-Version": "2022-11-28",
        }
        self.opener = build_opener(NoRedirect())

    def request(self, path: str) -> tuple[Any, str]:
        request = Request(self.url + path, headers=self.headers)
        with self.opener.open(request, timeout=20) as response:
            return json.load(response), response.headers.get("Link", "")

    def get(self, path: str) -> dict:
        return self.request(path)[0]

    def pages(self, path: str, items_key: str | None = None, **parameters: object) -> Iterator[dict]:
        page = 1
        while True:
            query = urlencode({**parameters, "page": page, "per_page": 100})
            response, link = self.request(f"{path}?{query}")
            yield from response if items_key is None else response[items_key]
            if 'rel="next"' not in link:
                break
            page += 1


def sha(value: str) -> str:
    if not re.fullmatch(r"[0-9a-f]{40}", value):
        raise GateError("Expected a GitHub commit SHA.")
    return value


def git(directory: Path, *arguments: str) -> bytes:
    environment = os.environ.copy()
    environment.pop("WORKFLOW_TOKEN", None)
    return subprocess.check_output(
        ["git", "-C", str(directory), *arguments], env=environment, timeout=90,
    ).strip(b"\n")


def changed_high_risk_paths(directory: Path, base: str, head: str) -> list[bytes]:
    paths = git(directory, "diff", "--no-ext-diff", "--no-textconv", "--no-renames", "--no-relative",
                "--ignore-submodules=none", "--name-only", "-z", f"{sha(base)}...{sha(head)}", "--").split(b"\0")
    return [path for path in paths if HIGH_RISK_PATH.search(path)]


@dataclass(frozen=True)
class LabelApplication:
    label_id: int
    event_id: int
    created_at: str


def latest_owner_label(pull: dict, events: Iterator[dict], owner_id: int) -> LabelApplication | None:
    label = next((label for label in pull["labels"] if label["name"] == APPROVAL_LABEL), None)
    if label is None:
        return None
    relevant = [
        event for event in events
        if event["event"] in APPROVAL_INVALIDATORS
        or (event["event"] in {"labeled", "unlabeled"} and event["label"]["name"] == APPROVAL_LABEL)
    ]
    if not relevant:
        return None
    latest = max(event["created_at"] for event in relevant)
    same_second = [event for event in relevant if event["created_at"] == latest]
    if len(same_second) != 1:
        return None
    event = same_second[0]
    if event["event"] != "labeled" or (event.get("actor") or {}).get("id") != owner_id:
        return None
    return LabelApplication(label["id"], event["id"], latest)


def has_recorded_approval(runs: Iterator[dict], workflow_id: int, number: int, head: str,
                          owner_id: int, label: LabelApplication) -> bool:
    title = f"High-Risk Gate approval {number}/{label.label_id}/{head}"
    return any(
        run["workflow_id"] == workflow_id
        and run["path"].partition("@")[0] == WORKFLOW_PATH
        and run["event"] == "pull_request"
        and run["name"] in (WORKFLOW_NAME, title)
        and run["display_title"] == title
        and run["head_sha"] == head
        and run["actor"]["id"] == owner_id
        and run["created_at"] >= label.created_at
        for run in runs
    )


def owner_pull(pull: dict, repository: dict) -> bool:
    owner = repository["owner"]
    repository_id = repository.get("id")
    return (owner["type"] == "User" and isinstance(repository_id, int) and repository_id > 0
            and (pull.get("user") or {}).get("id") == owner["id"]
            and (pull["head"].get("repo") or {}).get("id") == repository_id
            and (pull["base"].get("repo") or {}).get("id") == repository_id
            and pull["base"]["ref"] == "main")


def owner_publication(github: GitHub, repository: dict, number: int, head: str, run_id: int) -> bool:
    owner = repository["owner"]
    workflow = github.get("/actions/workflows/high-risk-gate.yml")
    if workflow["path"] != WORKFLOW_PATH:
        raise GateError("Unexpected publication workflow.")
    title = f"High-Risk Gate publication {number}/{head}"

    def matches(run: dict) -> bool:
        return (run["workflow_id"] == workflow["id"] and run["event"] == "pull_request"
                and run["path"].partition("@")[0] == WORKFLOW_PATH and run["head_sha"] == head
                and run["display_title"] == title and (run.get("actor") or {}).get("id") == owner["id"]
                and (run.get("head_repository") or {}).get("id") == repository["id"])

    if matches(github.get(f"/actions/runs/{run_id}")):
        return True
    runs = github.pages(f"/actions/workflows/{workflow['id']}/runs", "workflow_runs",
                       event="pull_request", actor=owner["login"], head_sha=head)
    return any(matches(run) for run in runs)


def evaluate(github: GitHub, directory: Path, number: int, run_id: int, merge_sha: str) -> None:
    pull = github.get(f"/pulls/{number}")
    parents = git(directory, "log", "-1", "--format=%P", sha(merge_sha)).decode().split()
    if parents != [pull["base"]["sha"], pull["head"]["sha"]] or pull["state"] != "open":
        raise GateError("This check belongs to an outdated pull request revision.")
    base, head = parents
    if not changed_high_risk_paths(directory, base, head):
        print("No high-risk paths changed.")
        return

    repository = github.get("")
    owner = repository["owner"]
    if owner_pull(pull, repository) and owner_publication(github, repository, number, head, run_id):
        current = github.get(f"/pulls/{number}")
        if (not owner_pull(current, repository) or current["state"] != "open"
                or [current["base"]["sha"], current["head"]["sha"]] != parents):
            raise GateError("The pull request revision or source changed during evaluation.")
        print("Verified the repository owner's publication of this high-risk revision.")
        return
    label = latest_owner_label(pull, github.pages(f"/issues/{number}/events"), owner["id"])
    if label is None:
        raise GateError(f"Owner must apply {APPROVAL_LABEL} to the current revision.")
    workflow = github.get("/actions/workflows/high-risk-gate.yml")
    if workflow["path"] != WORKFLOW_PATH:
        raise GateError("GitHub returned an unexpected high-risk gate workflow.")
    workflow_id = int(workflow["id"])
    run = github.get(f"/actions/runs/{run_id}")
    runs = github.pages(f"/actions/workflows/{workflow_id}/runs", "workflow_runs", event="pull_request",
                       actor=owner["login"], head_sha=head, created=f">={label.created_at}")
    recorded = (has_recorded_approval(iter([run]), workflow_id, number, head, owner["id"], label)
                or has_recorded_approval(runs, workflow_id, number, head, owner["id"], label))
    if owner["type"] != "User" or not recorded:
        raise GateError(f"Owner must reapply {APPROVAL_LABEL} after reviewing the current head commit.")

    current = github.get(f"/pulls/{number}")
    current_label = latest_owner_label(current, github.pages(f"/issues/{number}/events"), owner["id"])
    if [current["base"]["sha"], current["head"]["sha"]] != parents or current["state"] != "open" or current_label != label:
        raise GateError("The pull request revision or approval changed during evaluation.")
    print("Owner approved this head commit.")


def main() -> None:
    event = json.loads(Path(os.environ["GITHUB_EVENT_PATH"]).read_text(encoding="utf-8"))
    github = GitHub(os.environ["GITHUB_REPOSITORY"], os.environ["WORKFLOW_TOKEN"])
    evaluate(github, Path.cwd(), int(event["number"]), int(os.environ["GITHUB_RUN_ID"]), os.environ["GITHUB_SHA"])


if __name__ == "__main__":
    main()
