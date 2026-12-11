import argparse
import json
import re
import subprocess
import sys
from pathlib import Path, PurePosixPath


MODELS = PurePosixPath("formal/models")
POLICY = PurePosixPath("formal/model-paths.json")
LOCAL_BASES = ("origin/HEAD", "origin/main", "origin/master", "main", "master", "HEAD")
SENSITIVE_JAVA_PATH = re.compile(
    r"/(?:consumer|producer|job|kafka|lifecycle|statemachine)s?/|"
    r"(?:Consumer|Producer|Publisher|Relay|Job|Lifecycle|StateMachine|ConcurrencyLimiter)\.java$",
    re.IGNORECASE,
)
SENSITIVE_JAVA_CONTENT = re.compile(
    rb"@(?:[\w.]+\.)?(?:KafkaListener|Scheduled|SchedulerLock)\b|"
    rb"\b(?:KafkaTemplate|KafkaTransactionTemplate|KafkaProducer|KafkaConsumer|LuaScriptExecutor|"
    rb"DefaultRedisScript|RLock|RedissonLock|ReentrantLock|StampedLock|StateMachine)\b|"
    rb"\b(?:setIfAbsent|compareAndSet)\s*\(|\benum\s+\w*(?:State|Status)\b"
)
SENSITIVE_WEB_PATH = re.compile(r"(?:StateMachine|Lifecycle|Attempt)\.(?:ts|vue)$")


def git(repo: Path, *args: str, input_data: bytes | None = None) -> bytes:
    return subprocess.run(
        ["git", *args], cwd=repo, input=input_data, capture_output=True, check=True
    ).stdout


def git_paths(output: bytes) -> list[str]:
    return output.decode("utf-8").rstrip("\0").split("\0") if output else []


def commit(repo: Path, ref: str) -> str:
    return git(repo, "rev-parse", "--verify", "--end-of-options", f"{ref}^{{commit}}").decode("ascii").strip()


def local_base(repo: Path) -> str:
    for ref in LOCAL_BASES:
        try:
            base = commit(repo, ref)
        except subprocess.CalledProcessError:
            continue
        return git(repo, "merge-base", base, "HEAD").decode("ascii").strip()
    return ""


def base_tree(repo: Path, base: str | None, committed: bool) -> str:
    if base and not re.fullmatch(r"0{40}|0{64}", base):
        return commit(repo, base)
    if base is None and not committed:
        revision = local_base(repo)
        if revision:
            return revision
    return git(repo, "hash-object", "-t", "tree", "--stdin", input_data=b"").decode("ascii").strip()


def changed_paths(repo: Path, base: str, head: str | None) -> dict[str, str]:
    revisions = [base, head] if head else [base]
    records = git_paths(git(repo, "diff", "--name-status", "--no-renames", "-z", *revisions, "--"))
    changes = {path: status for status, path in zip(records[::2], records[1::2])}
    if not head:
        changes.update(dict.fromkeys(git_paths(git(repo, "ls-files", "--others", "--exclude-standard", "-z")), "A"))
    return changes


def model_pairs(repo: Path, head: str | None) -> tuple[set[str], list[str]]:
    if head:
        paths = git_paths(git(repo, "ls-tree", "-r", "--name-only", "-z", head, "--", str(MODELS)))
    else:
        paths = [path.relative_to(repo).as_posix() for path in (repo / MODELS).rglob("*") if path.is_file()]
    pairs: dict[str, set[str]] = {}
    errors = []
    for path in map(PurePosixPath, paths):
        suffix = path.suffix.lower()
        if suffix not in (".tla", ".cfg"):
            continue
        if path.parent != MODELS or suffix != path.suffix:
            errors.append(f"{path}: use a top-level .tla or .cfg file under {MODELS}")
            continue
        pairs.setdefault(path.stem, set()).add(suffix)
    if not pairs:
        errors.append(f"No TLA+ models in {MODELS}")
    for name, suffixes in sorted(pairs.items()):
        missing = {".tla", ".cfg"} - suffixes
        if missing:
            errors.append(f"Missing TLA+ pair file {MODELS / (name + missing.pop())}")
    return {name for name, suffixes in pairs.items() if len(suffixes) == 2}, errors


def model_routes(policy: bytes) -> dict[str, set[str]]:
    routes = {}
    for directory, entries in json.loads(policy).items():
        for relative, names in entries.items():
            path = str(PurePosixPath(directory) / relative)
            if path in routes or not isinstance(names, list) or not names or any(
                not isinstance(name, str) or not re.fullmatch(r"[A-Za-z_][A-Za-z_0-9]*", name) for name in names
            ):
                raise ValueError(f"Invalid TLA+ route for {path} in {POLICY}")
            routes[path] = set(names)
    return routes


def read_tree_path(repo: Path, revision: str, path: str) -> bytes:
    return git(repo, "show", f"{revision}:{path}")


def read_current_path(repo: Path, head: str | None, path: str) -> bytes:
    return read_tree_path(repo, head, path) if head else (repo / path).read_bytes()


def current_path_exists(repo: Path, head: str | None, path: str) -> bool:
    if head:
        return bool(git(repo, "ls-tree", "-r", "--name-only", "-z", head, "--", f":(literal){path}"))
    return (repo / path).is_file()


def tracked_renames(repo: Path, base: str, head: str | None) -> dict[str, str]:
    revisions = [base, head] if head else [base]
    records = git_paths(git(repo, "diff", "--name-status", "--find-renames", "--diff-filter=R", "-z", *revisions, "--"))
    return dict(zip(records[1::3], records[2::3]))


def renamed_paths(repo: Path, base: str, head: str | None, deleted: set[str], added: set[str]) -> dict[str, str]:
    if not deleted or not added:
        return {}
    renames = {old: new for old, new in tracked_renames(repo, base, head).items() if old in deleted and new in added}
    unmatched = added - set(renames.values())
    for old in sorted(deleted - renames.keys()):
        suffix = PurePosixPath(old).suffix
        before = rename_content(old, read_tree_path(repo, base, old))
        matches = [
            path for path in sorted(unmatched)
            if PurePosixPath(path).suffix == suffix
            and before == rename_content(path, read_current_path(repo, head, path))
        ]
        if len(matches) == 1:
            renames[old] = matches[0]
            unmatched.remove(matches[0])
    return renames


def rename_content(path: str, data: bytes) -> bytes:
    data = data.replace(b"\r\n", b"\n")
    if path.endswith(".tla"):
        return re.sub(rb"(?m)^( *-+ *MODULE +)\w+", rb"\1", data, count=1)
    return data


def specification(name: str) -> str:
    return str(MODELS / f"{name}.tla")


def retired_pair(name: str, changes: dict[str, str]) -> bool:
    return all(changes.get(str(MODELS / f"{name}{suffix}")) == "D" for suffix in (".tla", ".cfg"))


def sensitive_path(repo: Path, path: str, status: str, base: str, head: str | None) -> bool:
    if path.lower().endswith(".lua"):
        return True
    if path.startswith("web/src/") and SENSITIVE_WEB_PATH.search(path):
        return True
    if "/src/main/java/" not in f"/{path}" or not path.endswith(".java"):
        return False
    if SENSITIVE_JAVA_PATH.search(path):
        return True
    if status != "D":
        contents = read_current_path(repo, head, path)
        if SENSITIVE_JAVA_CONTENT.search(contents):
            return True
    return status != "A" and bool(SENSITIVE_JAVA_CONTENT.search(read_tree_path(repo, base, path)))


def verify(repo: Path, base: str, head: str | None) -> list[str]:
    models, errors = model_pairs(repo, head)
    changes = changed_paths(repo, base, head)
    routes = model_routes(read_current_path(repo, head, str(POLICY)))
    for path, names in sorted(routes.items()):
        if missing := names - models:
            errors.append(f"{path}: {POLICY} references missing model pairs {', '.join(sorted(missing))}")
    updated = {name for name in models if changes.get(specification(name)) in ("A", "M")}
    if changes.get(str(POLICY)) == "M":
        previous = model_routes(read_tree_path(repo, base, str(POLICY)))
        errors.extend(check_route_changes(repo, base, head, changes, routes, previous, updated))
    else:
        previous = routes
    for path, status in sorted(changes.items()):
        if status == "D" and path in previous:
            continue
        if names := routes.get(path):
            if names.isdisjoint(updated):
                expected = ", ".join(map(specification, sorted(names)))
                errors.append(f"{path}: update a corresponding TLA+ specification ({expected})")
        elif sensitive_path(repo, path, status, base, head):
            errors.append(f"{path}: add a business model mapping in {POLICY} and update its TLA+ specification")
    if previous is routes:
        for path, status in sorted(changes.items()):
            if status == "D" and (names := routes.get(path)) and names.isdisjoint(updated):
                expected = ", ".join(map(specification, sorted(names)))
                errors.append(f"{path}: update a corresponding TLA+ specification ({expected})")
    return errors


def check_route_changes(repo: Path, base: str, head: str | None, changes: dict[str, str], routes: dict[str, set[str]],
                        previous: dict[str, set[str]], updated: set[str]) -> list[str]:
    deleted = {path for path in previous if changes.get(path) == "D"}
    added = {path for path in routes.keys() - previous.keys() if changes.get(path) == "A"}
    retired = {name for name in set().union(*previous.values()) if retired_pair(name, changes)}
    model_moves = renamed_paths(
        repo, base, head, set(map(specification, retired)),
        {specification(name) for name in updated if changes.get(specification(name)) == "A"},
    )
    protocol_moves = renamed_paths(repo, base, head, deleted, added)
    errors = []
    for path, old_names in sorted(previous.items()):
        destination = protocol_moves.get(path, path)
        new_names = routes.get(destination, set())
        equivalent = (old_names - retired) | {
            PurePosixPath(model_moves[specification(name)]).stem for name in old_names
            if specification(name) in model_moves
        }
        if path in deleted and destination == path:
            if equivalent and equivalent.isdisjoint(updated):
                expected = ", ".join(map(specification, sorted(equivalent)))
                errors.append(f"{path}: update a corresponding TLA+ specification ({expected})")
        elif not new_names:
            if current_path_exists(repo, head, destination):
                errors.append(f"{destination}: preserve its TLA+ mapping in {POLICY}")
        elif equivalent.isdisjoint(new_names) or (
            (new_names - equivalent) and ((new_names - equivalent) - updated or equivalent.isdisjoint(updated))
        ):
            expected = ", ".join(map(specification, sorted(equivalent or old_names)))
            errors.append(f"{destination}: preserve its existing TLA+ model association in {POLICY} ({expected})")
    return errors


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--repo", type=Path, default=Path.cwd())
    parser.add_argument("--base")
    parser.add_argument("--committed", action="store_true")
    args = parser.parse_args()
    if args.committed and not args.base:
        parser.error("--committed requires an event --base")
    try:
        repo = args.repo.resolve()
        base = base_tree(repo, args.base, args.committed)
        errors = verify(repo, base, "HEAD" if args.committed else None)
    except subprocess.CalledProcessError as error:
        diagnostic = error.stderr.decode("utf-8", errors="replace").strip()
        print(f"Cannot verify TLA+ synchronization: {diagnostic or error}", file=sys.stderr)
        return 1
    except (OSError, TypeError, ValueError, AttributeError) as error:
        print(f"Cannot verify TLA+ synchronization: {error}", file=sys.stderr)
        return 1
    if errors:
        print(*errors, sep="\n", file=sys.stderr)
        return 1
    print("TLA+ model pairs and protocol changes verified.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
