"""Select the four-service job from the current host's fixed Git registrations."""

import json
import os
import re
import subprocess
import sys
from pathlib import Path
from time import perf_counter


CONFIG = ".chrono-harness/config.json"
REPORT = Path(".chrono-harness/state/contract-selection/selection.json")
CONTRACT = "test:kameo-tests"
DEPENDENCY_KINDS = {"compile", "build-input", "runtime-input", "test-execution"}


def git(*args):
    return subprocess.run(
        ["git", "--no-replace-objects", *args], check=True, stdout=subprocess.PIPE
    ).stdout


def oid(value):
    if not isinstance(value, str) or not re.fullmatch(r"(?:[0-9a-f]{40}|[0-9a-f]{64})", value):
        raise ValueError(f"expected a full Git commit ID, got {value!r}")
    if not value.strip("0"):
        raise ValueError("event has no fixed Git commit at one endpoint")
    return value


def event_endpoints(event, payload, checkout, workflow_revision):
    candidate = oid(checkout)
    if candidate != oid(workflow_revision) or git("rev-parse", "HEAD").decode().strip() != candidate:
        raise ValueError("checkout and workflow revision must match the event candidate")
    if event == "push":
        if payload.get("deleted") or oid(payload["after"]) != candidate:
            raise ValueError("push after must match the event candidate")
        base = oid(payload["before"])
        head = candidate
    elif event == "pull_request":
        head = oid(payload["pull_request"]["head"]["sha"])
        parents = git("show", "-s", "--format=%P", candidate).decode().split()
        if len(parents) != 2 or parents[1] != head:
            raise ValueError("PR candidate must have two parents and the event head as its second parent")
        base = oid(parents[0])
    else:
        raise ValueError(f"unsupported GitHub event {event!r}")
    for commit in (base, candidate):
        if git("rev-parse", "--verify", f"{commit}^{{commit}}").decode().strip() != commit:
            raise ValueError(f"expected a commit object at {commit}")
    return base, candidate, head


def execution_inputs(workflow_ref, repository):
    workflow = re.fullmatch(re.escape(repository) + r"/(\.github/workflows/[^/]+\.ya?ml)@.+", workflow_ref)
    if not workflow:
        raise ValueError(f"invalid GITHUB_WORKFLOW_REF for {repository}: {workflow_ref!r}")
    return {workflow[1], Path(__file__).resolve().relative_to(Path.cwd()).as_posix()}


def unique_index(rows, key):
    indexed = {}
    for name, value in rows:
        if not isinstance(name, str) or not name or name in indexed:
            raise ValueError(f"missing or duplicate {key}: {name!r}")
        indexed[name] = value
    return indexed


def tree_entries(commit):
    entries = []
    for entry in git("ls-tree", "-rz", "--full-tree", commit).split(b"\0")[:-1]:
        info, path = entry.split(b"\t", 1)
        entries.append((path.decode(), info.decode()))
    return unique_index(entries, "Git path")


def read_registration(commit, tree, path):
    if not tree.get(path, "").startswith(("100644 blob ", "100755 blob ")):
        raise ValueError(f"registration must be a regular Git file at {commit}: {path}")
    return json.loads(
        git("show", f"{commit}:{path}"),
        object_pairs_hook=lambda rows: unique_index(rows, "JSON key"),
    )


def contract_inputs(filemap, projects, tree, running_inputs, *, require_routes):
    for document in (filemap, projects):
        if document["schema_version"] != 2 or document["status"] != "active":
            raise ValueError("expected active FILEMAP and project registries with schema version 2")
    files = unique_index(((row["path"], row) for row in filemap["files"]), "FILEMAP path")
    missing = sorted(tree.keys() - files.keys())
    stale = sorted(files.keys() - tree.keys())
    if missing or stale:
        raise ValueError(f"FILEMAP does not match the tree: unregistered={missing}, absent={stale}")

    owners = {}
    for kind, rows in (("project", projects["projects"]), ("script", projects["scripts"])):
        owners.update(unique_index(((f"{kind}:{row['id']}", row) for row in rows), kind))
    tests = unique_index(
        ((f"test:{row['id']}", row) for row in owners.values() if "tests_for" in row), "test"
    )
    plan = filemap["execution_plans"][CONTRACT]
    test = tests[CONTRACT]
    tested_owner = [row for row in owners.values() if row["id"] == test["tests_for"]]
    if len(tested_owner) != 1 or not plan["operations"]:
        raise ValueError(f"missing execution plan or tested owner for {CONTRACT}")

    edges = []
    declarations = [(f"file:{path}", edge) for path, row in files.items() for edge in row["edges"]]
    declarations.extend((edge["from"], edge) for edge in filemap["project_edges"])
    for source, edge in declarations:
        kind, target = edge["kind"], edge["to"]
        if kind == "judge-trigger":
            continue
        if kind not in DEPENDENCY_KINDS:
            raise ValueError(f"unsupported FILEMAP dependency: {kind}")
        for node in (source, target):
            if not isinstance(node, str) or ":" not in node:
                raise ValueError(f"invalid FILEMAP node: {node!r}")
            namespace, name = node.split(":", 1)
            if (
                (namespace == "file" and name not in files)
                or (namespace in {"script", "project"} and node not in owners)
                or (namespace == "test" and node not in tests)
                or namespace not in {"file", "script", "project", "test", "tool", "input", "environment"}
            ):
                raise ValueError(f"unregistered FILEMAP node: {node}")
        edges.append((source, kind, target))

    reached = {CONTRACT}
    while True:
        upstream = {source for source, _, target in edges if target in reached} - reached
        if not upstream:
            break
        reached.update(upstream)

    paths = {node.removeprefix("file:") for node in reached if node.startswith("file:")}
    contract_owners = {test["id"], test["tests_for"]}
    required_inputs = {
        path for path, row in files.items()
        if row["owner"] in contract_owners and row["surface"] in {"product", "test"}
    }
    # The candidate executes both files. Either may be new at this endpoint.
    required_inputs.update(running_inputs if require_routes else running_inputs & files.keys())
    missing_routes = sorted(required_inputs - paths)
    if require_routes and missing_routes:
        raise ValueError(f"missing FILEMAP route to {CONTRACT} for {missing_routes}")
    # A candidate can repair or delete an input that lacked its route in the base.
    paths.update(required_inputs)
    rows = [test, *tested_owner, *(owners[node] for node in sorted(reached & owners.keys()))]
    paths.update(row["path"] for row in rows if "path" in row)
    if not paths <= files.keys():
        raise ValueError(f"unregistered Rust contract input: {sorted(paths - files.keys())}")
    return paths, (
        sorted(edge for edge in edges if edge[2] in reached),
        sorted(required_inputs),
        rows,
        plan,
    )


def select(base, candidate, running_inputs):
    snapshots = []
    for commit in (base, candidate):
        tree = tree_entries(commit)
        config = read_registration(commit, tree, CONFIG)
        registries = config["registries"]
        filemap = read_registration(commit, tree, registries["filemap"])
        projects = read_registration(commit, tree, registries["projects"])
        try:
            paths, registration = contract_inputs(
                filemap, projects, tree, running_inputs, require_routes=commit == candidate
            )
        except (KeyError, TypeError, ValueError) as error:
            raise ValueError(f"{commit}: {error}") from error
        snapshots.append((tree, paths, (registries["filemap"], registries["projects"], registration)))
    (old_tree, old_inputs, old_registration), (new_tree, new_inputs, new_registration) = snapshots
    changed = {
        path for path in old_tree.keys() | new_tree.keys() if old_tree.get(path) != new_tree.get(path)
    }
    # Read both trees so a rename contributes its old and new paths, even for identical blobs.
    relevant = sorted(changed & (old_inputs | new_inputs))
    registration_changed = old_registration != new_registration
    return {
        "decision": "run" if relevant or registration_changed else "skip",
        "changed_paths": sorted(changed),
        "contract_paths": relevant,
        "contract_registration_changed": registration_changed,
    }


def main(report_path):
    start = perf_counter()
    event = os.environ.get("GITHUB_EVENT_NAME")
    evidence = {
        "event": event,
        "event_candidate": os.environ.get("GITHUB_SHA"),
        "workflow_revision": os.environ.get("CHRONO_WORKFLOW_REVISION"),
        "run_id": os.environ.get("GITHUB_RUN_ID"),
        "run_attempt": os.environ.get("GITHUB_RUN_ATTEMPT"),
    }
    try:
        payload = json.loads(Path(os.environ["GITHUB_EVENT_PATH"]).read_bytes())
        base, candidate, head = event_endpoints(
            event, payload, evidence["event_candidate"], evidence["workflow_revision"]
        )
        evidence.update(base=base, candidate=candidate, event_head=head)
        running_inputs = execution_inputs(os.environ["GITHUB_WORKFLOW_REF"], os.environ["GITHUB_REPOSITORY"])
        evidence["execution_inputs"] = sorted(running_inputs)
        evidence.update(select(base, candidate, running_inputs))
    except (KeyError, OSError, TypeError, ValueError, subprocess.CalledProcessError) as error:
        evidence.update(decision="error", error=str(error))
    evidence["selection_wall_ms"] = round((perf_counter() - start) * 1000, 3)
    report = json.dumps(evidence, indent=2)
    report_path.parent.mkdir(parents=True, exist_ok=True)
    report_path.write_text(report + "\n", encoding="utf-8")
    print(report)
    if evidence["decision"] == "error":
        return 1
    with Path(os.environ["GITHUB_OUTPUT"]).open("a", encoding="utf-8") as output:
        output.write(f"decision={evidence['decision']}\n")
    return 0


def check_examples(metadata, registry, filemap, list_tests):
    targets = unique_index(
        ((target["name"], target) for package in metadata["packages"]
         for target in package["targets"] if "example" in target["kind"]), "Cargo example"
    )
    if set(registry) != set(targets):
        raise ValueError(f"example registration differs from Cargo: missing={sorted(targets.keys() - registry.keys())}, "
                         f"obsolete={sorted(registry.keys() - targets.keys())}")
    plan = filemap["execution_plans"][CONTRACT]["operations"]
    proofs = {
        row["path"] for row in filemap["files"]
        if row.get("verification", {}).get("role") == "program"
        and any(root["operation"] == "verify.business" and root["operation"] in plan
                for root in row["verification"]["roots"])
    }
    for name, target in targets.items():
        routes = registry[name]
        if not target["test"] or set(routes) != {"proof", "load", "growth", "recovery"}:
            raise ValueError(f"{name}: require enabled test harness and proof/load/growth/recovery routes")
        tests = list_tests(name)
        for category, names in routes.items():
            if not isinstance(names, list) or not names or not all(isinstance(item, str) for item in names):
                raise ValueError(f"{name}: empty or invalid {category} registration")
            available = proofs if category == "proof" else tests
            missing = set(names) - available
            if missing:
                raise ValueError(f"{name}: unknown {category} inputs {sorted(missing)}")


def example_registration():
    metadata = json.loads(subprocess.check_output(
        ["cargo", "metadata", "--no-deps", "--format-version=1", "--locked"]
    ))
    registry = json.loads(Path("spec/catalog.json").read_bytes())["example_acceptance"]
    filemap = json.loads(Path(".chrono-harness/FILEMAP.json").read_bytes())

    def list_tests(name):
        output = subprocess.check_output(
            ["cargo", "test", "--locked", "--all-features", "--example", name, "--", "--list"],
            text=True,
        )
        return {line.removesuffix(": test") for line in output.splitlines() if line.endswith(": test")}

    check_examples(metadata, registry, filemap, list_tests)
    print("Validated acceptance routes for " + ", ".join(sorted(registry)))


if __name__ == "__main__":
    if sys.argv[1:] == ["--check-examples"]:
        example_registration()
    elif not sys.argv[1:]:
        sys.exit(main(REPORT))
    else:
        sys.exit("expected no arguments or --check-examples")
