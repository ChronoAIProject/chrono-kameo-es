import copy
import importlib.util
import json
import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch


spec = importlib.util.spec_from_file_location(
    "contract_selection", Path(__file__).with_name("contract-selection.py")
)
selector = importlib.util.module_from_spec(spec)
spec.loader.exec_module(selector)

BASE = "1" * 40
CANDIDATE = "2" * 40
HEAD = "3" * 40
FILEMAP = ".chrono-harness/FILEMAP.json"
PROJECTS = ".chrono-harness/projects.json"
LIBRARY = ".github/workflows/library.yml"
SELECTOR = ".chrono-harness/ci/contract-selection.py"
REPOSITORY = "ChronoAIProject/chrono-kameo-es"
CONTRACT_PATHS = ["src/mongo.rs", "src/queue/kafka.rs", "src/projection.rs", "Cargo.lock", LIBRARY, SELECTOR]
SKIP_PATHS = ["README.md", ".chrono-harness/pr-policy.json", ".github/workflows/file-checks.yml"]


class ExampleTests(unittest.TestCase):
    def test_all_cargo_examples_need_four_resolvable_routes(self):
        target = {"name": "order", "kind": ["example"], "test": True}
        metadata = {"packages": [{"targets": [target]}]}
        routes = {"order": {"proof": ["order.rs"], "load": ["pressure"], "growth": ["size"], "recovery": ["restart"]}}
        filemap = {"files": [{"path": "order.rs", "verification": {
            "role": "program", "roots": [{"operation": "verify.business"}]
        }}], "execution_plans": {selector.CONTRACT: {"operations": ["verify.business"]}}}
        def check(rows):
            selector.check_examples(metadata, rows, filemap, lambda name: {"pressure", "size", "restart"})
        check(routes)
        for field in routes["order"]:
            for value in ([], ["missing"]):
                with self.subTest(field=field, value=value), self.assertRaises(ValueError):
                    check({"order": dict(routes["order"], **{field: value})})
        with self.assertRaisesRegex(ValueError, "missing="):
            check({})
        target["test"] = False
        with self.assertRaisesRegex(ValueError, "test harness"):
            check(routes)


class SelectionTests(unittest.TestCase):
    def setUp(self):
        paths = [*CONTRACT_PATHS, *SKIP_PATHS, selector.CONFIG, FILEMAP, PROJECTS]
        self.tree = {path: "100644 blob " + "a" * 40 for path in paths}
        self.config = {"registries": {"filemap": FILEMAP, "projects": PROJECTS}}
        self.filemap = {
            "schema_version": 2,
            "status": "active",
            "files": [
                {
                    "path": path,
                    "owner": "kameo" if path in CONTRACT_PATHS and path not in {LIBRARY, SELECTOR} else "host",
                    "surface": "product",
                    "edges": self.edges(path),
                }
                for path in paths
            ],
            "project_edges": [],
            "execution_plans": {selector.CONTRACT: {"operations": ["test.kameo"]}},
        }
        self.projects = {
            "schema_version": 2,
            "status": "active",
            "projects": [],
            "scripts": [{"id": "kameo"}, {"id": "kameo-tests", "tests_for": "kameo"}],
        }
        self.new_tree = self.tree.copy()
        self.new_filemap = copy.deepcopy(self.filemap)
        self.new_projects = copy.deepcopy(self.projects)

    @staticmethod
    def edges(path):
        if path in CONTRACT_PATHS:
            return [{"kind": "test-execution", "to": selector.CONTRACT}]
        return []

    def mock_git(self, argv, *, check, stdout):
        self.assertTrue(check)
        self.assertEqual(stdout, subprocess.PIPE)
        self.assertEqual(argv[:2], ["git", "--no-replace-objects"])
        args = argv[2:]
        if args == ["rev-parse", "HEAD"]:
            output = CANDIDATE + "\n"
        elif args == ["show", "-s", "--format=%P", CANDIDATE]:
            output = f"{BASE} {HEAD}\n"
        elif args in [["rev-parse", "--verify", f"{commit}^{{commit}}"] for commit in (BASE, CANDIDATE)]:
            output = args[-1].split("^")[0] + "\n"
        elif args[:3] == ["ls-tree", "-rz", "--full-tree"] and args[3] in (BASE, CANDIDATE):
            tree = self.tree if args[3] == BASE else self.new_tree
            output = "".join(f"{info}\t{path}\0" for path, info in tree.items())
        elif args[0] == "show" and len(args) == 2:
            commit, path = args[1].split(":", 1)
            self.assertIn(commit, (BASE, CANDIDATE))
            documents = {
                selector.CONFIG: self.config,
                FILEMAP: self.filemap if commit == BASE else self.new_filemap,
                PROJECTS: self.projects if commit == BASE else self.new_projects,
            }
            output = json.dumps(documents[path])
        else:
            self.fail(f"unexpected Git argv {argv!r}")
        return subprocess.CompletedProcess(argv, 0, stdout=output.encode())

    def change(self, path):
        self.new_tree[path] = "100644 blob " + "b" * 40

    def select(self):
        with patch.object(selector.subprocess, "run", side_effect=self.mock_git):
            return selector.select(BASE, CANDIDATE, {LIBRARY, SELECTOR})

    def test_event_ranges(self):
        with patch.object(selector.subprocess, "run", side_effect=self.mock_git):
            self.assertEqual(selector.event_endpoints(
                "push", {"before": BASE, "after": CANDIDATE}, CANDIDATE, CANDIDATE
            ), (BASE, CANDIDATE, CANDIDATE))
            self.assertEqual(selector.event_endpoints(
                "pull_request", {"pull_request": {"head": {"sha": HEAD}, "base": {"sha": "4" * 40}}},
                CANDIDATE, CANDIDATE
            ), (BASE, CANDIDATE, HEAD))
            with self.assertRaisesRegex(ValueError, "second parent"):
                selector.event_endpoints("pull_request", {"pull_request": {"head": {"sha": BASE}}},
                                         CANDIDATE, CANDIDATE)
            with self.assertRaisesRegex(ValueError, "workflow revision"):
                selector.event_endpoints("push", {"before": BASE, "after": CANDIDATE}, CANDIDATE, HEAD)
            with self.assertRaisesRegex(ValueError, "no fixed Git commit"):
                selector.event_endpoints("push", {"before": "0" * 40, "after": CANDIDATE},
                                         CANDIDATE, CANDIDATE)

    def test_documentation_and_host_only_skip(self):
        for path in [*SKIP_PATHS, FILEMAP]:
            self.change(path)
        self.new_filemap["files"][0]["cost"] = "measured"
        self.assertEqual(self.select(), {
            "decision": "skip", "changed_paths": sorted([*SKIP_PATHS, FILEMAP]),
            "contract_paths": [], "contract_registration_changed": False,
        })

    def test_registered_contract_inputs_run(self):
        for path in CONTRACT_PATHS:
            with self.subTest(path=path):
                self.new_tree = self.tree.copy()
                self.change(path)
                self.assertEqual(self.select()["contract_paths"], [path])
                self.assertEqual(self.select()["decision"], "run")

    def test_registered_deletion_and_rename_run(self):
        old = "src/mongo.rs"
        entry = next(row for row in self.new_filemap["files"] if row["path"] == old)
        self.new_filemap["files"].remove(entry)
        blob = self.new_tree.pop(old)
        self.assertEqual(self.select()["contract_paths"], [old])
        new = "src/moved.rs"
        self.new_tree[new] = blob
        self.new_filemap["files"].append({**entry, "path": new})
        self.assertEqual(self.select()["contract_paths"], [old, new])

    def test_unregistered_rename_and_stale_deletion_rejected(self):
        old = "src/mongo.rs"
        blob = self.new_tree.pop(old)
        with self.assertRaisesRegex(ValueError, "absent=.*src/mongo.rs"):
            self.select()
        self.new_tree["src/moved.rs"] = blob
        with self.assertRaisesRegex(ValueError, "unregistered=.*src/moved.rs"):
            self.select()

    def test_running_workflow_and_selector_require_service_routes(self):
        for path in (LIBRARY, SELECTOR):
            with self.subTest(path=path):
                old = next(row for row in self.filemap["files"] if row["path"] == path)
                new = next(row for row in self.new_filemap["files"] if row["path"] == path)
                new["edges"] = []
                self.change(FILEMAP)
                with self.assertRaisesRegex(ValueError, path):
                    self.select()
                old["edges"] = []
                self.new_tree = self.tree.copy()
                self.change(path)
                with self.assertRaisesRegex(ValueError, path):
                    self.select()
                new["edges"] = self.edges(path)
                old["edges"] = self.edges(path)

    def test_project_action_change_runs(self):
        self.new_projects["scripts"][0]["actions"] = {"build": {"argv": ["build"]}}
        self.change(PROJECTS)
        self.assertEqual(self.select()["decision"], "run")

    def test_runtime_paths_follow_the_event_workflow(self):
        path = ".github/workflows/services@branch.yml"
        for ref in ("refs/heads/branch@name", "refs/pull/19/merge"):
            self.assertEqual(selector.execution_inputs(f"{REPOSITORY}/{path}@{ref}", REPOSITORY),
                             {path, SELECTOR})
        with self.assertRaisesRegex(ValueError, "GITHUB_WORKFLOW_REF"):
            selector.execution_inputs(f"other/repo/{path}@refs/heads/main", REPOSITORY)

    def test_new_contract_files_require_a_registered_route(self):
        path = "tests/storage_service.rs"
        self.change(path)
        self.change(FILEMAP)
        row = {"path": path, "edges": []}
        self.new_filemap["files"].append(row)
        for owner, surface in [("kameo-tests", "test"), ("kameo", "product")]:
            with self.subTest(owner=owner):
                row.update(owner=owner, surface=surface, edges=[])
                with self.assertRaisesRegex(ValueError, rf"{CANDIDATE}.*{selector.CONTRACT}.*{path}"):
                    self.select()
                row["edges"] = [{"kind": "build-input", "to": "file:README.md"}]
                with self.assertRaisesRegex(ValueError, path):
                    self.select()
                row["edges"] = [{"kind": "build-input", "to": "file:Cargo.lock"}]
                result = self.select()
                self.assertEqual(result["decision"], "run")
                self.assertEqual(result["contract_paths"], [path])

    def test_repair_or_delete_previously_unrouted_input_runs(self):
        path = "src/mongo.rs"
        row = next(row for row in self.filemap["files"] if row["path"] == path)
        row["edges"] = []
        self.change(FILEMAP)
        self.assertEqual(self.select()["decision"], "run")
        self.new_tree.pop(path)
        self.new_filemap["files"] = [row for row in self.new_filemap["files"] if row["path"] != path]
        result = self.select()
        self.assertEqual(result["decision"], "run")
        self.assertEqual(result["contract_paths"], [path])

    def test_transitive_registered_dependency_is_selected(self):
        edge = {"kind": "build-input", "to": "file:Cargo.lock"}
        row = next(row for row in self.new_filemap["files"] if row["path"] == "README.md")
        row["edges"].append(edge)
        self.filemap = self.new_filemap
        self.change("README.md")
        result = self.select()
        self.assertEqual(result["decision"], "run")
        self.assertEqual(result["contract_paths"], ["README.md"])

    def test_git_failure_keeps_error_report_and_emits_no_gate_output(self):
        with tempfile.TemporaryDirectory() as directory:
            payload = Path(directory) / "event.json"
            payload.write_text(json.dumps({"before": BASE, "after": CANDIDATE}))
            report = Path(directory) / "contract.json"
            output = Path(directory) / "output"
            with patch.dict(selector.os.environ, {
                "GITHUB_EVENT_NAME": "push", "GITHUB_SHA": CANDIDATE,
                "CHRONO_WORKFLOW_REVISION": CANDIDATE, "GITHUB_EVENT_PATH": str(payload),
                "GITHUB_OUTPUT": str(output),
            }), patch.object(selector.subprocess, "run", side_effect=subprocess.CalledProcessError(
                128, ["git", "--no-replace-objects", "rev-parse", "HEAD"]
            )), patch("builtins.print"):
                self.assertEqual(selector.main(report), 1)
            observed = json.loads(report.read_text())
            self.assertEqual(observed["decision"], "error")
            self.assertIn("128", observed["error"])
            self.assertFalse(output.exists())


if __name__ == "__main__":
    unittest.main()
