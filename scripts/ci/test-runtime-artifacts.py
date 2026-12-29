# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

"""Exercise runtime archive transfer and CI selection without compiling the workspace."""

import base64
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tempfile
import unittest

import yaml


REPO_ROOT = Path(__file__).resolve().parents[2]
RESTORE = REPO_ROOT / "scripts/ci/restore-runtime.sh"
SERVER_START = "./.github/actions/utils/server-start"
NO_QUORUM_START = "./.github/actions/utils/server-start-no-quorum"
DOWNLOAD_RUNTIME = "./.github/actions/utils/download-runtime"
SETUP_RUST = "./.github/actions/utils/setup-rust"
CONFORMANCE_ACTION = REPO_ROOT / ".github/actions/conformance/pre-merge/action.yml"
REPLAY = REPO_ROOT / "scripts/ci/coverage-replay.sh"


def run(*args, cwd=REPO_ROOT, env=None):
    return subprocess.run(args, cwd=cwd, env=env, text=True, capture_output=True)


def env_without_git(**extra):
    """Drop GIT_* variables: under a hook or `git rebase --exec`, GIT_DIR and
    GIT_INDEX_FILE aim git at the caller's repository, not at its working directory."""
    env = {name: value for name, value in os.environ.items() if not name.startswith("GIT_")}
    return env | extra


def step_lists():
    """Yield the steps of every composite action and of every job under .github."""
    for path in sorted((REPO_ROOT / ".github").rglob("*.yml")):
        document = yaml.safe_load(path.read_text())
        name = path.relative_to(REPO_ROOT)
        yield name, document.get("runs", {}).get("steps", [])
        for job in document.get("jobs", {}).values():
            yield name, job.get("steps", [])


def reads_rust_cache(step):
    inputs = step.get("with") or {}
    return step.get("uses") == SETUP_RUST and str(inputs.get("read-cache", "true")).lower() != "false"


def restores_runtime(step):
    if step.get("uses") == DOWNLOAD_RUNTIME:
        return str((step.get("with") or {}).get("restore", "true")).lower() != "false"
    return "restore-runtime.sh" in (step.get("run") or "")


class RuntimeArtifacts(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.producer = self.root / "producer"
        self.consumer = self.root / "consumer"
        self.artifact = self.root / "artifact"
        for directory in (self.producer / "target/debug", self.consumer, self.artifact):
            directory.mkdir(parents=True)
        self.env = os.environ.copy()
        self.env["GIT_DIR"] = run("git", "rev-parse", "--absolute-git-dir").stdout.strip()
        self.revision = run("git", "rev-parse", "HEAD").stdout.strip()
        self.files = ["target/debug/iggy-server", "target/debug/iggy"]
        for name in self.files:
            binary = self.producer / name
            binary.write_text("#!/bin/sh\nprintf 'shared-runtime\\n'\n")
            binary.chmod(0o755)
        self.pack()

    def pack(self):
        (self.artifact / "revision").write_text(self.revision + "\n")
        result = run("tar", "--zstd", "-cf", str(self.artifact / "runtime.tar.zst"),
                     *self.files, cwd=self.producer)
        self.assertEqual(result.returncode, 0, result.stderr)

    def restore(self):
        return run("bash", str(RESTORE), str(self.artifact), cwd=self.consumer, env=self.env)

    def test_restore_preserves_executables_and_unrelated_files(self):
        unrelated = self.consumer / "keep.txt"
        unrelated.write_text("keep")
        result = self.restore()
        self.assertEqual(result.returncode, 0, result.stderr)
        for name in self.files:
            binary = self.consumer / name
            self.assertTrue(os.access(binary, os.X_OK), name)
            self.assertEqual(binary.read_bytes(), (self.producer / name).read_bytes())
            execution = run(str(binary), cwd=self.consumer)
            self.assertEqual(execution.returncode, 0, execution.stderr)
            self.assertEqual(execution.stdout, "shared-runtime\n")
        self.assertEqual(unrelated.read_text(), "keep")

    def test_wrong_revision_fails_before_overwriting_existing_binary(self):
        binary = self.consumer / self.files[0]
        binary.parent.mkdir(parents=True)
        binary.write_text("existing binary")
        (self.artifact / "revision").write_text("0" * 40 + "\n")
        result = self.restore()
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("does not match checkout", result.stdout)
        self.assertEqual(binary.read_text(), "existing binary")

    def test_corrupted_archive_is_rejected(self):
        (self.artifact / "runtime.tar.zst").write_bytes(b"invalid archive")
        result = self.restore()
        self.assertNotEqual(result.returncode, 0)
        self.assertFalse((self.consumer / self.files[0]).exists())

    def test_missing_cli_is_not_accepted_as_a_complete_runtime(self):
        self.files.pop()
        self.pack()
        result = self.restore()
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("Runtime binary missing or not executable: target/debug/iggy", result.stdout)

    def test_nonexecutable_server_is_rejected(self):
        (self.producer / self.files[0]).chmod(0o644)
        self.pack()
        result = self.restore()
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("Runtime binary missing or not executable: target/debug/iggy-server", result.stdout)

    def test_rerun_restores_the_original_binary(self):
        self.assertEqual(self.restore().returncode, 0)
        (self.consumer / self.files[0]).write_text("overwritten by another build")
        self.assertEqual(self.restore().returncode, 0)
        self.assertEqual((self.consumer / self.files[0]).read_bytes(),
                         (self.producer / self.files[0]).read_bytes())


class RuntimeBuildSelection(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        action = yaml.safe_load((REPO_ROOT / ".github/actions/rust/pre-merge/action.yml").read_text())
        self.script = next(step["run"] for step in action["runs"]["steps"]
                           if step.get("name") == "Build coverage artifacts")
        self.revision = run("git", "rev-parse", "HEAD").stdout.strip()
        self.env = dict(os.environ, RUNNER_TEMP=str(self.root), ARTIFACT_TASK="test-build", ARCHIVE_RUNTIME="true",
                        TEST_SELECTION="affected", PLAN_STATUS="failure", PLAN_FILE="", STACK_BASE="",
                        GITHUB_WORKSPACE=str(self.root), PATH=f"{self.root}:{os.environ['PATH']}")
        git = self.root / "git"
        git.write_text(f"#!/bin/sh\ncase $1 in\n  rev-parse) echo {self.revision} ;;\n  cat-file) echo 'parent fixture' ;;\n  *) exit 1 ;;\nesac\n")
        git.chmod(0o755)
        self.runtime_files = {
            "iggy-bench": "target/debug/iggy-bench",
            "iggy-mcp": "target/debug/iggy-mcp",
            "iggy-bench-dashboard-server": "target/debug/iggy-bench-dashboard-server",
            "kafka-message-gen": "target/debug/kafka-message-gen",
        }
        packages = []
        artifacts = []
        for package, filename in self.runtime_files.items():
            package_id = f"path+file://{self.root}/{package}#0.1.0"
            packages.append({"name": package, "id": package_id})
            binary = self.root / filename
            binary.parent.mkdir(parents=True, exist_ok=True)
            binary.write_text(package)
            artifacts.append({
                "reason": "compiler-artifact", "package_id": package_id,
                "target": {"name": binary.stem, "kind": ["bin"]},
                "executable": str(binary),
            })
        (self.root / "metadata.json").write_text(json.dumps({"packages": packages}))
        (self.root / "build.jsonl").write_text("\n".join(json.dumps(artifact) for artifact in artifacts))
        cargo = self.root / "cargo"
        cargo.write_text("""#!/usr/bin/env python3
import json
import os
from pathlib import Path
import sys
with (Path(os.environ['RUNNER_TEMP']) / 'cargo-calls').open('a') as calls:
    calls.write(json.dumps(sys.argv[1:]) + '\\n')
if sys.argv[1:3] == ['nextest', 'archive']:
    Path(sys.argv[sys.argv.index('--archive-file') + 1]).touch()
elif sys.argv[1] in ('build', 'metadata'):
    output = 'build.jsonl' if sys.argv[1] == 'build' else 'metadata.json'
    print((Path(os.environ['RUNNER_TEMP']) / output).read_text())
""")
        cargo.chmod(0o755)
        generator = self.root / "gateways/kafka/scripts/ci-wire-fixtures.sh"
        generator.parent.mkdir(parents=True)
        generator.write_text("#!/bin/sh\nmkdir -p gateways/kafka/tools/kafka-tool/kafka_messages\n"
                             "printf '%s' \"$KAFKA_MESSAGE_GEN\" > \"$RUNNER_TEMP/kafka-message-gen\"\n")
        generator.chmod(0o755)

    def assert_workspace_fallback(self):
        result = run("bash", "-euo", "pipefail", "-c", self.script, cwd=self.root, env=self.env)
        self.assertEqual(result.returncode, 0, result.stderr)
        artifact = self.root / "rust-test-build"
        self.assertEqual((artifact / "scope").read_text(), "workspace\n")
        self.assertEqual((artifact / "revision").read_text().strip(), self.revision)
        calls = [json.loads(line) for line in (self.root / "cargo-calls").read_text().splitlines()]
        self.assertEqual(calls[0], ["build", "--locked", "--workspace", "--exclude", "server",
                                   "--exclude", "iggy-cli", "--message-format=json-render-diagnostics"])
        self.assertEqual(calls[1], ["nextest", "archive", "--locked", "--profile", "ci",
                                   "--workspace",
                                   "--archive-file", str(artifact / "nextest.tar.zst")])
        self.assert_runtime_archive(list(self.runtime_files.values()))
        self.assertEqual((artifact / "kafka-fixtures").read_text(), "true\n")
        self.assertEqual((self.root / "kafka-message-gen").read_text(),
                         str(self.root / "target/debug/kafka-message-gen"))

    def assert_runtime_archive(self, files):
        result = run("tar", "--zstd", "-tf", str(self.root / "rust-test-build/runtime.tar.zst"))
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(sorted(result.stdout.splitlines()), sorted(files))

    def test_planner_failure_builds_all_test_extras_and_tests(self):
        self.assert_workspace_fallback()

    def test_explicit_workspace_selection_does_not_need_a_planner(self):
        self.env["TEST_SELECTION"] = "workspace"
        self.assert_workspace_fallback()

    def test_stack_top_diffs_fixtures_against_the_stack_base(self):
        # The first parent of the top merge ref is the layer below, and only a
        # lower layer changed gateways/. The fixtures must still be generated.
        (self.root / "git").write_text(f"""#!/bin/sh
case $1 in
  rev-parse) echo {self.revision} ;;
  cat-file) printf 'parent layer-below\\nparent top-head\\n' ;;
  fetch) ;;
  diff) if [ "$3" = stack-base ]; then echo gateways/kafka/src/lib.rs; else echo docs/unrelated.md; fi ;;
  *) exit 1 ;;
esac
""")
        self.env["STACK_BASE"] = "stack-base"
        self.assert_workspace_fallback()

    def select(self, packages, *, tests=(), runtime_packages=()):
        outputs = {
            "cargo-scope:cargo.test": "packages\n" if packages else "skipped\n",
            "cargo-scope:runtime-artifacts": "packages\n" if runtime_packages else "skipped\n",
            "package-names:cargo.test": "".join(package + "\0" for package in packages),
            "package-names:runtime-artifacts": "".join(package + "\0" for package in runtime_packages),
            "target-args:cargo.test": "".join("--test\0" + test + "\0" for test in tests),
        }
        selector = self.root / "cargo-rail-action"
        selector.write_text("#!/usr/bin/env python3\nimport sys\n"
                            f"outputs = {outputs!r}\n"
                            "sys.stdout.write(outputs[f'{sys.argv[2]}:{sys.argv[4]}'])\n")
        selector.chmod(0o755)
        self.env["PLAN_STATUS"] = "success"
        result = run("bash", "-euo", "pipefail", "-c", self.script, cwd=self.root, env=self.env)
        self.assertEqual(result.returncode, 0, result.stderr)
        calls = self.root / "cargo-calls"
        return [json.loads(line) for line in calls.read_text().splitlines()] if calls.exists() else []

    def test_runtime_includes_iggy_conformance_only_for_a_conformance_job(self):
        self.env["ARTIFACT_TASK"] = "runtime"
        for name in ("iggy-server", "iggy", "iggy-conformance"):
            (self.root / "target/debug" / name).write_text(name)
        base = ["target/debug/iggy-server", "target/debug/iggy"]
        for conformance, files in (("false", base), ("true", [*base, "target/debug/iggy-conformance"])):
            with self.subTest(conformance=conformance):
                self.env["BUILD_CONFORMANCE"] = conformance
                (self.root / "cargo-calls").unlink(missing_ok=True)
                result = run("bash", "-euo", "pipefail", "-c", self.script, cwd=self.root, env=self.env)
                self.assertEqual(result.returncode, 0, result.stderr)
                calls = [json.loads(line) for line in (self.root / "cargo-calls").read_text().splitlines()]
                builds = [["build", "--locked", "--bin", "iggy-server", "--bin", "iggy"]]
                if conformance == "true":
                    builds.append(["build", "--locked", "--bin", "iggy-conformance"])
                self.assertEqual(calls, builds)
                listing = run("tar", "--zstd", "-tf", str(self.root / "rust-runtime/runtime.tar.zst"))
                self.assertEqual(sorted(listing.stdout.splitlines()), sorted(files))

    def test_runtime_cache_build_skips_packaging_when_all_sdk_coverage_replays(self):
        env = self.env | {"ARTIFACT_TASK": "runtime", "ARCHIVE_RUNTIME": "false"}
        result = run("bash", "-euo", "pipefail", "-c", self.script, cwd=self.root, env=env)
        self.assertEqual(result.returncode, 0, result.stderr)
        calls = [json.loads(line) for line in (self.root / "cargo-calls").read_text().splitlines()]
        self.assertEqual(calls, [["build", "--locked", "--bin", "iggy-server", "--bin", "iggy"]])
        self.assertFalse((self.root / "rust-runtime/runtime.tar.zst").exists())

    def test_affected_packages_keep_workspace_builds_and_filter_only_the_archive(self):
        calls = self.select(["integration", "iggy"],
                            runtime_packages=["iggy-bench", "iggy-mcp"])
        self.assertEqual(calls[0], ["build", "--locked", "--workspace", "--exclude", "server",
                                   "--exclude", "iggy-cli", "--message-format=json-render-diagnostics"])
        self.assertEqual(calls[-1], ["nextest", "archive", "--locked", "--profile", "ci",
                                   "--workspace", "-E", "package(=integration) | package(=iggy)",
                                   "--archive-file", str(self.root / "rust-test-build/nextest.tar.zst")])
        self.assert_runtime_archive(["target/debug/iggy-bench",
                                     "target/debug/iggy-mcp"])
        self.assertEqual((self.root / "rust-test-build/scope").read_text(), "packages\n")
        self.assertEqual((self.root / "rust-test-build/kafka-fixtures").read_text(), "false\n")

    def test_replayed_rust_build_archives_only_kafka_and_its_fixtures(self):
        result = run("bash", "-euo", "pipefail", "-c", self.script, cwd=self.root,
                     env=self.env | {"TEST_SELECTION": "kafka"})
        self.assertEqual(result.returncode, 0, result.stderr)
        artifact = self.root / "rust-test-build"
        calls = [json.loads(line) for line in (self.root / "cargo-calls").read_text().splitlines()]
        self.assertEqual(calls[0][:4], ["build", "--locked", "--workspace", "--exclude"])
        self.assertEqual(calls[1], ["nextest", "archive", "--locked", "--profile", "ci", "--workspace",
                                   "-E", "package(=iggy-gateway-kafka)", "--archive-file", str(artifact / "nextest.tar.zst")])
        self.assertEqual((artifact / "scope").read_text().strip(), "kafka")
        self.assertTrue((artifact / "kafka-fixtures.tar.zst").is_file())
        self.assert_runtime_archive([])

    def test_selected_integration_targets_filter_by_package_kind_and_name(self):
        calls = self.select(["integration", "iggy"], tests=["round_trip", "protocol"])
        self.assertEqual(len(calls), 1)
        self.assertIn("--workspace", calls[0])
        self.assertNotIn("--test", calls[0])
        self.assertEqual(calls[0][calls[0].index("-E") + 1],
                         "(package(=integration) | package(=iggy)) & kind(test) & "
                         "(binary(=round_trip) | binary(=protocol))")

    def test_server_and_cli_prerequisites_use_the_shared_runtime(self):
        calls = self.select(["iggy-gateway-kafka"], runtime_packages=["server", "iggy-cli"])
        self.assertEqual(len(calls), 1)
        self.assertEqual(calls[0][:2], ["nextest", "archive"])
        self.assert_runtime_archive([])
        self.assertEqual((self.root / "rust-test-build/kafka-fixtures").read_text(), "true\n")
        # No runtime build means no prebuilt generator, so the script builds its own.
        self.assertEqual((self.root / "kafka-message-gen").read_text(), "")

    def test_skipped_scope_does_not_compile_or_archive(self):
        self.assertEqual(self.select([]), [])
        self.assertEqual((self.root / "rust-test-build/scope").read_text(), "skipped\n")
        self.assertFalse((self.root / "rust-test-build/nextest.tar.zst").exists())

    def test_selector_failure_discards_partial_package_selection(self):
        selector = self.root / "cargo-rail-action"
        selector.write_text("""#!/usr/bin/env bash
case "$2:$4" in
  cargo-scope:*) printf 'packages\\n' ;;
  target-args:*) printf '%s\\0' '--test' 'selected-test' ;;
  package-names:cargo.test) printf '%s\\0' 'selected-test-package' ;;
  *) exit 1 ;;
esac
""")
        selector.chmod(0o755)
        self.env["PLAN_STATUS"] = "success"
        self.assert_workspace_fallback()


class RuntimeSelection(unittest.TestCase):
    def detect(self, files, *, pull_request=None, cwd=REPO_ROOT):
        workflow = yaml.safe_load((REPO_ROOT / ".github/workflows/_detect.yml").read_text())
        components = yaml.safe_load((REPO_ROOT / ".github/config/components.yml").read_text())
        step = next(step for step in workflow["jobs"]["detect"]["steps"] if step.get("id") == "mk")
        script = step["with"]["script"]
        script = script.replace("${{ steps.config.outputs.components }}", json.dumps(components))
        script = script.replace("${{ steps.changed.outputs.all_files || '[]' }}", json.dumps(files))
        context = {"eventName": "pull_request", "payload": {"pull_request": pull_request}}
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "outputs"
            env = env_without_git(GITHUB_OUTPUT=str(output))
            result = run("node", "-e", f"const context = {json.dumps(context)};\n" + script, cwd=cwd, env=env)
            lines = output.read_text().splitlines() if output.exists() else []
            return result, dict(line.split("=", 1) for line in lines)

    def select(self, files, **kwargs):
        result, outputs = self.detect(files, **kwargs)
        self.assertEqual(result.returncode, 0, result.stderr)
        return outputs

    @staticmethod
    def stack_layer(position, size, base, stack_base="master"):
        return {"base": {"ref": base},
                "stack": {"number": 7, "position": position, "size": size, "base": {"ref": stack_base}}}

    @staticmethod
    def tasks(matrix):
        return {(entry["component"], entry["task"]) for entry in json.loads(matrix)["include"]}

    def stack_checkout(self):
        """Build the checkout of a top layer: master, three layers, and a merge ref per
        layer on top of the merge ref below it, as GitHub builds them. HEAD is the top one.

        Return it with the master commit that the stack forked from."""
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        checkout = Path(temp.name)
        env = env_without_git(GIT_CONFIG_GLOBAL=os.devnull, GIT_CONFIG_NOSYSTEM="1",
                              GIT_AUTHOR_NAME="Stack test", GIT_AUTHOR_EMAIL="stack@example.com",
                              GIT_COMMITTER_NAME="Stack test", GIT_COMMITTER_EMAIL="stack@example.com")

        def git(*args):
            result = run("git", *args, cwd=checkout, env=env)
            self.assertEqual(result.returncode, 0, result.stderr)
            return result.stdout.strip()

        def commit(path, content):
            (checkout / path).parent.mkdir(parents=True, exist_ok=True)
            (checkout / path).write_text(content)
            git("add", "--all")
            git("commit", "--quiet", "-m", path)

        git("init", "--quiet", "--initial-branch=master")
        commit("helm/values.yaml", "replicas: 1\n")
        fork = git("rev-parse", "HEAD")
        git("switch", "--quiet", "-c", "layer-1")
        commit("core/server/src/main.rs", "fn main() {}\n")
        git("switch", "--quiet", "-c", "layer-2")
        (checkout / "docs").mkdir()
        git("mv", "helm/values.yaml", "docs/values.yaml")
        git("commit", "--quiet", "-m", "move the values file")
        git("switch", "--quiet", "-c", "layer-3")
        commit("docs/unrelated.md", "notes\n")
        git("switch", "--quiet", "--detach", "master")
        for layer in ("layer-1", "layer-2", "layer-3"):
            git("merge", "--quiet", "--no-ff", "-m", f"Merge {layer}", layer)
        merge = git("rev-parse", "HEAD")
        # The base branch moves after GitHub built the merge commit.
        git("switch", "--quiet", "master")
        commit("web/package.json", "{}\n")
        git("update-ref", "refs/remotes/origin/master", "master")
        git("switch", "--quiet", "--detach", merge)
        return checkout, fork

    def test_component_config_change_runs_selection_validation(self):
        outputs = self.select([".github/config/components.yml"])
        self.assertIn(("ci-workflows", "validate"), self.tasks(outputs["other_matrix"]))

    def test_nextest_config_change_runs_miri(self):
        outputs = self.select([".config/nextest.toml"])
        plan = json.loads(outputs["rust_plan"])
        miri = [entry for entry in plan["checks"] if entry["task"] == "miri"]
        self.assertEqual([(entry["partition"], entry["partitions"]) for entry in miri], [(1, 2), (2, 2)])

    def test_runtime_restore_change_exercises_real_consumers(self):
        outputs = self.select(["scripts/ci/restore-runtime.sh"])
        self.assertEqual(outputs["runtime"], "true")
        self.assertTrue(json.loads(outputs["rust_runtime_plan"])["tests"])
        self.assertIn(("ci-workflows", "validate"), self.tasks(outputs["other_matrix"]))

    def test_python_only_change_builds_runtime_without_rust_tests(self):
        outputs = self.select(["foreign/python/src/lib.rs"])
        self.assertEqual(outputs["runtime"], "true")
        self.assertEqual(outputs["rust_plan"], "")
        self.assertEqual(outputs["rust_runtime_plan"], "")
        self.assertEqual(json.loads(outputs["python_matrix"])["include"][0]["component"], "sdk-python")

    def test_server_change_selects_runtime_and_rust_tests(self):
        outputs = self.select(["core/server/src/main.rs"])
        self.assertEqual(outputs["runtime"], "true")
        runtime_plan = json.loads(outputs["rust_runtime_plan"])
        self.assertTrue(runtime_plan["tests"])
        self.assertEqual([entry["task"] for entry in runtime_plan["checks"]], ["test-storage-compat"])
        plan = json.loads(outputs["rust_plan"])
        self.assertFalse({"test", "test-storage-compat"} & {entry["task"] for entry in plan["checks"]})
        self.assert_scaling_partitions(plan)

    def assert_scaling_partitions(self, plan):
        self.assertEqual(
            [entry for entry in plan["checks"] if entry["task"] == "test-scaling-compat"],
            [{"component": "rust-scaling-compat", "task": "test-scaling-compat", "partition": part}
             for part in ("storage", "upgrade")],
        )

    def test_scaling_compatibility_inputs_select_the_check(self):
        for path in (
            "scripts/ci/scaling-compat.sh",
            "core/integration/tests/server/geo_grow_partitions_fs.rs",
            "core/integration/tests/server/mod.rs",
            "core/integration/tests/server/raw_tcp.rs",
            "core/sdk/src/session_owner.rs",
            "core/object_store/src/lib.rs",
            "core/upgrade/src/catalog.rs",
            "core/integration/tests/cluster/release_chain.rs",
            "core/integration/tests/cluster/release_chain/ledger.rs",
        ):
            with self.subTest(path=path):
                plan = json.loads(self.select([path])["rust_plan"])
                self.assert_scaling_partitions(plan)

    def test_upgrade_tool_change_selects_rust_tests_and_lint_without_the_storage_check(self):
        identity_plan = json.loads(self.select(["core/upgrade/tests/build_identity.rs"])["rust_plan"])
        self.assertNotIn("test-scaling-compat", [entry["task"] for entry in identity_plan["checks"]])
        outputs = self.select(["core/upgrade/src/lib.rs"])
        self.assertEqual(outputs["runtime"], "true")
        runtime_plan = json.loads(outputs["rust_runtime_plan"])
        self.assertTrue(runtime_plan["tests"])
        self.assertEqual(runtime_plan["checks"], [])
        tasks = {entry["task"] for entry in json.loads(outputs["rust_plan"])["checks"]}
        self.assertLessEqual({"check", "fmt", "clippy", "sort", "doctest", "machete"}, tasks)

    def test_simulator_change_selects_rust_tests_without_scaling_compatibility(self):
        outputs = self.select(["core/simulator/src/lib.rs"])
        self.assertTrue(json.loads(outputs["rust_runtime_plan"])["tests"])
        plan = json.loads(outputs["rust_plan"])
        self.assertNotIn("test-scaling-compat", [entry["task"] for entry in plan["checks"]])

    def test_swift_only_change_builds_server_for_e2e(self):
        self.assertEqual(self.select(["foreign/swift/Sources/Iggy/IggyClient.swift"])["runtime"], "true")

    def test_unrelated_documentation_does_not_build_server(self):
        self.assertEqual(self.select(["docs/unrelated.md"])["runtime"], "false")

    def test_helm_task_count_includes_chart_validation_release_and_smoke(self):
        result, outputs = self.detect(["helm/charts/iggy/values.yaml"])
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn(", 3 tasks to run", result.stdout)
        self.assertIn(("helm-release", "validate"), self.tasks(outputs["other_matrix"]))

    def test_helm_release_inputs_validate_without_smoke(self):
        for path in (
            "scripts/ci/package-helm.py",
            "scripts/ci/test-helm-release.py",
            "scripts/prepare-helm-release.py",
            ".github/workflows/helm.yml",
            ".github/workflows/publish.yml",
            "core/server/Cargo.toml",
            "core/web_ui/Cargo.toml",
            "gateways/kafka/Cargo.toml",
            "helm/README.md",
        ):
            with self.subTest(path=path):
                outputs = self.select([path])
                self.assertIn(("helm-release", "validate"), self.tasks(outputs["other_matrix"]))
                self.assertNotIn(("helm", "smoke"), self.tasks(outputs["helm_smoke_matrix"]))

    def test_helm_smoke_reuses_runtime_only_when_another_task_builds_it(self):
        for extra in ([], ["core/server/src/main.rs"]):
            with self.subTest(extra=extra):
                outputs = self.select(["helm/charts/iggy/values.yaml", *extra])
                self.assertEqual(outputs["runtime"], "true" if extra else "false")
                (smoke,) = json.loads(outputs["helm_smoke_matrix"])["include"]
                self.assertEqual(smoke, {"component": "helm", "task": "smoke", "prebuilt": bool(extra)})
                other = self.tasks(outputs["other_matrix"])
                self.assertIn(("helm", "validate"), other)
                self.assertNotIn(("helm", "smoke"), other)

    def test_stack_middle_layer_runs_rust_lint_only(self):
        files = ["core/server/src/main.rs", "foreign/python/src/lib.rs", "helm/values.yaml"]
        result, outputs = self.detect(files, pull_request=self.stack_layer(2, 3, "layer-1"))
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(sorted(entry["task"] for entry in json.loads(outputs["rust_plan"])["checks"]),
                         ["clippy", "fmt", "machete", "sort"])
        self.assertEqual(outputs["rust_runtime_plan"], "")
        self.assertEqual(outputs["stack_base"], "")
        self.assertEqual(outputs["runtime"], "false")
        for name, matrix in outputs.items():
            if name.endswith("_matrix"):
                self.assertEqual(self.tasks(matrix), {("noop", "noop")}, name)
        self.assertIn("::notice title=Stack 7::Pull request 2 of 3 runs lint only.", result.stdout)

    def test_stack_lowest_unmerged_layer_runs_the_full_plan(self):
        files = ["core/server/src/main.rs"]
        unstacked = self.select(files)
        # GitHub retargets a layer to the base branch of the stack after the layers
        # below it merge. Position 3 is then the top too, and it has no layer left to cover.
        for position in (1, 2, 3):
            with self.subTest(position=position):
                self.assertEqual(self.select(files, pull_request=self.stack_layer(position, 3, "master")),
                                 unstacked)

    def test_stack_layer_without_a_size_runs_the_full_plan(self):
        files = ["core/server/src/main.rs"]
        pull_request = self.stack_layer(2, 3, "layer-1")
        del pull_request["stack"]["size"]
        self.assertEqual(self.select(files, pull_request=pull_request), self.select(files))

    def test_stack_of_two_keeps_the_top_layer_on_its_own_diff(self):
        files = ["foreign/python/src/lib.rs"]
        self.assertEqual(self.select(files, pull_request=self.stack_layer(2, 2, "layer-1")),
                         self.select(files))

    def test_stack_top_layer_tests_every_layer(self):
        checkout, fork = self.stack_checkout()
        result, outputs = self.detect(["docs/unrelated.md"], cwd=checkout,
                                      pull_request=self.stack_layer(3, 3, "layer-2"))
        self.assertEqual(result.returncode, 0, result.stderr)
        # Layer 1 changed the server, so the top layer runs its tests and its storage check.
        runtime_plan = json.loads(outputs["rust_runtime_plan"])
        self.assertTrue(runtime_plan["tests"])
        self.assertEqual([entry["task"] for entry in runtime_plan["checks"]], ["test-storage-compat"])
        # Both compare against the commit the stack forked from. The first parent of
        # HEAD would hide the layers below, and the tip of master is not in HEAD.
        self.assertEqual(outputs["stack_base"], fork)
        other = self.tasks(outputs["other_matrix"])
        # Layer 2 moved this file out of helm/, and a rename counts for both paths.
        self.assertIn(("helm", "validate"), other)
        # Only the base branch changed web/, after the stack forked.
        self.assertFalse({task for task in other if task[0] == "web-ui"})
        self.assertIn("::notice title=Stack 7::The top pull request tests", result.stdout)

    def test_stack_top_layer_fails_without_the_stack_diff(self):
        pull_request = self.stack_layer(3, 3, "layer-2", stack_base="branch-that-was-never-fetched")
        result, outputs = self.detect(["docs/unrelated.md"], pull_request=pull_request)
        self.assertNotEqual(result.returncode, 0)
        self.assertEqual(outputs, {})


class RunnerSelection(unittest.TestCase):
    def select(self, workflow, job="run", *, component="", task="", event="pull_request",
               repository="apache/iggy", head_repository="apache/iggy", opt_out=False,
               save_cache=False):
        document = yaml.safe_load((REPO_ROOT / f".github/workflows/{workflow}.yml").read_text())
        expression = document["jobs"][job]["runs-on"]
        if not isinstance(expression, str) or not expression.startswith("${{"):
            return expression
        context = {
            "github": {
                "repository": repository,
                "event_name": event,
                "event": {"pull_request": {"head": {"repo": {"full_name": head_repository}}}}
                if event == "pull_request" else {},
            },
            "vars": {"ASF_INFRA_RUNNER": "false" if opt_out else ""},
            "inputs": {"task": task, "save-cache": save_cache},
            "matrix": {"component": component, "task": task},
        }
        # These selectors use only boolean operators and the functions below.
        script = """
            const vm = require('node:vm');
            const context = JSON.parse(process.argv[2]);
            context.fromJSON = JSON.parse;
            context.contains = (values, value) => values.includes(value);
            context.format = (pattern, component, task) =>
                pattern.replace('{0}', component).replace('{1}', task);
            const expression = process.argv[1].slice(3, -2)
                .replaceAll('inputs.save-cache', 'inputs["save-cache"]');
            process.stdout.write(JSON.stringify(vm.runInNewContext(expression, context)));
        """
        result = run("node", "-e", script, expression, json.dumps(context))
        self.assertEqual(result.returncode, 0, result.stderr)
        return json.loads(result.stdout)

    def test_fixed_port_suites_use_separate_hosts(self):
        for component, task in [
            ("sdk-python", "test"), ("sdk-java", "test"), ("sdk-cpp", "test"),
            ("sdk-go", "e2e"), ("sdk-node", "e2e"),
            ("sdk-csharp", "e2e-net8.0"), ("sdk-csharp", "e2e-net10.0"),
        ]:
            with self.subTest(component=component, task=task):
                self.assertEqual(self.select("_test", component=component, task=task), "ubuntu-26.04")
        for workflow in ("_test_conformance", "_test_examples"):
            with self.subTest(workflow=workflow):
                self.assertEqual(self.select(workflow), "ubuntu-26.04")

    def test_shared_sysroot_and_missing_toolchains_stay_hosted(self):
        self.assertEqual(self.select("_rust", "checks", task="miri"), "ubuntu-26.04")
        for component, task in [
            ("sdk-cpp", "build"), ("sdk-php", "lint"), ("sdk-swift", "lint"),
        ]:
            with self.subTest(component=component, task=task):
                self.assertEqual(self.select("_test", component=component, task=task), "ubuntu-26.04")

    def test_rust_artifacts_and_shards_use_the_same_hosted_image(self):
        image = self.select("_rust_tests", "tests")
        self.assertEqual(image, "ubuntu-26.04")
        for task in ("test-build", "runtime"):
            for save_cache in (False, True):
                with self.subTest(task=task, save_cache=save_cache):
                    self.assertEqual(self.select("_build_ci_artifacts", "build", task=task,
                                                 save_cache=save_cache), image)
        self.assertEqual(self.select("_rust", "checks", task="test-storage-compat"), image)
        self.assertEqual(self.select("_test_conformance", "conformance-matrix"), image)

    def test_helm_tools_and_smoke_cluster_stay_hosted(self):
        for component, task in [("helm", "smoke"), ("helm", "validate"), ("helm-release", "validate")]:
            with self.subTest(component=component, task=task):
                self.assertEqual(self.select("_test", component=component, task=task), "ubuntu-26.04")

    def test_forks_and_opt_out_never_select_infra(self):
        for workflow, job, component, task in [
            ("asf-runner-probe", "probe", "", ""),
            ("_rust", "checks", "rust", "clippy"), ("_test", "run", "sdk-go", "lint"),
        ]:
            for options in [
                {"head_repository": "contributor/iggy"},
                {"repository": "contributor/iggy", "head_repository": "contributor/iggy"},
                {"opt_out": True}, {"opt_out": True, "event": "workflow_dispatch"},
            ]:
                with self.subTest(workflow=workflow, options=options):
                    self.assertEqual(self.select(workflow, job, component=component, task=task,
                                                 **options), "ubuntu-26.04")

    def test_supported_jobs_still_use_infra(self):
        for task in ("clippy", "deny", "verify-publish", "test-scaling-compat"):
            with self.subTest(task=task):
                self.assertEqual(self.select("_rust", "checks", task=task),
                                 ["self-hosted", "asf-infra-public-runner"])
        for component in ("sdk-go", "sdk-node", "sdk-java", "sdk-csharp", "sdk-cpp"):
            with self.subTest(component=component):
                self.assertEqual(self.select("_test", component=component, task="lint"),
                                 ["self-hosted", "asf-infra-public-runner"])
        for event in ("pull_request", "push", "workflow_dispatch"):
            with self.subTest(event=event):
                self.assertEqual(self.select("asf-runner-probe", "probe", event=event),
                                 ["self-hosted", "asf-infra-public-runner"])

    def test_native_build_targets_keep_their_hosts(self):
        for task, expected in [
            ("build-aarch64-gnu", "ubuntu-26.04-arm"),
            ("build-aarch64-musl", "ubuntu-26.04-arm"),
            ("build-macos-aarch64", "macos-15"),
            ("clippy-macos-aarch64", "macos-15"),
            ("build-windows-sdk", "windows-latest"),
        ]:
            with self.subTest(task=task):
                self.assertEqual(self.select("_rust", "checks", task=task), expected)
        self.assertEqual(self.select("_test", component="sdk-swift", task="build-macos"), "macos-15")

    def test_probe_checks_out_trusted_scripts_before_running_them(self):
        document = yaml.safe_load((REPO_ROOT / ".github/workflows/asf-runner-probe.yml").read_text())
        steps = document["jobs"]["probe"]["steps"]
        checkout = next(index for index, step in enumerate(steps)
                        if step.get("uses", "").startswith("actions/checkout@"))
        packages = next(index for index, step in enumerate(steps)
                        if "./scripts/ci/apt-install.sh" in step.get("run", ""))
        self.assertLess(checkout, packages)
        self.assertEqual(steps[checkout]["with"]["ref"],
                         "${{ github.event.pull_request.base.sha || github.sha }}")
        self.assertFalse(steps[checkout]["with"]["persist-credentials"])


class RuntimeConsumers(unittest.TestCase):
    def test_conformance_restores_runtime_after_rust_setup_and_before_corpus(self):
        action = yaml.safe_load((REPO_ROOT / ".github/actions/conformance/pre-merge/action.yml").read_text())
        steps = action["runs"]["steps"]
        uses = [step.get("uses") for step in steps]
        runtime = uses.index(DOWNLOAD_RUNTIME)
        corpus = next(index for index, step in enumerate(steps) if "run-conformance-tests.sh" in step.get("run", ""))
        self.assertLess(uses.index("./.github/actions/utils/setup-rust"), runtime)
        self.assertLess(runtime, corpus)

    def test_every_server_start_follows_a_runtime_download(self):
        # server-start-no-quorum starts the binary that its caller downloads.
        wrapper = Path(NO_QUORUM_START.removeprefix("./"), "action.yml")
        for path, steps in step_lists():
            if path == wrapper:
                continue
            uses = [step.get("uses") for step in steps]
            start = next((index for index, use in enumerate(uses) if use in (SERVER_START, NO_QUORUM_START)), None)
            if start is not None:
                self.assertIn(DOWNLOAD_RUNTIME, uses[:start], path)

    def test_every_rust_cache_restore_precedes_the_runtime_binaries(self):
        # A partial hit of the Rust cache deletes the files in target/debug,
        # the server and the CLI too.
        for path, steps in step_lists():
            restored = False
            for step in steps:
                if reads_rust_cache(step):
                    self.assertFalse(restored, f"{path}: {step.get('name')} comes after the runtime binaries")
                restored = restored or restores_runtime(step)

    def test_conformance_downloads_the_runtime_between_rust_setup_and_the_corpus(self):
        steps = yaml.safe_load(CONFORMANCE_ACTION.read_text())["runs"]["steps"]
        uses = [step.get("uses") for step in steps]
        corpus = next(index for index, step in enumerate(steps) if "run-conformance-tests.sh" in (step.get("run") or ""))
        self.assertLess(uses.index(SETUP_RUST), uses.index(DOWNLOAD_RUNTIME))
        self.assertLess(uses.index(DOWNLOAD_RUNTIME), corpus)

    def test_conformance_sets_the_cargo_target_dir_after_rust_setup(self):
        # Set before Setup Rust, CARGO_TARGET_DIR changes the cache key, and no
        # saved cache has that key.
        steps = yaml.safe_load(CONFORMANCE_ACTION.read_text())["runs"]["steps"]
        uses = [step.get("uses") for step in steps]
        target_dir = [index for index, step in enumerate(steps) if "CARGO_TARGET_DIR=" in (step.get("run") or "")]
        self.assertTrue(target_dir)
        self.assertLess(uses.index(SETUP_RUST), min(target_dir))

    def test_readme_timeout_fails_and_stops_remaining_commands(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "README.md").write_text("sleep 30\nprintf 'unexpected execution'\n")
            result = run(
                "bash", "-c",
                'source "$1"; EXAMPLES_EXIT_CODE=0; '
                'run_readme_commands README.md "." 1; exit "$EXAMPLES_EXIT_CODE"',
                "bash", str(REPO_ROOT / "scripts/utils.sh"), cwd=root,
            )
            self.assertEqual(result.returncode, 124, result.stdout + result.stderr)
            self.assertNotIn("unexpected execution", result.stdout)

    def test_python_examples_reuse_synced_environment_for_plain_and_tls(self):
        result, events = self.run_python_examples()
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertEqual(events, [
            "sync --frozen", "server-start", "run --no-sync example.py", "example",
            "server-start", "run --no-sync example.py --tls", "example --tls",
        ])

    def test_python_sync_failure_stops_before_starting_server_or_examples(self):
        result, events = self.run_python_examples(sync_exit=23)
        self.assertNotEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertEqual(events, ["sync --frozen"])

    def test_python_consumer_failures_return_nonzero(self):
        for example in ("basic", "getting-started"):
            failures = {
                "connect": "connection failed",
                "poll": "poll failed",
                "decode": "UnicodeDecodeError",
            }
            if example == "getting-started":
                failures["config"] = "invalid configuration"
            for failure, message in failures.items():
                with self.subTest(example=example, failure=failure):
                    result = self.run_python_consumer(example, failure)
                    self.assertNotEqual(result.returncode, 0, result.stdout + result.stderr)
                    self.assertIn(message, result.stderr)

    def test_python_consumers_complete_successfully(self):
        for example in ("basic", "getting-started"):
            with self.subTest(example=example):
                result = self.run_python_consumer(example)
                self.assertEqual(result.returncode, 0, result.stdout + result.stderr)

    def run_python_consumer(self, example, failure=""):
        script = r"""
import asyncio
import runpy
import sys
from unittest.mock import AsyncMock, MagicMock, patch

path, failure = sys.argv[1:]
message = MagicMock()
message.payload.return_value = b"hello" if failure != "decode" else b"\xff"
client = MagicMock()
client.connect = AsyncMock()
client.poll_messages = AsyncMock(return_value=MagicMock(messages=[message]))
sdk = MagicMock()
sdk.IggyClient.return_value = client
sdk.IggyClient.from_connection_string.return_value = client
if failure == "connect":
    client.connect.side_effect = RuntimeError("connection failed")
elif failure == "poll":
    client.poll_messages.side_effect = RuntimeError("poll failed")
elif failure == "config":
    sdk.TcpConfig.side_effect = ValueError("invalid configuration")
sys.argv = [path]
with (
    patch.dict(sys.modules, {"apache_iggy": sdk, "loguru": MagicMock()}),
    patch.object(asyncio, "sleep", new=AsyncMock()),
):
    consumer = runpy.run_path(path, run_name="__main__")
if not failure and client.poll_messages.await_count != consumer["BATCHES_LIMIT"]:
    raise AssertionError("Consumer did not complete all batches")
"""
        return run(sys.executable, "-c", script,
                   str(REPO_ROOT / "examples/python" / example / "consumer.py"), failure)

    def run_python_examples(self, *, sync_exit=0):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            examples = root / "examples/python"
            binaries = root / "target/debug"
            examples.mkdir(parents=True)
            binaries.mkdir(parents=True)
            (examples / "README.md").write_text(
                "uv run example.py\nuv run example.py --tls\n"
            )
            (examples / "example.py").write_text(
                'import os, sys\n'
                'with open(os.environ["EXAMPLE_EVENTS"], "a") as events:\n'
                '    events.write(" ".join(["example", *sys.argv[1:]]) + "\\n")\n'
            )
            server = binaries / "iggy-server"
            server.write_text(
                '#!/usr/bin/env bash\n'
                'echo server-start >> "$EXAMPLE_EVENTS"\n'
                'echo "client listeners started"\n'
                'exec sleep 60\n'
            )
            server.chmod(0o755)
            uv = binaries / "uv"
            uv.write_text(
                '#!/usr/bin/env bash\n'
                'echo "$*" >> "$EXAMPLE_EVENTS"\n'
                'if [ "$1" = sync ]; then exit "$SYNC_EXIT"; fi\n'
                'if [ "$1" != run ] || [ "$2" != --no-sync ]; then exit 1; fi\n'
                'shift 2\n'
                'exec python3 "$@"\n'
            )
            uv.chmod(0o755)
            events = root / "events"
            env = {**os.environ, "PATH": f'{binaries}:{os.environ["PATH"]}',
                   "EXAMPLE_EVENTS": str(events), "SYNC_EXIT": str(sync_exit)}
            result = run("bash", str(REPO_ROOT / "scripts/run-examples-from-readme.sh"),
                         "--language", "python", cwd=root, env=env)
            return result, events.read_text().splitlines()


class PublishSelection(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.remote = self.root / "origin.git"
        self.checkout = self.root / "checkout"
        self.checkout.mkdir()
        self.env = dict(os.environ, GIT_CONFIG_GLOBAL=os.devnull, GIT_CONFIG_NOSYSTEM="1",
                        GIT_AUTHOR_NAME="Publish test", GIT_AUTHOR_EMAIL="publish@example.com",
                        GIT_COMMITTER_NAME="Publish test", GIT_COMMITTER_EMAIL="publish@example.com")
        self.git("init", "--bare", "--quiet", str(self.remote))
        self.git("init", "--quiet")
        self.git("commit", "--allow-empty", "-m", "Release candidate A")
        self.first_commit = self.git("rev-parse", "HEAD").strip()
        self.git("commit", "--allow-empty", "-m", "Release candidate B")
        self.git("remote", "add", "origin", str(self.remote))
        self.git("push", "origin", "HEAD:refs/heads/master")
        self.config = yaml.safe_load((REPO_ROOT / ".github/config/publish.yml").read_text())["components"]
        self.tags = {
            "rust-common": "common-0.9.0-edge.1",
            "rust-binary-protocol": "binary-protocol-0.9.0-edge.1",
            "rust-ipc": "ipc-0.9.0-edge.1",
            "rust-sdk": "iggy-0.9.0-edge.1",
            "rust-cli": "cli-0.9.0-edge.1",
            "sdk-python": "python-sdk-0.9.0rc1",
            "sdk-node": "node-sdk-0.9.0-rc.1",
            "sdk-java": "java-sdk-0.9.0-rc.1",
            "sdk-csharp": "csharp-sdk-0.9.0-rc.1",
            "sdk-go": "foreign/go/v0.9.0-rc.1",
        }
        (self.checkout / "scripts").mkdir()

    def git(self, *args):
        result = run("git", *args, cwd=self.checkout, env=self.env)
        self.assertEqual(result.returncode, 0, result.stderr)
        return result.stdout

    def release(self, *components):
        for component in components or self.tags:
            tag = self.tags[component]
            if tag:
                self.git("--git-dir", str(self.remote), "tag", "-a", tag,
                         self.first_commit, "-m", tag)

    def plan(self, *, automatic=True, skip_tags=False, docker="rust-server"):
        extractor = []
        for key, tag in self.tags.items():
            extractor.append(f"{key}:--should-tag) echo {'true' if tag else 'false'} ;;")
            if tag:
                extractor.append(f"{key}:--tag) echo '{tag}' ;;")
        (self.checkout / "scripts/extract-version.sh").write_text(
            'case "$1:$2" in\n' + "\n".join(extractor) + "\n*) exit 1 ;;\nesac\n")
        workflow = yaml.safe_load((REPO_ROOT / ".github/workflows/publish.yml").read_text())
        step = next(step for step in workflow["jobs"]["plan"]["steps"] if step.get("id") == "mk")
        script = step["with"]["script"]
        values = {
            "steps.cfg.outputs.components_b64": base64.b64encode(json.dumps(self.config).encode()).decode(),
            "inputs.use_latest_ci": "false",
            "inputs.publish_crates": ",".join(key for key in self.tags if key.startswith("rust-")),
            "inputs.publish_dockerhub": docker,
            "inputs.publish_other": ",".join(key.removeprefix("sdk-") for key in self.tags if key.startswith("sdk-")),
            "inputs.create_edge_docker_tag": str(automatic).lower(),
            "inputs.skip_tag_creation": str(skip_tags).lower(),
        }
        for expression, value in values.items():
            script = script.replace("${{ " + expression + " }}", value)
        harness = """
const outputs = {};
const core = { setOutput(name, value) { outputs[name] = value; }, info() {}, warning() {} };
const console = { log() {} };
"""
        return run("node", "-e", harness + script + "\nprocess.stdout.write(JSON.stringify(outputs));",
                   cwd=self.checkout, env=self.env)

    def outputs(self, **kwargs):
        result = self.plan(**kwargs)
        self.assertEqual(result.returncode, 0, result.stderr)
        return json.loads(result.stdout)

    def test_queued_publish_drops_completed_releases_but_keeps_edge_images(self):
        before = self.outputs()
        self.assertEqual({target["key"] for target in json.loads(before["targets"])["include"]},
                         set(self.tags) | {"rust-server"})
        self.release()
        self.assertEqual(self.git("tag", "--list"), "")
        after = self.outputs()
        self.assertEqual([target["key"] for target in json.loads(after["targets"])["include"]], ["rust-server"])
        self.assertEqual(after["crates"], "")
        self.assertEqual(after["has_python"], "false")
        self.assertEqual(after["has_docker"], "true")
        self.assertEqual(len(json.loads(after["docker_matrix"])["include"]), 2)

    def test_partial_release_keeps_only_unreleased_crates_and_sdks(self):
        self.release("rust-sdk", "sdk-python")
        outputs = self.outputs()
        self.assertEqual(set(outputs["crates"].split(",")), {"rust-common", "rust-binary-protocol", "rust-ipc", "rust-cli"})
        self.assertEqual({target["key"] for target in json.loads(outputs["targets"])["include"]},
                         (set(self.tags) - {"rust-sdk", "sdk-python"}) | {"rust-server"})

    def test_completed_release_without_docker_targets_produces_an_empty_plan(self):
        self.release()
        outputs = self.outputs(docker="")
        self.assertEqual(outputs["count"], "0")
        self.assertEqual(outputs["crates"], "")
        self.assertEqual(outputs["has_python"], "false")
        self.assertEqual(outputs["has_docker"], "false")
        self.assertEqual(json.loads(outputs["targets"]), {"include": [{"key": "noop", "type": "noop"}]})

    def test_mutable_snapshot_remains_selected_after_other_releases_complete(self):
        self.tags["sdk-java"] = None
        self.release()
        outputs = self.outputs()
        self.assertEqual([target["key"] for target in json.loads(outputs["non_docker_targets"])["include"]], ["sdk-java"])

    def test_manual_and_explicit_republish_requests_keep_completed_releases(self):
        self.release()
        self.git("remote", "set-url", "origin", str(self.root / "missing.git"))
        for options in ({"automatic": False}, {"skip_tags": True}):
            with self.subTest(**options):
                outputs = self.outputs(**options)
                self.assertEqual({target["key"] for target in json.loads(outputs["targets"])["include"]},
                                 set(self.tags) | {"rust-server"})
                self.assertEqual(outputs["has_python"], "true")

    def test_remote_lookup_failure_does_not_produce_a_publish_plan(self):
        self.git("remote", "set-url", "origin", str(self.root / "missing.git"))
        result = self.plan()
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("does not appear to be a git repository", result.stderr)
        self.assertEqual(result.stdout, "")

    def test_missing_php_config_rejects_the_entire_publish_plan(self):
        self.tags = {"sdk-go": self.tags["sdk-go"], "sdk-php": "php-sdk-1.2.3"}
        del self.config["sdk-php"]
        result = self.plan(automatic=False, docker="")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("sdk-php release definition", result.stderr)
        self.assertEqual(result.stdout, "")

    def test_php_requires_a_manual_release_without_the_edge_docker_tag(self):
        self.tags = {"sdk-php": "php-sdk-1.2.3"}
        self.assertEqual(self.outputs(automatic=False, docker="")["has_php"], "true")
        result = self.plan()
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("create_edge_docker_tag=false", result.stderr)
        self.assertEqual(result.stdout, "")


class FinalizeStatus(unittest.TestCase):
    def check(self, *results):
        workflow = yaml.safe_load((REPO_ROOT / ".github/workflows/pre-merge.yml").read_text())
        step = next(step for step in workflow["jobs"]["finalize_pr"]["steps"]
                    if step.get("name") == "Check status")
        self.assertEqual(step["env"]["NEEDS_RESULTS"], "${{ join(needs.*.result, ' ') }}")
        # Every expression left in the script only fills the summary table.
        script = re.sub(r"\$\{\{.*?\}\}", "-", step["run"])
        with tempfile.TemporaryDirectory() as directory:
            env = dict(os.environ, NEEDS_RESULTS=" ".join(results),
                       GITHUB_STEP_SUMMARY=str(Path(directory) / "summary"))
            return run("bash", "-c", script, env=env).returncode

    def test_success_and_skipped_jobs_pass(self):
        self.assertEqual(self.check("success", "skipped", "success"), 0)

    def test_every_other_result_fails(self):
        # GitHub ends a job that never got a runner as `abandoned`.
        for result in ("failure", "cancelled", "abandoned"):
            with self.subTest(result=result):
                self.assertEqual(self.check("success", result, "skipped"), 1)


class CoverageReplay(unittest.TestCase):
    GATES = ("rust", "java", "csharp", "python", "php", "node", "go", "cpp")
    RUN_ID = "4242"
    # Serves canned API responses and copies the staged bundles like `gh run download`.
    FAKE_GH = """#!/usr/bin/env python3
import json, os, shutil, subprocess, sys
from pathlib import Path
root = Path(os.environ["FAKE_GH_ROOT"])
args = sys.argv[1:]
with (root / "gh-calls").open("a") as calls:
    calls.write(json.dumps(args) + "\\n")
if args[0] == "api":
    responses = json.loads((root / "responses.json").read_text())
    body = json.dumps(next(value for key, value in responses.items() if key in args[1]))
    if "--jq" in args:
        body = subprocess.run(["jq", "-r", args[args.index("--jq") + 1]], input=body,
                              text=True, capture_output=True, check=True).stdout
    sys.stdout.write(body)
elif args[:3] == ["run", "download", "4242"]:
    bundles = sorted(root.glob("artifacts/codecov-*"))
    if not bundles:
        sys.exit("no valid artifacts found to download")
    for bundle in bundles:
        shutil.copytree(bundle, Path(args[args.index("--dir") + 1]) / bundle.name, symlinks=True)
else:
    sys.exit(f"unexpected gh call: {args}")
"""

    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        gh = self.root / "bin/gh"
        gh.parent.mkdir()
        gh.write_text(self.FAKE_GH)
        gh.chmod(0o755)
        sha = run("git", "rev-parse", "HEAD", env=env_without_git()).stdout.strip()
        self.tree = run("git", "rev-parse", "HEAD^{tree}", env=env_without_git()).stdout.strip()
        self.pulls = [{"merge_commit_sha": sha, "head": {"sha": "a" * 40}}]
        self.env = env_without_git(PATH=f"{gh.parent}:{os.environ['PATH']}", FAKE_GH_ROOT=str(self.root),
                                   GITHUB_REPOSITORY="apache/iggy", GITHUB_SHA=sha,
                                   GITHUB_OUTPUT=str(self.root / "github-output"), TMPDIR=str(self.root))
        self.reset()

    def reset(self):
        for name in ("artifacts", "out", "reports", "gh-calls", "github-output"):
            path = self.root / name
            if path.is_dir():
                shutil.rmtree(path)
            path.unlink(missing_ok=True)
        (self.root / "artifacts").mkdir()

    def bundle(self, name, flag, parts=1, complete="true", content="coverage"):
        report = self.root / "reports" / name / "codecov.json"
        report.parent.mkdir(parents=True)
        report.write_text(content)
        result = run("bash", str(REPLAY), "bundle", str(self.root / "artifacts" / f"codecov-{name}"),
                     flag, str(parts), complete, str(report), env=self.env)
        self.assertEqual(result.returncode, 0, result.stderr)
        return self.root / "artifacts" / f"codecov-{name}"

    def rust_shards(self, count=4):
        return [self.bundle(f"rust-{partition}", "rust", parts=4, content=f"shard {partition}")
                for partition in range(1, count + 1)]

    def plan(self, *open_gates):
        (self.root / "responses.json").write_text(json.dumps(
            {"/pulls": self.pulls, "/runs?": {"workflow_runs": [{"id": int(self.RUN_ID)}]}}))
        gates = {gate: str(gate in open_gates).lower() for gate in self.GATES}
        result = run("bash", str(REPLAY), "plan", str(self.root / "out"), json.dumps(gates), env=self.env)
        self.assertEqual(result.returncode, 0, result.stderr)
        output = (self.root / "github-output").read_text()
        self.assertEqual(output.count("flags="), 1, output)
        return json.loads(output.split("flags=", 1)[1]), result.stdout

    def replayed_files(self):
        out = self.root / "out"
        return sorted(str(path.relative_to(out)) for path in out.rglob("*") if path.is_file())

    def test_baseline_selects_fallbacks_from_successful_uploads(self):
        workflow = yaml.safe_load((REPO_ROOT / ".github/workflows/coverage-baseline.yml").read_text())
        script = next(step["run"] for step in workflow["jobs"]["fallback"]["steps"] if step["id"] == "select")
        cases = [
            (["rust", "node"], [], ["rust", "node", "node-e2e"]),
            (["rust", "node"], ["rust", "node"], ["kafka", "node-e2e"]),
            (["rust"], ["rust"], ["kafka"]),
            (["rust"], ["node"], ["rust"]),
            (["node", "java"], ["node", "node-e2e", "java"], []),
        ]
        for gates, uploaded, expected in cases:
            with self.subTest(gates=gates, uploaded=uploaded):
                output = self.root / "selection"
                output.write_text("")
                env = self.env | {"GITHUB_OUTPUT": str(output), "GATES": json.dumps(dict.fromkeys(gates, "true")),
                                  "UPLOADED": json.dumps(dict.fromkeys(uploaded, "true"))}
                result = run("bash", "-euo", "pipefail", "-c", script, env=env)
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertCountEqual(json.loads(output.read_text().removeprefix("tests=")), expected)

    def test_gated_flags_whose_bundles_tested_the_merged_tree_are_replayed(self):
        self.rust_shards()
        self.bundle("python", "python")
        self.bundle("node", "node")
        flags, _ = self.plan("rust", "python")
        self.assertEqual(flags, ["python", "rust"])
        self.assertEqual(self.replayed_files(), ["python/codecov-python/1/codecov.json"] +
                         [f"rust/codecov-rust-{partition}/1/codecov.json" for partition in range(1, 5)])
        self.assertEqual((self.root / "out/rust/codecov-rust-3/1/codecov.json").read_text(), "shard 3")

    def test_flags_without_full_coverage_of_the_merged_tree_are_not_replayed(self):
        def other_tree(bundles):
            manifest = bundles[0] / "manifest"
            manifest.write_text(manifest.read_text().replace(self.tree, "b" * 40))

        cases = {
            "a shard is missing": lambda: self.rust_shards(count=3),
            "a shard tested only the affected packages":
                lambda: self.rust_shards(count=3) + [self.bundle("rust-4", "rust", parts=4, complete="false")],
            "a shard tested another tree": lambda: other_tree(self.rust_shards()),
            "the shards disagree on the parts":
                lambda: [self.bundle(f"rust-{partition}", "rust", parts=3) for partition in range(1, 4)] +
                        [self.bundle("rust-4", "rust", parts=4)],
        }
        for case, stage in cases.items():
            with self.subTest(case=case):
                self.reset()
                stage()
                flags, stdout = self.plan("rust")
                self.assertEqual(flags, [])
                self.assertEqual(self.replayed_files(), [])
                self.assertIn("Not replaying rust", stdout)

    def test_missing_coverage_file_marks_the_bundle_incomplete(self):
        report = self.root / "codecov.json"
        report.write_text("coverage")
        bundle = self.root / "bundle"
        result = run("bash", str(REPLAY), "bundle", str(bundle), "rust", "1", "true",
                     f"{report},{self.root / 'missing.lcov'}", env=self.env)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("missing.lcov is missing", result.stdout)
        self.assertEqual((bundle / "manifest").read_text(),
                         f"flag=rust\ntree={self.tree}\nparts=1\ncomplete=false\n")
        self.assertEqual((bundle / "1/codecov.json").read_text(), "coverage")

    def test_untrusted_bundles_are_neither_evaluated_nor_followed(self):
        self.bundle("python", "python")
        secret = self.root / "secret"
        secret.write_text("runner secret")
        linked = self.bundle("cpp", "cpp")
        (linked / "1/codecov.json").unlink()
        (linked / "1/codecov.json").symlink_to(secret)
        manifests = {
            "evaluated": f"flag=java$(touch {self.root / 'evaluated'})\ntree={self.tree}\nparts=1\ncomplete=true\n",
            "extra": f"flag=java\ntree={self.tree}\nparts=1\ncomplete=true\nextra=1\n",
            "repeated": f"flag=java\nflag=java\ntree={self.tree}\nparts=1\ncomplete=true\n",
        }
        for name, manifest in manifests.items():
            bundle = self.root / "artifacts" / f"codecov-{name}"
            (bundle / "1").mkdir(parents=True)
            (bundle / "1/codecov.json").write_text("coverage")
            (bundle / "manifest").write_text(manifest)
        flags, stdout = self.plan("python", "cpp", "java")
        self.assertEqual(flags, ["python"])
        self.assertEqual(self.replayed_files(), ["python/codecov-python/1/codecov.json"])
        self.assertFalse((self.root / "evaluated").exists())
        self.assertEqual(stdout.count("its manifest is not valid"), len(manifests))
        self.assertIn("Not replaying cpp: bundle codecov-cpp has no coverage files", stdout)

    def test_push_without_a_merged_pull_request_replays_nothing(self):
        self.pulls = []
        self.rust_shards()
        flags, stdout = self.plan("rust")
        self.assertEqual(flags, [])
        self.assertIn("No pull request was merged as", stdout)
        self.assertNotIn('"download"', (self.root / "gh-calls").read_text())

    def test_closed_gates_need_no_lookup(self):
        self.rust_shards()
        flags, _ = self.plan()
        self.assertEqual(flags, [])
        self.assertFalse((self.root / "gh-calls").exists())


if __name__ == "__main__":
    unittest.main()
