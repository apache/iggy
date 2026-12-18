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

import hashlib
import os
import runpy
import subprocess
import sys
import tarfile
import tempfile
import tomllib
import unittest
from contextlib import contextmanager
from functools import partial
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from shutil import copy, copytree
from threading import Thread
from unittest.mock import patch

import yaml


PACKAGE = Path("scripts/ci/package-helm.py").resolve()
STAGE = Path("scripts/prepare-helm-release.py").resolve()


@contextmanager
def serve(directory):
    handler = partial(SimpleHTTPRequestHandler, directory=directory)
    with ThreadingHTTPServer(("127.0.0.1", 0), handler) as server:
        thread = Thread(target=server.serve_forever)
        thread.start()
        try:
            yield f"http://127.0.0.1:{server.server_port}"
        finally:
            server.shutdown()
            thread.join()


class ChartRelease(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        (self.root / "repo").mkdir()
        self.env = {**os.environ, "SOURCE_DATE_EPOCH": "1720000000"}
        for name in ("CACHE", "CONFIG", "DATA"):
            self.env[f"HELM_{name}_HOME"] = str(self.root / name)
        for name in ("LICENSE", "NOTICE"):
            copy(name, self.root)
        copytree("helm/charts", self.root / "helm/charts")
        self.manifest("core/server", "0.12.0")
        self.manifest("core/web_ui", "0.6.0")
        self.manifest("gateways/kafka", "0.3.0")

    def manifest(self, directory, version):
        path = self.root / directory / "Cargo.toml"
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(f'[package]\nversion = "{version}"\n')

    def command(self, *args, failure=False):
        result = subprocess.run(args, cwd=self.root, env=self.env, capture_output=True)
        self.assertEqual(result.returncode == 0, not failure, result.stderr.decode())
        return result.stdout

    def package(self, tag, output="packages"):
        self.command(sys.executable, PACKAGE, output, "--tag", tag)
        (archive,) = (self.root / output).glob("*.tgz")
        return archive

    def test_checkout_images_match_component_versions(self):
        for chart, component in (
            ("iggy", "core/server"),
            ("iggy-kafka-gateway", "gateways/kafka"),
        ):
            with self.subTest(chart=chart):
                manifest = tomllib.loads((Path(component) / "Cargo.toml").read_text())
                directory = Path("helm/charts") / chart
                metadata = yaml.safe_load((directory / "Chart.yaml").read_text())
                self.assertEqual(metadata["appVersion"], manifest["package"]["version"])
                values = yaml.safe_load((directory / "values.yaml").read_text())
                image = (values["server"] if chart == "iggy" else values)["image"]
                self.assertFalse(image["tag"])

    def test_release_workflow_selects_only_stable_components(self):
        workflows = Path(".github/workflows")
        helm = yaml.safe_load((workflows / "helm.yml").read_text())
        publish = yaml.safe_load((workflows / "publish.yml").read_text())
        self.assertIn("ui_version", helm[True]["workflow_call"]["inputs"])
        self.assertEqual(
            publish["jobs"]["helm-charts"]["with"]["ui_version"],
            "${{ inputs.ui_version }}",
        )
        steps = helm["jobs"]["package"]["steps"]
        select = next(step for step in steps if step.get("id") == "charts")["run"]
        output = self.root / "output"
        self.env.update(
            GITHUB_OUTPUT=str(output),
            GITHUB_EVENT_NAME="push",
            REQUESTED="",
            COMPONENTS="",
            PUBLISHED="",
        )
        for tag in ("server-0.12.0", "kafka-gateway-0.3.0"):
            self.env.update(GITHUB_REF=f"refs/tags/{tag}", GITHUB_REF_NAME=tag)
            output.write_text("")
            self.command("bash", "-c", select)
            self.assertEqual(output.read_text(), f"targets={tag}\n")
        self.manifest("core/web_ui", "0.5.1-edge.1")
        self.env.update(
            GITHUB_REF="refs/tags/server-0.12.0", GITHUB_REF_NAME="server-0.12.0"
        )
        output.write_text("")
        self.assertIn(b"ui_version", self.command("bash", "-c", select))
        self.assertEqual(output.read_text(), "targets=\n")
        self.env.update(
            GITHUB_EVENT_NAME="workflow_dispatch", REQUESTED="server-0.12.0"
        )
        output.write_text("")
        self.command("bash", "-c", select)
        self.assertEqual(output.read_text(), "targets=server-0.12.0\n")
        for invalid in (
            "server-0.012.0",
            "server-0.12.0-rc.1",
            "kafka-gateway-0.3.0-edge.1",
        ):
            self.env["REQUESTED"] = invalid
            self.assertIn(
                b"::error::", self.command("bash", "-c", select, failure=True)
            )

        self.env.update(PUBLISHED="true", COMPONENTS="rust-server, rust-kafka-gateway")
        self.stub("git", 'printf "%s\\n" "$TAGS"')
        for tags, count in (
            ("server-0.12.0-rc.1", 0),
            ("server-0.12.0\nkafka-gateway-0.3.0", 2),
        ):
            self.env["TAGS"] = tags
            output.write_text("")
            self.command("bash", "-c", select)
            self.assertIn(f"chart_count={count}\n", output.read_text())

    def stub(self, name, script):
        executable = self.root / name
        executable.write_text("#!/bin/bash\nset -eu\n" + script + "\n")
        executable.chmod(0o700)
        self.env["PATH"] = f"{self.root}{os.pathsep}{self.env['PATH']}"

    def test_ui_image_check(self):
        self.stub("git", 'cat "${2#*:}"')
        self.stub(
            "docker",
            'echo "$*" >> inspected\n[[ "$*" == "buildx imagetools inspect apache/iggy-web-ui:0.6.0" ]]',
        )
        self.env.update(REVISION="HEAD", COMPONENTS="rust-server", REQUESTED="")
        for workflow, job in (("helm", "package"), ("publish", "validate")):
            config = yaml.safe_load(
                Path(f".github/workflows/{workflow}.yml").read_text()
            )
            steps = config["jobs"][job]["steps"]
            check = next(
                step["run"]
                for step in steps
                if "Check the server chart Web UI" in step.get("name", "")
            )
            for ui in ("", "0.5.0", "0.5.1-edge.1", "0.6.0", "0.6.1"):
                with self.subTest(workflow=workflow, ui=ui):
                    self.env["UI_VERSION"] = ui
                    self.command("bash", "-c", check, failure=ui not in ("", "0.6.0"))
            if workflow == "helm":
                self.manifest("core/web_ui", "0.7.0")
                for requested, ui, failure in (
                    ("server-0.12.0", "", False),
                    ("server-0.12.0", "0.7.0", True),
                    ("", "", True),
                ):
                    with self.subTest(requested=requested, ui=ui):
                        self.env.update(REQUESTED=requested, UI_VERSION=ui)
                        output = self.command("bash", "-c", check, failure=failure)
                        self.assertEqual(b"::notice::" in output, not failure)
                self.manifest("core/web_ui", "0.6.0")
            if workflow == "publish":
                self.env.update(COMPONENTS="rust-server, web-ui", UI_VERSION="0.6.0")
                self.command("bash", "-c", check)
                self.env["UI_VERSION"] = "0.6.1"
                self.command("bash", "-c", check, failure=True)
        inspected = (self.root / "inspected").read_text().splitlines()
        self.assertEqual(
            [line.rsplit(":", 1)[-1] for line in inspected],
            ["0.6.0", "0.6.0", "0.6.1"]
            + ["0.7.0"] * 3
            + ["0.6.0", "0.6.0", "0.6.1", "0.6.1"],
        )

    def test_edge(self):
        self.manifest("core/server", "0.12.0-edge.3")
        self.command(sys.executable, PACKAGE, "edge", "--edge", "15.2")
        directory = self.root / "edge"
        with serve(directory) as url:
            for name, version in (("iggy", "0.12.0"), ("iggy-kafka-gateway", "0.3.0")):
                args = ["helm", "pull", "--repo", url, name]
                self.command(*args, failure=True)
                self.command(*args, "--devel")
                archive = self.root / f"{name}-{version}-edge.15.2.tgz"
                self.assertEqual(
                    archive.read_bytes(), (directory / archive.name).read_bytes()
                )
                metadata = yaml.safe_load(
                    self.command("helm", "show", "chart", archive)
                )
                self.assertEqual(metadata["appVersion"], "edge")
                annotations = metadata["annotations"]
                self.assertEqual(annotations["artifacthub.io/prerelease"], "true")
                self.assertEqual(
                    annotations["artifacthub.io/category"], "streaming-messaging"
                )
                self.assertEqual(annotations["artifacthub.io/license"], "Apache-2.0")
                self.assertTrue(metadata["icon"].startswith("https://"))
                self.assertTrue(metadata["maintainers"])
                with tarfile.open(archive) as package:
                    for filename in ("README.md.gotmpl", ".yamllint.yml"):
                        self.assertNotIn(f"{name}/{filename}", package.getnames())
                    self.assertNotIn(
                        b"Gradle Wrapper", package.extractfile(f"{name}/LICENSE").read()
                    )
                    self.assertEqual(
                        {item.mtime for item in package},
                        {int(self.env["SOURCE_DATE_EPOCH"])},
                    )
                    for member in ("LICENSE", "NOTICE", "README.md"):
                        self.assertGreater(
                            package.getmember(f"{name}/{member}").size, 0
                        )

        (server,) = directory.glob("iggy-0.*.tgz")
        rendered = self.command(
            "helm",
            "template",
            "iggy",
            server,
            "--set",
            "server.encryption.enabled=true,server.encryption.existingSecret.name=data-key",
        )
        self.assertIn(b"IGGY_ENCRYPTION_ENABLED", rendered)

    def test_release_requires_timestamp(self):
        del self.env["SOURCE_DATE_EPOCH"]
        self.command(
            sys.executable, PACKAGE, "invalid", "--tag", "server-0.12.0", failure=True
        )

    def test_deployment_startup_budget(self):
        render = [
            "helm",
            "template",
            "iggy",
            "helm/charts/iggy",
            "--set",
            "ui.enabled=false",
        ]
        for value in ("0", "-1", "1.5", "2147483648"):
            self.command(
                *render,
                "--set",
                f"server.startupProbeFailureThreshold={value}",
                failure=True,
            )
        examples = "helm/charts/iggy/examples"
        join = [
            "-f",
            f"{examples}/cluster-dns.yaml",
            "-f",
            f"{examples}/cluster-join.yaml",
        ]
        for extra, expected in (([], 90), (join, 96)):
            output = self.command(
                *render, "--set", "server.startupProbeFailureThreshold=90", *extra
            )
            deployment = next(
                doc
                for doc in yaml.safe_load_all(output)
                if doc and doc["kind"] == "Deployment"
            )
            container = deployment["spec"]["template"]["spec"]["containers"][0]
            self.assertEqual(container["startupProbe"]["failureThreshold"], expected)

    def test_stable_and_cpu_specific_image_override(self):
        archive = self.package("server-0.12.0")
        self.assertEqual(archive.name, "iggy-0.12.0.tgz")
        metadata = yaml.safe_load(self.command("helm", "show", "chart", archive))
        self.assertNotIn("artifacthub.io/prerelease", metadata["annotations"])
        self.assertEqual(
            metadata["annotations"]["artifacthub.io/category"], "streaming-messaging"
        )
        default_manifests = [
            doc
            for doc in yaml.safe_load_all(
                self.command("helm", "template", "iggy", archive)
            )
            if doc and doc["kind"] == "Deployment"
        ]
        self.assertEqual(len(default_manifests), 2)
        for doc in default_manifests:
            self.assertEqual(
                doc["spec"]["template"]["spec"]["containers"][0]["imagePullPolicy"],
                "IfNotPresent",
            )
        again = self.package("server-0.12.0", "repeat")
        self.assertEqual(
            hashlib.sha256(archive.read_bytes()).digest(),
            hashlib.sha256(again.read_bytes()).digest(),
        )
        manifest = self.command(
            "helm",
            "template",
            "iggy",
            archive,
            "--set",
            "ui.enabled=false,server.image.repository=registry.example.org/iggy,server.image.tag=0.12.0,server.nodeSelector.cpu=target",
        )
        deployment = next(
            doc
            for doc in yaml.safe_load_all(manifest)
            if doc and doc["kind"] == "Deployment"
        )
        pod = deployment["spec"]["template"]["spec"]
        self.assertEqual(pod["nodeSelector"], {"cpu": "target"})
        self.assertEqual(
            pod["containers"][0]["image"], "registry.example.org/iggy:0.12.0"
        )

    def test_refuse_unreleased_or_mismatched_images(self):
        for tag in [
            "server-0.11.0",
            "kafka-gateway-0.12.0",
            "server-0.12.0-rc.1",
            "iggy-0.12.0",
        ]:
            self.command(sys.executable, PACKAGE, "invalid", "--tag", tag, failure=True)
        self.manifest("core/web_ui", "0.5.1-edge.1")
        self.command(
            sys.executable,
            PACKAGE,
            "invalid",
            "--tag",
            "server-0.12.0",
            "--ui-version",
            "0.5.0",
            failure=True,
        )
        self.command(
            sys.executable, PACKAGE, "invalid", "--tag", "server-0.12.0", failure=True
        )
        self.command(
            sys.executable,
            PACKAGE,
            "invalid",
            "--tag",
            "server-0.12.0",
            "--ui-version",
            "0.5.1-edge.1",
            failure=True,
        )
        self.assertFalse(list((self.root / "invalid").glob("*.tgz")))
        self.command(
            sys.executable,
            PACKAGE,
            "pinned-ui",
            "--tag",
            "server-0.12.0",
            "--ui-version",
            "0.5.1",
        )
        (pinned,) = (self.root / "pinned-ui").glob("*.tgz")
        values = yaml.safe_load(self.command("helm", "show", "values", pinned))
        self.assertEqual(values["ui"]["image"]["tag"], "0.5.1")
        self.assertEqual(values["ui"]["image"]["pullPolicy"], "IfNotPresent")
        self.assertEqual(values["server"]["image"]["pullPolicy"], "IfNotPresent")

    def test_allocator_and_cpu_settings(self):
        def pod(*args):
            manifests = self.command(
                "helm", "template", "iggy", "helm/charts/iggy", *args
            )
            workloads = [
                doc
                for doc in yaml.safe_load_all(manifests)
                if doc and doc["kind"] in {"Deployment", "StatefulSet"}
            ]
            return next(
                doc["spec"]["template"]["spec"]
                for doc in workloads
                if doc["metadata"]["name"] == "iggy"
            )

        for args, expected in [
            ([], "0"),
            (["--set-json", "server.env=[]"], "0"),
            (
                [
                    "--set-string",
                    "server.env[0].name=MIMALLOC_ALLOW_THP,server.env[0].value=1",
                ],
                "1",
            ),
            (["-f", "helm/charts/iggy/examples/low-latency.yaml"], "0"),
            (
                [
                    "-f",
                    "helm/charts/iggy/examples/cluster-statefulset.yaml",
                    "--kube-version",
                    "1.32.0",
                    "--set",
                    "server.image.tag=0.12.0",
                ],
                "0",
            ),
        ]:
            with self.subTest(args=args):
                container = pod(*args)["containers"][0]
                self.assertEqual(
                    [
                        item["value"]
                        for item in container["env"]
                        if item["name"] == "MIMALLOC_ALLOW_THP"
                    ],
                    [expected],
                )
                if "helm/charts/iggy/examples/low-latency.yaml" in args:
                    placement = {
                        entry["name"]: entry.get("value") for entry in container["env"]
                    }
                    self.assertEqual(
                        placement["IGGY_SHARDING_CPU_ALLOCATION"], "numa:auto"
                    )
                    self.assertEqual(placement["IGGY_SHARDING_PIN_CORES"], "true")
                    self.assertEqual(
                        container["resources"]["requests"],
                        {"cpu": "4", "memory": "4Gi"},
                    )
                    self.assertEqual(
                        container["resources"]["requests"],
                        container["resources"]["limits"],
                    )

    def signing_keys(self, *options):
        home = self.root / "gnupg"
        home.mkdir(mode=0o700)
        self.env["GNUPGHOME"] = str(home)
        self.command(
            "gpg",
            *options,
            "--batch",
            "--passphrase",
            "",
            "--quick-gen-key",
            "Helm test <helm@example.invalid>",
            "rsa2048",
            "sign",
            "1d",
        )
        keys = self.root / "KEYS"
        keys.write_bytes(self.command("gpg", "--armor", "--export"))
        return keys

    def test_expired_key_cannot_sign_a_new_release(self):
        then = ["--faked-system-time", "20240101T000000"]
        keys = self.signing_keys(*then)
        archive = self.package("server-0.12.0")
        self.command("gpg", *then, "--armor", "--detach-sign", archive)
        repo = self.root / "repo"
        self.command(sys.executable, STAGE, repo, archive, "--keys", keys, failure=True)
        self.assertEqual(list(repo.iterdir()), [])

    def test_interrupted_index_swap_rolls_back_new_files(self):
        repo = self.root / "repo"
        index = repo / "index.yaml"
        index.write_text("original")
        install = runpy.run_path(str(STAGE))["install"]
        archive = self.root / "iggy-0.12.0.tgz"
        archive.write_bytes(b"chart")
        generated = self.root / "index.yaml"
        generated.write_text("updated")
        with patch.object(Path, "replace", side_effect=KeyboardInterrupt):
            with self.assertRaises(KeyboardInterrupt):
                install(repo, [archive], generated)
        self.assertEqual(index.read_text(), "original")
        self.assertFalse((repo / archive.name).exists())
        install(repo, [archive], generated)
        self.assertEqual(index.read_text(), "updated")
        self.assertEqual((repo / archive.name).read_bytes(), b"chart")

    def test_verify_only_and_index_integrity(self):
        repo = self.root / "repo"
        keys = self.signing_keys()
        stage = [sys.executable, STAGE, repo, "--keys", keys]
        server = self.package("server-0.12.0")
        self.command("gpg", "--armor", "--detach-sign", server)
        self.command(
            sys.executable, STAGE, "typo", server, "--keys", keys, failure=True
        )
        self.assertFalse((self.root / "typo").exists())
        self.command(*stage, "--verify-only", failure=True)
        self.command(*stage, server)
        index = repo / "index.yaml"
        original = index.read_bytes()
        self.command(*stage, "--verify-only")
        self.assertEqual(index.read_bytes(), original)
        initial = index.stat()
        repo_id = "706620f9-5b58-4074-8049-d39c14538422"
        self.command(*stage, "--repository-id", repo_id)
        self.assertEqual(
            yaml.safe_load((repo / "artifacthub-repo.yml").read_text()),
            {"repositoryID": repo_id},
        )
        self.assertEqual(index.read_bytes(), original)
        self.command(*stage, server)
        self.assertTrue(os.path.samestat(initial, index.stat()))
        self.assertEqual(
            yaml.safe_load(index.read_text())["entries"],
            yaml.safe_load(original)["entries"],
        )
        for extra in ("missing.tgz.asc", "missing.tgz.sha512", ".staging-helm"):
            path = repo / extra
            path.touch()
            self.command(*stage, "--verify-only", failure=True)
            self.command(*stage, server, failure=True)
            path.unlink()
        for changes in (
            {"deprecated": True},
            {"description": "changed"},
            {"annotations": {"artifacthub.io/prerelease": "true"}},
        ):
            document = yaml.safe_load(original)
            document["entries"]["iggy"][0].update(changes)
            index.write_text(yaml.safe_dump(document))
            self.command(*stage, "--verify-only", failure=True)
            self.command(*stage, server, failure=True)

    def test_revocation_blocks_only_new_charts(self):
        repo = self.root / "repo"
        keys = self.signing_keys()
        stage = [sys.executable, STAGE, repo, "--keys", keys]
        server = self.package("server-0.12.0", "server")
        gateway = self.package("kafka-gateway-0.3.0", "gateway")
        for archive in (server, gateway):
            self.command("gpg", "--armor", "--detach-sign", archive)
        self.command(*stage, server)
        (revocation,) = (self.root / "gnupg/openpgp-revocs.d").glob("*.rev")
        certificate = self.root / "revocation.asc"
        certificate.write_text(
            revocation.read_text().replace(":-----BEGIN", "-----BEGIN")
        )
        self.command("gpg", "--batch", "--import", certificate)
        keys.write_bytes(self.command("gpg", "--armor", "--export"))
        self.command(*stage, gateway, failure=True)
        self.assertFalse((repo / gateway.name).exists())
        self.command(*stage, "--verify-only")
        self.command(*stage, "--retire", server.name)

    def test_retired_chart(self):
        repo = self.root / "repo"
        stage = [sys.executable, STAGE, repo, "--keys", self.signing_keys()]
        server = self.package("server-0.12.0", "server")
        gateway = self.package("kafka-gateway-0.3.0", "gateway")
        for archive in (server, gateway):
            self.command("gpg", "--armor", "--detach-sign", archive)
        self.command(*stage, server)
        index = repo / "index.yaml"
        original = index.read_bytes()
        retire = ["--retire", server.name]
        self.command(*stage, "--retire", gateway.name, failure=True)
        self.command(*stage, server, *retire, failure=True)
        self.command(*stage, *retire, *retire, failure=True)
        current = repo / server.name
        current.write_bytes(b"changed")
        self.command(*stage, *retire, failure=True)
        self.assertEqual(index.read_bytes(), original)
        copy(server, current)

        self.command(*stage, *retire)
        expected = yaml.safe_load(original)["entries"]["iggy"][0]
        url = f"https://archive.apache.org/dist/iggy/helm-chart/{server.name}"
        expected["urls"] = [url]
        self.assertEqual(
            yaml.safe_load(index.read_text())["entries"]["iggy"], [expected]
        )
        for suffix in ("", ".asc", ".sha512"):
            Path(f"{current}{suffix}").unlink()
        self.command(*stage, gateway)
        valid = index.read_bytes()
        entries = yaml.safe_load(valid)["entries"]
        self.assertEqual(entries["iggy"], [expected])
        self.assertEqual(entries["iggy-kafka-gateway"][0]["urls"], [gateway.name])
        self.command(*stage, server, failure=True)
        self.assertFalse(current.exists())
        self.assertEqual(index.read_bytes(), valid)

        for changes in (
            {"urls": [server.name]},
            {"urls": [url.replace(server.name, gateway.name)]},
            {"urls": [url.replace("archive.apache.org", "example.org")]},
            {"urls": [url, server.name]},
            {"digest": "broken"},
            {"name": "iggy-connectors"},
            {"appVersion": "edge"},
            None,
        ):
            with self.subTest(changes=changes):
                document = yaml.safe_load(valid)
                items = document["entries"]["iggy"]
                if changes:
                    items[0].update(changes)
                else:
                    items.append(items[0].copy())
                index.write_text(yaml.safe_dump(document))
                self.command(*stage, gateway, failure=True)

        index.write_bytes(valid)
        self.manifest("gateways/kafka", "0.3.1")
        latest = self.package("kafka-gateway-0.3.1", "latest")
        self.command("gpg", "--armor", "--detach-sign", latest)
        self.command(*stage, latest, "--retire", gateway.name)
        entries = yaml.safe_load(index.read_text())["entries"]
        newest, older = entries["iggy-kafka-gateway"]
        self.assertEqual(newest["urls"], [latest.name])
        self.assertEqual(older["urls"], [url.replace(server.name, gateway.name)])
        self.assertEqual(entries["iggy"], [expected])
        with serve(repo) as address:
            self.command("helm", "pull", "--repo", address, "iggy-kafka-gateway")
            self.assertEqual(
                (self.root / latest.name).read_bytes(), latest.read_bytes()
            )

    def test_signed_index(self):
        keys = self.signing_keys()
        repo = self.root / "repo"
        stage = [sys.executable, STAGE, repo, "--keys", keys]
        server = self.package("server-0.12.0", "server")
        gateway = self.package("kafka-gateway-0.3.0", "gateway")
        self.command(*stage, server, failure=True)
        signature = server.with_suffix(".tgz.asc")
        self.command("gpg", "--output", signature, "--detach-sign", server)
        self.command(*stage, server, failure=True)
        signature.unlink()
        for archive in [server, gateway]:
            self.command("gpg", "--armor", "--detach-sign", archive)
        self.command(*stage, server)
        repo_id = "706620f9-5b58-4074-8049-d39c14538422"
        self.command(*stage, gateway, "--repository-id", repo_id)
        metadata = yaml.safe_load((repo / "artifacthub-repo.yml").read_text())
        self.assertEqual(metadata["repositoryID"], repo_id)
        with serve(repo) as url:
            for name, archive in (("iggy", server), ("iggy-kafka-gateway", gateway)):
                self.command("helm", "pull", "--repo", url, name)
                self.assertEqual(
                    (self.root / archive.name).read_bytes(), archive.read_bytes()
                )
        previous = (repo / "index.yaml").read_bytes()
        (repo / "index.yaml").unlink()
        self.command(*stage, gateway, failure=True)
        self.assertFalse((repo / "index.yaml").exists())
        (repo / "index.yaml").write_bytes(previous)
        current = repo / server.name
        current.unlink()
        self.command(*stage, gateway, failure=True)
        current.write_bytes(b"changed")
        self.command(*stage, gateway, failure=True)
        copy(server, current)
        invalid = self.root / "no-license"
        invalid.mkdir()
        self.command(
            "helm",
            "package",
            "helm/charts/iggy-kafka-gateway",
            "--version",
            "0.3.1",
            "--app-version",
            "0.3.1",
            "--destination",
            invalid,
        )
        (archive,) = invalid.glob("*.tgz")
        self.command("gpg", "--armor", "--detach-sign", archive)
        archive.with_suffix(".tgz.sha512").write_text(
            f"{hashlib.sha512(archive.read_bytes()).hexdigest()}  {archive.name}\n"
        )
        self.command(*stage, archive, failure=True)
        self.command(sys.executable, PACKAGE, "edge", "--edge", "15.1")
        for archive in (self.root / "edge").glob("*.tgz"):
            self.command("gpg", "--armor", "--detach-sign", archive)
            self.command(*stage, archive, failure=True)
        server.write_bytes(b"changed")
        self.command(*stage, server, failure=True)
        self.assertEqual((repo / "index.yaml").read_bytes(), previous)


if __name__ == "__main__":
    unittest.main()
