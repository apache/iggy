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

import argparse
import hashlib
import os
import re
import shutil
import subprocess
import tempfile
import tomllib
from pathlib import Path

import yaml


CHARTS = {
    "server": ("iggy", "core/server"),
    "kafka-gateway": ("iggy-kafka-gateway", "gateways/kafka"),
}
RELEASE = r"(?:0|[1-9][0-9]*)\.(?:0|[1-9][0-9]*)\.(?:0|[1-9][0-9]*)"


class BlockYamlDumper(yaml.SafeDumper):
    pass


def represent_str(dumper, data):
    style = "|" if "\n" in data else None
    return dumper.represent_scalar("tag:yaml.org,2002:str", data, style=style)


BlockYamlDumper.add_representer(str, represent_str)


def dump_yaml(data):
    return yaml.dump(data, Dumper=BlockYamlDumper, sort_keys=False)


def replace_expected(text, old, new, expected_count, label):
    count = text.count(old)
    if count != expected_count:
        raise ValueError(
            f"Expected {expected_count} occurrences of {label}, found {count}"
        )
    return text.replace(old, new)


def version(directory):
    with open(f"{directory}/Cargo.toml", "rb") as manifest:
        return tomllib.load(manifest)["package"]["version"]


def helm(*args):
    return subprocess.check_output(["helm", *args], text=True)


def package(component, output, edge=None, tag=None, ui_version=None):
    name, directory = CHARTS[component]
    app = version(directory)
    if edge:
        chart_version = f"{app.split('-')[0]}-edge.{edge}"
        image = "edge"
    else:
        if not re.fullmatch(RELEASE, app) or tag != f"{component}-{app}":
            raise ValueError(f"{tag} does not match a stable {component} {app}")
        chart_version = image = app

    with tempfile.TemporaryDirectory() as work:
        chart = Path(work) / name
        shutil.copytree(Path("helm/charts") / name, chart)
        license_text = Path("LICENSE").read_text().split("\n=====", 1)[0].rstrip()
        (chart / "LICENSE").write_text(license_text + "\n")
        shutil.copyfile("NOTICE", chart / "NOTICE")
        values_path = chart / "values.yaml"
        source = values_path.read_text()
        settings = []
        if component == "server":
            if edge:
                ui = "edge"
                source = replace_expected(
                    source,
                    "configVersion: auto",
                    "configVersion: flat",
                    1,
                    "encryption config layout",
                )
            else:
                ui = ui_version if ui_version is not None else version("core/web_ui")
                if not re.fullmatch(RELEASE, ui) or tuple(map(int, ui.split("."))) <= (
                    0,
                    5,
                    0,
                ):
                    raise ValueError(
                        f"Web UI {ui} is not a stable Dioxus release. "
                        "Set ui_version to a published stable version after 0.5.0."
                    )
            source = replace_expected(
                source, 'tag: "edge"', f'tag: "{ui}"', 1, "UI default tag"
            )
            if not edge:
                source = replace_expected(
                    source,
                    "pullPolicy: Always",
                    "pullPolicy: IfNotPresent",
                    2,
                    "server and UI pullPolicy",
                )
                for example in (chart / "examples").glob("*.yaml"):
                    values = yaml.safe_load(example.read_text())
                    tag_override = values.get("server", {}).get("image", {}).get("tag")
                    if tag_override and str(tag_override) != app:
                        raise ValueError(
                            f"{example.name} overrides the stable server image"
                        )
            images = {
                "iggy": f"apache/iggy:{image}",
                "iggy-web-ui": f"apache/iggy-web-ui:{ui}",
            }
        else:
            settings = [
                "--set",
                "iggy.address=iggy:8090,iggy.existingSecret.name=iggy-root-credentials",
            ]
            if edge:
                source = replace_expected(
                    source,
                    "pullPolicy: IfNotPresent",
                    "pullPolicy: Always",
                    1,
                    "gateway pullPolicy",
                )
            images = {name: f"apache/{name}:{image}"}
        values_path.write_text(source)
        chart_yaml = chart / "Chart.yaml"
        raw_chart = chart_yaml.read_text()
        metadata = yaml.safe_load(raw_chart)
        metadata["version"] = chart_version
        metadata["appVersion"] = image
        metadata.setdefault("home", "https://iggy.apache.org/")
        annotations = metadata.setdefault("annotations", {})
        annotations["artifacthub.io/license"] = "Apache-2.0"
        annotations["artifacthub.io/images"] = yaml.safe_dump(
            [{"name": key, "image": value} for key, value in images.items()],
            sort_keys=False,
        )
        if edge:
            annotations["artifacthub.io/prerelease"] = "true"
        else:
            annotations.pop("artifacthub.io/prerelease", None)
        chart_yaml.write_text(
            raw_chart.split("apiVersion:", 1)[0] + dump_yaml(metadata)
        )
        subprocess.run(
            [
                "helm-docs",
                "--chart-search-root",
                chart,
                "--template-files",
                "README.md.gotmpl",
            ],
            check=True,
        )
        helm("lint", "--strict", chart, *settings)
        timestamp = int(os.environ.get("SOURCE_DATE_EPOCH", 0))
        for path in chart.rglob("*"):
            os.utime(path, (timestamp, timestamp))
        helm("package", chart, "--destination", output)

    archive = output / f"{name}-{chart_version}.tgz"
    manifests = yaml.safe_load_all(helm("template", name, archive, *settings))
    containers = [
        container
        for manifest in manifests
        if manifest and manifest["kind"] in {"Deployment", "StatefulSet"}
        for container in manifest["spec"]["template"]["spec"]["containers"]
    ]
    if sorted(c["image"] for c in containers) != sorted(images.values()):
        raise ValueError(f"{archive} does not deploy the expected images")
    expected_pull_policy = "Always" if edge else "IfNotPresent"
    if any(c["imagePullPolicy"] != expected_pull_policy for c in containers):
        raise ValueError(f"{archive} must use imagePullPolicy {expected_pull_policy}")
    checksum = hashlib.sha512(archive.read_bytes()).hexdigest()
    archive.with_suffix(".tgz.sha512").write_text(f"{checksum}  {archive.name}\n")
    print(f"Packaged {archive}")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("output", type=Path)
    channel = parser.add_mutually_exclusive_group(required=True)
    channel.add_argument("--tag")
    channel.add_argument("--edge")
    parser.add_argument(
        "--ui-version",
        help="Optional stable apache/iggy-web-ui X.Y.Z tag for server releases",
    )
    args = parser.parse_args()
    args.output.mkdir(parents=True, exist_ok=True)
    if any(args.output.iterdir()):
        parser.error("Use an empty package directory")
    if args.tag is not None:
        if not re.fullmatch(r"[0-9]+", os.environ.get("SOURCE_DATE_EPOCH", "")):
            parser.error("Set SOURCE_DATE_EPOCH to the release commit time in seconds")
        component = args.tag.rsplit("-", 1)[0]
        if component not in CHARTS:
            parser.error("Expected server-X.Y.Z or kafka-gateway-X.Y.Z")
        if args.ui_version is not None and component != "server":
            parser.error("--ui-version only applies to server releases")
        package(component, args.output, tag=args.tag, ui_version=args.ui_version)
    else:
        if args.ui_version is not None:
            parser.error("--ui-version cannot be combined with --edge")
        if not re.fullmatch(r"[1-9][0-9]*\.[1-9][0-9]*", args.edge):
            parser.error("Expected an edge run number and attempt")
        for component in CHARTS:
            package(component, args.output, edge=args.edge)
        helm("repo", "index", args.output)


if __name__ == "__main__":
    main()
