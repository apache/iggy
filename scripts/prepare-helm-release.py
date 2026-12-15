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
import re
import shutil
import subprocess
import tarfile
import tempfile
from pathlib import Path
from uuid import UUID

import yaml


RELEASE = r"(?:0|[1-9][0-9]*)\.(?:0|[1-9][0-9]*)\.(?:0|[1-9][0-9]*)"
IMAGES = {
    "iggy": "apache/iggy",
    "iggy-kafka-gateway": "apache/iggy-kafka-gateway",
    "iggy-connectors": "apache/iggy-connect",
}


def verify(archive, keyring):
    signature = Path(f"{archive}.asc")
    checksum = Path(f"{archive}.sha512")
    for required in (archive, signature, checksum):
        if not required.is_file():
            raise ValueError(f"Missing release file {required}")
    armor = signature.read_bytes().strip()
    if not (
        armor.isascii()
        and armor.startswith(b"-----BEGIN PGP SIGNATURE-----")
        and armor.endswith(b"-----END PGP SIGNATURE-----")
    ):
        raise ValueError(f"Expected an ASCII-armored detached signature in {signature}")
    subprocess.run(["gpgv", "--keyring", keyring, signature, archive], check=True)
    data = archive.read_bytes()
    if checksum.read_text().split() != [hashlib.sha512(data).hexdigest(), archive.name]:
        raise ValueError(f"Incorrect SHA-512 checksum for {archive.name}")
    metadata = yaml.safe_load(
        subprocess.check_output(["helm", "show", "chart", archive])
    )
    name, version = metadata["name"], metadata["version"]
    annotations = metadata.get("annotations") or {}
    if (
        name not in IMAGES
        or not re.fullmatch(RELEASE, version)
        or metadata["appVersion"] != version
        or archive.name != f"{name}-{version}.tgz"
        or str(annotations.get("artifacthub.io/prerelease", "")).lower() == "true"
    ):
        raise ValueError(f"{archive.name} is not a versioned Iggy release chart")
    with tarfile.open(archive, "r:gz") as package:
        for filename in ("LICENSE", "NOTICE", "README.md"):
            try:
                member = package.getmember(f"{name}/{filename}")
            except KeyError as error:
                raise ValueError(f"Missing {filename} in {archive.name}") from error
            if not member.isfile() or not package.extractfile(member).read().strip():
                raise ValueError(f"Missing or empty {filename} in {archive.name}")
    values = yaml.safe_load(
        subprocess.check_output(["helm", "show", "values", archive])
    )
    image = (values["server"] if name == "iggy" else values)["image"]
    if (
        image["repository"] != IMAGES[name]
        or (image.get("tag") or version) != version
        or image.get("pullPolicy") != "IfNotPresent"
    ):
        raise ValueError(
            f"{archive.name} must use its released image with IfNotPresent pullPolicy"
        )
    if name == "iggy":
        ui = values["ui"]["image"]
        if (
            ui["repository"] != "apache/iggy-web-ui"
            or not re.fullmatch(RELEASE, ui["tag"])
            or ui.get("pullPolicy") != "IfNotPresent"
        ):
            raise ValueError(
                "The Web UI needs a stable image tag with IfNotPresent pullPolicy"
            )
    return name, version, hashlib.sha256(data).hexdigest()


def verify_index(repo, index, keyring):
    files = {path.name for path in repo.glob("*.tgz")}
    if not index.exists():
        if files:
            raise ValueError(
                "Restore index.yaml before updating a nonempty Helm repository"
            )
        return {}
    entries = yaml.safe_load(index.read_text())["entries"] or {}
    for name, items in entries.items():
        for item in items:
            version = item["version"]
            if name not in IMAGES or not re.fullmatch(RELEASE, version):
                raise ValueError(
                    f"Unexpected chart or prerelease version for {name} in the stable index"
                )
            filename = f"{name}-{version}.tgz"
            if filename not in files or item["urls"] != [filename]:
                raise ValueError(
                    f"Missing, duplicate or unexpected archive URL for {filename}"
                )
            files.remove(filename)
            if verify(repo / filename, keyring) != (name, version, item["digest"]):
                raise ValueError(f"Incorrect index entry for {filename}")
    if files:
        raise ValueError(f"Unindexed archives in the Helm directory: {sorted(files)}")
    return entries


def main():
    parser = argparse.ArgumentParser(
        description="Stage signed chart releases in a local copy of the ASF Helm repository"
    )
    parser.add_argument("repository", type=Path)
    parser.add_argument("archives", type=Path, nargs="+")
    parser.add_argument(
        "--keys", required=True, type=Path, help="Verified Apache Iggy KEYS file"
    )
    parser.add_argument("--repository-id", type=UUID, help="Artifact Hub repository ID")
    args = parser.parse_args()
    repo = args.repository.resolve()
    repo.mkdir(parents=True, exist_ok=True)
    index = repo / "index.yaml"
    metadata = repo / "artifacthub-repo.yml"
    if args.repository_id and metadata.exists():
        if yaml.safe_load(metadata.read_text())["repositoryID"] != str(
            args.repository_id
        ):
            parser.error("The repository already has a different Artifact Hub ID")
    with tempfile.TemporaryDirectory(dir=repo.parent) as work:
        keyring = Path(work) / "iggy.gpg"
        subprocess.run(
            ["gpg", "--batch", "--dearmor", "--output", keyring, args.keys], check=True
        )
        previous = verify_index(repo, index, keyring)
        stage = Path(work) / "charts"
        stage.mkdir()
        expected = {}
        for archive in args.archives:
            name, version, digest = verify(archive, keyring)
            for entry in previous.get(name, []):
                if entry["version"] == version and entry["digest"] != digest:
                    parser.error(f"{archive.name} already has a different digest")
            for suffix in ("", ".asc", ".sha512"):
                source = Path(f"{archive}{suffix}")
                target = repo / source.name
                if target.exists() and target.read_bytes() != source.read_bytes():
                    parser.error(f"Cannot replace {target.name}")
                if (stage / source.name).exists():
                    parser.error(f"Duplicate input {source.name}")
                shutil.copyfile(source, stage / source.name)
            expected[(name, version)] = digest

        merge = ["--merge", index] if index.exists() else []
        subprocess.run(["helm", "repo", "index", stage, *merge], check=True)
        generated = stage / "index.yaml"
        entries = yaml.safe_load(generated.read_text())["entries"]
        indexed = {
            (name, item["version"]): item["digest"]
            for name, items in entries.items()
            for item in items
        }
        for name, items in previous.items():
            for item in items:
                expected[(name, item["version"])] = item["digest"]
        if indexed != expected:
            parser.error(
                "The new Helm index is missing charts or has unexpected digests"
            )

        if args.repository_id and not metadata.exists():
            (stage / metadata.name).write_text(f"repositoryID: {args.repository_id}\n")
        for file in stage.iterdir():
            if file != generated and not (repo / file.name).exists():
                file.rename(repo / file.name)
        generated.replace(index)
    print(f"Staged {index} for review. No files were published.")


if __name__ == "__main__":
    main()
