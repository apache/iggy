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
import tarfile
import tempfile
from contextlib import contextmanager
from datetime import datetime
from pathlib import Path
from uuid import UUID

import yaml


RELEASE = r"(?:0|[1-9][0-9]*)\.(?:0|[1-9][0-9]*)\.(?:0|[1-9][0-9]*)"
ARCHIVE = "https://archive.apache.org/dist/iggy/helm-chart"
IMAGES = {
    "iggy": "apache/iggy",
    "iggy-kafka-gateway": "apache/iggy-kafka-gateway",
    "iggy-connectors": "apache/iggy-connect",
}
SUFFIXES = ("", ".asc", ".sha512")


def verify(archive, keyring, *, published):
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
    if published:
        subprocess.run(["gpgv", "--keyring", keyring, signature, archive], check=True)
    else:
        status = subprocess.check_output(
            [
                "gpg",
                "--no-options",
                "--homedir",
                keyring.parent,
                "--batch",
                "--no-default-keyring",
                "--keyring",
                keyring,
                "--status-fd=1",
                "--verify",
                signature,
                archive,
            ]
        )
        codes = {
            line.split()[1]
            for line in status.splitlines()
            if line.startswith(b"[GNUPG:] ")
        }
        if b"GOODSIG" not in codes or codes & {b"REVKEYSIG", b"EXPKEYSIG", b"EXPSIG"}:
            raise ValueError(
                f"{archive.name} requires a valid signature from a current key"
            )
    data = archive.read_bytes()
    if checksum.read_text().split() != [hashlib.sha512(data).hexdigest(), archive.name]:
        raise ValueError(f"Incorrect SHA-512 checksum for {archive.name}")
    if not published:
        verify_release(archive)
    return hashlib.sha256(data).hexdigest()


def verify_release(archive):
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
            or tuple(map(int, ui["tag"].split("."))) <= (0, 5, 0)
            or ui.get("pullPolicy") != "IfNotPresent"
        ):
            raise ValueError(
                "The Web UI needs a stable Dioxus image after 0.5.0 with IfNotPresent pullPolicy"
            )


def charts_by_filename(document):
    charts = {}
    for name, items in (document["entries"] or {}).items():
        for item in items:
            version = item["version"]
            filename = f"{name}-{version}.tgz"
            if (
                name not in IMAGES
                or item["name"] != name
                or not re.fullmatch(RELEASE, version)
                or item["appVersion"] != version
                or not re.fullmatch(r"[0-9a-f]{64}", item["digest"])
                or item["urls"] not in ([filename], [f"{ARCHIVE}/{filename}"])
                or filename in charts
            ):
                raise ValueError(f"Invalid or duplicate index entry for {filename}")
            datetime.fromisoformat(item["created"])
            charts[filename] = item
    return charts


def read_index(repo, index):
    charts = (
        charts_by_filename(yaml.safe_load(index.read_text())) if index.exists() else {}
    )
    files = {
        path.name
        for path in repo.iterdir()
        if path.name.endswith((".tgz", ".asc", ".sha512"))
    }
    for filename, item in charts.items():
        if item["urls"] != [filename] and filename not in files:
            continue
        for suffix in SUFFIXES:
            files.discard(filename + suffix)
    if files:
        raise ValueError(
            f"Unindexed release files in the Helm directory: {sorted(files)}"
        )
    return charts


def build_index(repo, stage, keyring, previous, archives, retire):
    digests = {}
    for filename, item in previous.items():
        archive = repo / filename
        if item["urls"] != [filename] and not archive.exists():
            continue
        digest = verify(archive, keyring, published=True)
        if digest != item["digest"]:
            raise ValueError(f"Incorrect index digest for {filename}")
        shutil.copyfile(archive, stage / filename)
        digests[filename] = digest

    additions = []
    inputs = set()
    for archive in archives:
        filename = archive.name
        if filename in inputs or filename in retire:
            raise ValueError(f"Conflicting inputs for {filename}")
        inputs.add(filename)
        if filename in previous:
            if previous[filename]["urls"] != [filename]:
                raise ValueError(f"Cannot republish retired chart {filename}")
            for suffix in SUFFIXES:
                source = Path(f"{archive}{suffix}")
                if (repo / source.name).read_bytes() != source.read_bytes():
                    raise ValueError(f"Cannot replace {source.name}")
            continue
        for suffix in SUFFIXES:
            source = Path(f"{archive}{suffix}")
            target = stage / source.name
            if target.exists() or (repo / source.name).exists():
                raise ValueError(f"Cannot replace {source.name}")
            shutil.copyfile(source, target)
            additions.append(target)
        digests[filename] = verify(stage / filename, keyring, published=False)

    subprocess.run(["helm", "repo", "index", stage], check=True)
    generated = stage / "index.yaml"
    document = yaml.safe_load(generated.read_text())
    indexed = charts_by_filename(document)
    if {name: item["digest"] for name, item in indexed.items()} != digests:
        raise ValueError("The rebuilt index does not match the verified chart archives")

    for filename, item in previous.items():
        if filename not in indexed:
            document["entries"].setdefault(item["name"], []).append(item)
            continue
        rebuilt = indexed[filename]
        rebuilt["created"] = item["created"]
        rebuilt["urls"] = item["urls"]
        if rebuilt != item:
            raise ValueError(
                f"Index metadata differs from the signed archive for {filename}"
            )

    for filename in retire:
        if filename not in indexed or indexed[filename]["urls"] != [filename]:
            raise ValueError(f"Expected an active chart to retire: {filename}")
        indexed[filename]["urls"] = [f"{ARCHIVE}/{filename}"]
    for items in document["entries"].values():
        items.sort(
            key=lambda item: tuple(map(int, item["version"].split("."))), reverse=True
        )
    generated.write_text(yaml.safe_dump(document, sort_keys=False))
    return additions


@contextmanager
def staging_directory(repo, work, verify_only):
    pending = repo / ".staging-helm"
    if pending.exists():
        raise ValueError(
            f"Check the unfinished Helm staging directory {pending} before retrying"
        )
    stage = work / "charts" if verify_only else pending
    stage.mkdir(mode=0o700)
    try:
        yield stage
    finally:
        shutil.rmtree(stage)


def sync_directory(path):
    descriptor = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


def install(repo, additions, generated):
    for path in additions + ([generated] if generated else []):
        with path.open("rb") as file:
            os.fsync(file.fileno())
    installed = []
    try:
        for path in additions:
            target = repo / path.name
            target.hardlink_to(path)
            installed.append(target)
        sync_directory(repo)
        if generated:
            generated.replace(repo / "index.yaml")
    except (OSError, KeyboardInterrupt):
        if not generated or generated.exists():
            for path in installed:
                path.unlink()
        raise
    if generated:
        sync_directory(repo)


def main():
    parser = argparse.ArgumentParser(
        description="Stage signed chart releases in a local copy of the ASF Helm repository"
    )
    parser.add_argument("repository", type=Path)
    parser.add_argument("archives", type=Path, nargs="*")
    parser.add_argument(
        "--retire",
        action="append",
        default=[],
        metavar="FILENAME",
        help="Point a verified local .tgz at the ASF archive without removing files",
    )
    parser.add_argument(
        "--keys", required=True, type=Path, help="Verified Apache Iggy KEYS file"
    )
    parser.add_argument("--repository-id", type=UUID, help="Artifact Hub repository ID")
    parser.add_argument(
        "--verify-only",
        action="store_true",
        help="Check an existing repository without modifying it",
    )
    args = parser.parse_intermixed_args()
    if args.verify_only and (args.archives or args.retire or args.repository_id):
        parser.error("--verify-only cannot be combined with repository changes")
    if not (args.verify_only or args.archives or args.retire or args.repository_id):
        parser.error(
            "Provide signed archives, --retire, --repository-id or --verify-only"
        )
    repo = args.repository.resolve()
    if not repo.is_dir():
        parser.error(f"Expected an existing Helm directory: {repo}")
    index = repo / "index.yaml"
    if not args.archives and not index.is_file():
        parser.error(f"Missing Helm index: {index}")
    metadata = repo / "artifacthub-repo.yml"
    with (
        tempfile.TemporaryDirectory() as work,
        staging_directory(repo, Path(work), args.verify_only) as stage,
    ):
        if metadata.exists():
            current_id = UUID(yaml.safe_load(metadata.read_text())["repositoryID"])
            if args.repository_id and current_id != args.repository_id:
                parser.error("The repository already has a different Artifact Hub ID")
        keyring = Path(work) / "iggy.gpg"
        subprocess.run(
            [
                "gpg",
                "--no-options",
                "--homedir",
                work,
                "--batch",
                "--dearmor",
                "--output",
                keyring,
                args.keys,
            ],
            check=True,
        )
        previous = read_index(repo, index)
        additions = build_index(
            repo, stage, keyring, previous, args.archives, args.retire
        )
        if args.verify_only:
            print(f"Verified {index}")
            return
        generated = stage / "index.yaml" if additions or args.retire else None
        if args.repository_id and not metadata.exists():
            target = stage / metadata.name
            target.write_text(f"repositoryID: {args.repository_id}\n")
            additions.append(target)
        if additions or generated:
            install(repo, additions, generated)
    print(f"Staged {index} for review. No files were published.")


if __name__ == "__main__":
    try:
        main()
    except (ValueError, OSError, subprocess.CalledProcessError) as error:
        raise SystemExit(str(error)) from error
