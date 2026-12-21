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

"""Check which packages apt-install.sh skips and the arguments it passes to apt-get."""

import os
from pathlib import Path
import subprocess
import tempfile
import unittest


REPO_ROOT = Path(__file__).resolve().parents[2]
APT_INSTALL = REPO_ROOT / "scripts/ci/apt-install.sh"

# Answers like dpkg-query from the "name arch status" lines in STUB_PACKAGES.
DPKG_QUERY = r"""#!/usr/bin/env bash
format=""
name=""
for arg in "$@"; do
  case "$arg" in
    -W) ;;
    -f=*) format="${arg#-f=}" ;;
    *) name="$arg" ;;
  esac
done
arch=""
if [[ "$name" == *:* ]]; then
  arch="${name#*:}"
  name="${name%%:*}"
fi
found=1
while read -r pkg pkg_arch status; do
  [ -n "$pkg" ] || continue
  [ "$pkg" = "$name" ] || continue
  if [ -n "$arch" ] && [ "$pkg_arch" != "$arch" ]; then
    continue
  fi
  found=0
  if [[ "$format" == *Architecture* ]]; then
    echo "$pkg_arch $status"
  else
    echo "$status"
  fi
done < "$STUB_PACKAGES"
exit "$found"
"""

DPKG = """#!/usr/bin/env bash
echo amd64
"""

# Records every privileged command and lets it succeed.
SUDO = """#!/usr/bin/env bash
if [ "${1:-}" = "-n" ]; then
  exit 0
fi
echo "$*" >> "$STUB_SUDO_LOG"
"""


class AptInstallTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        root = Path(self.tmp.name)
        self.bin = root / "bin"
        self.bin.mkdir()
        for name, body in (("dpkg-query", DPKG_QUERY), ("dpkg", DPKG), ("sudo", SUDO)):
            path = self.bin / name
            path.write_text(body)
            path.chmod(0o755)
        self.packages = root / "packages"
        self.log = root / "sudo.log"

    def tearDown(self):
        self.tmp.cleanup()

    def run_script(self, installed, *args):
        self.packages.write_text("".join(f"{line}\n" for line in installed))
        env = dict(
            os.environ,
            PATH=f"{self.bin}:{os.environ['PATH']}",
            STUB_PACKAGES=str(self.packages),
            STUB_SUDO_LOG=str(self.log),
        )
        result = subprocess.run(
            ["bash", str(APT_INSTALL), *args],
            env=env,
            capture_output=True,
            text=True,
            check=False,
        )
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        return result

    def install_args(self):
        lines = self.log.read_text().splitlines()
        installs = [line for line in lines if " --no-download install -y " in line]
        self.assertEqual(len(installs), 1, lines)
        return installs[0].split(" --no-download install -y ", 1)[1].split(" ")

    def test_keeps_option_values_next_to_their_options(self):
        self.run_script(
            ["libbar amd64 installed"],
            "-o", "Acquire::Retries=1", "--no-install-recommends", "libfoo", "libbar",
        )
        self.assertEqual(
            self.install_args(),
            ["-o", "Acquire::Retries=1", "--no-install-recommends", "libfoo"],
        )

    def test_foreign_architecture_does_not_count_for_an_unqualified_package(self):
        self.run_script(["libudev-dev i386 installed"], "libudev-dev")
        self.assertEqual(self.install_args(), ["libudev-dev"])

    def test_explicit_architecture_is_checked_as_given(self):
        result = self.run_script(["libudev-dev i386 installed"], "libudev-dev:i386")
        self.assertIn("All requested packages are already installed", result.stdout)
        self.assertFalse(self.log.exists())

    def test_native_and_all_packages_are_skipped(self):
        result = self.run_script(
            ["libhwloc-dev amd64 installed", "tzdata all installed"],
            "libhwloc-dev", "tzdata",
        )
        self.assertIn("All requested packages are already installed", result.stdout)
        self.assertFalse(self.log.exists())


if __name__ == "__main__":
    unittest.main()
