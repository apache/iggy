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

"""Check the server and gateway as seen by a clean client of an indexed Helm repo."""

import os
import subprocess
import sys
import tempfile
import unittest
from functools import partial
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from threading import Thread

import yaml


def helm(*args):
    return subprocess.check_output(["helm", *args])


def pull_packages(charts, work):
    repo = work / "repo"
    repo.mkdir()
    for chart in charts:
        helm("package", chart, "--destination", repo)
    helm("repo", "index", repo)

    for name in ("CACHE", "CONFIG", "DATA"):
        os.environ[f"HELM_{name}_HOME"] = str(work / name)
    os.environ.pop("HELM_REPOSITORY_CONFIG", None)
    os.environ.pop("HELM_REPOSITORY_CACHE", None)
    handler = partial(SimpleHTTPRequestHandler, directory=repo)
    with ThreadingHTTPServer(("127.0.0.1", 0), handler) as server:
        thread = Thread(target=server.serve_forever)
        thread.start()
        try:
            helm("repo", "add", "local", f"http://127.0.0.1:{server.server_port}")
            for chart in charts:
                metadata = yaml.safe_load((chart / "Chart.yaml").read_text())
                helm(
                    "pull",
                    f"local/{metadata['name']}",
                    "--version",
                    metadata["version"],
                    "--untar",
                    "--untardir",
                    work,
                )
        finally:
            server.shutdown()
            thread.join()


class ChartPackages(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.server, cls.gateway = map(Path, sys.argv[1:])
        directory = tempfile.TemporaryDirectory()
        cls.addClassCleanup(directory.cleanup)
        cls.work = Path(directory.name)
        cls.pulled = cls.work / "iggy"
        pull_packages((cls.server, cls.gateway), cls.work)

    def compare_render(self, source, pulled, release, *args, example=None):
        def render(chart):
            values = ["-f", chart / "examples" / example] if example else []
            return helm("template", release, chart, "-n", "antithesis", *values, *args)

        result = render(pulled)
        self.assertEqual(
            result, render(source), f"Packaged render differs for {release} {args}"
        )
        return [doc for doc in yaml.safe_load_all(result) if doc]

    def test_stateful_set(self):
        source, pulled, work = self.server, self.pulled, self.work
        options = ["--kube-version", "1.32.0", "--set", "server.image.tag=local"]
        example = "cluster-statefulset.yaml"
        probes = {
            "startupProbe": "/ping",
            "livenessProbe": "/ping",
            "readinessProbe": "/ready",
        }

        def render(*args):
            docs = self.compare_render(
                source, pulled, "iggy", *options, *args, example=example
            )
            (workload,) = (doc for doc in docs if doc["kind"] == "StatefulSet")
            annotations = workload["metadata"]["annotations"]
            self.assertEqual(
                annotations["iggy.apache.org/desired-replicas"],
                str(workload["spec"]["replicas"]),
            )
            resources = {
                (doc["kind"], doc["metadata"]["name"]): doc["spec"]
                for doc in docs
                if "spec" in doc
            }
            self.assertEqual(len(resources), 4, resources.keys())
            return resources

        initial = render()
        running = initial["StatefulSet", "iggy"]
        self.assertEqual(running["replicas"], 3)
        self.assertEqual(running["podManagementPolicy"], "Parallel")
        self.assertEqual(running["serviceName"], "iggy-headless")
        self.assertEqual(running["updateStrategy"], {"type": "OnDelete"})
        self.assertEqual(
            running["persistentVolumeClaimRetentionPolicy"],
            {"whenDeleted": "Retain", "whenScaled": "Retain"},
        )
        custom = render(
            "--set",
            "server.statefulSet.terminationGracePeriodSeconds=120,server.statefulSet.startupProbeFailureThreshold=90",
            "--set-string",
            "server.env[0].name=IGGY_HTTP_TLS_ENABLED,server.env[0].value=true",
        )
        pod = custom["StatefulSet", "iggy"]["template"]["spec"]
        self.assertEqual(pod["terminationGracePeriodSeconds"], 120)
        self.assertEqual(pod["containers"][0]["startupProbe"]["failureThreshold"], 90)
        for probe, path in probes.items():
            self.assertEqual(
                pod["containers"][0][probe]["httpGet"],
                {"path": path, "port": "http", "scheme": "HTTPS"},
            )
        stopped = render("--set", "server.statefulSet.stopped=true")
        self.assertEqual(stopped["StatefulSet", "iggy"], dict(running, replicas=0))

        helm(
            "package",
            source,
            "--destination",
            work,
            "--version",
            "0.0.0-test",
            "--app-version",
            "test",
        )
        upgrade = helm(
            "template",
            "iggy",
            work / "iggy-0.0.0-test.tgz",
            "-n",
            "antithesis",
            "--is-upgrade",
            "-f",
            pulled / "examples" / example,
            *options,
            "--set",
            "additionalLabels.team=ops",
        )
        updated = next(
            doc["spec"]
            for doc in yaml.safe_load_all(upgrade)
            if doc and doc["kind"] == "StatefulSet"
        )
        for key in (
            "selector",
            "serviceName",
            "podManagementPolicy",
            "volumeClaimTemplates",
        ):
            self.assertEqual(updated[key], running[key], key)

        for count in (1, 2, 3, 32):
            config = f"server.statefulSet.voters={count},server.statefulSet.clusterDomain=lab.local"
            docs = render(
                "--set",
                config,
                "--set",
                "server.ports.tcpReplica=9191,server.ports.quic=8181,server.persistence.subPath=data",
            )
            spec = docs["StatefulSet", "iggy"]
            self.assertEqual(spec["replicas"], count)
            selector = spec["selector"]["matchLabels"]
            budget = docs["PodDisruptionBudget", "iggy"]
            self.assertEqual(budget["minAvailable"], count - 1 if count >= 3 else count)
            self.assertEqual(budget["selector"]["matchLabels"], selector)
            for service, ports in (
                ("iggy", {"tcp", "quic", "websocket", "http"}),
                ("iggy-headless", {"tcp-replica"}),
            ):
                svc = docs["Service", service]
                self.assertEqual(svc["selector"], selector)
                self.assertEqual({port["name"] for port in svc["ports"]}, ports)
            client = docs["Service", "iggy"]
            self.assertEqual(client["type"], "ClusterIP")
            self.assertFalse(client.get("publishNotReadyAddresses"))
            headless = docs["Service", "iggy-headless"]
            self.assertEqual(headless["clusterIP"], "None")
            self.assertIs(headless.get("publishNotReadyAddresses"), True)
            self.assertEqual(headless["ports"][0]["port"], 9191)
            (claim,) = spec["volumeClaimTemplates"]
            self.assertEqual(claim["metadata"], {"name": "iggy-server-data"})
            self.assertEqual(claim["spec"]["resources"]["requests"]["storage"], "8Gi")
            pod = spec["template"]["spec"]
            self.assertEqual(pod["terminationGracePeriodSeconds"], 60)
            self.assertFalse(pod.get("volumes"))
            (container,) = pod["containers"]
            self.assertEqual(container["args"], ["--replica-id", "$(POD_INDEX)"])
            (mount,) = container["volumeMounts"]
            self.assertEqual(
                mount,
                {
                    "name": "iggy-server-data",
                    "mountPath": "/app/local_data",
                    "subPath": "data/root",
                },
            )
            for probe, path in probes.items():
                self.assertEqual(
                    container[probe]["httpGet"], {"path": path, "port": "http"}
                )
                self.assertEqual(container[probe].get("timeoutSeconds"), 5, probe)
            self.assertEqual(container["startupProbe"]["failureThreshold"], 30)
            self.assertEqual(container["startupProbe"]["periodSeconds"], 10)
            env = {entry["name"]: entry for entry in container["env"]}
            self.assertEqual(len(env), len(container["env"]))
            self.assertEqual(
                env["POD_INDEX"]["valueFrom"]["fieldRef"]["fieldPath"],
                "metadata.labels['apps.kubernetes.io/pod-index']",
            )
            self.assertEqual(env["IGGY_PATH"]["value"], mount["mountPath"])
            self.assertEqual(
                env["IGGY_CLUSTER_COORDINATOR_REPLICA_CONNECTIONS_PER_PEER"]["value"],
                "1",
            )
            self.assertEqual(sum(name.endswith("_REPLICA_ID") for name in env), count)
            for ordinal in range(count):
                prefix = f"IGGY_CLUSTER_NODES_{ordinal}_"
                hostname = f"iggy-{ordinal}.iggy-headless.antithesis.svc.lab.local"
                self.assertEqual(env[prefix + "HOSTNAME"]["value"], hostname)
                self.assertEqual(env[prefix + "REPLICA_ID"]["value"], str(ordinal))
                for port in container["ports"]:
                    field = port["name"].upper().replace("-", "_")
                    self.assertEqual(
                        env[prefix + "PORTS_" + field]["value"],
                        str(port["containerPort"]),
                    )

    def test_examples_and_gateway(self):
        server, pulled = self.server, self.pulled
        for example in (server / "examples").iterdir():
            self.assertEqual(
                (pulled / "examples" / example.name).read_bytes(), example.read_bytes()
            )
        for ordinal in range(3):
            self.compare_render(
                server,
                pulled,
                f"iggy-n{ordinal}",
                "--set",
                f"server.cluster.selfReplicaId={ordinal}",
                "--set",
                "server.image.tag=local",
                example="cluster-dns.yaml",
            )
        self.compare_render(
            self.gateway,
            self.work / "iggy-kafka-gateway",
            "kafka",
            "--set",
            "replicaCount=3",
            "--set",
            "iggy.address=iggy-n0.antithesis.svc.cluster.local:8090,iggy.existingSecret.name=kafka-credentials",
        )


if __name__ == "__main__":
    unittest.main(argv=[sys.argv[0]])
