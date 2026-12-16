# Release Apache Iggy Helm charts

After the first approved chart release, the Apache Iggy Helm repository serves one stable index at `https://downloads.apache.org/iggy/helm-chart/index.yaml`. [Artifact Hub](https://artifacthub.io/docs/topics/repositories/helm-charts/) reads that index. It does not need a token, a GitHub publisher identity or a copy of the chart source.

| Chart | Source repository | Release tag | Default image |
| --- | --- | --- | --- |
| `iggy` | `apache/iggy` | `server-X.Y.Z` | `apache/iggy` |
| `iggy-kafka-gateway` | `apache/iggy` | `kafka-gateway-X.Y.Z` | `apache/iggy-kafka-gateway` |
| `iggy-connectors` | `apache/iggy-connectors` | `connectors-X.Y.Z` | `apache/iggy-connect` |

## Set up the publisher

Use individual accounts in the [Artifact Hub control panel](https://artifacthub.io/control-panel). Select the existing `apache-iggy` organization. Its display name is `Apache Iggy` and its home page is `https://iggy.apache.org/`.

Keep at least two PMC members as administrators. Invite people by their Artifact Hub aliases under Members. Members have full access by default. Before adding people who need fewer rights, configure [authorization](https://artifacthub.io/docs/topics/authorization/) with the `rbac.v1` policy. List the administrators under `roles.owner.users`.

After the [first approved release](#prepare-and-publish-a-release), make sure that the repository serves `index.yaml` and every archive it names. Select the organization and add one repository for all three charts.

| Field | Value |
| --- | --- |
| Kind | Helm charts |
| Name | `apache-iggy` |
| Display name | Apache Iggy |
| URL | `https://downloads.apache.org/iggy/helm-chart` |
| Disable repository | Off |
| Disable security scanning | Off |

The name is permanent. If someone already registered this URL, use the [ownership claim](https://artifacthub.io/docs/topics/repositories/#ownership-claim) process. If you registered it under your own account, transfer it to the organization.

Copy the repository ID from the control panel. Publish `artifacthub-repo.yml` beside `index.yaml` with the ID in the `repositoryID` field. Artifact Hub checks it when the index changes. A timestamp change alone does not count. After verification, [request official status](https://artifacthub.io/docs/topics/repositories/#official-status) for eligible packages individually. Leave `iggy-kafka-gateway` out of the request because the name includes Kafka.

## Enable automatic development builds

Ask [ASF Infra](https://infra.apache.org/infra-contact.html) to enable [Nightlies uploads from GitHub Actions](https://nightlies.apache.org/ghactions-publish-rsync.html) for both source repositories. Use the existing ASF secrets `NIGHTLIES_RSYNC_HOST`, `NIGHTLIES_RSYNC_PORT`, `NIGHTLIES_RSYNC_USER`, `NIGHTLIES_RSYNC_KEY` and `NIGHTLIES_RSYNC_PATH`. Do not put keys in a ticket.

For `apache/iggy`, obtain the SSH `known_hosts` entry for the configured host and port directly from ASF Infra over an authenticated channel. Store it as `NIGHTLIES_RSYNC_KNOWN_HOSTS`. Confirm any replacement with Infra before updating the secret.

Each push to `master` builds packages with versions of the form `X.Y.Z-edge.RUN.ATTEMPT`. They use rolling `edge` images. The Helm charts workflow keeps the packages for 14 days. If any setting is missing, the workflow reports a warning and skips the upload. If the upload fails, the workflow fails.

Only the current branch head can replace its development index. Reserve these directories for the workflows. Each upload removes the previous files from its own directory.

| GitHub repository | Developer Helm repository |
| --- | --- |
| `apache/iggy` | `https://nightlies.apache.org/iggy/helm-chart/iggy/` |
| `apache/iggy-connectors` | `https://nightlies.apache.org/iggy/helm-chart/iggy-connectors/` |

Keep [Nightlies](https://infra.apache.org/nightlies.html) for developer testing. Use `--devel` with that index. Never register it on Artifact Hub.

## Prepare and publish a release

1. Set the stable version of the component in its Cargo manifest and the chart's `appVersion`. Regenerate the server or Kafka gateway README with `helm-docs` when its version changes. Make sure that the corresponding images will be available.
2. Run **Helm charts** on the candidate revision. Enter the intended final component tag. The server chart enables the separate Web UI by default, and Web UI 0.5.0 still serves Svelte. Release a later Dioxus Web UI in the same vote: set its stable version in `core/web_ui/Cargo.toml`. Its image appears only at **Publish**, so the workflow skips that check. To reuse an existing Dioxus image, set `ui_version` and record it with the candidate. The workflow then checks that the image exists.
3. Download the candidate archive and its SHA-512 checksum. Compare the package with an independent build from the same source. Use Helm 4.1.3, PyYAML 6.0.3 and the commit time in seconds as `SOURCE_DATE_EPOCH`. The server and gateway also use helm-docs 1.14.2.
4. Sign each archive with a detached ASCII-armored OpenPGP signature. Include each signed chart and its [matching source release](https://www.apache.org/legal/release-policy.html#compiled-packages) in the [release vote](https://iggy.apache.org/community/how-to-release/). Vote on gateway source at the gateway version and on Apache Iggy Connectors source at the runtime version. A tag alone does not authorize distribution.
5. After approval, use the same revision and `ui_version` in **Publish**. If the vote included the Web UI, add `web-ui` to the Docker images. Make sure that each release tag points to the approved revision. Keep the exact signed files from the vote for distribution.
6. [Stage the approved files](#stage-the-approved-files). Publish the reviewed directory through the [ASF release process](https://infra.apache.org/release-publishing.html).
7. Refresh the index in a clean Helm client and pull each chart by name and version. Make sure that the newest stable version resolves without a version flag.
8. Once a chart is available from Apache Downloads, remove its temporary checkout instructions from the project README and Helm guide.

### Stage the approved files

`scripts/prepare-release.sh` builds the server source archive at the server version. If the gateway version differs, hold the gateway chart until the matching gateway source has passed a vote.

The Publish workflow also builds unsigned charts for stable tags. Compare their checksums with the vote artifacts. A direct server tag push cannot supply a Web UI override. If the Web UI manifest contains a prerelease, the workflow gives a warning. Run **Helm charts** on that tag with the approved `ui_version`.

Run the staging tool from `apache/iggy`. For the first release, use an empty `helm-chart` directory under the local ASF release directory for Iggy. For later releases, start with a current copy of the full Helm directory. Keep the new archives outside that directory until the tool accepts them.

Give the tool the destination directory, one or more approved archives and the [verified project KEYS file](https://downloads.apache.org/iggy/KEYS). For each `.tgz`, keep its `.tgz.asc` and `.tgz.sha512` beside it. The tool needs Python 3.11 or newer, PyYAML, Helm, GnuPG and gpgv.

```text
python3 scripts/prepare-helm-release.py DIRECTORY ARCHIVE [ARCHIVE ...] --keys KEYS [--repository-id UUID]
```

The directory must already exist. The tool checks published signatures and checksums, rebuilds entries from the signed archives and preserves their creation times. It applies current image and signing key rules to new releases only. Pass `--repository-id` without archives to add the verification file to an existing repository. The index stays unchanged until you add or retire a chart.

Coordinate updates with the other release managers. Add `.staging-helm` to the directory's `svn:ignore` property. If a run leaves that directory behind, compare the local files with the index and your working copy before removing it. Move any unindexed additions out of the repository and retry with the approved originals.

After updating the working copy and before publishing, run the tool with `--verify-only` and `--keys KEYS` without archives. This checks the directory without changing it.

Keep personal signing keys out of GitHub Actions. [Apache Trusted Releases](https://releases.apache.org/docs/github-actions-uploads) is a separate option for automated signing. These workflows leave signing and promotion to the release manager.

### Retire a chart version

Confirm that the archive, signature and checksum are available under `https://archive.apache.org/dist/iggy/helm-chart/` and match the local files. Keep all three files in the release directory while staging. Pass `--retire FILENAME` for each indexed `.tgz` to retire, with or without new archives. The staging tool verifies the local files and changes the entry's URL while preserving its digest. It does not contact the archive or delete any files.

Review the updated index and remove the retired files from the active release directory when publishing the change. Verify that Helm can still pull the retired version by number and selects the current release by default.
