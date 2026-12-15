# Release Apache Iggy Helm charts

The [Apache Iggy Helm repository](https://downloads.apache.org/iggy/helm-chart/) serves one stable index. [Artifact Hub](https://artifacthub.io/docs/topics/repositories/helm-charts/) reads that index. It does not need a token, a GitHub publisher identity or a copy of the chart source.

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

Copy the repository ID from the control panel. Publish `artifacthub-repo.yml` beside `index.yaml` with the ID in the `repositoryID` field. Artifact Hub checks it when the index changes. A timestamp change alone does not count. After verification, [request official status](https://artifacthub.io/docs/topics/repositories/#official-status) for the charts that Iggy maintains.

## Enable automatic development builds

Ask [ASF Infra](https://infra.apache.org/infra-contact.html) to enable [Nightlies uploads from GitHub Actions](https://nightlies.apache.org/ghactions-publish-rsync.html) for both source repositories. Use the existing ASF secrets `NIGHTLIES_RSYNC_HOST`, `NIGHTLIES_RSYNC_PORT`, `NIGHTLIES_RSYNC_USER`, `NIGHTLIES_RSYNC_KEY` and `NIGHTLIES_RSYNC_PATH`. Do not put keys in a ticket.

Each push to `master` builds packages with versions of the form `X.Y.Z-edge.RUN.ATTEMPT`. They use rolling `edge` images. The Helm charts workflow keeps the packages for 14 days. If any setting is missing, the workflow reports a warning and skips the upload. If the upload fails, the workflow fails.

Only the current branch head can replace its development index. Reserve these directories for the workflows. Each upload removes the previous files from its own directory.

| GitHub repository | Developer Helm repository |
| --- | --- |
| `apache/iggy` | `https://nightlies.apache.org/iggy/helm-chart/iggy/` |
| `apache/iggy-connectors` | `https://nightlies.apache.org/iggy/helm-chart/iggy-connectors/` |

Keep [Nightlies](https://infra.apache.org/nightlies.html) for developer testing. Use `--devel` with that index. Never register it on Artifact Hub.

## Prepare and publish a release

1. Set the stable version of the component in its Cargo manifest. Make sure that the corresponding images will be available.
2. Run **Helm charts** on the candidate revision. Enter the intended final component tag. If the server needs an earlier stable Web UI, enter its version in `ui_version`. Record this choice with the candidate.
3. Download the candidate archive and its SHA-512 checksum. Compare the package with an independent build from the same source. Use Helm 4.1.3, PyYAML 6.0.3 and the commit time in seconds as `SOURCE_DATE_EPOCH`. The server and gateway also use helm-docs 1.14.2.
4. Sign each archive with a detached ASCII-armored OpenPGP signature. Include the signed chart packages and their source in the [Iggy release vote](https://iggy.apache.org/community/how-to-release/). A tag alone does not authorize distribution.
5. After approval, use the same revision and `ui_version` in **Publish**. Make sure that each release tag points to the approved revision. Keep the exact signed files from the vote for distribution.
6. [Stage the approved files](#stage-the-approved-files). Publish the reviewed directory through the [ASF release process](https://infra.apache.org/release-publishing.html).
7. Refresh the index in a clean Helm client and pull each chart by name and version. Make sure that the newest stable version resolves without a version flag.

### Stage the approved files

The Publish workflow also builds unsigned charts for stable tags. Compare their checksums with the vote artifacts. A direct server tag push cannot supply a Web UI override. If the Web UI manifest contains a prerelease, the workflow gives a warning. Run **Helm charts** on that tag with the approved `ui_version`.

Run the staging tool from `apache/iggy`. For the first release, use an empty `helm-chart` directory under the local ASF release directory for Iggy. For later releases, start with a current copy of the full Helm directory. Keep the new archives outside that directory until the tool accepts them.

Give the tool the destination directory, one or more approved archives and the [verified project KEYS file](https://downloads.apache.org/iggy/KEYS). For each `.tgz`, keep its `.tgz.asc` and `.tgz.sha512` beside it. The tool needs Python 3.11 or newer, PyYAML, Helm, GnuPG and gpgv.

```text
python3 scripts/prepare-helm-release.py DIRECTORY ARCHIVE [ARCHIVE ...] --keys KEYS [--repository-id UUID]
```

The optional ID writes the verification file. The tool checks signatures, checksums, image tags and version conflicts before it merges the local index. It does not upload files or authorize a release. Coordinate updates to this shared index with the other release managers.

Keep personal signing keys out of GitHub Actions. [Apache Trusted Releases](https://releases.apache.org/docs/trusted-publishing) is a separate option for automated signing. These workflows leave signing and promotion to the release manager.
