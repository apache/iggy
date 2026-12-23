# Contributing to Apache Iggy

## Issue First

Every new PR that introduces new functionality must link to an approved issue.
PRs without one may be closed at maintainer's discretion.

1. Create an issue or comment under existing
2. Wait for the issue to be assigned to you
    - Maintainer may request for more details or a different approach
3. Then code

The [`needs-assignment` label](https://github.com/apache/iggy/issues?q=is%3Aissue+is%3Aopen+label%3Aneeds-assignment)
lists open issues with no assignee, no `postponed` label and no open PR in the
issue's **Development** section. `Relates to #123` alone does not create that link.
The triage bot keeps it up to date. Comment on the issue and wait for assignment before starting.

Connector issues and PRs go to [apache/iggy-connectors](https://github.com/apache/iggy-connectors).

### Good First Issues

The `good first issue` label marks issues for new contributors.

Take only one good first issue. After that, pick issues without the label, so that the
next new contributor can find one.

## High-Risk Areas

These require design discussion in the issue before coding:

- Persistence (segments, indexes, state, crash recovery)
- Protocol (binary format, wire encoding)
- Concurrency (shards, inter-shard)
- Public API (HTTP, SDKs, CLI)

## PR Requirements

### Run It Locally

**If you can't run it, you can't submit it.**

Authors of PRs must run the code locally. "Relying on CI" is not acceptable.

### AI Assistance

You are responsible for the code you submit, even if a tool wrote it.

Using an AI assistant to help you code is fine. Submitting code you don't understand is
not. Before you open a PR you must be able to explain what every part of the change does
and why, answer review questions about it yourself, and defend the design without going
back to the tool for an answer. If you can't, the PR isn't ready.

The license rules for AI output are in the
[ASF guidance on generative tooling](https://www.apache.org/legal/generative-tooling.html).
You must follow them.

If an AI assistant helped you write the change, review it with the
[`team-review`](.claude/skills/team-review/SKILL.md) skill before you open the PR.
The skill can report false findings. Fix every finding that is correct and that applies to
your change.

While you're new to the project, please keep to **one open PR at a time**. Review takes
longer than writing, so a queue of changes from one contributor holds up everyone else's.

Maintainers may close a PR at first review if it reads as a relay between the reviewer and
a model, rather than a change the author understands and takes responsibility for. That is
a judgment about the submission, not about you, and it does not bar you from contributing
again if you come back with a change you can take responsibility for.

### Agent-Driven PRs

An AI agent is a tool that writes code by itself. In an agent-driven PR, an
agent does the work from start to end, and a person only approves the result. Maintainers
can close an agent-driven PR at their own discretion, without a code review.

Maintainers can run the same agents. Your PR is useful to us because you understand the
change and can maintain it later. Maintainer review time is limited, so we spend it on people
and not on agent output.

Maintainers look for signs like these:

- The AI Usage section says that an agent did the work and that you approved it.
- The description or a reply to a review describes changes that are not in the diff.
- You cannot explain the change without the agent.

If you follow [Bugs Found by an Agent](#bugs-found-by-an-agent), a bug that an agent found
is the exception. After a maintainer agrees on the approach and assigns the issue to you, an
agent can write the test and the fix.

Your first contribution does not have to be code. A [review of another PR](#reviewing-prs),
an answer on Discord, and an issue that shows that you read the source are all contributions.

### Bugs Found by an Agent

If the bug is a vulnerability, report it in private, as [SECURITY.md](SECURITY.md) tells you.
Do not open a public issue or PR for it.

1. Search open issues. If it is already there, comment on it.
2. Otherwise open an issue that shows how to reproduce the bug.
3. Wait until a maintainer agrees on the approach and assigns the issue to you.
4. Open one PR with the test and the fix, and link the issue with "Closes #123".
5. If the fix is hard, the PR can hold only the test, marked `#[ignore]`. Put any suggested
   fix in a TODO in the test, and mention the issue with "Relates to #123".

### Green CI

Maintainers will not start reviewing a PR while its CI is failing. Get the
pipeline green first - a red build, lint, or test means the PR is not ready
for review.

### Single Purpose

One PR = one thing. Bug fix, refactor, feature - separate PRs. Mixed PRs will be closed.

### Docs

The pages of [iggy.apache.org/docs](https://iggy.apache.org/docs/) live in `docs/` as MDX
files. MDX is Markdown that can contain React components. If your change is visible to
users, for example a new config key, CLI argument or SDK method, update `docs/` in the
same PR. The connectors docs live in `docs/` of
[apache/iggy-connectors](https://github.com/apache/iggy-connectors).

[apache/iggy-website](https://github.com/apache/iggy-website) builds the site. It holds the
components and the images that the pages use. To preview your pages, check it out next to
this repository. Then run these commands in it, and the last two each in its own terminal:

```bash
npm ci
IGGY_DOCS_DIR=../iggy/docs npm run docs:watch
IGGY_DOCS_DIR=../iggy/docs npm run dev
```

The `docs:watch` command copies each saved page into the site. List each new page in the
`meta.json` of its folder. Images live in `public/img/` of apache/iggy-website, so add a new
image there in a website PR and wait until it merges. The `Docs` CI job builds the site with
your pages. It fails on a broken link, on a missing image and on a page that its `meta.json`
does not list.

### Review Comments

Respond to every review comment, so that the reviewer knows you read it. Any one of these
is enough:

- Resolve the conversation
- React with 👍
- Reply to the comment

### Updating Your Branch

Do not rebase your branch or merge `master` into it only to keep it up to date. Each push
runs CI again on GitHub Actions runners that all Apache projects share. A maintainer
updates the branch before the merge.

If GitHub reports a merge conflict, or if a maintainer asks you to, update your branch.

### Stacked PRs

These rules apply to a GitHub native stack, for example one made with `gh stack`. Each PR
in a stack builds on the one below it. CI runs for every PR in a stack, and the position
decides what a run does:

- The lowest unmerged PR runs the full CI for its own changes.
- The top PR runs the full CI for its own changes and for the changes of the PRs between.
- Each PR between them runs only `Common checks` and the Rust `fmt`, `sort`, `machete`
  and `clippy` tasks. Its run shows a notice that says so.

Merge the lowest PR alone, or merge the whole stack from the top PR. Do not merge a group
that ends at a PR between them. GitHub permits that merge, but only lint ran for those
PRs. To land only the lower part of a stack, merge its PRs one at a time from the bottom.

GitHub keeps a closed PR in the stack count, so the PR below a closed top PR does not
become the top. In that case, merge the remaining PRs one at a time from the bottom.

To merge the whole stack, use the merge box of the top PR, or run `gh stack merge` from
the `github/gh-stack` extension.

### Quality Checks

For Rust code:

```bash
cargo fmt --all
cargo clippy --all-targets --all-features -- -D warnings
cargo build
cargo test
cargo machete
cargo sort --workspace
```

For other languages, check the README in `foreign/{language}/` (e.g., `foreign/go/`, `foreign/java/`).

### Typos Checks

We use [typos](https://github.com/crate-ci/typos):

```bash
cargo install typos-cli --locked
typos
typos --write-changes
```

If it's indeed not a typo, you can set an exception in `.typos.toml`.

### License Header Checks

We use [HawkEye](https://github.com/fast/hawkeye):

```bash
cargo install hawkeye --version "$(cat .github/config/hawkeye.version)" --locked
./scripts/ci/license-headers.sh --check
./scripts/ci/license-headers.sh --fix
```

### Pre-commit Hooks

We use [prek](https://github.com/j178/prek):

```bash
cargo install prek
prek install
```

Install cargo-deny for the Rust dependency policy pre-push hook:

```bash
cargo install cargo-deny --version 0.22.0 --locked
```

The hooks require **bash >= 4.2** and refuse to run on anything older. Every current
Linux distribution already satisfies this.

#### macOS

macOS ships bash 3.2 and never updates it, so this is the one platform that needs a
step:

```bash
brew install bash
```

Homebrew's bash has to precede `/bin` on `PATH`, which is the default for a Homebrew
install but not guaranteed. Check with:

```bash
bash --version
```

Git GUIs launched from the Dock get a minimal `PATH` where `/bin` wins, so the hook can
still find bash 3.2 after the install. Committing from a terminal avoids this.

## Code Style

### Comments: WHY, Not WHAT

```rust
// Bad: Increment counter
counter += 1;

// Good: Offset by 1 because segment IDs are 1-indexed in the wire protocol
counter += 1;
```

Don't comment obvious code. Do explain non-obvious decisions, invariants, and constraints.

### Commit Messages

Format: `type(scope): subject`

**Good examples from this repo:**

```none
fix(server): prevent panic when segment rotates during async persistence
fix(server): chunk vectored writes to avoid exceeding IOV_MAX limit
feat(server): add SegmentedSlab collection
refactor(server): consolidate permissions into metadata crate
chore(integration): remove streaming tests superseded by API-level coverage
```

Keep subject under 72 chars. Use body for details if needed.

A pull request that adds or amends an RFC under `rfcs/` uses the type `rfc`,
as described in `rfcs/README.md`. If no scope in
`.github/workflows/pr-title.yml` fits, add the RFC's feature name to that list
in the same pull request.

## Reviewing PRs

Anyone can review a PR. You don't need to be a committer, and reviews from contributors
are welcome. Read the change, run it locally if you can, and leave comments or a review.
Questions count too. If something isn't clear to you, it probably isn't clear to the next
reader either.

A committer still has to approve and merge. If you're a returning contributor, your
"Request changes" review moves the PR to `S-waiting-on-author`, and you can use `/author`
to do the same.

## PR Triage Commands

Move a PR around the review queue by posting a slash command on its own
line in a regular PR comment (not an inline review reply):

| Command                             | Who                                 | Effect                                                       |
| ----------------------------------- | ----------------------------------- | ------------------------------------------------------------ |
| `/ready`                            | author or maintainer                | mark `S-waiting-on-review`                                   |
| `/author`                           | maintainer or returning contributor | mark `S-waiting-on-author`                                   |
| `/request-review @user-or-team ...` | author or maintainer                | request review from the listed `@user` / `@org/team` handles |
| `/pin`                              | author or maintainer                | add `pinned`, exempting the PR from the stale bot            |
| `/unpin`                            | author or maintainer                | remove `pinned`                                              |

A returning contributor is anyone who has had a commit merged into apache/iggy.

Some labels move on their own. Opening a non-draft PR, or marking a draft
ready, sets `S-waiting-on-review`. A "Request changes" review sets
`S-waiting-on-author`, and so does a `/skill` bot review with findings for the
author. Closing a PR, or converting it to a draft, clears both. GitHub skips
the lifecycle workflow on a PR with merge conflicts, so there these labels
catch up on a schedule instead of straight away. On a PR opened by a
first-time contributor, GitHub holds the workflows until a maintainer
approves them. Until then these labels catch up on the same schedule, and a
review, from anyone, moves no label and does not clear `S-stale`.

If a maintainer manually changes either waiting label after a review is
submitted, a delayed run of that review keeps the maintainer's choice.

When a PR is opened, including a draft, `PR Triage Apply` checks its author once.
It adds `Prolific Author` if a human author opened PRs in more than 20 visible
repositories over the last 30 days, unless they have at least 10 merged PRs in Iggy.
This follows [Arrow-rs's criteria](https://github.com/apache/arrow-rs/issues/11808).
The label is informational and is not removed automatically. Maintainers can use it to
decide where to spend review time.

Commands take up to ~90s. A 👍 reaction means applied, 😕 means you lacked
permission; if neither shows up, check the `PR Triage Apply` run in the
Actions tab.

## Close Policy

PRs may be closed if:

- Maintainer feels like proxy between maintainer and LLM
- Agent-driven PR, see [Agent-Driven PRs](#agent-driven-prs)
- No approved issue or no approval from a maintainer
- Code not ran and tested locally
- Mixed purposes or purposes not clear
- Can't answer questions about the change
- Inactivity, see [Stale PRs](#stale-prs) below

Whoever closes leaves a comment saying why. If the thread holds a finding
that outlives the change, open an issue for it and link it from that
comment. The closed thread is the first place someone looks to find out
whether anything fell through.

### Stale PRs

A bot labels a PR `S-stale` after 7 days without activity and closes it 7
days after that. A push, comment, review, reopen, or ready-for-review
clears the label. Drafts and PRs labeled `pinned` are exempt. Issues are
never labeled or closed by it. A closed PR can be reopened.

## Questions?

[Discussions](https://github.com/apache/iggy/discussions), [Discord](https://discord.gg/apache-iggy) or the [dev@iggy.apache.org](https://iggy.apache.org/community/mailing-lists/) mailing list (subscribe by emailing <dev-subscribe@iggy.apache.org>)

GitHub Discussions are mirrored to dev@. The mirror only runs one way: replies sent to the list do not appear in Discussions.
