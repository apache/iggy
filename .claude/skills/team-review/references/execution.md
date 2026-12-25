# Review execution in Claude Code and Codex

These instructions supply target preparation and client-specific tools for `team-review`.
They replace the tool examples in that skill, without changing its roles, Charter, or rounds.
An explicit skill invocation authorizes its reviewers, validators and tiebreakers. Workers do not delegate further.

## Prepare the target

Resolve the repository root with `git rev-parse --show-toplevel`. Run commands there without `git -C`.
`<TARGET>` is the invocation argument. Claude Code supplies `$ARGUMENTS`; Codex supplies the trailing user text.
Resolve all refs to full commit IDs before writing artifacts:

- PR number, `#number`, or `prnumber`, case-insensitive: query `gh pr view` for `title`, `body`, `baseRefName`,
  `baseRefOid`, and `headRefOid`. The reviewed head is `headRefOid`; the start is its merge base with `baseRefOid`.
- No target: the reviewed head is `HEAD`; the start is its merge base with `origin/master`.
- Bare branch: the reviewed head is that branch; the start is its merge base with `origin/master`.
- `A..B`: the start is `A`; the reviewed head is `B`.
- `A...B`: the reviewed head is `B`; the start is its merge base with `A`.

Fetch missing refs if needed. If resolution fails, report the unresolved target. Never substitute `HEAD` for a named
branch or use the local `master` tip as the PR base.

Require that the checkout's `HEAD` equals the reviewed head and that tracked files are clean. If either check fails,
ask the user to prepare the reviewed checkout. Do not reset or stash their changes. Recheck both conditions before
writing the final report. If the recheck fails, report an incomplete review and give no verdict. Workers read deleted
files from the resolved starting commit and other files from the checkout.

Derive `<TOPIC>` from the supplied target, or `head-<SHORTCOMMIT>` when absent: lowercase, replace characters outside
`[a-z0-9-]` with `-`, collapse repeated hyphens, trim them, and keep at most 40 characters. If empty, use `date +%s`.
Create `<DIR>` with `mktemp -d /tmp/iggy-review-<TOPIC>.XXXXXX`. Retain its artifacts.

- For PRs, capture the complete metadata as `<DIR>/pr.json`. Omit it for other targets.
- Capture `diff.patch` and `files.txt` from the same resolved start and head. Use `git diff --no-ext-diff --no-color`
  and its `--name-only` variant. Preserve exact output, including complete hunks and paths.
- `<SHORTCOMMIT>` is the first eight characters of the reviewed head. The report path is `<DIR>/report.md`.

Follow local RTK instructions for ordinary commands. If RTK is in use, use `rtk proxy git diff` and
`rtk proxy gh pr view` for artifact capture because filtered patches and JSON are unsuitable for workers.
Give every worker the resolved start and head, repository path, artifact paths, applicable repository instructions,
its role and Charter, and the execution instructions for its client.

## CI evidence for team-review

For a PR target, run `gh pr checks <PR> --json name,state,bucket,link,workflow` before starting reviewers. Save the
complete output as `<DIR>/checks.json`. With RTK, use `rtk proxy gh pr checks` to preserve the JSON. Inspect all checks,
including tests and builds, rather than only required checks. Failed or pending checks produce a nonzero exit code;
retain their results. Report failed, pending, skipped, cancelled, missing, or unavailable checks accurately.
None of those states proves that tests passed.

Recheck the PR's `headRefOid` after the CI query and before the final report. If it differs from the reviewed head,
report an incomplete review without a verdict. Give every worker the CI results and include their status and links
in the report's `Verification:` line. Passing CI covers those checks without a local rerun.

For branch or ref-range targets, report CI as not checked. If the client cannot query CI, report it as unavailable.
Do not turn absent CI evidence into an automatic local build or test run.

## Claude Code tools

Use the tool calls in each skill as written.

## Codex tools

- Use the available subagent tools and their actual schemas. With `collaboration`, use `spawn_agent`,
  `wait_agent`, `send_message`, and `followup_task`. Route messages using returned agent IDs.
- Start independent workers with fresh context, using `fork_turns: "none"` when supported.
- Inherit the session model. Omit Claude-only fields such as `subagent_type`, `name`, and `model: opus`.
- Use shell tools for reads and commands, and `apply_patch` for authored files. Resolve relative links against the
  skill directory.
- Wait with the available completion tools. Nudge a running worker with `send_message`. Use `followup_task` for a
  completed worker with a missing deliverable. Use `close_agent` when available after you check the result.

## Clients without a shell

A client without a shell, such as the `/skill` CI runner, cannot run the commands or the checkout checks in this file.
Skip them. Use the diff and the file list from the client prompt as `diff.patch` and `files.txt`, and create `<DIR>`
where that prompt puts scratch files.

In the `/skill` CI runner, pass the prompt's list of restored and removed paths to every worker. For those paths,
the Charter's `pr.diff` rule takes precedence over full file reads. If a claim needs text from one of those paths
that the diff omits, mark it `UNRESOLVED`.

## Worker lifecycle and reports

Respect the client's concurrency limit, including the moderator's slot. Queue excess workers until slots open.
Run each role, validation batch and tiebreak in a fresh context, even when they cannot run together.
Finish each round before the next consumes its output. If delegation is unavailable, report the limitation.
Do not present a solo review as the completed team workflow.

Each worker writes its required artifact before returning. Check every expected file and assigned ID after completion.
Do not request worker transcripts. Give a missing or incomplete deliverable one follow-up and then one replacement
worker if needed. If it remains incomplete, name the missing role, batch or tiebreak and issue no verdict.

Workers list each test or build command that they need, with its reason, under `Checks to run:` at the end of their
deliverable. For `team-review`, the moderator runs a proposed check only when a concrete concern remains unresolved
by source tracing and CI evidence. Reject routine reruns of passing CI and generic validation checklists.
Run accepted checks in Step 5. Record actual commands, justifications, and outcomes in the report's `Verification:`
line. Report independent validation separately from CI and local checks.
Keep reports local unless the user also requests publication.
