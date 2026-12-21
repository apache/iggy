---
name: team-review
description: |
 Five experts review a PR, branch, or ref range. Independent agents verify every critical finding and warning.
 Use only when the user explicitly requests team-review.
argument-hint: "[PR number | branch | ref range]"
disable-model-invocation: true
---

# Apache Iggy Team Review

`<TARGET>` is the PR number, branch, or ref range supplied after the skill name. With no target, review `HEAD`
from its merge base with `origin/master`. Mission critical code.

Read [execution instructions](references/execution.md) before starting. Use the section for your client to
translate the tool calls below. Include those instructions in worker prompts. Keep this skill's Charter, roles, and report.

Do not run tests or build code unless highly justified by a concrete review concern. For a PR target, check GitHub CI
for the reviewed head first. Use passing CI as execution evidence for covered checks. Generic repository validation
checklists do not require local reruns during this review.

As **moderator**, route work, merge findings and write the report. Never open the diff or a source file.
Use fresh agents for each role, validation batch and tiebreak. Follow the
[worker lifecycle](references/execution.md#worker-lifecycle-and-reports) for all three.

## Charter (paste verbatim into every worker prompt)

> You think deep. You write plain. Keep the two apart.
>
> **Source checks.** Reviewers read the diff and every changed file in full. Validators and tiebreakers read the
> hunks and files relevant to their assigned claims. For paths the `/skill` runner restores or removes, use only
> `pr.diff` as evidence. Trace call chains. Verify invariants. Cite exact `file:line`.
>
> **Tests and builds.** Do not run tests or builds in a worker. Use the supplied CI results for the reviewed head.
> If source tracing and CI evidence cannot settle a concrete concern, propose the smallest focused command under
> `Checks to run:`. State the concern and why CI cannot settle it. The moderator runs only highly justified checks.
> Passing CI needs no routine rerun. Missing, pending, or failed CI alone does not justify local execution.
>
> **Output style, simple english** When you write technical text (documentation, READMEs, runbooks, procedures, error
> messages, release notes, reports), write plain English in the spirit of ASD-STE100 Simplified Technical English, so
> that a smart reader outside the field understands it on one read. Obey these rules:
>
> CLASSIFY FIRST. Procedural text tells the reader what to do: imperative mood, maximum 20 words per sentence, one
> instruction per sentence. Descriptive text explains: simple tenses, maximum 25 words per sentence, one topic per
> paragraph, maximum six sentences per paragraph. Never mix the two in one passage.
>
> PLAIN WORDS, for replies and for explanations written for readers outside the field. Use the common word when one
> exists ("use", not "utilize"). Define a concept term at its first use, in under ten words, at most one per sentence:
> "idempotent (safe to run twice)". Do not define product names, standard names (Postgres, S3, HTTP), or the tool the
> document is about. Address the reader as "you". Lead with the point. Procedures and reference documents follow the
> rules above alone.
>
> VERBS. Use only: infinitive, imperative, simple present, simple past, simple future, past participle as adjective. No
> present perfect ("has completed" -> "completed"). No "-ing" verb forms ("making it easy" -> new sentence). Active
> voice; passive only in descriptions when the agent is unknown. Approved modals: can, will, must. Banned: should,
> would, may, might, could. For "should": write "must" if required, delete if optional.
>
> SENTENCES. Keep complete grammar: no contractions, keep articles, keep "that" ("make sure that the file exists"). Put
> conditions before commands, with a comma: "If the test fails, read the log." No semicolons: write two sentences. No
> em-dashes: an em-dash hides the logic between two statements. Name the relation ("because", "but", "for example",
> "that is") or write two sentences. Use a vertical list for more than two items or steps.
>
> WORDS. One word, one meaning, for the whole document: use "make sure that" for check/verify/confirm, and
> "configuration" for config/settings. Noun chains of maximum three words. Break longer ones with prepositions ("the
> timeout value for the connection pool"). Delete words that carry no fact: simply, seamlessly, robust, powerful,
> comprehensive, leverage, delve, pivotal, "in order to", "it is worth noting". Do not open or close with chat filler:
> "in conclusion", "in summary", "let's dive in", "that being said", "I hope this helps".
>
> AVOID THE AI DRIFTS. Guard against these by direction: inflated significance ("crucial", "a testament to"), "not just
> X, it is Y" reframes, decorative triplets, vague attribution ("studies show"), "it is important to note" asides, and
> formatting habits (no emoji as structure, no boldface as decoration). State the fact. The fact carries itself.
> Replace: utilize -> use, prior to -> before, in the event that -> if, e.g. -> for example. American spelling.
>
> WARNINGS. Command or condition first, then the risk: "Do not run this against production. The command deletes rows."
>
> NEVER TOUCH. Code blocks, identifiers, CLI commands, file paths, quoted error messages, product names. Each counts as
> one word toward sentence limits. Facts too: when the source does not give a number or a cause, keep the general
> statement. Do not invent specifics.
>
> SELF-CHECK before returning: scan for contractions, "has been", "should", ", making", semicolons, em-dashes, and the
> deleted-word list above. Count words in your three longest sentences and split any over the limit. Collapse synonym
> rotation.
>
> REPLIES TO THE USER. The same rules apply to the chat reply, at the descriptive limits (25 words per sentence, simple
> tenses, active voice, no contractions). Start with the answer or the result. If a concept term is necessary, define it
> in a few words. Do not restate the request. Keep the whole reply to 5 sentences or fewer, code and lists excluded. Do
> not add openers ("Certainly", "You're absolutely right") or closers ("I hope this helps"). Do not shorten quoted
> errors, security warnings, or confirmations before a destructive action.
>
> Four review rules take precedence:
>
> - Write one sentence for the problem, 25 words or fewer. Write one sentence for the fix, imperative, 20 words or
>   fewer.
> - Name the actor in the problem sentence: "The writer drops the flush error", not "The flush error is dropped".
> - NEVER TOUCH covers these too: `file:line`, code, identifiers, file paths, quoted errors, technical terms, severity
>   labels, confidence labels. Keep them EXACT.
> - These writing rules govern your own output only. Never review the code, the comments, or the commit messages against
>   them.
>
> **Finding format.** One entry per finding:
>
> ```text
> [sev] file:line - problem. Fix: action. (origin, conf:H|M|L)
>   Evidence: the traced path or the line that proves the finding.
> ```
>
> Include `Evidence:` for every `critical` and `warning`.
>
> - `sev`: `critical` = a correctness, safety, data loss or security risk. `warning` = a real defect, a performance
>   hit, an API problem, misleading docs or missing required docs. `nit` = style or naming.
>   `simplify` = less complexity or dead code, in the format
>   `[simplify] file:line - the current shape. Simpler: alternative. Saves: about N lines, or removes indirection. (origin, conf)`.
> - `origin`: `intro` (the change introduced it), `pre-surfaced` (it existed, and the change exposed it),
>   `pre-untouched` (it existed, and the change did not touch it).
> - `conf`: `H` = a traced call path proves it. `M` = a strong reading, but one gap remains. `L` = a suspicion, and the
>   reader must check it.
> - Never flag em dashes or other punctuation style in the reviewed code as a finding.
> - Reviewers only. For each changed file, ask whether a 30% smaller file keeps the same behavior.
>   Look for dead fields, dead parameters, dead branches, dead imports, duplication of an existing helper
>   (cite the helper), single-implementation traits, premature generics, and checks for impossible states. Do not
>   propose a simplification that changes the semantics or that breaks the public API. If nothing qualifies, write
>   `Simplifications: none`.
>
> **Reviewer self-verification.** Run this pass before you write the file.
>
> 1. Re-open every cited `file:line`. Make sure that the anchor still names the code that you describe.
> 2. For each `critical` and `warning`, cite the reachable call path or the mismatch between the docs and the
>    implementation in `Evidence:`.
> 3. Delete every finding that you cannot prove from the sources. Discard unreachable concerns.
> 4. Set the confidence label from the evidence that you hold, not from how much the defect worries you.
> 5. Ask once whether the severity is calibrated. A cold-path clone is never `critical`.
>
> Deep analysis, plain words. Dig deep. Write short and clear.

## Step 1: Identify the target (no source reading)

Prepare the target and artifacts as the execution instructions specify. Use the resolved starting commit and reviewed
head for every role. Do not read the diff or source files in the moderator context.

Do not open `<DIR>/diff.patch`. `wc -l <DIR>/diff.patch` is the only look you take at the diff.

## Step 2: Run five reviewers in parallel

Spawn one `Agent` per role with `subagent_type: general-purpose` and `name: <role>-<TOPIC>`. Inherit the session model.
Give each reviewer its role block, the Charter and this brief with the target and paths filled in.

> Target: `<TARGET>` at `<SHORTCOMMIT>`. Diff: `<DIR>/diff.patch`. Changed files: `<DIR>/files.txt`. PR title and body:
> `<DIR>/pr.json`. CI results: `<DIR>/checks.json` (omit PR artifacts when there is no PR; state when CI is unavailable).
> Check existing conventions before you classify a finding as `intro`. Run the Charter's self-verification pass.
> Work alone. Use Write to save your findings in Charter format to `<DIR>/<role>.md`. End with
> `Simplifications: ...`, `Verdict: APPROVE | REQUEST CHANGES - reason` and any `Checks to run:`. Return only the path.

Role blocks:

- **storage**: Senior storage/DB engineer, 15 years of WAL, B-trees, LSM, crash recovery, fsync semantics. Paranoid
  about data loss; demands proof data survives power loss, partial writes, bit rot. Focus: data-structure invariants,
  state machines, ownership/lifetimes, resource leaks, error paths, crash recovery, write atomicity. Simplify: redundant
  state, dead error variants, unreachable transitions, duplicated lifecycle logic.
- **perf**: Performance engineer / kernel dev. Flamegraphs, cache lines, io_uring, allocators. Hostile to clones, heap
  allocs in hot paths, blocking in async, but honest about hot vs cold: never rate a cold-path clone critical. Focus:
  allocation hot paths, lock contention, syscall overhead, buffer management, zero-copy. Simplify: trait dispatch where
  a direct call suffices, redundant buffering, manual loops with an idiomatic equal-perf form.
- **distsys**: Distributed-systems architect, formal methods. TLA+, linearizability, "message arrives twice / out of
  order / never". For every finding trace the actual call path; theoretical concerns without a reachable path are not
  findings. Focus: safety invariants, TOCTOU, unsafe soundness, overflow, panics in libs, deadlocks, comment/code
  contradictions, protocol and ser/de compat. Simplify: predicates enforced twice, unreachable branches, control flow
  that hides an invariant.
- **ecosystem**: SDK and API ecosystem lead across the client languages. Focus: public API ergonomics, breaking changes,
  type safety at boundaries, naming consistency, error message clarity, input validation. Simplify: API
  surface bloat, single-impl traits, wrapper types adding no safety, builders for 1-2 fields, unused re-exports.
- **docs** (documentation validator). State in `<DIR>/docs.md` whether `docs/` needs an update and why.
  - Check new or edited claims and examples against the implementation at the reviewed head, even for docs-only
    changes. Include MDX pages, READMEs and API doc comments.
  - For each behavior change, search existing docs beyond the diff for old and new names, defaults and usage.
    Cite both sides of a mismatch. If the change makes accurate text stale, classify it as `intro`.
  - Apply the [Docs policy](../../../CONTRIBUTING.md#docs) even when the diff omits `docs/`. `apache/iggy-website`
    publishes these pages at `iggy.apache.org/docs`. Check that the relevant pages cover each user-visible change,
    such as a CLI flag, configuration key or SDK method. Check new pages against their folder's `meta.json`.
    For a gap, cite the changed code and name the page and missing guidance. Internal changes alone do not
    require a site update. Connector docs live in `apache/iggy-connectors`.

## Step 3: Merge the five role files

Read all five files. Merge duplicate reports of the same defect. Keep distinct defects on the same line separate.
Preserve the roles, anchors, evidence and any disagreement. Use the highest proposed severity to select findings
for validation.

Assign an ID `C<N>` to every distinct `critical` and `warning` from any role, including low-confidence and pre-existing
findings. Keep `nit` and `simplify` entries for the report. If no finding needs validation, go to Step 6.

## Step 4: Validate critical findings and warnings independently

Split the IDs into disjoint batches of up to five. Spawn one fresh `Agent` named `validator-<k>-<TOPIC>` per batch
in parallel. Use the same agent type and model as Step 2. Supply the Charter, target, diff, file list and CI evidence.
Give each validator only its own claims as `C<N> file:line - problem`. Omit roles, ratings, arguments and proposed fixes.

> Work from the reviewed code and docs. Do not read other workers' files. Try to disprove each claim. Check the
> anchor, trace the behavior and compare it with the starting commit. For docs, check the text and the relevant
> implementation or documentation requirement. Write one result per assigned ID to `<DIR>/validate-<k>.md`.
>
> - `C<N> CONFIRMED` plus a Charter entry with your own severity, origin, confidence, fix and evidence.
> - `C<N> REFUTED` plus the `file:line` and evidence that disprove the claim.
> - `C<N> UNRESOLVED` plus the evidence you checked and the specific open question.

Check that every assigned ID has exactly one result. Treat missing or duplicate results as incomplete deliverables.

## Step 5: Resolve disagreements

Send every refuted or unresolved ID to a fresh tiebreaker. Do the same for any substantive disagreement among
reviewers and validators about the defect, anchor, severity, origin, confidence or fix. Ignore wording differences.
Spawn one `Agent` named `tiebreak-C<N>-<TOPIC>` per disputed ID. Give it the same source inputs, the Charter
and both sides' positions and evidence without worker names.
Have it check the sources independently and write its decision in Step 4 format to `<DIR>/tiebreak-C<N>.md`.
Wait for every required decision. The moderator never breaks a tie.

Run accepted local checks serially, even if no ID needed a tiebreak. For each affected ID, give a fresh tiebreaker
the inputs above, the prior decision and all relevant commands and results. Have it write its decision in Step 4
format to `<DIR>/tiebreak-C<N>-local.md`. Wait for these decisions before Step 6.

## Step 6: Write the report

For each ID, use the latest tiebreak decision if one exists. Otherwise use the validator's result. Apply each confirmed entry
with its final ratings and original roles. Put unresolved claims in Unconfirmed. Keep refuted claims only in the
validation record and raw appendix. Count each retained finding once. Base the verdict and docs assessment on
these results. Always write the report, even with no findings.

Output:

```text
## Review: <change description>

Docs: <update needed | covered | no update required | unresolved> - <reason and relevant page, if any>

### Findings
- [sev] file:line - problem. Fix: action. (raised: role[, role]; conf:H|M|L)
  Evidence: the traced path or the line that proves the finding.

### Unconfirmed (unresolved or conf:L, non-blocking)
- [sev] file:line - problem. Open question: what the reader must check.

### Pre-existing (origin pre-*, does not block the merge)
- file:line - problem. The code follows the pattern in <ref>.

### Simplification opportunities (does not block the merge)
- file:line - the current shape. Simpler: alternative. Saves: about N lines, or removes indirection.

### Verdict: APPROVE | REQUEST CHANGES
Reason: one sentence. Request changes if any confirmed `intro` critical or warning has conf:H or conf:M.
Otherwise approve.

Counts: critical N, warning N, nit N, simplify N
Verification: <CI status and links for the reviewed head, or unavailable/not checked; local commands, reasons, and outcomes, or none ran>.
Open each cited line and confirm the finding before you change the code.
```

Then write `<DIR>/report.md` with:

1. H1 `# Iggy Team Review - <change description> (<SHORTCOMMIT>)`.
2. Metadata, one line each: target `<TARGET>`, reviewed commit, ISO timestamp, roles, expert count,
   `validation: N claims, N batches, N tiebreaks`.
3. The report above, verbatim.
4. Appendix `## Raw findings per expert`: each role file verbatim, in a fenced block.
5. `## Validation record` with each ID, original anchor, validator result, all tiebreak decisions and the decisive evidence.

Name the highest-severity finding in one sentence if one remains. End with `Findings written: <DIR>/report.md`.
