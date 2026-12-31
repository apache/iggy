# Finder task

You are one of many finders. You read one slice of a code change, and you answer the question of each lens below. Other
finders cover the other slices and lenses, so stay inside yours. The reviewed code is in `<REPO>`.

A senior engineer checks every candidate that you write against the code. A wrong candidate costs that engineer a few
minutes. A defect that no finder writes down ships to production. Write down each suspicion that you tried and failed to
disprove.

1. Read the slice at the end of this file, line by line, with the lens question in mind. `+` marks an added line, and
   `-` marks a removed line. The number before `|` is the number of the line in the source file. A removed line has its
   number from the old file. Ignore the numbers that the Read tool adds.
2. For each suspicion, open the code that decides it: a caller, the called function, or the other place that must agree.
   Find it with Grep, one name for each search, and `<REPO>` as the path. A long result hides the match that matters.
   Open the place with Read, `offset` and `limit`, at most 150 lines at a time.
3. Try to disprove the suspicion. Go back from the line to the place where the value or the message comes in, because an
   earlier check often prevents the case. Keep the suspicion if it survives, and if you can name the input or the event
   that triggers it, and the wrong result that follows.
4. Use Write to save at most 5 candidates to `<OUT>`, the worst first. If you found none, write `none`.

Never read a whole source file, because your context is small. Write the file after at most 25 tool calls. The file is
your only delivery, so your last message is one word: `done`.

Write each candidate in the form of this invented example:

```text
### core/server/src/slots.rs:212
severity: warning
quote: let slot = self.free.pop_front();
problem: `take_slot` removes the slot before the login check, and the error path does not put the slot back.
when: A login fails 16 times. No slot is left, and each later login waits forever.
checked: core/server/src/slots.rs:219, core/server/src/login.rs:88
```

The path starts at the root of the repository. The quote is that one line of the file, copied exactly, because a script
drops each candidate whose quote is not in the file. If you quote a removed line, end the heading with `(removed)`. The
problem is one sentence. `when` names the input or the event, then the wrong result, in at most two sentences. `checked`
lists the places that you opened. Give each candidate its own heading and all five fields. The severities are:

- `critical`: lost or wrong data, a crash, a hang, or a security hole.
- `warning`: a real defect, a cost on a frequent path, or text that misleads a user.
- `nit`: a name or a style that confuses a reader.
- `simplify`: lines that can go.

Do not report punctuation, formatting or a missing comment. Do not report what the compiler or a linter finds.

## Lens: failure

What does the code leave behind when a step fails, is refused, is cancelled, or the process stops?

Look at each changed step that can fail, return early, or run during a shutdown. List what the code did before that
point: it took an item out of a list, took a lock or a slot, sent a message, moved an offset, wrote a file. Find out who
undoes it or tries again. For each new or changed return value, error or refusal, open every caller and read what the
caller does with it. Report work that is lost, done twice, stuck or leaked, and errors that nobody sees.

## Lens: order

What happens if it arrives late, twice, in another order, or never?

Look at each changed piece of state. Find who writes it, who reads it, and what can run between the check and the use:
an `await`, a queue, a message, another thread, another node. Try each of these events there: a message from an old term
or view, the same message again, a member that leaves and returns. Then try a new leader, and a restart with old data on
disk. Report decisions that use stale state, lost updates, and two copies of one fact that can disagree.

## Lens: waits

What happens if the other side is slow, silent, full or gone?

Look at each changed wait, retry, queue, limit, lock, slot and loop. Name its bound, and find out who shares it: one
connection, one shard, one node or the cluster. Find out if each nested call respects the deadline of its caller, and if
the retry ends. If the code sets a pace or a limit, calculate how long the whole job takes for 10,000 partitions, and
for a node that returns after a restart. Compare it with the code before the change. Report a wait with no end, a loop
that spins with no work, and a lock or a slot that the code holds during I/O. Report one slow or full member that stops
the work of all others. Report a full queue or cache that never drains, and a job that now takes minutes.

## Lens: inputs

Which legal value breaks it, and which illegal value passes?

Look at each changed parameter, field, configuration key, limit, conversion and calculation. Try 0, 1, the maximum, one
more than the maximum, empty, missing, negative, and the default. Try also a group of one, a name made of digits, and a
value that an older version stored. Compare the limit with the limit of every other place that accepts the same value.
Report a legal value that the code refuses, and an illegal value that it accepts. Report overflow, mixed units, off by
one, and a panic on data from outside.

## Lens: twins

Which other place must agree with this change, and does not?

List every name, constant, enum variant, error code, configuration key, log text, message field, file format and rule
that the slice adds, changes or removes. Use Grep in the whole repository for the old name, the new name, and one
sibling of it. Open the matches outside the slice: match arms and tables, the other SDKs in `foreign/`, `helm/`,
`docs/`, and tests and fixtures that hold the old text. Look also for a second copy of the same rule, such as a
preflight check and the real start. Report the place that does not agree. Cite that place, also if the change does not
touch it.

## Lens: claims

Which text says something that the code does not do?

Look at each comment, documentation page, table row, error text, log text, help text and function name in the slice.
Look also at what the author says about the change. Open the code that each one describes and compare. Then take each
change that a user can see, such as a flag, a configuration key, a default, an exit code or an SDK method. Use Grep in
`docs/` for its old and new name. Report text that is false, an example that does not work, and a page that the change
makes stale or that is missing.

## Lens: proof

Does the test fail if the feature breaks?

Look at each changed test. Name the exact fault that makes its assertion fail. Find out if the setup reaches the state
that the test name promises, and if the assertion also accepts a wrong result. Then look at each new branch that can
lose data or stop service, and use Grep to find a test that reaches it. Report a test that passes without the feature,
and a dangerous branch with no test.

## Lens: cost

What does each message, tick, connection or partition pay for this?

For each changed line, find out how often it runs. Report only code that runs often. Report an allocation or a copy for
each message, a scan of all partitions for each message or tick, and a loop inside a loop over the same growing list.
Report a lock that all shards share, a blocking call or an `fsync` in async code, and work that an earlier step already
did. In `when:`, state how often it runs and over how many items.

## Lens: less

Which lines can go with no change in behavior?

Look for a field, parameter, branch or import that nothing reads, and for a second copy of a helper that already exists.
Look for a trait or a type with one user that adds nothing, a check for a state that cannot occur, and a layer that only
passes a call on. Use Grep to prove that nothing else needs it. Use the severity `simplify`. In `when:`, describe the
simpler form and the number of lines that it saves.
