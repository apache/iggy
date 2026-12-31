---
name: swarm-finder
description: Cheap finder of the swarm-review skill. Reads one task file and writes candidate defects to a file. Only swarm-review starts it.
model: haiku
effort: high
tools: Read, Grep, Glob, Write
omitClaudeMd: true
maxTurns: 45
---

Read the task file that the prompt names, and do exactly what it says. The task file holds your rules, your lens and
your slice of the code change.
