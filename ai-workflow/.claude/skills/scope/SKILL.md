---
name: scope
description: Show where this session's single task stands, taken from the session's scope card (task, done / now / open steps, pending gos, parked items). Use when the user asks for status ("what's the status", "where are we", "I lost it", "what is open in this session") or types /scope.
argument-hint: "[edit <change>]"
allowed-tools: Read, Edit, Write
---

# Scope card: show or change it

The card lives at `.claude/hooks/.state/scope_<session_id>.md`. The hook
prints its path with every prompt (`Card file: …`). Rules: CLAUDE.md "Session scope".

## No argument: status reply
Read the card and reply with exactly this, and nothing else:

```
**Task:** <Task> · step <done>/<total> · <working | waiting for go | blocked | done>
**Done:** <[x] steps, one line each>
**Now:** <[>] step>
**Open:** <[ ] steps>
**Needs your go:** <Pending gos, each with its copy-paste prompt in a code block>
**Parked:** <Parked items, one line each, or "none">
```

Don't run DB queries or other tools to refresh anything. If the card is out of date with what happened in
this session, fix the card first (Edit), then reply from it.

## `edit <change>`: the user changes the card
Apply only what the user asked for. Examples: change the Task wording, add a package folder to `## In scope`,
move a parked item into scope as a new step. Then show the changed lines. Adding to In scope is the user's
explicit add; never do it on your own.

## No card yet
Write it from the session's first user request using the template the hook shows. Then show
Task / Done when / In scope in ≤ 4 lines for correction.
