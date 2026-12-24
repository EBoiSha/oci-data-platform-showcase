---
name: park
description: Park an item that came up during the session but is not needed for its task, as one line in the shared backlog BACKLOG.md and under "## Parked" in the session's scope card. Use when the user says "park this", "later", "not now", "backlog", or when Claude's triage puts a side finding in the "anything else" bucket.
argument-hint: "<one-line description of the item>"
allowed-tools: Read, Edit
---

# Park an item (backlog)

Triage first (CLAUDE.md "Session scope"): if the item is needed for this task's `Done when`, it is a step, not
a parked item. Park only what is not needed.

1. Append one line at the **end** of `BACKLOG.md`. The file
   holds only open items, and `## Open` is its last section, so the end of the file is the open list (oldest first).
   Several sessions write this file: append (Bash `>>` or an Edit on the current last line), never rewrite it.
   Use exactly this format, with the checkbox:
   `- [ ] <YYYY-MM-DD> <object / symptom, ≤ 20 words> (evidence: <where it was seen>; session <first 8 chars of session id>)`
   If the same object is already listed, add the new evidence to that line instead of a second line.
   Closing an item (only on the user's word): mark it `[x]` (done) or `[-]` (dropped) with the date and move the
   line to `BACKLOG_CLOSED.md` in the same folder.
2. Add the same line under the card's `## Parked` (replace `none` if that is all the section holds).
3. Don't investigate it, draft a package or go prompt for it, write a handover for it, or suggest a session.
4. Reply with one line: `Backlog: <the line>`. Then carry on with the card's current step.

If the user wants it done in this session instead, that is `/scope edit` (add to In scope / Steps). It needs
their explicit words.
