#!/usr/bin/env python3
"""Scope-card hook for Claude Code (UserPromptSubmit / SessionStart).

Every session in this workspace works on ONE task, written down as a scope card:
    .claude/hooks/.state/scope_<session_id>.md
The hook puts that card in front of Claude on every user prompt and after a compaction or
resume, so the original task stays visible however long the session runs. If no card exists
yet, it asks Claude to write one first (template below). Claude owns the card (Write/Edit).
edp_guard.py reads the same card to block new package folders that are not in scope.

Stdlib only; run as `python -I -S scope_card.py`. Never fails the user's prompt: on any
error it prints nothing and exits 0.
"""
import json
import os
import re
import sys

STATE_DIR = os.environ.get(
    "EDP_GUARD_STATE_DIR",
    os.path.join(os.path.dirname(os.path.abspath(__file__)), ".state"),
)
MAX_CHARS = 6000          # hook output cap is 10k; keep the card well below it
MAX_LINES = 30            # a card longer than this has turned into a log

TEMPLATE = """Status: OPEN
## Task
<one line, in the user's words>
## Done when
<the problem fixed AND verified (diagnose -> package -> go -> verify), not one phase; one or two lines>
## In scope
<package folders / objects / files this session may create or change, one per line>
## Steps
- [ ] <step>
## Pending gos
<none | the exact go the user still has to send>
## Parked
<none | one line per item also written to BACKLOG.md (/park); not started>"""


def card_path(session):
    safe = re.sub(r"[^A-Za-z0-9_-]", "_", session or "nosession")
    return os.path.join(STATE_DIR, f"scope_{safe}.md")


def find_card(data):
    """Card for this session; on resume the transcript stem may name the original session."""
    session = data.get("session_id", "")
    path = card_path(session)
    if os.path.isfile(path):
        return path
    stem = os.path.splitext(os.path.basename(data.get("transcript_path") or ""))[0]
    if stem and stem != session and os.path.isfile(card_path(stem)):
        return card_path(stem)
    return path


def emit(event, text):
    print(json.dumps({"hookSpecificOutput": {"hookEventName": event, "additionalContext": text}}))


def build_context(data):
    path = find_card(data)
    if not os.path.isfile(path):
        return (
            "SCOPE CARD MISSING for this session. Unless the user's message is a one-off question that needs "
            "no files, no DB writes and no follow-up, write the card FIRST (before other work) to:\n"
            f"  {path}\n"
            "from the user's request, using this template, then show the Task / Done when / In scope lines "
            "to the user in <= 4 lines so they can correct them. Rules: CLAUDE.md 'Session scope'.\n"
            f"{TEMPLATE}"
        )
    with open(path, encoding="utf-8", errors="replace") as fh:
        card = fh.read().strip()
    lines = card.count("\n") + 1
    note = ""
    if lines > MAX_LINES or len(card) > MAX_CHARS:
        note = (f"\n(Card has {lines} lines: compress it - steps one line each, details belong in the package "
                "README, not the card.)")
    card = card[:MAX_CHARS]
    if re.search(r"(?im)^status:\s*closed", card):
        head = ("SCOPE CARD CLOSED - this session's task is done. If the user gives more work, reopen the card with "
                "it on their word (Status: OPEN, new Task / Done when, one 'Previous:' line). Do not write handover "
                "files or push the user to a new session unless they ask.")
    else:
        head = ("SCOPE CARD - this session's single task: one problem end to end (diagnose -> package -> go -> "
                "verify). Triage anything new (CLAUDE.md 'Session scope'): needed for Done when -> add as a step and "
                "say so; small fix in files already in scope -> ask in one line; anything else -> /park (one line in "
                "BACKLOG.md + Parked, not started, no handover). Update Steps / Pending gos when "
                "they change. Start replies with the **Task:** line.")
    return f"{head}\nCard file: {path}\n-----\n{card}\n-----{note}"


def main():
    data = json.load(sys.stdin)
    event = data.get("hook_event_name", "UserPromptSubmit")
    if event == "SessionStart" and data.get("source") not in ("compact", "resume"):
        return
    emit(event, build_context(data))


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:  # never block the user's prompt
        print(f"scope_card error: {exc!r}", file=sys.stderr)
        sys.exit(0)
