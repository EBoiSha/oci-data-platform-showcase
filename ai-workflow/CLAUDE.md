# Rules file for the coding agent (shortened example)

The standing rules a session starts with. Shortened: paths, tool names and playbooks were left out.

## One problem per session, end to end

- **The scope card is the session's task.** The hook `scope_card.py` shows it on every prompt and after compaction. If
  there is no card yet, write it first and show Task / Done when / In scope.
- **A task is a whole problem: diagnose → package → PROD go → verify.** `Done when` is the fixed and verified state.
- **Anything new is one of three:** needed for `Done when` (add it as a step and say so); small and in files already in
  scope (ask in one line); anything else (`/park` it as one backlog line, don't investigate).
- **Never create a new package folder** that is not listed in the card's `## In scope`. `edp_guard.py` blocks it.

## Hard rules

- **PROD writes only after the user's explicit go, per batch,** given in the chat for a named batch, its objects and the
  environment. With `PROD_WRITE_CONFIRMATION = "ask"` (the default) the guard hook also forces a prompt per statement.
- **Know the database before the first write.** Stamp `SYS_CONTEXT('USERENV','DB_NAME')` first and after any reconnect:
  a failed `connect` can silently stay on the old database. The hook refuses a write whose connection it cannot tell.
- **Read-only queries on PROD are fine.** One database session is shared by the main thread and every sub-agent, so
  never run two database agents at once.
- **Never read credential files.** Secrets must not reach the model's context or a log. The hook blocks it.
- **Back up before a change,** into a separate schema, never the owner's.
- **Never change shared orchestration objects.** Build new objects beside them and switch the trigger.
- **Git:** feature branch from `origin/main`, never push `main`. Merges need the user's go.
- **Test before the pull request.** Every change has a test plan and runs the real entry point end to end. Defects the
  test finds are fixed on the same branch.

## Sub-agents: main thread first

Do the work in the main thread. Delegate only for parallel work, a big read-only sweep, or an independent check. Brief
the agent with the facts already established, and keep PROD writes in the main thread.

| Agent | Use it for | Writes |
|---|---|---|
| `prod-readonly-investigator` | A big read-only sweep, or one running in parallel | nothing |
| `change-tester` | A repository change, before its pull request and again before a rollout | tests and fixes on the feature branch |
