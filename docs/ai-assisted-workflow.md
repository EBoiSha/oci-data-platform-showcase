# AI-assisted operations: guards and rules

An AI coding agent (Claude Code) supports diagnosis, release packages, backfills and migrations. The
setup in [`ai-workflow/`](../ai-workflow) keeps that work inside a fixed scope, partly through a hook and partly through written rules.

## Enforced by the hook `edp_guard.py`

| Guard | What happens |
|---|---|
| Credential-like files (keys, wallets, `.env`, password lists) | Reading or printing them is denied; a search or a script that names one needs approval |
| `git push` to `main` / `master`, `--all`, `--mirror` | Denied |
| Database write with no known connection, or right after leaving PROD | Denied until the session's database name is checked |
| Database write on a production or an unclassified connection | Forced permission prompt |
| New package folder outside the session's scope card | Denied |

The hook matches names and SQL text. It is a guard against mistakes, not a security boundary: database grants, branch
protection and IAM are.

## Written rules

- **PROD writes need an explicit go, per batch.** The agent prepares the scripts, the test plan and the rollback, and
  the user confirms the named batch. `PROD_WRITE_CONFIRMATION = "ask"` (the default here) also forces a prompt per
  statement; `"chat"` relies on the confirmation in the conversation alone.
- **Independent testing before a pull request.** The `change-tester` sub-agent gives a READY verdict first.
- **One problem per session.** A scope card (task, "done when", in scope) is shown on every prompt by a second hook, so
  long sessions do not drift. Side findings are parked, not chased.

## Pieces

| Path | What it does |
|---|---|
| `ai-workflow/CLAUDE.md` | Standing rules, shortened |
| `.claude/hooks/edp_guard.py` | The guards above |
| `.claude/hooks/scope_card.py` | Shows the scope card on every prompt and after compaction |
| `.claude/skills/scope`, `park` | Show or change the scope card; move a side finding to the backlog |
| `.claude/agents/` | Read-only PROD investigation; change testing |

## How a typical change runs

1. Read-only diagnosis on PROD (dictionary, audit tables, ASH / SQL Monitor).
2. Package: scripts with guards (database name, role, row-count predictions), backups, rollback, test plan.
3. Rehearsal on the test environment or a scratch copy.
4. Go in the conversation, run batch by batch, compare with the predictions.
5. Check the next night's run, then close the scope card.
