#!/usr/bin/env python3
"""EDP guardrail hook for Claude Code (PreToolUse / PostToolUse).

Four guards, one script:
  1. Credential files  - never let a tool print a file that may hold secrets, so that they reach
                         neither the model's context nor a log.
  2. git push to main  - feature branches only; main/master is reached through PRs.
  3. Database writes   - a write through the SQLcl MCP is refused when the connection is unknown, or
                         when the session may still be on PROD after a switch.
                         A write on a connection known to be PROD or a source DB depends on
                         PROD_WRITE_CONFIRMATION: "ask" (the default) forces a permission prompt, for
                         the SQLcl CLI as well; "chat" relies on the go given in the conversation.
                         Reads always pass.
  4. Package folders   - a new package folder must be listed in the session's scope card.

Decisions: "deny" = blocked outright, "ask" = forced permission prompt (even in auto
mode). Anything else prints nothing and the normal permission flow decides.
The script never opens a credential file; it only matches names.
"""
import json
import os
import re
import subprocess
import sys
import time

# --------------------------------------------------------------------------- config
SENSITIVE_NAME = re.compile(
    r"""(?ix)
    (?:^|[\\/])(?:
        [^\\/]*\.(?:key|pem|p12|pfx|jks|sso|ppk)            # keys, wallets, keystores
      | id_(?:rsa|dsa|ecdsa|ed25519)(?:\.pub)?               # ssh keys
      | \.credentials\.json                                  # Claude's own login
      | creds[^\\/]*\.(?:txt|csv|json|ya?ml|ini)              # creds.txt, creds(1).txt, creds_app.csv
      | [^\\/]*\.creds                                       # prod.creds
      | [^\\/]*_creds\.(?:txt|csv|json)                      # app_creds.txt
      | [^\\/]*credentials[^\\/]*\.(?:txt|csv|json|env|ya?ml|ini)
      | [^\\/]*\.env                                         # app.env (not .env.example)
      | \.env
      | [^\\/]*passwords?[^\\/]*\.(?:txt|csv|json)            # passwords.txt
      | [^\\/]*secrets[^\\/]*\.(?:sh|txt|env|json|ya?ml)      # secrets.sh
      | wallet[^\\/]*\.(?:zip|b64|txt)
      | connections\.json
      | profiles\.yml                                        # dbt profiles (passwords)
    )$
    """
)
# Paths matched as a whole (directory-level secrets)
SENSITIVE_PATH = re.compile(r"(?i)(?:^|[\\/])(?:creds[\\/]|\.ssh[\\/]id_)")
# Not secret even though the name matches
NOT_SENSITIVE = re.compile(r"(?i)\.(?:example|sample|template)$|\.py$|\.pyc$")

# Shell verbs that print file content -> deny.  Search verbs -> ask (narrow pattern only).
PRINT_VERBS = r"cat|head|tail|less|more|type|gc|get-content|sed|awk|strings|xxd|od|hexdump|base64|nl|tac|bat|cut|sort|uniq|diff|cmp|certutil|openssl|keytool|import-csv|get-item|select-object|format-hex"
INTERP_VERBS = r"python3?|py|node|perl|ruby|pwsh|powershell|bash|sh"
SEARCH_VERBS = r"grep|egrep|fgrep|rg|findstr|select-string|sls"

# DB connections: protected = writes must be confirmed by the user.
PROTECTED_CONN = re.compile(r"(?i)prod|core_|erp|^core$")
OPEN_CONN = re.compile(r"(?i)sit|dev|uat")  # writes run without a prompt

# How writes on PROD/source connections are confirmed:
#   "chat" = the user confirms each batch in the conversation by pasting a prepared prompt; the hook
#            stays silent for protected writes (wrong-DB checks still apply).
#   "ask"  = the hook forces a permission prompt per statement.
PROD_WRITE_CONFIRMATION = "ask"

READ_VERBS = {
    "select", "with", "explain", "desc", "describe", "show", "set", "prompt", "spool",
    "column", "col", "conn", "connect", "disconnect", "info", "info+", "ddl", "help", "history",
    "timing", "var", "variable", "print", "define", "def", "undefine", "whenever", "format",
    "ttitle", "btitle", "break", "compute", "clear", "pause", "rollback", "alias", "sqlformat",
    "cd", "pwd", "ls", "version", "repeat", "watch", "exit", "quit",
}

LINE_CMDS = READ_VERBS - {"select", "with", "explain", "rollback"} | {"start", "@@"}

# Session-only statements that change no data (checked after comments/literals are stripped).
_DML_WORDS = r"insert|update|delete|merge|truncate|drop|create|alter|grant|revoke|commit|execute\s+immediate|dbms_scheduler|dbms_stats|dbms_cloud|dbms_redefinition"
SESSION_ONLY = re.compile(
    r"""(?isx)^(?:
        (?:exec|execute)\s+dbms_metadata\.set_transform_param\s*\(.*
      | (?:exec|execute)\s+dbms_output\.(?:enable|disable|put_line)\s*\(.*
      | (?:exec|execute)\s+dbms_application_info\.set_\w+\s*\(.*
      | (?:exec|execute)\s+dbms_session\.set_identifier\s*\(.*
      | delete\s+(?:from\s+)?plan_table(?:\s+where\b.*)?
      | (?:exec|execute)\s+:\w+\s*:=\s*(?:(?!\b(?:""" + _DML_WORDS + r""")\b).)*
    )$"""
)

STATE_DIR = os.environ.get(
    "EDP_GUARD_STATE_DIR",
    os.path.join(os.path.dirname(os.path.abspath(__file__)), ".state"),
)


# --------------------------------------------------------------------------- output
def decide(decision, reason, event="PreToolUse"):
    print(json.dumps({
        "hookSpecificOutput": {
            "hookEventName": event,
            "permissionDecision": decision,
            "permissionDecisionReason": reason,
        }
    }))
    sys.exit(0)


# --------------------------------------------------------------------------- 1. credential files
def is_sensitive(path):
    if not path:
        return False
    p = str(path).strip().strip("'\"")
    if NOT_SENSITIVE.search(p):
        return False
    return bool(SENSITIVE_NAME.search(p) or SENSITIVE_PATH.search(p))


def check_file_tool(tool, ti):
    path = ti.get("file_path") or ti.get("notebook_path") or ti.get("path") or ""
    if not is_sensitive(path):
        return
    if tool == "Grep":
        decide("ask", f"Credential-like file ({os.path.basename(path)}): grep only with a narrow "
                      "pattern that cannot match secret lines.")
    decide("deny", f"Blocked: {os.path.basename(path)} may hold credentials. Secrets must not "
                   "reach the model's context. Query live state from the DB/OCI instead, "
                   "or grep a narrow non-secret pattern.")


def shell_tokens(cmd):
    return re.findall(r"""'[^']*'|"[^"]*"|[^\s|;&<>()]+""", cmd)


def check_shell_files(cmd):
    sens = [t.strip("'\"") for t in shell_tokens(cmd) if is_sensitive(t.strip("'\""))]
    if not sens:
        return
    names = ", ".join(sorted({os.path.basename(s) for s in sens}))
    # Input redirected from the file into anything (e.g. `python - < key.pem`)
    if re.search(r"<\s*\S*(" + "|".join(re.escape(os.path.basename(s)) for s in sens) + ")", cmd):
        decide("deny", f"Blocked: input redirected from credential-like file(s) {names}.")
    # Split into simple commands and look at the verb of each segment that names the file.
    for seg in re.split(r"\|\||&&|[|;&\n]", cmd):
        if not any(s in seg for s in sens):
            continue
        verb = (seg.strip().split() or [""])[0].lower()
        verb = os.path.basename(verb).removesuffix(".exe")
        if re.fullmatch(PRINT_VERBS, verb) or re.search(r"(?i)\b(get-content|cat|type)\b", seg):
            decide("deny", f"Blocked: command would print credential-like file(s) {names}.")
        if re.fullmatch(INTERP_VERBS, verb):
            decide("ask", f"Script/interpreter call names credential-like file(s) {names}: approve only if "
                          "the script uses the file without printing it.")
        if re.fullmatch(SEARCH_VERBS, verb):
            decide("ask", f"Searching credential-like file(s) {names}: make sure the pattern cannot "
                          "match secret lines.")


# --------------------------------------------------------------------------- 2. git push to main
PROTECTED_BRANCH = r"(?:main|master)"


def current_branch(repo_dir):
    try:
        out = subprocess.run(["git", "-C", repo_dir, "branch", "--show-current"],
                             capture_output=True, text=True, timeout=10)
        return out.stdout.strip()
    except Exception:
        return ""


def check_git_push(cmd, cwd):
    if not re.search(r"\bgit\b[^|;&]*\bpush\b", cmd):
        return
    for seg in re.split(r"\|\||&&|[|;&\n]", cmd):
        m = re.search(r"\bgit\b(?P<pre>[^|;&]*?)\bpush\b(?P<args>.*)", seg)
        if not m:
            continue
        args = [a for a in m.group("args").split() if not re.search(r"[<>]", a) and not a.isdigit()]
        if any(a in ("--all", "--mirror") for a in args):
            decide("deny", "Blocked: git push --all/--mirror would update main. Push the feature branch only.")
        refspecs = [a for a in args if not a.startswith("-")][1:]  # drop the remote name
        if refspecs and all(r.split(":")[-1].lstrip("+") == "HEAD" for r in refspecs):
            refspecs = []  # `git push origin HEAD` == push the current branch
        for r in refspecs:
            dst = r.split(":")[-1].lstrip("+")
            if re.fullmatch(rf"(?:refs/heads/)?{PROTECTED_BRANCH}", dst):
                decide("deny", "Blocked: never push to main/master. Push the feature branch and open a PR.")
        if not refspecs:
            # Bare `git push` / `git push origin`: resolve the repo dir and its current branch.
            repo = cwd
            cds = re.findall(r"\bcd\s+(\"[^\"]+\"|'[^']+'|\S+)", cmd[: max(cmd.find(seg), 0)])
            if cds:
                repo = cds[-1].strip("'\"")
            cflag = re.search(r"-C\s+(\"[^\"]+\"|'[^']+'|\S+)", m.group("pre"))
            if cflag:
                repo = cflag.group(1).strip("'\"")
            if not os.path.isabs(repo):
                repo = os.path.join(cwd, repo)
            br = current_branch(repo)
            if re.fullmatch(PROTECTED_BRANCH, br or ""):
                decide("deny", f"Blocked: current branch in {repo} is '{br}'. Never push main; "
                               "create a feature branch first.")


# --------------------------------------------------------------------------- 3. protected DB writes
def strip_sql(text):
    """Remove comments and string literals (incl. q'[...]') so keywords inside them don't count."""
    out, i, n = [], 0, len(text)
    closers = {"[": "]", "(": ")", "{": "}", "<": ">"}
    free_text_line = re.compile(r"[ \t]*(?:prompt|pro|rem|remark)\b", re.I)
    while i < n:
        c = text[i]
        # PROMPT / REM lines are free text (may hold ';' or apostrophes): treat like a comment line
        if (i == 0 or text[i - 1] == "\n") and free_text_line.match(text, i):
            j = text.find("\n", i)
            i = n if j < 0 else j
            out.append(";")
            continue
        if text.startswith("--", i):
            j = text.find("\n", i)
            i = n if j < 0 else j
            continue
        if text.startswith("/*", i):
            j = text.find("*/", i + 2)
            i = n if j < 0 else j + 2
            out.append(" ")
            continue
        if c in "qQ" and i + 2 < n and text[i + 1] == "'":
            d = text[i + 2]
            close = closers.get(d, d) + "'"
            j = text.find(close, i + 3)
            i = n if j < 0 else j + 2
            out.append("''")
            continue
        if c == "'":
            j = i + 1
            while j < n:
                if text[j] == "'" and j + 1 < n and text[j + 1] == "'":
                    j += 2
                    continue
                if text[j] == "'":
                    break
                j += 1
            i = j + 1
            out.append("''")
            continue
        out.append(c)
        i += 1
    return "".join(out)


def statements(text):
    body = strip_sql(text)
    parts = [p.strip() for p in re.split(r";|^\s*/\s*$", body, flags=re.M) if p.strip()]
    # SQLcl commands (conn, set, spool, @file, ...) end at the newline, not at ';'
    out = []
    while parts:
        p = parts.pop(0)
        first = p.split()[0].lower()
        if (first in LINE_CMDS or first.startswith("@")) and "\n" in p:
            head, rest = p.split("\n", 1)
            out.append(head.strip())
            if rest.strip():
                parts.insert(0, rest.strip())
        else:
            out.append(p)
    return out


def classify_sql(text, base_dir=None, depth=0):
    """Return (is_write, first_offending_statement)."""
    for st in statements(text):
        first = st.split()[0].lower()
        if first.startswith("@") or first == "start":
            ref = st.split()[0][1:].lstrip("@") if first.startswith("@") else (st.split() + [""])[1]
            ref = ref.strip("'\"")
            path = ref if os.path.isabs(ref) else os.path.join(base_dir or os.getcwd(), ref)
            if not path.lower().endswith(".sql") and not os.path.exists(path):
                path += ".sql"
            if depth < 3 and os.path.isfile(path) and not is_sensitive(path):
                with open(path, encoding="utf-8", errors="replace") as fh:
                    w, s = classify_sql(fh.read(), os.path.dirname(path), depth + 1)
                if w:
                    return True, f"{ref} -> {s}"
                continue
            return True, f"{st[:60]} (script not found, cannot verify it is read-only)"
        if first == "alter" and re.match(r"(?is)alter\s+session\b", st):
            continue
        if SESSION_ONLY.match(st):
            continue
        if first in READ_VERBS:
            continue
        return True, st[:120]
    return False, ""


def state_path(session):
    os.makedirs(STATE_DIR, exist_ok=True)
    return os.path.join(STATE_DIR, f"sqlcl_{re.sub(r'[^A-Za-z0-9_-]', '_', session or 'nosession')}.json")


def load_state(session):
    try:
        with open(state_path(session), encoding="utf-8") as fh:
            return json.load(fh)
    except Exception:
        return {"conn": None, "verified": False, "tainted": False}


def save_state(session, st):
    st["updated"] = time.strftime("%Y-%m-%dT%H:%M:%S")
    with open(state_path(session), "w", encoding="utf-8") as fh:
        json.dump(st, fh)


def note_connect(session, name):
    st = load_state(session)
    if st.get("conn") and PROTECTED_CONN.search(st["conn"]):
        st["tainted"] = True  # we were on a protected DB; a silent connect no-op could keep us there
    st["conn"], st["verified"] = name, False
    if PROTECTED_CONN.search(name or ""):
        st["tainted"] = True
    save_state(session, st)


def inline_connect(text):
    m = None
    for m in re.finditer(r"(?im)^\s*conn(?:ect)?\s+(?:-name\s+)?(?:-\S+\s+)*([A-Za-z0-9_.$-]+)", text):
        pass
    return m.group(1) if m else None


def check_sqlcl(session, ti):
    text = ti.get("sqlcl") or ""
    if not text.strip():
        decide("deny", "sqlcl_run called without the `sqlcl` argument - it would silently no-op. "
                       "Put the statement in `sqlcl`.")
    name = inline_connect(text)
    if name:
        note_connect(session, name)
    is_write, offending = classify_sql(text)
    if not is_write:
        return
    st = load_state(session)
    conn = st.get("conn")
    if not conn:
        decide("deny", "DB write with no tracked connection in this session (cannot tell if this is PROD). "
                       "Call the SQLcl `connect` tool for the intended connection, run "
                       "SELECT SYS_CONTEXT('USERENV','DB_NAME') FROM dual, then retry. "
                       f"Statement: {offending}")
    if PROTECTED_CONN.search(conn):
        if PROD_WRITE_CONFIRMATION == "ask":
            decide("ask", f"WRITE on protected connection '{conn}' (PROD/source). Needs the user's explicit "
                          f"go for this batch. First statement: {offending}")
        return
    if st.get("tainted") and not st.get("verified"):
        decide("deny", f"Session was on a PROD/source DB before switching to '{conn}', and SQLcl connect can "
                       "silently stay on the old DB. Run SELECT SYS_CONTEXT('USERENV','DB_NAME') FROM dual "
                       f"as its own sqlcl_run call (it auto-verifies the session), then retry. Statement: {offending}")
    if not OPEN_CONN.search(conn):
        decide("ask", f"DB write on unclassified connection '{conn}': {offending}")


def post_sqlcl(session, ti, resp):
    """After a DB_NAME probe, record which DB we really are on."""
    text = ti.get("sqlcl") or ""
    if not re.search(r"(?i)sys_context\s*\(\s*'userenv'\s*,\s*'db_name'\s*\)", text):
        return
    out = json.dumps(resp) if not isinstance(resp, str) else resp
    st = load_state(session)
    if re.search(r"(?i)prod|\bcore\b|erp", out):
        st["verified"] = False
        st["conn"] = (st.get("conn") or "") + "?actual=PROD"
    elif re.search(r"(?i)sit|dev|uat", out):
        st["verified"] = True
    save_state(session, st)


SQL_CLI = re.compile(r"(?i)(?:^|[\s/;&|({])(?:sql|sqlplus)(?:\.exe)?\s+(?:-|/)")


def _shell_vars(cmd):
    out = {}
    for m in re.finditer(r"(?:^|[\s;&(])(?:export\s+)?([A-Za-z_]\w*)=('[^']*'|\"[^\"]*\"|[^\s;&|]+)", cmd):
        out[m.group(1)] = m.group(2).strip("'\"")
    return out


def _expand(s, env):
    s = re.sub(r"\$\{(\w+)\}|\$(\w+)", lambda m: env.get(m.group(1) or m.group(2), m.group(0)), s)
    return s.strip("'\"")


def _heredocs(cmd, env):
    """{expanded target path or None: body} for `cat > X <<'TAG' ... TAG` and bare `<<'TAG'` bodies."""
    docs = {}
    for m in re.finditer(r"(?:cat\s*>{1,2}\s*(\S+)\s*)?<<-?\s*['\"]?(\w+)['\"]?[^\n]*\n(.*?)\n\s*\2\b", cmd, re.S):
        target = _expand(m.group(1), env) if m.group(1) else None
        docs[target] = docs.get(target, "") + "\n" + m.group(3)
    return docs


def check_sql_cli(cmd, cwd):
    if not SQL_CLI.search(cmd):
        return
    m = re.search(r"(?i)-name\s+(\S+)", cmd) or re.search(r"@(\S+_(?:high|low|medium|tp))\b", cmd)
    conn = m.group(1).strip("'\"") if m else ""
    if not PROTECTED_CONN.search(conn) or PROD_WRITE_CONFIRMATION != "ask":
        return
    env = _shell_vars(cmd)
    docs = _heredocs(cmd, env)
    cds = re.findall(r"\bcd\s+(\"[^\"]+\"|'[^']+'|[^\s;&|]+)", cmd)
    base = _expand(cds[-1], env) if cds else cwd
    if not os.path.isabs(base):
        base = os.path.join(cwd, base)
    scripts = re.findall(r"(?<![\w.-])@{1,2}(\"[^\"]+\.sql\"|'[^']+\.sql'|[^\s'\"|;&]+\.sql)", cmd)
    if scripts:
        for s in scripts:
            ref = _expand(s, env)
            path = ref if os.path.isabs(ref) else os.path.join(base, ref)
            body = None
            for tgt, b in docs.items():  # script written by this same command wins over the file on disk
                if tgt and (os.path.normcase(os.path.basename(tgt)) == os.path.normcase(os.path.basename(ref))):
                    body = b
            if body is None and os.path.isfile(path) and not is_sensitive(path):
                with open(path, encoding="utf-8", errors="replace") as fh:
                    body = fh.read()
            if body is None:
                decide("ask", f"SQLcl CLI on protected connection '{conn}': script {ref} not found, cannot verify.")
            w, off = classify_sql(body, os.path.dirname(path))
            if w:
                decide("ask", f"SQLcl CLI WRITE on protected connection '{conn}' via {os.path.basename(ref)}: {off}")
        return
    inline = docs.get(None)
    if inline is None:
        em = re.search(r"(?i)(?:echo|printf)\s+(\"[^\"]*\"|'[^']*')\s*\|[^|]*?(?:sql|sqlplus)(?:\.exe)?\s+-", cmd)
        inline = em.group(1).strip("'\"").replace("\\n", "\n") if em else None
    if inline is not None:
        w, off = classify_sql(inline, base)
        if not w:
            return
        decide("ask", f"SQLcl CLI WRITE on protected connection '{conn}' (inline): {off}")
    decide("ask", f"SQLcl CLI on protected connection '{conn}' - cannot see the SQL it runs; confirm it is "
                  "read-only or approved for this batch.")


# --------------------------------------------------------------------------- 4. new package folders vs scope card
# A new package folder may only be created when the session's scope card lists it under "## In scope"
#: one work package
# per session; new packages need the user's explicit add.
PKG_ROOT = re.compile(
    r"(?i)(?P<root>.*?[\\/]EDP[\\/](?:Release_Scripts[\\/](?:PROD|SIT)|Maintenance[\\/](?:PROD|SIT)|Fixes))"
    r"[\\/](?P<pkg>[^\\/*?\"'<>|]+)[\\/]"
)
SHELL_WRITE = re.compile(
    r"(?i)(?:^|[\s;&|(])(?:mkdir|md|new-item|ni|cp|copy|copy-item|mv|move|move-item|tee|out-file|set-content|"
    r"add-content|touch|install)\b|(?<![0-9&>])>(?!&)"   # `2>/dev/null`, `2>&1` are not writes
)


def win_path(p):
    """`/c/Users/...` -> `c:/Users/...` so os.path works on Windows."""
    p = str(p).strip().strip("'\"")
    m = re.match(r"^/([A-Za-z])/(.*)$", p)
    return f"{m.group(1)}:/{m.group(2)}" if m else p


def scope_card_path(session):
    safe = re.sub(r"[^A-Za-z0-9_-]", "_", session or "nosession")
    return os.path.join(STATE_DIR, f"scope_{safe}.md")


def in_scope_section(session):
    """Text of the card's '## In scope' section, '' if the card has none, None if there is no card."""
    try:
        with open(scope_card_path(session), encoding="utf-8", errors="replace") as fh:
            card = fh.read()
    except OSError:
        return None
    m = re.search(r"(?ims)^##\s*In scope\s*$(.*?)(?=^##\s|\Z)", card)
    return m.group(1) if m else ""


def new_package(path, is_file):
    """(root, pkg) if `path` lies inside a package folder that does not exist yet.
    For a file tool only the directory part counts; a shell token may itself be the folder."""
    p = win_path(path).replace("\\", "/")
    p = p.rsplit("/", 1)[0] if is_file and "/" in p else p
    m = PKG_ROOT.match(p + "/")
    if not m:
        return None
    root, pkg = m.group("root"), m.group("pkg")
    if os.path.isdir(os.path.join(root, pkg)):
        return None
    return root, pkg


def check_new_package(session, paths, is_file=False):
    for p in paths:
        hit = new_package(p, is_file)
        if not hit:
            continue
        root, pkg = hit
        scope = in_scope_section(session)
        card = scope_card_path(session)
        if scope is None:
            decide("deny", f"New package folder '{pkg}' under {root}, but this session has no scope card. Write "
                           f"the card first ({card}; sections: Status: OPEN, ## Task, ## Done when, ## In scope, "
                           "## Steps, ## Pending gos, ## Parked), then ask the user whether this package belongs to "
                           "the session's task. Rules: CLAUDE.md 'Session scope'.")
        if pkg.lower() not in scope.lower():
            decide("deny", f"New package folder '{pkg}' is not in this session's scope card ({card}, ## In scope). "
                           "Do not create it on your own. If it is needed for this task's Done when, ask the user "
                           "with a copy-paste prompt to add it to ## In scope; otherwise /park it (one backlog "
                           "line). Only after they add it, list it under ## In scope and retry.")


def shell_package_paths(cmd, cwd):
    """Best effort: package-folder paths named by a shell command that writes something."""
    if not SHELL_WRITE.search(cmd):
        return []
    cds = re.findall(r"\bcd\s+(\"[^\"]+\"|'[^']+'|[^\s;&|]+)", cmd)
    base = win_path(cds[-1]) if cds else cwd
    if not os.path.isabs(base):
        base = os.path.join(cwd, base)
    out = []
    for t in (x.strip("'\"") for x in shell_tokens(cmd)):
        if not re.search(r"(?i)Release_Scripts|Maintenance|Fixes", t):
            continue
        p = win_path(t)
        if not re.match(r"^[A-Za-z]:|^[\\/]", p):
            p = os.path.normpath(os.path.join(base, p))
        if PKG_ROOT.match(p.replace("\\", "/") + "/"):
            out.append(p)
    return out


# --------------------------------------------------------------------------- main
def main():
    data = json.load(sys.stdin)
    event = data.get("hook_event_name", "PreToolUse")
    tool = data.get("tool_name", "")
    ti = data.get("tool_input", {}) or {}
    session = data.get("session_id", "")
    cwd = data.get("cwd") or os.getcwd()

    if event == "PostToolUse":
        if tool.endswith("__sqlcl_run"):
            post_sqlcl(session, ti, data.get("tool_response"))
        return

    if tool in ("Read", "Edit", "Write", "NotebookEdit", "Grep"):
        check_file_tool(tool, ti)
        if tool in ("Write", "Edit", "NotebookEdit"):
            check_new_package(session, [ti.get("file_path") or ti.get("notebook_path") or ""], is_file=True)
    elif tool in ("Bash", "PowerShell"):
        cmd = ti.get("command", "")
        check_shell_files(cmd)
        check_git_push(cmd, cwd)
        check_sql_cli(cmd, cwd)
        check_new_package(session, shell_package_paths(cmd, cwd))
    elif tool.endswith("__connect") and "sqlcl" in tool:
        note_connect(session, ti.get("connection_name", ""))
    elif tool.endswith("__sqlcl_run"):
        check_sqlcl(session, ti)


if __name__ == "__main__":
    try:
        main()
    except SystemExit:
        raise
    except Exception as exc:  # never crash silently; the hook entry decides fail-open/closed
        print(f"edp_guard error: {exc!r}", file=sys.stderr)
        sys.exit(1)
