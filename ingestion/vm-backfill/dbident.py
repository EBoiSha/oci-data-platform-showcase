"""One database identity for every session the VM tools open: edp_tools.

Every connection from vm_reload / vm_extract / vm_raw_remake (and ad-hoc Run Command SQL that imports this module)
shows up in V$SESSION and UNIFIED_AUDIT_TRAIL as
  PROGRAM / CLIENT_PROGRAM_NAME = edp_tools   (thin mode, set at logon)
  OSUSER  / OS_USERNAME         = edp_tools   (thin mode, set at logon)
  CLIENT_IDENTIFIER             = edp_tools   (sent with the first call after logon)
  MODULE                        = edp_tools
  ACTION                        = the tool name (vm_reload, vm_extract, ...) or edp_tools
The identity marks the tooling, not who started it: a person, a DAG and a coding agent all show up the same way.
MACHINE stays the real host, so the session can still be traced to the VM. The DB user does not change (ETLUSER);
thick-mode sessions (source DBs through the Instant Client) cannot change PROGRAM/OSUSER, only the last three.

Ad-hoc use on the VM:
    import sys; sys.path.insert(0, '/opt/vm_backfill'); import dbident
    c = dbident.connect(user=..., password=..., dsn='edpprod_high', config_dir=W, wallet_location=W, wallet_password=...)
"""
from __future__ import annotations

import os
import sys

IDENT = "edp_tools"


def _action(action):
    if action:
        return str(action)[:32]
    tool = os.path.splitext(os.path.basename(sys.argv[0] or ""))[0]
    return tool[:32] if tool and tool != "-" else IDENT


def logon_params() -> dict:
    """Thin-mode logon attributes (python-oracledb >= 2.5)."""
    return {"program": IDENT, "osuser": IDENT, "driver_name": IDENT}


def tag(conn, action=None):
    """Session attributes; work in thin and thick mode."""
    conn.client_identifier = IDENT
    conn.module = IDENT
    conn.action = _action(action)
    return conn


def connect(action=None, **kw):
    import oracledb
    if oracledb.is_thin_mode():
        for k, v in logon_params().items():
            kw.setdefault(k, v)
    return tag(oracledb.connect(**kw), action)
