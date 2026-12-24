"""DAG edp_vm_reload: parameter checks, vm_reload.py command line, summary parsing, DAG shape (needs Airflow)."""
import importlib.util
import json
import pathlib

import pytest

pytest.importorskip("airflow")
from airflow.sdk.exceptions import AirflowFailException  # noqa: E402

PATH = pathlib.Path(__file__).resolve().parents[1] / "dags" / "edp_vm_reload.py"
_spec = importlib.util.spec_from_file_location("edp_vm_reload", PATH)
vr = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(vr)


def test_params_normalised():
    t, w, m, s = vr.check_params({"tables": [" RAW_APP_CORE.A ", "DAILY_04:30_B.RAW_APP_CORE.B", ""],
                                  "where": " 1=1 ", "mode": None, "slice": ""})
    assert t == ["RAW_APP_CORE.A", "DAILY_04:30_B.RAW_APP_CORE.B"] and w == "1=1" and m == "scratch" and s is None
    assert vr.check_params({"tables": "A, B C", "where": "X > 1"})[0] == ["A", "B", "C"]


@pytest.mark.parametrize("params,msg", [
    ({"tables": [], "where": "1=1"}, "tables"),
    ({"tables": ["A; DROP"], "where": "1=1"}, "not a table name"),
    ({"tables": ["A.B.C.D"], "where": "1=1"}, "not a table name"),
    ({"tables": ["A"], "where": "  "}, "where: required"),
    ({"tables": ["A"], "where": "1=1; DELETE X"}, "no ';'"),
    ({"tables": ["A"], "where": "1=1", "mode": "full"}, "mode"),
    ({"tables": ["A"], "where": "1=1", "slice": "2026-12-16"}, "slice"),
])
def test_bad_params_fail(params, msg):
    with pytest.raises(AirflowFailException, match=msg):
        vr.check_params(params)


def test_command_lines():
    base = [vr.RT_PYTHON, "-I", "/opt/vm_backfill/vm_reload.py", "A", "B", "--where", "X >= DATE '2026-12-01'",
            "--config", "/c.json"]
    assert vr.reload_args(["A", "B"], "X >= DATE '2026-12-01'", "scratch", None, "/c.json") == base
    assert vr.reload_args(["A", "B"], "X >= DATE '2026-12-01'", "live", "2026-12-16-13-00-00", "/c.json") == \
        base + ["--live", "--confirm", "--slice", "2026-12-16-13-00-00"]
    assert vr.reload_args(["A", "B"], "X >= DATE '2026-12-01'", "live_delta_only", None, "/c.json") == \
        base + ["--live", "--confirm", "--no-raw"]
    assert vr.reload_args(["A", "B"], "X >= DATE '2026-12-01'", "live", None, "/c.json", resolve_only=True) == \
        base + ["--resolve-only"]


def _out(rows, tables=()):
    return "\n".join(["RESOLVED {}"] + ["TABLE " + json.dumps(t) for t in tables] +
                     ["logs: /tmp/x", "VMBF_RELOAD " + json.dumps(rows)])


def test_summary_takes_detail_from_table_lines():
    out = _out([{"table": "A", "status": "OK"}, {"table": "B", "status": "FAILED extract"}],
               [{"table": "A", "status": "OK"}, {"table": "B", "status": "FAILED extract", "detail": "ORA-00942"}])
    s = vr.summary_of(out)
    assert vr.problems_of(s) == ["B: FAILED extract ORA-00942"]


def test_delta_only_counts_as_ok_and_missing_summary_fails():
    assert vr.problems_of([{"table": "A", "status": "DELTA WRITTEN (RAW skipped)"}]) == []
    with pytest.raises(AirflowFailException, match="no VMBF_RELOAD"):
        vr.summary_of("Traceback ...")


def test_resolve_only_lists_refused():
    assert vr.problems_of([], resolve_only=True) == []
    assert vr.problems_of([{"table": "X", "status": "REFUSED", "detail": "no RAW row"}], resolve_only=True) == \
        ["X: REFUSED no RAW row"]


def test_dag_shape():
    dag = vr.dag
    assert dag.schedule is None or str(dag.timetable.summary).lower() in ("none", "never")
    assert dag.max_active_runs == 1 and not dag.catchup
    assert dag.get_task("resolve").downstream_task_ids == {"reload"}
    assert set(dag.params.keys()) == {"tables", "where", "mode", "slice"}
    assert dag.params.get_param("mode").value == "scratch"
    assert all(t.retries == 0 for t in dag.tasks)


def test_config_has_no_secret_and_no_sudo():
    text = json.dumps(vr.BASE_CONFIG).lower()
    assert "password" not in text and "sudo" not in text


def test_sql_server_sources_use_env_files():
    src = vr.BASE_CONFIG["sources"]
    for db in ("CRM_DB", "PHONE_DB", "callcenter_db"):
        assert src[db] == {"login": "mssql_env", "env_file": f"/etc/edp/mssql/{db}.env", "env_prefix": "MSSQL_",
                           "expect_db": db}
    assert src["core-standby.acme.example"]["login"] == "realtime_env"


def test_erp_source_uses_vault_secret():
    erp = vr.BASE_CONFIG["sources"]["ERPDB"]
    assert erp["login"] == "vault" and erp["user"] == "EDPUSER" and erp["expect_db"] == "ERPDB"
    assert erp["dsn"].endswith("/ERPDB") and erp["secret"].startswith("ocid1.vaultsecret.")
