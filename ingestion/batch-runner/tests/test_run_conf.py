"""Run-level Spark settings that batch_test.py start sends with every Data Flow run (scripts/run_conf.py).

The CreateRun body is {application configuration, **run conf}, so a key in the run conf replaces the application's
value. The parquet *InWrite rebase modes must be LEGACY (same as the PROD DI tasks and the 0.3.x applications): the ADW external tables read parquet dates before 1582-10-15 in the Julian calendar. *InRead stay
CORRECTED. Here start() runs as a dry run (no --confirm) with the OCI clients replaced by fakes, so nothing is called.
"""
import contextlib
import importlib.util
import io
import json
import pathlib
import sys
import types

import pytest

SCRIPTS = pathlib.Path(__file__).resolve().parent.parent / "scripts"
sys.path.insert(0, str(SCRIPTS))
import run_conf  # noqa: E402

POOL_PROD02 = "ocid1.dataflowpool.oc1.eu-frankfurt-1.exampleuniqueid"
WRITE_KEYS = ("spark.sql.parquet.int96RebaseModeInWrite", "spark.sql.parquet.datetimeRebaseModeInWrite")
READ_KEYS = ("spark.sql.parquet.int96RebaseModeInRead", "spark.sql.parquet.datetimeRebaseModeInRead")
APP_CONF = {k: "CORRECTED" for k in WRITE_KEYS + READ_KEYS} | {"spark.app.setting": "kept"}


def test_parity_conf_writes_legacy_and_reads_corrected():
    assert {k: run_conf.NIGHTLY_PARITY_CONF[k] for k in WRITE_KEYS} == dict.fromkeys(WRITE_KEYS, "LEGACY")
    assert {k: run_conf.NIGHTLY_PARITY_CONF[k] for k in READ_KEYS} == dict.fromkeys(READ_KEYS, "CORRECTED")
    assert run_conf.NIGHTLY_PARITY_CONF["spark.serializer"] == "org.apache.spark.serializer.KryoSerializer"
    for other in (run_conf.RUN_CONF, run_conf.THREADED_CONF, run_conf.EXECUTOR_KEEPALIVE_CONF):
        assert not set(other) & set(WRITE_KEYS + READ_KEYS)       # nothing applied later puts CORRECTED back


class FakeDataFlow:
    def __init__(self, *args, **kwargs):
        self.posts = []

    def get(self, path):
        assert path == "/20200129/applications/app1", path
        return {"id": "app1", "poolId": POOL_PROD02, "configuration": dict(APP_CONF)}

    def post(self, path, body=None):
        self.posts.append(path)
        raise AssertionError(f"dry run must not POST {path}")


def _stub_modules(monkeypatch):
    rest = types.ModuleType("oci_rest_client")
    rest.OCIConfig = types.SimpleNamespace(from_file=lambda path: object())
    rest.OCIRestClient = object
    rest.OCIError = type("OCIError", (Exception,), {})
    store = types.ModuleType("object_storage_client")
    store.ObjectStorageClient = lambda cfg: object()
    flow = types.ModuleType("data_flow_client")
    flow.DataFlowClient = FakeDataFlow
    for module in (rest, store, flow):
        monkeypatch.setitem(sys.modules, module.__name__, module)


def start_body(monkeypatch, tmp_path, argv):
    """Loads batch_test.py with argv (VERSION is read at import), runs start() without --confirm, returns the body."""
    assert "--confirm" not in argv
    _stub_modules(monkeypatch)
    monkeypatch.setattr(sys, "path", list(sys.path))               # batch_test.py prepends the OCI_REST_API folder
    monkeypatch.setattr(sys, "argv", ["batch_test.py", *argv])
    spec = importlib.util.spec_from_file_location(f"batch_test_{tmp_path.name}", SCRIPTS / "batch_test.py")
    bt = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(bt)
    monkeypatch.setattr(bt, "find_app", lambda: {"id": "app1"})
    monkeypatch.setattr(bt, "active_runs_on_pool", lambda pool_id=None: [])

    class Morning(bt.datetime):                                    # backfills refuse to start after 18:00 local
        @classmethod
        def now(cls, tz=None):
            return bt.datetime(2026, 12, 2, 9, 0, 0, tzinfo=tz)

    monkeypatch.setattr(bt, "datetime", Morning)
    out = io.StringIO()
    with contextlib.redirect_stdout(out):
        bt.start()
    text = out.getvalue()
    assert text.rstrip().endswith("dry run — add --confirm")
    assert bt.DF.posts == []
    return json.loads(text[text.index("\n{") + 1:text.rindex("}") + 1])


def _job_dates(tmp_path):
    path = tmp_path / "job_dates.csv"
    path.write_text("job,load_dt\nDAILY_02_B.RAW_APP_CORE2.CASE_GROUPS,2026-11-20-00-00-00\n", encoding="utf-8")
    return str(path)


CASES = {
    "0.2.0": ["--version", "0.2.0", "--jobs", "A,B"],
    "0.3.0": ["--version", "0.3.0", "--jobs", "A", "--ingestion-version", "2.0.1", "--threads", "2"],
    "0.3.1": ["--version", "0.3.1", "--jobs", "A", "--ingestion-version", "2.0.1", "--postprocess-only",
              "--missed", "2026-11-20-00-00-00"],
    "0.3.3": ["--version", "0.3.3", "--ingestion-version", "2.0.1", "--postprocess-only", "--job-dates-file", "{csv}"],
}


@pytest.mark.parametrize("version", sorted(CASES))
def test_start_sends_legacy_writes_over_the_app_value(monkeypatch, tmp_path, version):
    argv = [a.replace("{csv}", _job_dates(tmp_path)) for a in CASES[version]]
    body = start_body(monkeypatch, tmp_path, argv)
    conf = body["configuration"]
    assert {k: conf[k] for k in WRITE_KEYS} == dict.fromkeys(WRITE_KEYS, "LEGACY")
    assert {k: conf[k] for k in READ_KEYS} == dict.fromkeys(READ_KEYS, "CORRECTED")
    assert conf["spark.app.setting"] == "kept"
    assert conf["spark.executor.extraJavaOptions"] == run_conf.EXECUTOR_KEEPALIVE_CONF["spark.executor.extraJavaOptions"]
    if "--postprocess-only" in argv:
        assert body["displayName"].startswith("BACKFILL_")


def test_version_010_keeps_the_app_value(monkeypatch, tmp_path):
    """0.1.0 never took the parity settings: its runs keep whatever the application has."""
    conf = start_body(monkeypatch, tmp_path, ["--version", "0.1.0", "--jobs", "A"])["configuration"]
    assert {k: conf[k] for k in WRITE_KEYS + READ_KEYS} == dict.fromkeys(WRITE_KEYS + READ_KEYS, "CORRECTED")


def test_explicit_conf_still_overrides(monkeypatch, tmp_path):
    argv = CASES["0.3.3"][:-1] + [_job_dates(tmp_path), "--conf", "spark.sql.parquet.datetimeRebaseModeInWrite=CORRECTED"]
    conf = start_body(monkeypatch, tmp_path, argv)["configuration"]
    assert conf["spark.sql.parquet.datetimeRebaseModeInWrite"] == "CORRECTED"
    assert conf["spark.sql.parquet.int96RebaseModeInWrite"] == "LEGACY"
