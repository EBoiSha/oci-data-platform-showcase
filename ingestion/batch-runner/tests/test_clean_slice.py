"""0.3.2 --clean-failed-slice / --clean-only: remove what an aborted Spark commit left in one slice, then (with
--postprocess-only) re-make it. Same harness as test_postprocess_only.py; the object store is a fake tree per slice
folder that the listing, the preflight and the deletes all share."""
import types

import pytest

import test_batch_runner as base
from test_batch_runner import RUN_NAME, TABLES, env  # noqa: F401  (fixture)
from test_postprocess_only import JOBS, MISSED, storage, uri

TEMP_PARQUET = "_temporary/0/task_20261111_0437_m_000077/part-00077-x.snappy.parquet"
TEMP_TREE = [("_temporary", False, 0), ("_temporary/0", False, 0),
             ("_temporary/0/task_20261111_0437_m_000077", False, 0), (TEMP_PARQUET, True, 20480)]
PARTIAL_TREE = [("part-00000-a.snappy.parquet", True, 100), ("part-00001-a.snappy.parquet", True, 100)] + TEMP_TREE
COMPLETE_TREE = [("part-00000-a.snappy.parquet", True, 100), ("_SUCCESS", True, 0)]
DELTA_TREE = [("part-00000-d.snappy.parquet", True, 500), ("_SUCCESS", True, 0)]


class FakeStore:
    """slice uri -> list of (relative path, is_file, size); None = folder absent."""

    def __init__(self):
        self.trees, self.quarantined, self.deleted = {}, [], []

    def tree(self, u):
        t = self.trees.get(u)
        return None if t is None else list(t)

    def entries(self, u):   # what 0.3.1's _slice_entries sees: the direct children
        t = self.trees.get(u)
        return None if t is None else [(p, f) for p, f, _ in t if "/" not in p]

    def remove(self, u, plan, day):
        for rel, size in plan["quarantine"]:
            self.quarantined.append(base_dist().quarantine_uri(f"{u}/{rel}", day))
        for rel in plan["delete"]:
            self.deleted.append(f"{u}/{rel}")
            self.trees[u] = [e for e in self.trees[u] if e[0] != rel and not e[0].startswith(rel + "/")]


_DIST = {}


def base_dist():
    return _DIST["dist"]


@pytest.fixture
def cs(pp_env):
    store = FakeStore()
    for job in JOBS:
        store.trees[uri(job + "_DELTA")] = list(DELTA_TREE)
        store.trees[uri(job)] = None
    d = pp_env.dist
    _DIST["dist"] = d
    pp_env.monkeypatch.setattr(d.BatchRunner, "_slice_tree", lambda self, u: store.tree(u))
    pp_env.monkeypatch.setattr(d.BatchRunner, "_slice_entries", lambda self, u: store.entries(u))
    pp_env.monkeypatch.setattr(d.BatchRunner, "_remove", lambda self, u, plan, day: store.remove(u, plan, day))
    pp_env.store = store
    return pp_env


@pytest.fixture
def pp_env(env, monkeypatch):  # noqa: F811
    """The storage catalog of test_postprocess_only.pp, with _DELTA rows for every job."""
    rows = {job: [storage(job)] for job in TABLES}

    class Catalog(base.FakeVersionCatalog):
        def table_storage(self, project_id, schema_name, table_name):
            return rows.get(f"{project_id}.{schema_name}.{table_name}", [])

    monkeypatch.setattr(env.dist, "BatchCatalog", Catalog)
    env.rows, env.monkeypatch = rows, monkeypatch
    return env


def run_cs(env, jobs=JOBS, date=MISSED, mode=("--postprocess-only", "--clean-failed-slice")):
    argv = ["--jobs", ",".join(jobs), "--process-date", date, "--ingestion-version", base.INGESTION_VERSION, *mode]
    return env.dist.run_batch(argv, delta_job_loaders=env.loaders, postprocess_job_loader=env.post_loader)


# ---- cleanup_plan (pure) ------------------------------------------------------------------------------------------

def plan(tree):
    return base.load_dist().cleanup_plan(tree)


def test_plan_temp_removes_the_folder_and_quarantines_its_parquet():
    p = plan(TEMP_TREE)
    assert (p["state"], p["delete"], p["refuse"]) == ("TEMP", ["_temporary"], None)
    assert p["quarantine"] == [(TEMP_PARQUET, 20480)]


def test_plan_partial_removes_parts_and_temporary():
    p = plan(PARTIAL_TREE)
    assert p["state"] == "PARTIAL"
    assert p["delete"] == ["_temporary", "part-00000-a.snappy.parquet", "part-00001-a.snappy.parquet"]


def test_plan_complete_keeps_every_data_file():
    assert plan(COMPLETE_TREE) == {"state": "COMPLETE", "delete": [], "quarantine": [], "refuse": None}
    p = plan(COMPLETE_TREE + TEMP_TREE)                      # a whole slice with a leftover: only the leftover goes
    assert (p["state"], p["delete"]) == ("COMPLETE", ["_temporary"])


def test_plan_empty_and_missing_delete_nothing():
    assert plan([])["delete"] == [] and plan([])["state"] == "EMPTY"
    assert plan(None) == {"state": "MISSING", "delete": [], "quarantine": [], "refuse": None}


def test_plan_foreign_folder_refuses_and_deletes_nothing():
    p = plan(PARTIAL_TREE + [("load_sub=1", False, 0), ("load_sub=1/part-9.parquet", True, 5)])
    assert p["refuse"] and p["delete"] == [] and p["quarantine"] == []


def test_plan_never_deletes_hidden_or_marker_files():
    p = plan([("_SUCCESS", True, 0), (".hidden", True, 1), ("_committed_1", True, 1)] + TEMP_TREE)
    assert p["delete"] == ["_temporary"]                      # no data file -> nothing but the leftover folder


def test_quarantine_uri_keeps_the_bucket_and_the_path():
    d = base.load_dist()
    q = d.quarantine_uri("oci://prod@ns/raw/x/load_dt=1/_temporary/a.parquet", "20261115")
    assert q == "oci://prod@ns/quarantine/autobf/20261115/raw/x/load_dt=1/_temporary/a.parquet"
    with pytest.raises(d.BatchCleanupError):
        d.quarantine_uri("/raw/x", "20261115")


# ---- runs ---------------------------------------------------------------------------------------------------------

def test_temp_slice_is_cleaned_then_remade(cs):
    cs.store.trees[uri(JOBS[0])] = list(TEMP_TREE)
    results = run_cs(cs)
    assert cs.store.deleted == [f"{uri(JOBS[0])}/_temporary"]
    assert len(cs.store.quarantined) == 1 and "/quarantine/autobf/" in cs.store.quarantined[0]
    assert all(r["status"] == "SUCCESS" for r in results) and len(results) == 2
    assert sorted(cs.services[0].audit) == sorted(f"{RUN_NAME}:{TABLES[j][0]}" for j in JOBS)


def test_partial_slice_parts_are_deleted_before_the_preflight(cs):
    cs.store.trees[uri(JOBS[1])] = list(PARTIAL_TREE)
    run_cs(cs)
    assert f"{uri(JOBS[1])}/part-00000-a.snappy.parquet" in cs.store.deleted
    assert cs.store.trees[uri(JOBS[1])] == []                 # the preflight then saw an empty slice


def test_complete_slice_is_not_remade(cs):
    cs.store.trees[uri(JOBS[0])] = list(COMPLETE_TREE)
    results = run_cs(cs)
    assert [r["table"] for r in results] == [JOBS[1]]         # only the other table ran
    assert cs.store.deleted == []
    assert list(cs.services[0].audit) == [f"{RUN_NAME}:{TABLES[JOBS[1]][0]}"]


def test_refusal_in_one_slice_deletes_nothing_anywhere(cs):
    cs.store.trees[uri(JOBS[0])] = list(TEMP_TREE)
    cs.store.trees[uri(JOBS[1])] = [("nested", False, 0)]
    with pytest.raises(cs.dist.BatchCleanupError, match="NOTHING DELETED"):
        run_cs(cs)
    assert cs.store.deleted == [] and cs.store.quarantined == []
    assert cs.services[0].audit == {} and base.REC.seen == {}


def test_without_the_flag_0_3_1_behaviour_is_unchanged(cs):
    cs.store.trees[uri(JOBS[0])] = list(TEMP_TREE)
    with pytest.raises(cs.dist.BatchPreflightError, match="_temporary"):
        run_cs(cs, mode=("--postprocess-only",))
    assert cs.store.deleted == []


def test_clean_only_cleans_a_delta_slice_and_runs_nothing(cs):
    delta_job = JOBS[0] + "_DELTA"
    cs.store.trees[uri(delta_job)] = list(TEMP_TREE)
    results = run_cs(cs, jobs=[delta_job], mode=("--clean-only",))
    assert results == [] and cs.store.deleted == [f"{uri(delta_job)}/_temporary"]
    assert cs.services[0].audit == {} and base.REC.seen == {}


def test_arguments_are_checked():
    parse = base.load_dist().parse_batch_arguments
    common = ["--jobs", JOBS[0], "--process-date", MISSED, "--ingestion-version", base.INGESTION_VERSION]
    with pytest.raises(SystemExit):
        parse(common + ["--clean-failed-slice"])                         # needs --postprocess-only
    with pytest.raises(SystemExit):
        parse(common + ["--clean-only", "--postprocess-only"])
    with pytest.raises(SystemExit):
        parse(["--jobs", JOBS[0] + "_DELTA", "--process-date", MISSED, "--ingestion-version", base.INGESTION_VERSION,
               "--postprocess-only"])                                    # _DELTA names only with --clean-only
    assert parse(common + ["--clean-only"]).clean_only


# ---- _remove against a fake Hadoop file system --------------------------------------------------------------------

class _FS:
    def __init__(self, sizes, copy_ok=True, copy_size=None):
        self.sizes, self.copy_ok, self.copy_size, self.calls = sizes, copy_ok, copy_size, []

    def getFileStatus(self, path):
        return types.SimpleNamespace(getLen=lambda: self.copy_size if self.copy_size is not None else self.sizes[0])

    def delete(self, path, recursive):
        self.calls.append(("delete", str(path), recursive))


def _jvm(fs):
    class Path:
        def __init__(self, p):
            self.p = p

        def getFileSystem(self, conf):
            return fs

        def __str__(self):
            return self.p

    def copy(src_fs, src, dst_fs, dst, delete_source, conf):
        fs.calls.append(("copy", str(src), str(dst), delete_source))
        return fs.copy_ok

    hadoop = types.SimpleNamespace(fs=types.SimpleNamespace(Path=Path, FileUtil=types.SimpleNamespace(copy=copy)))
    return types.SimpleNamespace(org=types.SimpleNamespace(apache=types.SimpleNamespace(hadoop=hadoop)))


def _runner(fs):
    d = base.load_dist()
    r = d.BatchRunner.__new__(d.BatchRunner)
    r.spark = types.SimpleNamespace(_jvm=_jvm(fs), _jsc=types.SimpleNamespace(hadoopConfiguration=lambda: None))
    return d, r


def test_remove_copies_then_deletes_inside_the_slice():
    fs = _FS([20480])
    d, r = _runner(fs)
    r._remove("oci://prod@ns/raw/t/load_dt=1", d.cleanup_plan(TEMP_TREE), "20261115")
    assert fs.calls[0][0] == "copy" and fs.calls[0][3] is False             # copy, never move
    assert fs.calls[1] == ("delete", "oci://prod@ns/raw/t/load_dt=1/_temporary", True)


def test_remove_stops_before_any_delete_when_the_copy_is_short():
    fs = _FS([20480], copy_size=10)
    d, r = _runner(fs)
    with pytest.raises(d.BatchCleanupError, match="10 bytes"):
        r._remove("oci://prod@ns/raw/t/load_dt=1", d.cleanup_plan(TEMP_TREE), "20261115")
    assert not [c for c in fs.calls if c[0] == "delete"]


@pytest.mark.parametrize("bad", ["", "/abs", "../other_slice", "a/../../x", ".hidden"])
def test_remove_refuses_paths_that_could_leave_the_slice(bad):
    fs = _FS([0])
    d, r = _runner(fs)
    with pytest.raises(d.BatchCleanupError, match="refusing"):
        r._remove("oci://prod@ns/raw/t/load_dt=1", {"quarantine": [], "delete": [bad]}, "20261115")
    assert fs.calls == []
