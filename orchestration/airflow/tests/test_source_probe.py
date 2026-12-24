"""edp_source_probe.py: SQL builder and identifier checks (no database, no driver)."""
import pathlib
import sys

import pytest

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1] / "dags"))

import edp_source_probe as probe  # noqa: E402


def test_probe_sql_two_write_columns():
    sql = probe.probe_sql("core.account_aging", "aging_date", ["CREATION_DATE", "last_update_date"])
    assert sql == ("SELECT COUNT(*), MAX(AGING_DATE), GREATEST(NVL(MAX(CREATION_DATE), DATE '1900-01-01'), "
                   "NVL(MAX(LAST_UPDATE_DATE), DATE '1900-01-01')), SYSDATE FROM CORE.ACCOUNT_AGING")


def test_probe_sql_one_or_no_write_column():
    assert "MAX(CREATION_DATE), SYSDATE" in probe.probe_sql("CORE.T", "D", ["CREATION_DATE"])
    assert "CAST(NULL AS DATE), SYSDATE" in probe.probe_sql("CORE.T", "D", [])


@pytest.mark.parametrize("table,day,cols", [
    ("T", "D", []),                                   # no owner
    ("CORE.T; DROP TABLE X", "D", []),
    ("CORE.T", "D) FROM DUAL --", []),
    ("CORE.T", "D", ["C, (SELECT 1 FROM DUAL)"]),
    ('CORE."t"', "D", []),
])
def test_probe_sql_refuses_anything_but_plain_names(table, day, cols):
    with pytest.raises(ValueError):
        probe.probe_sql(table, day, cols)


def test_env_file_parsing(tmp_path):
    f = tmp_path / ".env"
    f.write_text("# c\nexport EDP_RT_USER=u\nEDP_RT_DSN='h:1/s'\n\nBROKEN\n")
    assert probe._env_file(str(f)) == {"EDP_RT_USER": "u", "EDP_RT_DSN": "h:1/s"}


def test_module_has_no_scheduler_words():
    text = pathlib.Path(probe.__file__).read_text().lower()
    assert "airflow" not in text or "dag" not in text
