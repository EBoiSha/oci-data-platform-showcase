"""ADW side of a live re-make: context check, running guard, audit row, external-table partition sync.

Two backends with the same calls:
  OracleDb   python-oracledb (thin) on the VM; runs the statements itself.
  SqlFileDb  writes the same statements to a .sql file for an operator to run (SQLcl, one statement at a time),
             for as long as the VM has no working ADW connection. Checks become SELECTs with the expected result.

Audit row as the Spark postprocess writes it (framework 1.1 log_job_start / log_job_end):
TASK_RUN_ID = <run name>:<TABLE_ID>, TABLE_ID = the RAW (INGESTION) row, TABLE_NAME = the job name
PROJECT.SCHEMA.TABLE, SOURCE_COUNT = delta rows, TARGET_COUNT = written rows, WATERMARK_VALUE NULL (watermark
untouched). External table: the Spark postprocess DROPs and re-creates it from the slice's own schema (a backfilled
old slice can drop newer columns until the next night); here only DBMS_CLOUD.SYNC_EXTERNAL_PART_TABLE with
update_columns => FALSE runs, which adds the new folder and leaves the columns alone.
"""
from __future__ import annotations

from datetime import datetime


def q(v) -> str:
    if v is None:
        return "NULL"
    if isinstance(v, (int, float)):
        return str(v)
    if isinstance(v, datetime):
        return f"TO_TIMESTAMP('{v:%Y-%m-%d %H:%M:%S}', 'YYYY-MM-DD HH24:MI:SS')"
    return "'" + str(v).replace("'", "''") + "'"


def split_job(job_name: str):
    project, schema, table = job_name.split(".")
    return project, schema, table


CONTEXT_SQL = ("SELECT TABLE_ID, TABLE_NAME, TABLE_TYPE, HOST, LOCATION, FORMAT, PARTITION_NAME FROM {o}.EDP_JOB_REGISTRY "
               "WHERE PROJECT_ID = :p AND SCHEMA_NAME = :s AND TABLE_NAME IN (:t, :t || '_DELTA') AND IS_ACTIVE = 'Y'")
RUNNING_SQL = "SELECT COUNT(1) FROM {o}.EDP_JOB_AUDIT WHERE TABLE_NAME = :j AND RUN_STATUS = 'RUNNING'"
START_SQL = ("INSERT INTO {o}.EDP_JOB_AUDIT (TASK_RUN_ID, TABLE_ID, TABLE_NAME, START_TIME, END_TIME, RUN_STATUS) "
             "VALUES (:r, :i, :j, :st, NULL, 'RUNNING')")
END_SQL = ("UPDATE {o}.EDP_JOB_AUDIT SET END_TIME = :et, RUN_STATUS = :rs, SOURCE_COUNT = :sc, TARGET_COUNT = :tc, "
           "ERROR_MESSAGE = :em, WATERMARK_VALUE = NULL WHERE TASK_RUN_ID = :r")
SYNC_SQL = ("BEGIN DBMS_CLOUD.SYNC_EXTERNAL_PART_TABLE(table_name => :t, schema_name => :s, update_columns => FALSE); "
            "END;")


def expected_context(rows, job_name, bucket, raw_folder, delta_folder):
    """rows: dicts of the active context rows of TABLE and TABLE_DELTA. Returns (raw_row, problems)."""
    _, _, table = split_job(job_name)
    by = {r["TABLE_NAME"].upper(): r for r in rows}
    probs = []
    raw, dl = by.get(table.upper()), by.get(table.upper() + "_DELTA")
    for name, row, folder in ((table, raw, raw_folder), (table + "_DELTA", dl, delta_folder)):
        if row is None:
            probs.append(f"no active context row for {name}")
            continue
        if (row.get("TABLE_TYPE") or "").upper() != "INGESTION":
            probs.append(f"{name} is TABLE_TYPE {row.get('TABLE_TYPE')}, not INGESTION")
        if not str(row.get("HOST", "")).startswith(f"oci://{bucket}@"):
            probs.append(f"{name} HOST {row.get('HOST')} is not bucket {bucket}")
        if str(row.get("LOCATION", "")).lstrip("/") != folder:
            probs.append(f"{name} LOCATION {row.get('LOCATION')} != {folder}")
        if (row.get("PARTITION_NAME") or "").lower() != "load_dt":
            probs.append(f"{name} PARTITION_NAME {row.get('PARTITION_NAME')} is not load_dt")
    return raw, probs


class OracleDb:
    def __init__(self, dsn, user, password_file, config_dir=None, wallet_password_file=None, owner="ETLUSER",
                 action=None):
        import dbident
        kw = {}
        if config_dir:
            kw.update(config_dir=config_dir, wallet_location=config_dir)
        if wallet_password_file:
            kw["wallet_password"] = open(wallet_password_file).read().strip()
        self.c = dbident.connect(action=action, user=user, password=open(password_file).read().strip(), dsn=dsn, **kw)
        self.o = owner

    def describe(self):
        with self.c.cursor() as cur:
            cur.execute("SELECT SYS_CONTEXT('USERENV','DB_NAME'), SYS_CONTEXT('USERENV','DATABASE_ROLE') FROM dual")
            return cur.fetchone()

    def context(self, job_name):
        p, s, t = split_job(job_name)
        with self.c.cursor() as cur:
            cur.execute(CONTEXT_SQL.format(o=self.o), p=p, s=s, t=t)
            cols = [d[0] for d in cur.description]
            return [dict(zip(cols, r)) for r in cur.fetchall()]

    def running(self, job_name):
        with self.c.cursor() as cur:
            cur.execute(RUNNING_SQL.format(o=self.o), j=job_name)
            return cur.fetchone()[0]

    def start(self, run, table_id, job_name, st):
        with self.c.cursor() as cur:
            cur.execute(START_SQL.format(o=self.o), r=run, i=table_id, j=job_name, st=st)
        self.c.commit()

    def end(self, run, et, status, sc, tc, err):
        with self.c.cursor() as cur:
            cur.execute(END_SQL.format(o=self.o), et=et, rs=status, sc=sc, tc=tc, em=(err or None) and err[:2000], r=run)
        self.c.commit()

    def sync(self, schema, table):
        with self.c.cursor() as cur:
            cur.execute(SYNC_SQL, t=table, s=schema)

    def count_slice(self, schema, table, sl):
        with self.c.cursor() as cur:
            cur.execute(f'SELECT COUNT(*) FROM "{schema}"."{table}" WHERE LOAD_DT = :d', d=sl)
            return cur.fetchone()[0]

    def close(self, *_):
        self.c.close()


class SqlFileDb:
    """Collects the statements; close() writes them. Nothing touches the database from the VM."""

    def __init__(self, path, owner="ETLUSER"):
        self.path, self.o, self.lines = path, owner, []

    def describe(self):
        return None

    def context(self, job_name):
        p, s, t = split_job(job_name)
        self.lines += ["PROMPT == 1. check: both rows active INGESTION, HOST/LOCATION as in the header ==",
                       CONTEXT_SQL.format(o=self.o).replace(":p", q(p)).replace(":s", q(s))
                       .replace(":t || '_DELTA'", q(t + "_DELTA")).replace(":t", q(t)) + ";"]
        return None

    def running(self, job_name):
        self.lines += ["PROMPT == 2. check: expect 0 (no RUNNING row for the job) ==",
                       RUNNING_SQL.format(o=self.o).replace(":j", q(job_name)) + ";"]
        return None

    def start(self, run, table_id, job_name, st):
        self._st = (run, table_id, job_name, st)

    def end(self, run, et, status, sc, tc, err):
        run_, table_id, job_name, st = self._st
        self.lines += ["PROMPT == 3. audit row (one row, then COMMIT) ==",
                       f"INSERT INTO {self.o}.EDP_JOB_AUDIT (TASK_RUN_ID, TABLE_ID, TABLE_NAME, START_TIME, END_TIME, "
                       f"RUN_STATUS, SOURCE_COUNT, TARGET_COUNT, ERROR_MESSAGE, WATERMARK_VALUE) VALUES ({q(run)}, "
                       f"{q(table_id)}, {q(job_name)}, {q(st)}, {q(et)}, {q(status)}, {q(sc)}, {q(tc)}, "
                       f"{q((err or None) and err[:2000])}, NULL);", "COMMIT;"]

    def sync(self, schema, table):
        self.lines += ["PROMPT == 4. register the new folder in the external table (columns unchanged) ==",
                       f"BEGIN DBMS_CLOUD.SYNC_EXTERNAL_PART_TABLE(table_name => {q(table)}, schema_name => {q(schema)}, "
                       "update_columns => FALSE); END;", "/"]

    def count_slice(self, schema, table, sl):
        self.lines += [f"PROMPT == 5. check: expect {self.expect_rows} rows ==",
                       f"SELECT COUNT(*) FROM {schema}.{table} WHERE LOAD_DT = {q(sl)};"]
        return None

    def close(self, header=""):
        with open(self.path, "w") as f:
            f.write(header + "\n".join(self.lines) + "\n")
