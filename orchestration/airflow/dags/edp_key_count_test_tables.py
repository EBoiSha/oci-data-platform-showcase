"""Key count test: the BASE tables whose MERGE ON key equals a PK / unique key / unique index of their source table.

Example list for the showcase. In the real project this module is generated from the warehouse dictionary, the
ingestion registry (RAW -> source) and the source dictionaries, and holds a few hundred rows. Data only, no imports.
base_key[i] and source_key[i] are the same column; base_unique_key: BASE has a unique key on exactly these columns.
"""

FIELDS = ('base', 'base_key', 'source_system', 'source', 'source_key', 'source_key_name', 'script_id', 'dwh_target',
          'raw', 'ingestion_table_id', 'project', 'base_rows_stats', 'base_unique_key')

# (base, base_key, source_system, source, source_key, source_key_name, script_id, dwh_target, raw,
#  ingestion_table_id, project, base_rows_stats, base_unique_key)
ROWS = (
    ('BASE_COMMON.BASE_BRANCH', ['BRANCH_CODE'], 'CORE', 'CORE.BRANCH', ['BRANCH_CODE'], 'UIDX PK_BRANCH',
     13, 'base_branch', 'RAW_APP_CORE.BRANCH', 1001, 'DAILY_01', 100, True),
    ('BASE_COMMON.BASE_CASES_FULL_DET', ['CONTRACT_NO', 'CASE_NO', 'CATEGORY_CODE'], 'CORE', 'CORE.CASE_HDR',
     ['CONTRACT_NO', 'CASE_NO', 'CATEGORY_CODE'], 'PK U_CASE_IDX', 450, 'base_cases_full_det', 'RAW_APP_CORE.CASE_HDR',
     1002, 'DAILY_04', 1000000, True),
    ('BASE_FINANCE.BASE_GL_LEDGERS', ['LEDGER_ID'], 'ERP', 'GL.GL_LEDGERS', ['LEDGER_ID'], 'PK GL_LEDGERS_U1',
     610, 'base_gl_ledgers', 'RAW_ERP_GL.GL_LEDGERS', 1003, 'DAILY_02_B', 10, True),
)

TABLES = [dict(zip(FIELDS, row)) for row in ROWS]

# Active ingestion source filters: the test counts only rows passing the filter, on both sides.
SOURCE_FILTER = {
    'BASE_COMMON.BASE_CASES_FULL_DET': "CREATION_DATE >= TO_DATE('2023-01-01', 'YYYY-MM-DD')",
}

# Filters of the source side only (the MERGE itself drops source rows; BASE has other column names).
SOURCE_ONLY_FILTER = {}
