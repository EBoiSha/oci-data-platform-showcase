-- READ-ONLY. Commit-error sweep, step 1: the audit rows of the window, with the storage of each table and its _DELTA.
-- Called by commit_error_sweep.py:  sql.exe -S -name edpprod_public_low @sweep_events_readonly.sql <hours> <spool.csv>
-- EDP_JOB_AUDIT is local time; SYSDATE on this ADB is UTC, so the window is anchored on SYSDATE + 1 h.
SET SQLFORMAT CSV
SET FEEDBACK OFF
SET VERIFY OFF
SET ECHO OFF
SET TERMOUT OFF
SET DEFINE ON
SPOOL &2
SELECT SYS_CONTEXT('USERENV','DB_NAME')                                         AS DB_NAME,
       a.TABLE_ID,
       c.PROJECT_ID || '.' || c.SCHEMA_NAME || '.' || c.TABLE_NAME               AS JOB,
       c.PROJECT_ID, c.SCHEMA_NAME, c.TABLE_NAME, c.TABLE_TYPE, c.IS_ACTIVE,
       c.HOST, c.LOCATION, c.PARTITION_NAME,
       d.HOST AS DELTA_HOST, d.LOCATION AS DELTA_LOCATION, d.PARTITION_NAME AS DELTA_PARTITION,
       TO_CHAR(a.START_TIME, 'YYYY-MM-DD"T"HH24:MI:SS')                          AS START_LOCAL,
       TO_CHAR(a.END_TIME,   'YYYY-MM-DD"T"HH24:MI:SS')                          AS END_LOCAL,
       a.RUN_STATUS, a.TASK_RUN_ID,
       CASE WHEN a.ERROR_MESSAGE LIKE '%Authorized committer%'     THEN 'AUTHORIZED_COMMITTER'
            WHEN a.ERROR_MESSAGE LIKE '%Unable to perform rename%' THEN 'RENAME'
            ELSE 'OTHER' END                                                     AS SIGNATURE,
       (SELECT COUNT(*) FROM dba_objects o
        WHERE  o.owner = c.SCHEMA_NAME AND o.object_name = c.TABLE_NAME AND o.object_type = 'TABLE')  AS TABLE_EXISTS,
       (SELECT TO_CHAR(MAX(o.created), 'YYYY-MM-DD"T"HH24:MI:SS') FROM dba_objects o
        WHERE  o.owner = c.SCHEMA_NAME AND o.object_name = c.TABLE_NAME AND o.object_type = 'TABLE')  AS TABLE_CREATED_UTC,
       g.RUN_MODE, g.INGESTION_VERSION,
       (SELECT TO_CHAR(MAX(l.START_TIME), 'YYYY-MM-DD"T"HH24:MI:SS') FROM ETLUSER.EDP_JOB_AUDIT l
        WHERE  l.TABLE_ID = a.TABLE_ID AND l.START_TIME > a.START_TIME AND l.RUN_STATUS = 'SUCCESS')  AS LATER_SUCCESS_LOCAL
FROM   ETLUSER.EDP_JOB_AUDIT a
JOIN   ETLUSER.EDP_JOB_REGISTRY c ON c.TABLE_ID = a.TABLE_ID
LEFT   JOIN ETLUSER.EDP_JOB_REGISTRY d ON d.PROJECT_ID = c.PROJECT_ID AND d.SCHEMA_NAME = c.SCHEMA_NAME
                                         AND d.TABLE_NAME = c.TABLE_NAME || '_DELTA' AND d.TABLE_TYPE = 'INGESTION'
                                         AND d.IS_ACTIVE = 'Y'
LEFT   JOIN ETLUSER.EDP_BATCH_GROUP_CFG g ON g.PROJECT_ID = c.PROJECT_ID
WHERE  a.START_TIME >= SYSDATE + 1/24 - &1/24
AND   (a.ERROR_MESSAGE LIKE '%Authorized committer%' OR a.ERROR_MESSAGE LIKE '%Unable to perform rename%')
ORDER  BY a.START_TIME;
SPOOL OFF
EXIT
