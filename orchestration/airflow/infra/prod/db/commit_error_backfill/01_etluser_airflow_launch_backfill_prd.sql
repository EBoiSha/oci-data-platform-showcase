-- ============================================================================
-- 01  ETLUSER.AIRFLOW_LAUNCH_BACKFILL + ETLUSER.AIRFLOW_BACKFILL_STATUS: let the
--     Airflow commit-error sensor re-make a RAW slice that a Spark commit error
--     lost.                                                                PROD
-- Database EXAMPLEDB_EDPPROD, run as ADMIN, as a script (F5) or with SQLcl.
-- SIT copy: infra/db/commit_error_backfill/01_etluser_airflow_launch_backfill_sit.sql
-- (same text; only the guard, the workspace and the application key differ).
--
-- Why
--   * The nightly batch loader (the DI batch task, runner 0.3.0) loses a table's
--     RAW slice when Spark 3.5.0 aborts its commit ("Authorized committer ...
--     failed" / "Unable to perform rename"); the _DELTA slice and its watermark
--     are fine. Runner 0.3.2 re-makes the slice (postprocess only) after removing
--     the leftovers of the aborted commit.
--   * DAG edp_commit_error_watch finds the event in EDP_JOB_AUDIT; DAG
--     edp_commit_error_backfill calls the procedures below. Airflow holds neither
--     ETLUSER's password nor an OCI credential: ETLUSER reaches Data Integration
--     with the database's resource principal, as the batch launchers do.
--
-- AIRFLOW_LAUNCH_BACKFILL(table_id, load_dt, attempt, run_name OUT, task_run_key OUT, mode OUT)
--   * Re-checks the event itself: an ERROR row of a nightly batch run
--     (<G>_BATCH_P..._<load_dt>_...) of this TABLE_ID with the commit-error text,
--     started in the last 36 hours. Airflow cannot start any other backfill.
--   * Base job with an active _DELTA row -> mode BACKFILL:
--       --postprocess-only --clean-failed-slice
--     A _DELTA job -> mode CLEAN_ONLY: --clean-only (its watermark did not move,
--     nothing is lost; only the leftovers would break the next night).
--     A full-load table (no _DELTA row) -> ORA-20913, report only.
--   * Refuses while the table or its _DELTA job is RUNNING (6 h), when the slice
--     was already re-made by an AUTOBF run, and for attempts other than 1 or 2.
--   * Starts one run of the backfill DI task, named
--     AUTOBF_<TABLE_ID>_<load_dt without dashes>_A<attempt>; returns that name,
--     the DI task-run key and the mode.
-- AIRFLOW_BACKFILL_STATUS(task_run_key, status OUT, name OUT, error OUT)
--   * GET_TASK_RUN of one AUTOBF_ run (ORA-20917 for any other run).
--
-- Errors: -20910 bad argument, -20911 no such event, -20912 RUNNING,
--         -20913 not backfillable (inactive / full-load / no cfg row),
--         -20914 already re-made, -20915 no ingestion version,
--         -20916 Data Integration refused, -20917 not an AUTOBF run.
--
-- Before running: set BACKFILL_TASK_KEY below to the key of the new DI task
-- (edpspark-batch_ingestion-0.3.2-bf, app EDP-LOAD); the
-- guard stops while it is TO_BE_SET.
-- Needs ETLUSER.EDP_BATCH_GROUP_CFG (the group's INGESTION_VERSION; runner 0.3.2
-- reads it too). Where it is missing, create it with a row for the
-- test project before this.
-- Steps: 0 guard, 1 precheck (read-only), 2-3 procedures (3 starts with a type grant
--        to ETLUSER), 4 grants, 5 verify.
-- Idempotent: every step can be re-run.
--
-- Rollback (as ADMIN):
--   DROP PROCEDURE ETLUSER.AIRFLOW_BACKFILL_STATUS;
--   DROP PROCEDURE ETLUSER.AIRFLOW_LAUNCH_BACKFILL;
--   and the SELECT grants of step 4 that step 1 showed as missing before;
--   REVOKE EXECUTE ON C##CLOUD$SERVICE.DBMS_CLOUD_OCI_DI_DATA_INTEGRATION_GET_TASK_RUN_RESPONSE_T FROM ETLUSER;
-- ============================================================================
SET SERVEROUTPUT ON
SET VERIFY OFF
SET LINESIZE 200
SET PAGESIZE 100
SET DEFINE ON
WHENEVER SQLERROR EXIT FAILURE

DEFINE EXPECTED_DB = 'EXAMPLEDB_EDPPROD'
DEFINE WORKSPACE_OCID = 'ocid1.disworkspace.oc1.eu-frankfurt-1.exampleuniqueid'
DEFINE APPLICATION_KEY = '00000000-0000-4000-8000-000000000001'
DEFINE BACKFILL_TASK_KEY = '00000000-0000-4000-8000-000000000002'

-- 0 Guard --------------------------------------------------------------------
BEGIN
    IF SYS_CONTEXT('USERENV', 'DB_NAME') <> '&EXPECTED_DB' THEN
        RAISE_APPLICATION_ERROR(-20000, 'wrong database: ' || SYS_CONTEXT('USERENV', 'DB_NAME'));
    END IF;
    IF '&BACKFILL_TASK_KEY' = 'TO_BE_SET' THEN
        RAISE_APPLICATION_ERROR(-20000, 'set BACKFILL_TASK_KEY to the key of the backfill DI task first');
    END IF;
END;
/

-- 1 Precheck (read-only) -------------------------------------------------------
-- expect: AIRFLOW_EDP OPEN
SELECT username, account_status FROM dba_users WHERE username = 'AIRFLOW_EDP';
-- record before step 4 (the rollback revokes only what is missing here)
SELECT table_name, privilege FROM dba_tab_privs
 WHERE grantee = 'AIRFLOW_EDP' AND owner = 'ETLUSER'
 ORDER BY table_name, privilege;
-- expect: EXECUTE (the batch launchers already use it)
SELECT privilege FROM dba_tab_privs
 WHERE grantee = 'ETLUSER' AND table_name = 'DBMS_CLOUD_OCI_DI_DATA_INTEGRATION';

-- 2 AIRFLOW_LAUNCH_BACKFILL -------------------------------------------------------
CREATE OR REPLACE PROCEDURE ETLUSER.AIRFLOW_LAUNCH_BACKFILL (
    p_table_id     IN  NUMBER,
    p_load_dt       IN  VARCHAR2,
    p_attempt      IN  NUMBER,
    p_run_name     OUT VARCHAR2,
    p_task_run_key OUT VARCHAR2,
    p_mode         OUT VARCHAR2
) AUTHID DEFINER
AS
    WORKSPACE_OCID       CONSTANT VARCHAR2(200) := '&WORKSPACE_OCID';
    APPLICATION_KEY      CONSTANT VARCHAR2(50)  := '&APPLICATION_KEY';
    APPLICATION_TASK_KEY CONSTANT VARCHAR2(50)  := '&BACKFILL_TASK_KEY';   -- edpspark-batch_ingestion-0.3.2-bf
    CREDENTIAL_NAME      CONSTANT VARCHAR2(30)  := 'OCI$RESOURCE_PRINCIPAL';
    REGION               CONSTANT VARCHAR2(30)  := 'eu-frankfurt-1';
    LOOKBACK_HOURS       CONSTANT PLS_INTEGER   := 36;

    v_now      DATE := CAST(SYSTIMESTAMP AT TIME ZONE 'Etc/GMT-1' AS DATE);   -- the audit is local time
    v_project  VARCHAR2(128);
    v_schema   VARCHAR2(128);
    v_table    VARCHAR2(128);
    v_base     VARCHAR2(128);
    v_job      VARCHAR2(500);
    v_version  VARCHAR2(20);
    v_tag      VARCHAR2(40);
    v_flags    VARCHAR2(200);
    v_count    PLS_INTEGER;
    v_property JSON_OBJECT_T;
    v_run      dbms_cloud_oci_di_data_integration_create_task_run_response_t;
BEGIN
    IF p_table_id IS NULL OR p_attempt IS NULL OR p_attempt NOT IN (1, 2)
       OR p_load_dt IS NULL OR NOT REGEXP_LIKE(p_load_dt, '^[0-9]{4}(-[0-9]{2}){5}$') THEN
        RAISE_APPLICATION_ERROR(-20910, 'AIRFLOW_LAUNCH_BACKFILL: bad argument (table_id, load_dt YYYY-MM-DD-HH24-MI-SS, attempt 1|2)');
    END IF;

    BEGIN
        SELECT project_id, schema_name, table_name INTO v_project, v_schema, v_table
          FROM ETLUSER.EDP_JOB_REGISTRY
         WHERE table_id = p_table_id AND table_type = 'INGESTION' AND UPPER(is_active) = 'Y';
    EXCEPTION
        WHEN NO_DATA_FOUND THEN
            RAISE_APPLICATION_ERROR(-20913, 'AIRFLOW_LAUNCH_BACKFILL: ' || p_table_id || ' has no active INGESTION row');
    END;
    v_job  := v_project || '.' || v_schema || '.' || v_table;
    v_base := CASE WHEN v_table LIKE '%\_DELTA' ESCAPE '\' THEN SUBSTR(v_table, 1, LENGTH(v_table) - 6) ELSE v_table END;
    v_tag  := REPLACE(p_load_dt, '-', '\_');                -- 2026\_11\_15\_01\_00\_15, as in the batch run names

    -- The event, re-checked here: a commit error of a nightly batch run of this table and process date.
    SELECT COUNT(*) INTO v_count
      FROM ETLUSER.EDP_JOB_AUDIT
     WHERE table_id = p_table_id
       AND run_status = 'ERROR'
       AND (error_message LIKE '%Authorized committer%' OR error_message LIKE '%Unable to perform rename%')
       AND task_run_id LIKE '%\_BATCH\_P%\_' || v_tag || '\_%' ESCAPE '\'
       AND start_time > v_now - LOOKBACK_HOURS / 24;
    IF v_count = 0 THEN
        RAISE_APPLICATION_ERROR(-20911, 'AIRFLOW_LAUNCH_BACKFILL: no commit-error row of a batch run for '
                                        || p_table_id || ' / ' || p_load_dt || ' in the last ' || LOOKBACK_HOURS || ' h');
    END IF;

    SELECT COUNT(*) INTO v_count
      FROM ETLUSER.EDP_JOB_AUDIT
     WHERE table_id = p_table_id
       AND run_status = 'SUCCESS'
       AND task_run_id LIKE 'AUTOBF\_' || p_table_id || '\_' || REPLACE(p_load_dt, '-') || '\_%' ESCAPE '\';
    IF v_count > 0 THEN
        RAISE_APPLICATION_ERROR(-20914, 'AIRFLOW_LAUNCH_BACKFILL: ' || v_job || ' ' || p_load_dt || ' was already re-made');
    END IF;

    SELECT COUNT(*) INTO v_count
      FROM ETLUSER.EDP_JOB_AUDIT
     WHERE table_name IN (v_project || '.' || v_schema || '.' || v_base,
                          v_project || '.' || v_schema || '.' || v_base || '_DELTA')
       AND run_status = 'RUNNING'
       AND start_time > v_now - 6 / 24;
    IF v_count > 0 THEN
        RAISE_APPLICATION_ERROR(-20912, 'AIRFLOW_LAUNCH_BACKFILL: ' || v_job || ' (or its pair) is RUNNING; not launching');
    END IF;

    IF v_table <> v_base THEN
        p_mode  := 'CLEAN_ONLY';
        v_flags := '"--clean-only"';
    ELSE
        SELECT COUNT(*) INTO v_count
          FROM ETLUSER.EDP_JOB_REGISTRY
         WHERE project_id = v_project AND schema_name = v_schema AND table_name = v_table || '_DELTA'
           AND table_type = 'INGESTION' AND UPPER(is_active) = 'Y';
        IF v_count = 0 THEN
            RAISE_APPLICATION_ERROR(-20913, 'AIRFLOW_LAUNCH_BACKFILL: ' || v_job || ' is a full-load table; report only');
        END IF;
        p_mode  := 'BACKFILL';
        v_flags := '"--postprocess-only","--clean-failed-slice"';
    END IF;

    BEGIN
        SELECT ingestion_version INTO v_version FROM ETLUSER.EDP_BATCH_GROUP_CFG WHERE project_id = v_project;
    EXCEPTION
        WHEN NO_DATA_FOUND THEN v_version := NULL;
    END;
    IF v_version IS NULL THEN
        RAISE_APPLICATION_ERROR(-20915, 'AIRFLOW_LAUNCH_BACKFILL: no INGESTION_VERSION for ' || v_project);
    END IF;

    p_run_name := 'AUTOBF_' || p_table_id || '_' || REPLACE(p_load_dt, '-') || '_A' || p_attempt;
    v_property := NEW JSON_OBJECT_T();
    v_property.put('SPARK_SUBMIT_ARGS', JSON_ELEMENT_T.parse(
        '{"rootObjectValue":{"modelType":"OCI_DATAFLOW_ARGUMENTS","configValues":{"configParamValues":{"argumentsParam":{"objectValue":['
        || '"--jobs","' || v_job || '","--process-date","' || p_load_dt || '","--ingestion-version","' || v_version
        || '","--edp-properties-file","edp-default-properties.json",' || v_flags || ']}}}}}'));
    v_run := DBMS_CLOUD_OCI_DI_DATA_INTEGRATION.CREATE_TASK_RUN(
        workspace_id            => WORKSPACE_OCID,
        application_key         => APPLICATION_KEY,
        create_task_run_details => dbms_cloud_oci_dataintegration_create_task_run_details_t(
                                       NULL, NULL, NULL, p_run_name, NULL,
                                       dbms_cloud_oci_dataintegration_create_config_provider_t(v_property),
                                       NULL, NULL, NULL, NULL, NULL,
                                       dbms_cloud_oci_dataintegration_registry_metadata_t(APPLICATION_TASK_KEY, NULL, NULL, NULL, NULL)),
        region                  => REGION,
        credential_name         => CREDENTIAL_NAME);
    IF v_run.status_code NOT BETWEEN 200 AND 299 THEN
        RAISE_APPLICATION_ERROR(-20916, 'AIRFLOW_LAUNCH_BACKFILL: Data Integration answered HTTP '
                                        || v_run.status_code || ' for ' || p_run_name);
    END IF;
    p_task_run_key := v_run.response_body.key;
END AIRFLOW_LAUNCH_BACKFILL;
/
SHOW ERRORS PROCEDURE ETLUSER.AIRFLOW_LAUNCH_BACKFILL

-- 3 AIRFLOW_BACKFILL_STATUS -----------------------------------------------------
-- ETLUSER holds EXECUTE per PL/SQL SDK type (granted by ADMIN): the CREATE_TASK_RUN
-- types are there, the GET_TASK_RUN response type is not (PLS-00904).
GRANT EXECUTE ON C##CLOUD$SERVICE.DBMS_CLOUD_OCI_DI_DATA_INTEGRATION_GET_TASK_RUN_RESPONSE_T TO ETLUSER;
CREATE OR REPLACE PROCEDURE ETLUSER.AIRFLOW_BACKFILL_STATUS (
    p_task_run_key IN  VARCHAR2,
    p_status       OUT VARCHAR2,
    p_name         OUT VARCHAR2,
    p_error        OUT VARCHAR2
) AUTHID DEFINER
AS
    WORKSPACE_OCID  CONSTANT VARCHAR2(200) := '&WORKSPACE_OCID';
    APPLICATION_KEY CONSTANT VARCHAR2(50)  := '&APPLICATION_KEY';
    CREDENTIAL_NAME CONSTANT VARCHAR2(30)  := 'OCI$RESOURCE_PRINCIPAL';
    REGION          CONSTANT VARCHAR2(30)  := 'eu-frankfurt-1';
    v_run dbms_cloud_oci_di_data_integration_get_task_run_response_t;
BEGIN
    v_run := DBMS_CLOUD_OCI_DI_DATA_INTEGRATION.GET_TASK_RUN(
        workspace_id    => WORKSPACE_OCID,
        application_key => APPLICATION_KEY,
        task_run_key    => p_task_run_key,
        region          => REGION,
        credential_name => CREDENTIAL_NAME);
    IF v_run.status_code NOT BETWEEN 200 AND 299 THEN
        RAISE_APPLICATION_ERROR(-20916, 'AIRFLOW_BACKFILL_STATUS: Data Integration answered HTTP ' || v_run.status_code);
    END IF;
    IF v_run.response_body.name IS NULL OR v_run.response_body.name NOT LIKE 'AUTOBF\_%' ESCAPE '\' THEN
        RAISE_APPLICATION_ERROR(-20917, 'AIRFLOW_BACKFILL_STATUS: ' || p_task_run_key || ' is not an AUTOBF run');
    END IF;
    p_status := v_run.response_body.status;
    p_name   := v_run.response_body.name;
    p_error  := SUBSTR(v_run.response_body.error_message, 1, 2000);
END AIRFLOW_BACKFILL_STATUS;
/
SHOW ERRORS PROCEDURE ETLUSER.AIRFLOW_BACKFILL_STATUS

-- 4 Grants (the DAGs read the audit, the context and the group cfg) -------------
GRANT EXECUTE ON ETLUSER.AIRFLOW_LAUNCH_BACKFILL TO AIRFLOW_EDP;
GRANT EXECUTE ON ETLUSER.AIRFLOW_BACKFILL_STATUS TO AIRFLOW_EDP;
GRANT SELECT ON ETLUSER.EDP_JOB_AUDIT TO AIRFLOW_EDP;
GRANT SELECT ON ETLUSER.EDP_JOB_REGISTRY TO AIRFLOW_EDP;
GRANT SELECT ON ETLUSER.EDP_BATCH_GROUP_CFG TO AIRFLOW_EDP;

-- 5 Verify -------------------------------------------------------------------------
-- expect: both VALID
SELECT object_name, status FROM dba_objects
 WHERE owner = 'ETLUSER' AND object_name IN ('AIRFLOW_LAUNCH_BACKFILL', 'AIRFLOW_BACKFILL_STATUS');
-- expect: no rows
SELECT name, line, position, text FROM dba_errors
 WHERE owner = 'ETLUSER' AND name IN ('AIRFLOW_LAUNCH_BACKFILL', 'AIRFLOW_BACKFILL_STATUS');
-- expect: the 5 grants of step 4
SELECT table_name, privilege FROM dba_tab_privs
 WHERE grantee = 'AIRFLOW_EDP' AND owner = 'ETLUSER'
   AND table_name IN ('AIRFLOW_LAUNCH_BACKFILL', 'AIRFLOW_BACKFILL_STATUS', 'EDP_JOB_AUDIT',
                      'EDP_JOB_REGISTRY', 'EDP_BATCH_GROUP_CFG')
 ORDER BY table_name;
-- Refusals without launching anything. Expect ORA-20910, then ORA-20913.
WHENEVER SQLERROR CONTINUE
DECLARE v_name VARCHAR2(100); v_key VARCHAR2(100); v_mode VARCHAR2(20);
BEGIN ETLUSER.AIRFLOW_LAUNCH_BACKFILL(1, '2000-01-01', 1, v_name, v_key, v_mode); END;
/
DECLARE v_name VARCHAR2(100); v_key VARCHAR2(100); v_mode VARCHAR2(20);
BEGIN ETLUSER.AIRFLOW_LAUNCH_BACKFILL(-1, '2000-01-01-00-00-00', 1, v_name, v_key, v_mode); END;
/
