-- 04  Project DAGs (PROD): AIRFLOW_LAUNCH_GROUP for every ingestion version in use (batch A).
--     Run as ETLUSER. Plain SQL, no client commands. Replaces the procedure of script 02 (same name, same guards).
--     Version -> DI SQL task of the group's schedule TASK_<project>_BATCH (all enabled schedules
--     follow this mapping): 1.0.0 -> edpspark-batch-launcher-1.0.0 (LAUNCH_BATCH_INGESTION_V1),
--     2.0.0 -> edpspark-batch-launcher-2.0.0 (LAUNCH_BATCH_INGESTION_V1, own task key),
--     2.0.1 / 2.1.0 -> edpspark-batch-launcher (LAUNCH_BATCH_INGESTION).
--     The values matter only for tables a group keeps on per-table DI (MAX_TABLE_MINUTES); the batch run itself
--     comes from EDP_BATCH_GROUP_CFG. Grants of script 02 stay (CREATE OR REPLACE keeps them).
-- Rollback: re-run step 3 of 02_takeover_objects_prd.sql (1.0.0 only).

-- expect: EXAMPLEDB_EDPPROD, PRIMARY, ETLUSER
SELECT SYS_CONTEXT('USERENV', 'DB_NAME') AS db_name, database_role, USER FROM v$database;

CREATE OR REPLACE PROCEDURE ETLUSER.AIRFLOW_LAUNCH_GROUP (
    p_project_id  IN  VARCHAR2,
    p_launched_at OUT VARCHAR2
) AUTHID DEFINER
AS
    c_workspace CONSTANT VARCHAR2(200) :=
        'ocid1.disworkspace.oc1.eu-frankfurt-1.exampleuniqueid';
    v_now     DATE := CAST(SYSTIMESTAMP AT TIME ZONE 'Etc/GMT-1' AS DATE);   -- the audit is local time
    v_count   PLS_INTEGER;
    v_version VARCHAR2(30);
BEGIN
    SELECT COUNT(*) INTO v_count FROM ETLUSER.EDP_DWH_OWNER WHERE project_id = p_project_id AND owner = 'AIRFLOW';
    IF v_count = 0 THEN
        RAISE_APPLICATION_ERROR(-20901, 'AIRFLOW_LAUNCH_GROUP: ' || NVL(p_project_id, '<null>') || ' is not owned by Airflow');
    END IF;
    SELECT COUNT(*) INTO v_count FROM ETLUSER.EDP_JOB_AUDIT
     WHERE table_name LIKE p_project_id || '.%' AND run_status = 'RUNNING' AND start_time > v_now - 6 / 24;
    IF v_count > 0 THEN
        RAISE_APPLICATION_ERROR(-20902, 'AIRFLOW_LAUNCH_GROUP: ' || v_count || ' job(s) of ' || p_project_id || ' RUNNING');
    END IF;
    SELECT COUNT(*) INTO v_count FROM ETLUSER.EDP_JOB_AUDIT
     WHERE table_name LIKE p_project_id || '.%' AND start_time > v_now - 3 / 24;
    IF v_count > 0 THEN
        RAISE_APPLICATION_ERROR(-20903, 'AIRFLOW_LAUNCH_GROUP: ' || p_project_id
                                        || ' already started in the last 3 h (DI schedule still enabled?)');
    END IF;
    BEGIN
        SELECT ingestion_version INTO v_version FROM ETLUSER.EDP_BATCH_GROUP_CFG WHERE project_id = p_project_id;
    EXCEPTION
        WHEN NO_DATA_FOUND THEN v_version := NULL;
    END;
    IF NVL(v_version, '-') NOT IN ('1.0.0', '2.0.0', '2.0.1', '2.1.0') THEN
        RAISE_APPLICATION_ERROR(-20904, 'AIRFLOW_LAUNCH_GROUP: no launcher mapped for ' || p_project_id
                                        || ' (ingestion version ' || NVL(v_version, '<none>') || ')');
    END IF;
    p_launched_at := TO_CHAR(v_now, 'YYYY-MM-DD HH24:MI:SS');
    -- the values of the DI SQL task each group's schedule TASK_<project>_BATCH runs (the schedule passes only P_PROJECT_ID)
    IF v_version = '1.0.0' THEN          -- edpspark-batch-launcher-1.0.0
        ETLUSER.LAUNCH_BATCH_INGESTION_V1(
            P_PROJECT_ID => p_project_id, PROCESS_DATE => 'CURRENT_DATE',
            DRIVER_OCPU => '2', DRIVER_MEMORY => '32', EXECUTOR_OCPU => '4', EXECUTOR_MEMORY => '64', NUMBER_OF_EXECUTORS => '1',
            WORKSPACE_OCID => c_workspace,
            APPLICATION_KEY => '00000000-0000-4000-8000-000000000003', APPLICATION_TASK_KEY => '00000000-0000-4000-8000-000000000004');
    ELSIF v_version = '2.0.0' THEN       -- edpspark-batch-launcher-2.0.0
        ETLUSER.LAUNCH_BATCH_INGESTION_V1(
            P_PROJECT_ID => p_project_id, PROCESS_DATE => 'CURRENT_DATE',
            DRIVER_OCPU => '2', DRIVER_MEMORY => '32', EXECUTOR_OCPU => '4', EXECUTOR_MEMORY => '64', NUMBER_OF_EXECUTORS => '1',
            WORKSPACE_OCID => c_workspace,
            APPLICATION_KEY => '00000000-0000-4000-8000-000000000003', APPLICATION_TASK_KEY => '00000000-0000-4000-8000-000000000005');
    ELSE                                 -- 2.0.1 / 2.1.0: edpspark-batch-launcher
        ETLUSER.LAUNCH_BATCH_INGESTION(
            P_PROJECT_ID => p_project_id, PROCESS_DATE => 'CURRENT_DATE',
            DRIVER_OCPU => '1', DRIVER_MEMORY => '16', EXECUTOR_OCPU => '2', EXECUTOR_MEMORY => '64', NUMBER_OF_EXECUTORS => '1',
            WORKSPACE_OCID => c_workspace,
            APPLICATION_KEY => '00000000-0000-4000-8000-000000000006', APPLICATION_TASK_KEY => '00000000-0000-4000-8000-000000000007');
    END IF;
END AIRFLOW_LAUNCH_GROUP;
/

-- expect: AIRFLOW_LAUNCH_GROUP VALID, no errors, the EXECUTE grant still there
SELECT object_name, status FROM user_objects WHERE object_name = 'AIRFLOW_LAUNCH_GROUP';
SELECT line, text FROM user_errors WHERE name = 'AIRFLOW_LAUNCH_GROUP';
SELECT table_name, privilege FROM user_tab_privs_made WHERE grantee = 'AIRFLOW_EDP' AND table_name = 'AIRFLOW_LAUNCH_GROUP';
