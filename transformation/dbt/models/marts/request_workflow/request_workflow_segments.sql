{{ config(materialized='table', tags=['project_request_workflow']) }}

-- Request Workflow report, table "Business": the static segment list typed into the Power BI model.
select 'SEG_1' as segment_code, 'SEG_1' as description from dual union all
select 'SEG_2', 'SEG_2' from dual union all
select 'SEG_3', 'SEG_3' from dual union all
select 'SEG_4', 'SEG_4' from dual
