{{ config(materialized='table', tags=['project_request_workflow']) }}

-- Request Workflow report, table "Regions" (CORE.REGION).
select region_code,
       region_name as region_label,
       to_char(region_code) || ' - ' || region_name as region
from {{ rw_base('base_client_region_det') }}
