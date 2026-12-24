{{ config(materialized='table', tags=['project_request_workflow']) }}

-- Request Workflow report, table "Channels" (CORE.CHANNEL).
select channel_code,
       description as channel_desc,
       channel_code || ' - ' || description as channel
from {{ rw_base('base_sales_channel') }}
