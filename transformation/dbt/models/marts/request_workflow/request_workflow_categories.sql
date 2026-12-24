{{ config(materialized='table', tags=['project_request_workflow']) }}

-- Request Workflow report, table "Categories": categories of the Unit A category groups (CORE CATEGORY_GROUP.BUSINESS_UNIT = 'Unit A').
select g.category_group,
       g.group_description as group_desc,
       l.category_code,
       l.category_description as category_desc,
       g.category_group || ' - ' || g.group_description as group_label
from {{ rw_base('base_category_group') }} g
join {{ rw_base('base_category') }} l on l.category_group = g.category_group
where g.business_unit = 'UNIT_A'
