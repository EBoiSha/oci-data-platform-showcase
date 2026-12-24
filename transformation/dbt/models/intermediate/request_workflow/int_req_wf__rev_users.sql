{{ config(materialized='table', tags=['project_request_workflow']) }}

-- Active review team logins: CORE.REV_WF_USERS with job title 10, 20, or 30 and status A
-- (the list core.day_count_rev and the report's pending-with-REV / -sales tests use).
-- var req_wf_rev_users_source:
--   base (default) BASE_COMMON.BASE_REV_WF_USERS: the MERGE keeps a full copy of the CORE table
--        (nightly full extract, snapshot sync on row hash).
--   raw  fallback: latest row per login, category, category group, account and region over all RAW slices.
{% if var('req_wf_rev_users_source', 'base') == 'base' %}
select distinct login_id
from {{ rw_base('base_rev_wf_users') }}
where job_title in (10, 20, 30)
  and status = 'A'
{% else %}
with latest as (
    select x.login_id, x.job_title, x.status,
           row_number() over (partition by x.login_id, x.category_code, x.category_group, x.account_code, x.region_code
                              order by x.load_dt desc, x.last_update_date desc nulls last) as rn
    from {{ source('common_raw_app_core', 'rev_wf_users') }} x
)
select distinct login_id
from latest
where rn = 1
  and job_title in (10, 20, 30)
  and status = 'A'
{% endif %}
