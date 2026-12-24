{{ config(materialized='table', tags=['project_request_workflow']) }}

-- OFFER workflow rows (CORE.REQUEST_STATUS_LOG, WF_TYPE 'OFFER') of the requests in scope, one row per source row.
-- the MERGE keeps BASE_REQUEST_STATUS_LOG as a copy of the CORE table (nightly full
-- extract, snapshot sync on row hash), so no version handling is needed here.
-- is_rev_user: notified user is in the active REV team list. working_days: core.working_day_count(
-- notified_date, NVL(last_update_date, SYSDATE)), the term core.day_count_rev sums.
select n.request_no, n.branch_code, n.category_group, n.notified_user, n.notified_date, n.status, n.action_type,
       n.last_update_date,
       case when u.login_id is not null then 1 else 0 end as is_rev_user,
       {{ rw_days_excl_weekend('n.notified_date', 'nvl(n.last_update_date, ' ~ rw_now() ~ ')') }} as working_days
from {{ rw_base('base_request_status_log') }} n
left join {{ ref('int_req_wf__rev_users') }} u on u.login_id = n.notified_user
where n.wf_type = 'OFFER'
  and n.request_no in (select request_no from {{ ref('int_req_wf__requests') }})
