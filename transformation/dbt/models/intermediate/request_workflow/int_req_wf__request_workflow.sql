{{ config(materialized='view', tags=['project_request_workflow']) }}

-- Workflow flags per request and branch/category group, replacing the correlated subqueries of the Power BI query and the
-- ETLUSER jobs REFRESH_WF_ROLLUP (BASE_COMMON.DIM_REQ_WF_REQUEST_ROLLUP). Source subqueries that match on
-- REQUEST_NO only read the request level; those that also match BRANCH_CODE and CATEGORY_GROUP read the branch level.
-- The source takes ROWNUM = 1 for approval date/user and pending user (any row); MAX keeps it deterministic.
with by_request as (
    select request_no,
           max(case when action_type = 'Approve' then 1 else 0 end) as is_approved,
           max(case when action_type = 'Reject' then 1 else 0 end) as is_rejected,
           max(case when action_type = 'Loss' then 1 else 0 end) as is_loss,
           max(case when status = 'Notified' and is_rev_user = 1 then 1 else 0 end) as pending_with_rev,
           max(case when action_type = 'Approve' and notified_date > date '2022-12-31' then 1 else 0 end)
               as has_approve_after_2022,
           max(case when action_type in ('Approve', 'AP', 'APPROVED', 'APPROVE') then trunc(last_update_date) end)
               as approval_date_any_branch,
           -- core.day_count_rev(request_no, 'OFFER', 'S' / 'U'): NULL when the request has no such row
           sum(case when is_rev_user = 0 and notified_user is not null then working_days end) as tat_sales_days,
           sum(case when is_rev_user = 1 then working_days end) as tat_rev_days
    from {{ ref('int_req_wf__notifications') }}
    group by request_no
), by_branch as (
    select request_no, branch_code, category_group,
           max(case when status = 'Notified' and is_rev_user = 0 and notified_user is not null then 1 else 0 end)
               as notified_sales,
           max(case when action_type in ('Approve', 'AP', 'APPROVED', 'APPROVE') then trunc(last_update_date) end)
               as offer_approval_date_wf,
           max(case when action_type in ('Approve', 'AP', 'APPROVED', 'APPROVE') then notified_user end)
               as offer_approval_user_wf,
           max(case when status = 'Notified' then notified_user end) as pending_user
    from {{ ref('int_req_wf__notifications') }}
    group by request_no, branch_code, category_group
)
select r.request_no, r.branch_code, r.category_group,
       nvl(q.is_approved, 0) as is_approved,
       nvl(q.is_rejected, 0) as is_rejected,
       nvl(q.is_loss, 0) as is_loss,
       nvl(q.pending_with_rev, 0) as pending_with_rev,
       nvl(q.has_approve_after_2022, 0) as has_approve_after_2022,
       nvl(b.notified_sales, 0) as notified_sales,
       q.approval_date_any_branch,
       b.offer_approval_date_wf,
       b.offer_approval_user_wf,
       b.pending_user,
       q.tat_sales_days,
       q.tat_rev_days
from {{ ref('int_req_wf__requests') }} r
left join by_request q on q.request_no = r.request_no
left join by_branch b on b.request_no = r.request_no and b.branch_code = r.branch_code and b.category_group = r.category_group
