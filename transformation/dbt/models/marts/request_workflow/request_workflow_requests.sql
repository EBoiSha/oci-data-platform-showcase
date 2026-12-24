{{ config(materialized='table', tags=['project_request_workflow']) }}

-- Request Workflow report, table "Data": the CORE standby Power BI query on BASE, same columns and grain.
-- Grain as the source: one row per request in the window and offer of that request created in the window
-- (the source outer-joins OFFER but its t.creation_date filter makes it an inner join), and contract of that
-- offer when one exists.
-- Differences to the source, on purpose:
--  * ROWNUM = 1 picks (approval date/user, pending user, reject reason, contract request date) are MAX / MIN.
--  * Workflow flags come from int_req_wf__request_workflow (REV list per var).
--  * BASE rows with IS_DELETED Y are left out (macro rw_base).
with offers as (
    select t.*
    from {{ rw_base('base_offer') }} t
    where t.request_number in (select request_no from {{ ref('int_req_wf__requests') }})
      and t.creation_date between date '{{ var("req_wf_start_date", "2023-01-01") }}' and trunc({{ rw_now() }}) - 1
), amount as (
    select f.offer_id, max(f.gross_amount) as gross_amount
    from {{ rw_base('base_offer_financials') }} f
    where f.offer_id in (select offer_id from offers)
    group by f.offer_id
), users as (
    select user_key, max(user_name) as user_name
    from {{ rw_base('base_user_info') }}
    group by user_key
), joined as (
    select q.region_code, q.category_group, q.category_code, q.channel,
           c.{{ var('req_wf_segment_column', 'customer_segment') }} as segment_code,
           q.request_no, q.created_by as request_creation_user, q.offer_no, q.creation_date,
           q.request_kind, q.target_class, q.branch_code, q.client_code, c.full_name as client_name,
           q.source_code, s.source_name, q.status as wf_status, q.rej_reason_id, q.partner_code,
           t.created_by as offer_creation_user, t.offer_status, t.approved as offer_approved,
           t.offer_entry_user, t.offer_approval_date, t.offer_finalized_date,
           t.approval_user as offer_approval_user, t.creation_date as offer_creation_date,
           pm.gross_amount as total_amount,
           p.contract_number as contract_no, p.creation_date as contract_creation_date, p.issue_date as contract_issue_date,
           w.is_approved, w.is_rejected, w.is_loss, w.pending_with_rev, w.has_approve_after_2022, w.notified_sales,
           w.approval_date_any_branch, w.offer_approval_date_wf, w.offer_approval_user_wf, w.pending_user,
           w.tat_sales_days, w.tat_rev_days
    from {{ ref('int_req_wf__requests') }} q
    join offers t on t.request_number = q.request_no
    left join amount pm on pm.offer_id = t.offer_id
    left join {{ rw_base('base_client_det') }} c on c.customer_id = q.client_code
    left join {{ rw_base('base_source') }} s on s.source_code = q.source_code
    left join {{ rw_base('base_contract_det') }} p
           on p.branch_code = t.branch_code and p.offer_number = t.offer_number
    left join {{ ref('int_req_wf__request_workflow') }} w
           on w.request_no = q.request_no and w.category_group = q.category_group
), finalize as (
    -- One lookup per contract, aggregated once (a per-row scalar subquery on the ledger table started PX 15k times: 4 min).
    select ar.contract_number, max(ar.created_by) as contract_finalize_user
    -- direct source() on purpose: the ledger table has no soft-delete filter
    from {{ source('req_wf_base_common', 'base_ledger_trans_det') }} ar
    where ar.contract_number in (select contract_no from joined where contract_no is not null)
      and ar.document_type in ('IN', 'CR')
    group by ar.contract_number
), flagged as (
    select j.*,
           case when j.contract_no is null and j.notified_sales = 1 and j.has_approve_after_2022 = 0 then 1 else 0 end
               as pending_with_sales,
           case when j.contract_no is null and j.notified_sales = 1 and j.has_approve_after_2022 = 1 then 1 else 0 end
               as pending_with_sales_feedback,
           fz.contract_finalize_user
    from joined j
    left join finalize fz on fz.contract_number = j.contract_no
)
select f.region_code, f.category_group, f.category_code, f.channel, f.segment_code, f.request_no,
       1 as is_request,
       f.request_creation_user,
       case when f.offer_no is null then 0 else 1 end as is_offer,
       f.is_approved,
       case when f.contract_no is null then 0 else 1 end as is_contract,
       f.is_rejected, f.is_loss, f.pending_with_rev, f.pending_with_sales, f.pending_with_sales_feedback,
       f.creation_date,
       decode(f.request_kind, 'N', 1, 0) as is_new,
       decode(f.request_kind, 'R', 1, 0) as is_repeat,
       decode(f.target_class, 'Y', 1, 0) as target,
       decode(f.target_class, 'Y', 0, 1) as non_target,
       u1.user_name as request_created_by,
       f.branch_code, f.client_code, f.client_name, f.source_code, f.source_name, f.offer_no,
       f.offer_creation_user, u2.user_name as offer_created_user_name,
       f.offer_status, f.offer_approved, f.offer_entry_user, f.offer_approval_date, f.offer_finalized_date,
       f.offer_approval_user, u3.user_name as approval_user_name,
       {{ rw_day_count('f.creation_date', 'f.offer_approval_date') }} as offer_duration,
       {{ rw_day_count('f.offer_creation_date', 'f.offer_finalized_date') }} as offer_unit_turn_around_time,
       {{ rw_day_count('f.offer_finalized_date', 'f.contract_creation_date') }} as offer_sales_turn_around_time,
       f.offer_approval_date_wf,
       {{ rw_day_count('f.creation_date', 'f.approval_date_any_branch') }} as offer_duration_wf,
       f.offer_approval_user_wf, f.pending_user,
       decode(f.wf_status, 'L', 1, 0) as status_lost,
       (select max(rr.reasons) from {{ rw_base('base_rev_reject_reason') }} rr
         where rr.reject_id = f.rej_reason_id and rr.category_group = f.category_group) as reject_reasons,
       (select min(trunc(rp.creation_date)) from {{ rw_base('base_request_contract') }} rp
         where rp.request_ref = f.request_no and rp.branch_code = f.branch_code) as contract_req_date,
       f.partner_code,
       (select max(sp.supplier_name) from {{ rw_base('base_supplier') }} sp
         where sp.supp_id = f.partner_code) as partner_name,
       f.wf_status, f.rej_reason_id, f.contract_no, f.contract_creation_date, f.contract_issue_date,
       f.contract_issue_date as contract_finalize_date,
       f.contract_finalize_user, u4.user_name as contract_finalize_user_name,
       f.total_amount,
       case when f.pending_with_sales = 1 then f.tat_sales_days else 0 end as tat_for_pending_sales,
       case when f.pending_with_sales_feedback = 1 then f.tat_sales_days else 0 end as tat_for_pending_sales_feedback,
       case when f.pending_with_rev = 1 then f.tat_rev_days else 0 end as tat_for_pending_rev,
       {{ rw_now() }} as edp_refreshed_at
from flagged f
left join users u1 on u1.user_key = f.request_creation_user
left join users u2 on u2.user_key = f.offer_creation_user
left join users u3 on u3.user_key = f.offer_approval_user
left join users u4 on u4.user_key = f.contract_finalize_user
