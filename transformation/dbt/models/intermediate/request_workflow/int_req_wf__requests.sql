{{ config(materialized='table', tags=['project_request_workflow']) }}

-- One row per CORE request (CORE.REQUEST_OFFER, PK REQUEST_NO + CATEGORY_GROUP) created in the report window.
-- BASE_REQUEST_OFFER is merged on BRANCH_CODE, CATEGORY_CODE, SOURCE_CODE, REQUEST_NO, so a request whose branch,
-- category or source changed keeps its old version: take the latest version per CORE key.
-- Window as the Power BI query: creation_date BETWEEN '01-JAN-2023' AND TRUNC(SYSDATE) - 1 (the upper bound is
-- midnight, so yesterday is in only at 00:00:00).
with versions as (
    select b.*,
           row_number() over (partition by b.request_no, b.category_group
                              order by b.last_update_date desc nulls last, b.load_dt desc nulls last,
                                       b.insert_date desc nulls last) as version_rank
    from {{ rw_base('base_request_offer') }} b
)
select region_code, category_group, category_code, channel, request_no, created_by, offer_no, creation_date, request_kind,
       target_class, branch_code, client_code, source_code, status, rej_reason_id, partner_code
from versions
where version_rank = 1
  and creation_date between date '{{ var("req_wf_start_date", "2023-01-01") }}' and trunc({{ rw_now() }}) - 1
