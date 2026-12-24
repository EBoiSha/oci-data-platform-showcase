{#- Request Workflow day counting, rebuilt from the CORE functions the Power BI report calls.
    Saturday 2000-01-08 and Sunday 2000-01-09 are the reference days; floor((d - ref) / 7) counts how many of
    that weekday fall on or before d, so the difference of two such terms counts them in a range. -#}

{#- Count of Saturdays plus Sundays among the days lo .. hi (both DATE, truncated). -#}
{% macro rw_weekend_count(lo, hi) -%}
((floor(({{ hi }} - date '2000-01-08') / 7) - floor(({{ lo }} - 1 - date '2000-01-08') / 7))
 + (floor(({{ hi }} - date '2000-01-09') / 7) - floor(({{ lo }} - 1 - date '2000-01-09') / 7)))
{%- endmacro %}

{#- core.day_count(p_date_start, p_date_end): loops cno = 1 .. trunc(end) - trunc(start) + 1 over end - cno, so it
    counts the days trunc(start) - 1 .. trunc(end) - 1 that are not Saturday or Sunday. 0 when a date is NULL or the
    end is before the start. -#}
{% macro rw_day_count(start_expr, end_expr) -%}
(case when {{ start_expr }} is null or {{ end_expr }} is null or trunc({{ end_expr }}) < trunc({{ start_expr }}) then 0
      else (trunc({{ end_expr }}) - trunc({{ start_expr }}) + 1)
           - {{ rw_weekend_count('(trunc(' ~ start_expr ~ ') - 1)', '(trunc(' ~ end_expr ~ ') - 1)') }}
 end)
{%- endmacro %}

{#- core.working_day_count(p_date_from, p_date_to): fractional days. Same day: to - from. Otherwise
    (to - from) minus the Saturdays and Sundays among trunc(from) .. to; when to is before from the loop still checks
    trunc(from) once. -#}
{% macro rw_days_excl_weekend(from_expr, to_expr) -%}
(case when trunc({{ from_expr }}) = trunc({{ to_expr }}) then {{ to_expr }} - {{ from_expr }}
      when trunc({{ to_expr }}) < trunc({{ from_expr }})
        then ({{ to_expr }} - {{ from_expr }})
             - case when to_char(trunc({{ from_expr }}), 'DY', 'NLS_DATE_LANGUAGE=AMERICAN') in ('SAT', 'SUN') then 1 else 0 end
      else ({{ to_expr }} - {{ from_expr }})
           - {{ rw_weekend_count('trunc(' ~ from_expr ~ ')', 'trunc(' ~ to_expr ~ ')') }}
 end)
{%- endmacro %}

{#- Current time in local time as DATE. CORE stores local times and its SYSDATE is local time; ADW SYSDATE is UTC.
    Use this wherever the source query uses SYSDATE. -#}
{% macro rw_now() -%}
cast(systimestamp at time zone 'Etc/GMT-1' as date)
{%- endmacro %}

{#- A BASE_COMMON table of the request-workflow models without soft-deleted rows (IS_DELETED 'Y'), as an inline view.
    source() is called here, so lineage stays as with a direct source() call. -#}
{% macro rw_base(table) -%}
(select * from {{ source('req_wf_base_common', table) }} where nvl(is_deleted, 'N') = 'N')
{%- endmacro %}
