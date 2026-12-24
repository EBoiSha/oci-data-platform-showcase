-- Run as the dbt target owner after a successful build/end hook.
select c.table_name, c.constraint_name, c.constraint_type,
       c.status, c.validated,
       listagg(cc.column_name, ', ') within group (order by cc.position) as columns,
       p.owner as parent_owner, p.table_name as parent_table
from user_constraints c
left join user_cons_columns cc on cc.constraint_name = c.constraint_name
left join all_constraints p
    on p.owner = c.r_owner and p.constraint_name = c.r_constraint_name
where substr(c.constraint_name, 1, 4) = 'EDP_'
group by c.table_name, c.constraint_name, c.constraint_type,
         c.status, c.validated, p.owner, p.table_name
order by c.table_name, c.constraint_type, c.constraint_name;

-- Must return no rows.
select table_name, constraint_name, status, validated
from user_constraints
where substr(constraint_name, 1, 4) = 'EDP_'
  and (status <> 'ENABLED' or validated <> 'VALIDATED');

-- PK columns and explicit NOT NULL attributes should show NULLABLE = 'N'.
select table_name, column_name, nullable
from user_tab_columns
where table_name in (
    select table_name from user_constraints
    where substr(constraint_name, 1, 4) = 'EDP_'
) and nullable = 'N'
order by table_name, column_id;
