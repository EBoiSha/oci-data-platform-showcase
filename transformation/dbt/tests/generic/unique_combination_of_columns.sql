{#- Fails with one row per combination of the listed columns that occurs more than once.
    For composite keys, where the built-in unique test (one column) does not apply. -#}
{% test unique_combination_of_columns(model, combination_of_columns) %}
{%- set column_list = combination_of_columns | join(', ') %}
select {{ column_list }}, count(*) as n_rows
from {{ model }}
group by {{ column_list }}
having count(*) > 1
{% endtest %}
