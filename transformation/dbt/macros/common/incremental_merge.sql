{% macro get_incremental_common_merge_sql(args) %}
    {% set metadata = config.get('meta') %}
    {% set insert_columns = metadata['common_merge_columns'] %}
    {% set update_columns = config.get('merge_update_columns', []) %}
    merge into {{ args['target_relation'] }} target_row
    using {{ args['temp_relation'] }} source_row
    on ({{ metadata['common_merge_predicate'] }})
    {% if update_columns %}
    when matched then update set
        {% for column in update_columns %}
        target_row.{{ column }} = source_row.{{ column }}{% if not loop.last %},{% endif %}
        {% endfor %}
    {% endif %}
    when not matched then insert ({{ insert_columns | join(', ') }})
    values (
        {% for column in insert_columns %}
        source_row.{{ column }}{% if not loop.last %},{% endif %}
        {% endfor %}
    )
{% endmacro %}
