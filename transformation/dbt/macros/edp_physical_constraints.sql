{# End-of-run DDL avoids attaching FKs to dbt's renamed backup tables.
   Names fit Oracle's older 30-byte limit. Only registered project tables change. #}
{% macro edp_constraint_name(node, kind, columns) %}
  {{ return('EDP_' ~ kind ~ '_' ~ local_md5(node.schema ~ '.' ~ node.alias ~ ':' ~ kind ~ ':' ~ (columns | join(',')))[:22] | upper) }}
{% endmacro %}

{% macro edp_constraint_nodes() %}
  {% set nodes = {} %}
  {% for node in graph.nodes.values() if node.resource_type in ['model', 'seed'] and node.package_name == project_name %}
    {% if node.name in edp_constraint_specs() %}
      {% do nodes.update({node.name: node}) %}
    {% endif %}
  {% endfor %}
  {{ return(nodes) }}
{% endmacro %}

{% macro edp_constraint_relation(node) %}
  {{ return(adapter.get_relation(database=node.database, schema=node.schema, identifier=node.alias)) }}
{% endmacro %}

{% macro edp_constraints_active(nodes) %}
  {% if not execute or flags.WHICH not in ['run', 'build', 'seed'] %}
    {{ return(false) }}
  {% endif %}
  {% for node in nodes.values() if node.unique_id in selected_resources %}
    {{ return(true) }}
  {% endfor %}
  {{ return(false) }}
{% endmacro %}

{% macro edp_prepare_constraints() %}
  {% if execute %}
    {% set nodes = edp_constraint_nodes() %}
    {% if edp_constraints_active(nodes) %}
      {% for child_name, spec in edp_constraint_specs().items() if child_name in nodes %}
        {% set child = nodes[child_name] %}
        {% for fk in spec.foreign_keys if fk.parent in nodes %}
          {% set parent = nodes[fk.parent] %}
          {# Incremental MERGE does not replace its target. Seed and table do. #}
          {% if parent.unique_id in selected_resources and (parent.resource_type == 'seed' or parent.config.materialized == 'table' or (flags.FULL_REFRESH and parent.config.get('full_refresh') != false)) %}
            {% set cname = edp_constraint_name(child, 'FK', fk.columns) %}
            {% set existing = run_query("select count(*) from all_constraints where owner = upper('" ~ child.schema ~ "') and table_name = upper('" ~ child.alias ~ "') and constraint_name = '" ~ cname ~ "' and constraint_type = 'R'") %}
            {% if existing.rows[0][0] > 0 %}
              {% set relation = edp_constraint_relation(child) %}
              {% do run_query('alter table ' ~ relation ~ ' drop constraint ' ~ cname) %}
              {% do log('Temporarily detached ' ~ cname ~ ' for rebuild of ' ~ parent.name, info=true) %}
            {% endif %}
          {% endif %}
        {% endfor %}
      {% endfor %}
    {% endif %}
  {% endif %}
{% endmacro %}

{% macro edp_ensure_constraint(node, relation, kind, columns, expression=none, parent=none, parent_columns=none) %}
  {% set cname = edp_constraint_name(node, kind, columns) %}
  {% set types = {'PK': 'P', 'UK': 'U', 'FK': 'R', 'CK': 'C'} %}
  {% set existing = run_query("select constraint_type, status, validated, search_condition_vc from all_constraints where owner = upper('" ~ node.schema ~ "') and table_name = upper('" ~ node.alias ~ "') and constraint_name = '" ~ cname ~ "'") %}
  {% if existing.rows | length %}
    {% set actual_columns = run_query("select lower(column_name) from all_cons_columns where owner = upper('" ~ node.schema ~ "') and table_name = upper('" ~ node.alias ~ "') and constraint_name = '" ~ cname ~ "' order by position") %}
    {% if existing.rows[0][0] != types[kind] or (actual_columns.columns[0].values() | list) != columns %}
      {{ exceptions.raise_compiler_error('Constraint definition drift: ' ~ cname ~ ' on ' ~ relation) }}
    {% endif %}
    {% if kind == 'CK' and existing.rows[0][3] | lower | replace(' ', '') != expression | lower | replace(' ', '') %}
      {{ exceptions.raise_compiler_error('Check expression drift: ' ~ cname) }}
    {% endif %}
    {% if kind == 'FK' %}
      {% set actual_parent = run_query("select p.owner, p.table_name, lower(pc.column_name) from all_constraints c join all_constraints p on p.owner = c.r_owner and p.constraint_name = c.r_constraint_name join all_cons_columns pc on pc.owner = p.owner and pc.constraint_name = p.constraint_name where c.owner = upper('" ~ node.schema ~ "') and c.constraint_name = '" ~ cname ~ "' order by pc.position") %}
      {% if actual_parent.rows[0][0] != parent.schema | upper or actual_parent.rows[0][1] != parent.identifier | upper or (actual_parent.columns[2].values() | list) != parent_columns %}
        {{ exceptions.raise_compiler_error('Foreign-key target drift: ' ~ cname) }}
      {% endif %}
    {% endif %}
    {% if existing.rows[0][1] != 'ENABLED' or existing.rows[0][2] != 'VALIDATED' %}
      {% do run_query('alter table ' ~ relation ~ ' enable validate constraint ' ~ cname) %}
    {% endif %}
  {% else %}
    {% if kind == 'PK' %}
      {% set definition = 'primary key (' ~ columns | join(', ') ~ ')' %}
    {% elif kind == 'UK' %}
      {% set definition = 'unique (' ~ columns | join(', ') ~ ')' %}
    {% elif kind == 'FK' %}
      {% set definition = 'foreign key (' ~ columns | join(', ') ~ ') references ' ~ parent ~ ' (' ~ parent_columns | join(', ') ~ ')' %}
    {% else %}
      {% set definition = 'check (' ~ expression ~ ')' %}
    {% endif %}
    {% do log('Adding ' ~ cname ~ ' on ' ~ relation, info=true) %}
    {% do run_query('alter table ' ~ relation ~ ' add constraint ' ~ cname ~ ' ' ~ definition ~ ' enable validate') %}
  {% endif %}
{% endmacro %}

{% macro edp_apply_constraints(force=false) %}
  {% if execute %}
    {% set nodes = edp_constraint_nodes() %}
    {% if force %}
      {% do edp_assert_target() %}
    {% endif %}
    {% if force or edp_constraints_active(nodes) %}
      {% set relations = {} %}
      {% set specs = edp_constraint_specs() %}
      {# On partial runs, restore relationships to existing unselected tables too. #}
      {% for name, node in nodes.items() %}
        {% set relation = edp_constraint_relation(node) %}
        {% if relation is not none and relation.is_table %}
          {% do relations.update({name: relation}) %}
        {% elif relation is not none %}
          {{ exceptions.raise_compiler_error('Constraints require a table; rebuild ' ~ name ~ ' to convert the existing view.') }}
        {% endif %}
      {% endfor %}
      {# All parent keys must exist before any foreign key is added. #}
      {% for name, relation in relations.items() %}
        {% set node = nodes[name] %}
        {% set spec = specs[name] %}
        {% do edp_ensure_constraint(node, relation, 'PK', spec.primary_key) %}
        {% for columns in spec.unique %}
          {% do edp_ensure_constraint(node, relation, 'UK', columns) %}
        {% endfor %}
        {% for column in spec.not_null %}
          {% set nullable = run_query("select nullable from all_tab_columns where owner = upper('" ~ node.schema ~ "') and table_name = upper('" ~ node.alias ~ "') and column_name = upper('" ~ column ~ "')") %}
          {% if not nullable.rows | length %}
            {{ exceptions.raise_compiler_error('Missing constraint column ' ~ relation ~ '.' ~ column) }}
          {% elif nullable.rows[0][0] == 'Y' %}
            {% do run_query('alter table ' ~ relation ~ ' modify (' ~ column ~ ' not null)') %}
          {% endif %}
        {% endfor %}
        {% for check in spec.checks %}
          {% do edp_ensure_constraint(node, relation, 'CK', [check.column], expression=check.expression) %}
        {% endfor %}
      {% endfor %}
      {% for name, relation in relations.items() %}
        {% for fk in specs[name].foreign_keys %}
          {% if fk.parent in relations %}
            {% do edp_ensure_constraint(nodes[name], relation, 'FK', fk.columns, parent=relations[fk.parent], parent_columns=fk.parent_columns) %}
          {% else %}
            {{ exceptions.raise_compiler_error('Cannot enforce FK from ' ~ name ~ ': build parent table ' ~ fk.parent ~ ' first (select ancestors with +).') }}
          {% endif %}
        {% endfor %}
      {% endfor %}
    {% endif %}
  {% endif %}
{% endmacro %}
