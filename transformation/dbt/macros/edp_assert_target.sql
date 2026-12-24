{#- on-run-start: stop the run unless this target is listed in var edp_targets and both the
    profile and the live session match it (database name, session user, current schema).
    A PROD VM left on target sit, or a SIT wallet behind target prd, fails here before
    anything is built. Renders no SQL, so dbt skips the hook once the checks pass. -#}
{% macro edp_assert_target() -%}
    {%- if execute -%}
        {%- set want = var('edp_targets', {}).get(target.name) -%}
        {%- if not want -%}
            {{ exceptions.raise_compiler_error("edp_assert_target: target '" ~ target.name
               ~ "' is not listed in var edp_targets (vars.yml); set DBT_TARGET in /opt/dbt/.env") }}
        {%- endif -%}
        {%- set row = run_query("select sys_context('USERENV', 'DB_NAME'), sys_context('USERENV', 'SESSION_USER'),"
                                ~ " sys_context('USERENV', 'CURRENT_SCHEMA') from dual").rows[0] -%}
        {%- set checks = [
            ('profile database', target.database, want.database),
            ('profile schema',   target.schema,   want.schema),
            ('session database', row[0],          want.database),
            ('session user',     row[1],          want.user),
            ('session schema',   row[2],          want.schema),
        ] -%}
        {%- for name, got, expected in checks -%}
            {%- if (got or '') | upper != expected | upper -%}
                {{ exceptions.raise_compiler_error("edp_assert_target: target '" ~ target.name ~ "' expects "
                   ~ name ~ " " ~ expected ~ ", got " ~ got ~ ". Check DBT_TARGET, DBT_ORACLE_* and the wallet in /opt/dbt") }}
            {%- endif -%}
        {%- endfor -%}
        {{ log("edp_assert_target: target " ~ target.name ~ " on " ~ row[0] ~ " as " ~ row[1] ~ "." ~ row[2], info=true) }}
    {%- endif -%}
{%- endmacro %}
