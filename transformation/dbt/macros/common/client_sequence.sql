{% macro common_prepare_client_sequence() %}
    {%- set schema = this.schema | upper -%}
    {%- if schema != target.schema | upper or schema == 'BASE_COMMON'
        or not modules.re.fullmatch('[A-Z][A-Z0-9_$#]*', schema) -%}
        {{ exceptions.raise_compiler_error('Client sequence must be created in the configured dbt target schema.') }}
    {%- endif %}
DECLARE
    sequence_count PLS_INTEGER;
    table_count PLS_INTEGER;
    next_client_id NUMBER := 1;
BEGIN
    SELECT COUNT(*) INTO sequence_count
    FROM all_sequences
    WHERE sequence_owner = '{{ schema }}'
      AND sequence_name = 'BASE_CLIENT_DET_SEQ';

    IF sequence_count = 0 THEN
        SELECT COUNT(*) INTO table_count
        FROM all_tables
        WHERE owner = '{{ schema }}'
          AND table_name = 'BASE_CLIENT_DET';

        IF table_count > 0 THEN
            EXECUTE IMMEDIATE
                'SELECT GREATEST(1, FLOOR(NVL(MAX(CLIENT_ID), 0)) + 1) FROM {{ this }}'
                INTO next_client_id;
        END IF;

        EXECUTE IMMEDIATE 'CREATE SEQUENCE {{ schema }}.BASE_CLIENT_DET_SEQ START WITH '
            || TO_CHAR(next_client_id, 'FM9999999999999')
            || ' INCREMENT BY 1 MAXVALUE 9999999999999 NOCYCLE';
    END IF;
END;
{% endmacro %}
