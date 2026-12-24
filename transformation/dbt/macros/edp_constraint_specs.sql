{# Physical constraints for the analytics layer. Shortened example: one fact table and its parents. #}
{% macro edp_constraint_specs() %}
{% set specs = {
  "crm_product_lines": {
    "primary_key": ["product_line_id"],
    "not_null": ["product_group"],
    "unique": [],
    "checks": [{"column": "product_group", "expression": "product_group in ('Group A', 'Group B', 'Other')"}],
    "foreign_keys": []
  },
  "crm_products": {
    "primary_key": ["product_id"],
    "not_null": ["product_line_id"],
    "unique": [],
    "checks": [],
    "foreign_keys": [
      {"columns": ["product_line_id"], "parent": "crm_product_lines", "parent_columns": ["product_line_id"]}
    ]
  },
  "crm_owners": {
    "primary_key": ["owner_id"],
    "not_null": ["owner_type"],
    "unique": [],
    "checks": [{"column": "owner_type", "expression": "owner_type in ('user', 'team', 'Unknown')"}],
    "foreign_keys": []
  },
  "crm_tickets": {
    "primary_key": ["ticket_id"],
    "not_null": ["ticket_number", "product_id", "owner_id", "status", "created_at"],
    "unique": [["ticket_number"]],
    "checks": [{"column": "status", "expression": "status in ('Active', 'Resolved', 'Cancelled', 'Unknown')"}],
    "foreign_keys": [
      {"columns": ["product_id"], "parent": "crm_products", "parent_columns": ["product_id"]},
      {"columns": ["owner_id"], "parent": "crm_owners", "parent_columns": ["owner_id"]}
    ]
  }
} %}
{{ return(specs) }}
{% endmacro %}
