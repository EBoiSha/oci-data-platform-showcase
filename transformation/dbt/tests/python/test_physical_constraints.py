"""Offline DDL/lifecycle checks; Oracle integration remains a deployment check."""
import hashlib
import json
import re
import unittest
from pathlib import Path
from types import SimpleNamespace as NS

import agate
from jinja2 import Environment, StrictUndefined

ROOT = Path(__file__).resolve().parents[2]


class Returned(Exception):
    def __init__(self, value):
        self.value = value


def returned(value):
    raise Returned(value)


class Constraints(unittest.TestCase):
    def setUp(self):
        self.sql = []
        self.macros = {}
        self.nodes = {}
        self.selected = []
        self.relations = {}
        self.reply = lambda sql: agate.Table([], ['a', 'b', 'c', 'd'])
        self.flags = NS(WHICH='build', FULL_REFRESH=False)
        self.env = Environment(undefined=StrictUndefined, extensions=['jinja2.ext.do'])
        self.env.globals.update(
            edp_assert_target=lambda: None, execute=True, flags=self.flags, graph=NS(nodes=self.nodes), project_name='dbt_edp',
            selected_resources=self.selected, local_md5=lambda s: hashlib.md5(s.encode()).hexdigest(),
            run_query=self.query, log=lambda *a, **kw: '',
            adapter=NS(get_relation=lambda **kw: self.relations.get(kw['identifier'])),
            exceptions=NS(raise_compiler_error=lambda s: (_ for _ in ()).throw(ValueError(s))),
            **{'return': returned})
        sources = '\n'.join((ROOT / 'macros' / f).read_text() for f in ['edp_constraint_specs.sql', 'edp_physical_constraints.sql'])
        blocks = re.findall(r'{% macro (\w+).*?{% endmacro %}', sources, re.S)
        for name in blocks:
            self.env.globals[name] = self.wrapper(name)
        for block in re.findall(r'{% macro .*?{% endmacro %}', sources, re.S):
            name = re.search(r'macro (\w+)', block)[1]
            self.macros[name] = getattr(self.env.from_string(block).make_module(), name)

    def wrapper(self, name):
        def invoke(*a, **kw):
            try:
                return self.macros[name](*a, **kw)
            except Returned as result:
                return result.value
        return invoke

    def call(self, name, *a, **kw):
        return self.wrapper(name)(*a, **kw)

    def query(self, sql):
        self.sql.append(sql)
        return self.reply(sql)

    def node(self, name, materialized='table', selected=True):
        node = NS(name=name, alias=name.upper(), schema='DBT_EDP', database='SIT',
                  package_name='dbt_edp', resource_type='model', unique_id='model.dbt_edp.'+name,
                  config=NS(materialized=materialized, get=lambda key: False))
        self.nodes[node.unique_id] = node
        if selected:
            self.selected.append(node.unique_id)
        return node

    def test_registry_is_limited_to_crm_analytics_resources(self):
        specs = self.call('edp_constraint_specs')
        self.assertEqual(len(specs), 4)
        self.assertTrue(all(name.startswith('crm_') for name in specs))

    def test_crm_foreign_keys_point_to_primary_keys(self):
        specs = self.call('edp_constraint_specs')
        for spec in specs.values():
            for fk in spec['foreign_keys']:
                self.assertEqual(fk['parent_columns'], specs[fk['parent']]['primary_key'])
        self.assertNotIn('created_date', [c for fk in specs['crm_tickets']['foreign_keys'] for c in fk['columns']])

    def test_names_fit_old_oracle_limit_and_include_schema(self):
        node = self.node('base_finance__gl_import_references')
        name = self.call('edp_constraint_name', node, 'PK', ['je_header_id'])
        self.assertLessEqual(len(name), 30)
        node.schema = 'OTHER'
        self.assertNotEqual(name, self.call('edp_constraint_name', node, 'PK', ['je_header_id']))

    def test_primary_unique_check_and_foreign_ddl_are_validated(self):
        node = self.node('crm_tickets')
        for kind, cols, kwargs, fragment in [
            ('PK', ['ticket_id'], {}, 'primary key (ticket_id)'),
            ('UK', ['ticket_number'], {}, 'unique (ticket_number)'),
            ('CK', ['status_code'], {'expression': 'status_code in (0, 1)'}, 'check (status_code in (0, 1))'),
            ('FK', ['owner_id'], {'parent': 'DBT_EDP.CRM_OWNERS', 'parent_columns': ['owner_id']}, 'foreign key (owner_id) references DBT_EDP.CRM_OWNERS (owner_id)')]:
            self.call('edp_ensure_constraint', node, 'DBT_EDP.CRM_TICKETS', kind, cols, **kwargs)
            self.assertIn(fragment, self.sql[-1])
            self.assertTrue(self.sql[-1].endswith('enable validate'))

    def test_existing_valid_constraint_is_not_recreated(self):
        node = self.node('crm_tickets')
        self.reply = lambda sql: agate.Table([['ticket_id']], ['column_name']) if 'all_cons_columns' in sql else agate.Table([['P','ENABLED','VALIDATED',None]], ['type','status','validated','expr'])
        self.call('edp_ensure_constraint', node, 'DBT_EDP.CRM_TICKETS', 'PK', ['ticket_id'])
        self.assertFalse(any(sql.startswith('alter') for sql in self.sql))

    def test_disabled_constraint_is_revalidated_and_drift_fails(self):
        node = self.node('crm_tickets')
        self.reply = lambda sql: agate.Table([['ticket_id']], ['column_name']) if 'all_cons_columns' in sql else agate.Table([['P','DISABLED','NOT VALIDATED',None]], ['type','status','validated','expr'])
        self.call('edp_ensure_constraint', node, 'DBT_EDP.CRM_TICKETS', 'PK', ['ticket_id'])
        self.assertIn('enable validate constraint', self.sql[-1])
        with self.assertRaisesRegex(ValueError, 'definition drift'):
            self.call('edp_ensure_constraint', node, 'DBT_EDP.CRM_TICKETS', 'PK', ['wrong_column'])

    def test_test_compile_and_unrelated_runs_do_not_mutate(self):
        node = self.node('crm_tickets')
        for command in ['test', 'compile', 'parse', 'docs generate']:
            self.flags.WHICH = command
            self.call('edp_prepare_constraints')
            self.call('edp_apply_constraints')
        self.assertEqual(self.sql, [])
        self.flags.WHICH = 'build'
        self.selected.clear()
        self.call('edp_apply_constraints')
        self.assertEqual(self.sql, [])

    def test_base_only_build_does_not_apply_constraints(self):
        self.node('base_finance__xx_invoices')
        self.relation('base_finance__xx_invoices')
        self.node('crm_owners', selected=False)
        self.relation('crm_owners')
        self.call('edp_prepare_constraints')
        self.call('edp_apply_constraints')
        self.assertEqual(self.sql, [])

    def test_partial_parent_rebuild_detaches_only_registered_incoming_keys(self):
        self.node('crm_owners')
        child = self.node('crm_tickets', selected=False)
        self.relations[child.alias] = 'DBT_EDP.CRM_TICKETS'
        self.reply = lambda sql: agate.Table([[1]], ['count'])
        self.call('edp_prepare_constraints')
        drops = [sql for sql in self.sql if sql.startswith('alter')]
        self.assertEqual(len(drops), 1)
        self.assertIn('alter table DBT_EDP.CRM_TICKETS drop constraint EDP_FK_', drops[0])

    def relation(self, name):
        class Relation:
            schema = 'DBT_EDP'
            identifier = name.upper()
            is_table = True
            def __str__(self):
                return self.schema + '.' + self.identifier
        relation = Relation()
        self.relations[relation.identifier] = relation
        return relation

    def test_end_hook_restores_partial_family_in_key_then_foreign_key_order(self):
        self.node('crm_products')
        self.node('crm_product_lines', selected=False)
        self.node('base_finance__xx_invoices', selected=False)
        for name in ['crm_products', 'crm_product_lines', 'base_finance__xx_invoices']:
            self.relation(name)
        self.reply = lambda sql: agate.Table([['N']], ['nullable']) if 'all_tab_columns' in sql else agate.Table([], ['a','b','c','d'])
        self.call('edp_apply_constraints')
        ddl = [sql for sql in self.sql if sql.startswith('alter')]
        self.assertEqual(sum('primary key' in sql for sql in ddl), 2)
        self.assertIn('foreign key (product_line_id)', ddl[-1])
        self.assertFalse(any('BASE_FINANCE' in sql for sql in ddl))

    def test_missing_parent_table_blocks_foreign_key(self):
        self.node('crm_products')
        self.relation('crm_products')
        self.reply = lambda sql: agate.Table([['N']], ['nullable']) if 'all_tab_columns' in sql else agate.Table([], ['a','b','c','d'])
        with self.assertRaisesRegex(ValueError, 'build parent table crm_product_lines'):
            self.call('edp_apply_constraints')

    def test_foreign_target_drift_is_rejected(self):
        node = self.node('crm_products')
        parent = self.relation('crm_product_lines')
        def reply(sql):
            if 'select lower(column_name)' in sql:
                return agate.Table([['product_line_id']], ['column_name'])
            if 'select p.owner' in sql:
                return agate.Table([['DBT_EDP', 'WRONG_PARENT', 'product_line_id']], ['owner','table','column'])
            return agate.Table([['R','ENABLED','VALIDATED',None]], ['type','status','validated','expr'])
        self.reply = reply
        with self.assertRaisesRegex(ValueError, 'target drift'):
            self.call('edp_ensure_constraint', node, 'DBT_EDP.CRM_PRODUCTS', 'FK', ['product_line_id'], parent=parent, parent_columns=['product_line_id'])


if __name__ == '__main__':
    unittest.main()
