# dbt project on Oracle Autonomous Data Warehouse

Builds reporting models on top of the platform's `BASE_*` tables and writes only to its own schema. It leaves the
ingestion framework, the hand-written MERGE scripts and the job registry alone. This is an excerpt: one example mart
(`request_workflow`) plus the macros that make dbt safe on a shared warehouse.

## Layout

| Path | Content |
|---|---|
| `models/intermediate/`, `models/marts/` | The example mart: views that reshape BASE tables, and the tables a report reads |
| `macros/edp_assert_target.sql` | Refuses to build when profile and live session are not the database, user and schema listed for the target |
| `macros/edp_physical_constraints.sql`, `edp_constraint_specs.sql` | Primary, unique, foreign and check constraints as code, validated after each build |
| `macros/common/` | Incremental MERGE strategy and a sequence helper |
| `macros/request_workflow/` | Working-day arithmetic that reproduces a source function in plain SQL |
| `tests/python/` | Macro tests without a database |
| `infra/` | VM setup, the `dbt-run` wrapper, settings template |

## Running dbt

On a VM, always through the wrapper. It loads the settings, checks the wallet and takes a build lock:

```bash
dbt-run debug
dbt-run build --selector <selector>
```

- **Target guard.** Every `build`, `run`, `test`, `seed` and `snapshot` first compares the session with `edp_targets`
  in `vars.yml`. A production VM left on the test target, or the reverse, stops before anything is built.
- **Build lock.** A second build waits for the first one, so a manual and a scheduled build never write at once.
- **Instance wallets.** Each environment uses the wallet of its own database, not a regional one.
- **Exact versions.** dbt-core, dbt-oracle and every dependency are pinned and installed in the test environment first.

## Working with git

Feature branches from `main`, tested in their own checkout on the test VM, one reviewer other than the author, squash
merge. Every model of a project carries the tag `project_<name>`, so a branch builds only its own project.
