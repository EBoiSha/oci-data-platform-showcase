# OCI Data Platform: Ingestion, Orchestration and Transformation at Production Scale

[![tests](https://github.com/EBoiSha/oci-data-platform-showcase/actions/workflows/ci.yml/badge.svg)](https://github.com/EBoiSha/oci-data-platform-showcase/actions/workflows/ci.yml)

**Every night, hundreds of tables from Oracle and Microsoft SQL Server source databases have to land in the data
warehouse, correct and on time, before the business day starts.** I took over an existing enterprise data platform on
Oracle Cloud Infrastructure (OCI), rewrote most of its design and owned it in production. This repository shows the
result: Spark and VM-based ingestion into a parquet data lake, MERGE-based warehouse layers, Apache Airflow
orchestration, dbt transformations, a near-real-time replicator, and the operational tooling around them.

| What changed | Before | After |
|---|---|---|
| Spark applications per ingestion group | one per table | **one per group** |
| Job-minutes per group (pilot) | baseline | **about two thirds less** |
| Nightly ingestion window | baseline | **about two thirds shorter** |
| Re-making one lost slice (pilot) | on a Spark pool | **about four times faster** on an existing VM, identical output |

> **About this repository.** This is a curated, sanitized excerpt of professional work. Names, identifiers,
> addresses and figures are generic, rounded or synthetic, and configuration is cut to small examples. It contains no
> data and no credentials. Four components run and pass their tests on a laptop, and so do the Airflow logic tests (see
> below). The rest is shown for reference, because it needs an ingestion framework, database objects and cloud
> resources that are not part of this repository.

## Architecture

![Production data platform end to end](docs/images/architecture.svg)

How a night runs:

1. **Airflow** runs on two VMs, one active and one on standby. Generated project DAGs start the ingestion groups
   through stored procedures in the warehouse's ETL schema. Most of them also run their MERGE scripts right after their
   own ingestion.
2. **OCI Data Integration** is only the launcher: it creates one task run per batch part. The **batch runner** runs
   every scheduled ingestion group as one Spark application per part, on a dedicated **OCI Data Flow** pool.
3. Sources are **Oracle Database** (core applications and Oracle E-Business Suite) and **Microsoft SQL Server**. They
   are read over JDBC from a read-only standby. Deltas use a change column or `ORA_ROWSCN`.
4. Every load writes one parquet slice to **OCI Object Storage**. The slices are exposed to the warehouse as
   external tables (`RAW_<source>`), with audit rows and watermarks in the ETL schema.
5. In **Autonomous Data Warehouse 19c** (ECPU autoscaling; HIGH / MEDIUM / LOW services), one hand-written MERGE per
   table builds the `BASE_<domain>` layer. Materialized views and roll-ups are refreshed by database scheduler jobs.
   A separate hard-delete flow flags deleted rows.
6. **dbt** builds the dashboard, KPI and workflow-report marts at 06:00 into its own schema. Readers use one view
   schema per use case. Consumers are Power BI Report Server dashboards, analysts (roles, redaction for some) and
   business reports.
7. A **second OCI region** holds the Autonomous Data Guard peer for disaster recovery.

Decisions D1 to D10, HA, sizing, promotion and lessons learned: [`docs/architecture.md`](docs/architecture.md).

![Status dashboard rendered from synthetic data](docs/images/dashboard-overview.png)
<sub>The status dashboard (`dashboard/`), rendered from the synthetic data set in `dashboard/demo/`.</sub>

## Key features

- **Batch ingestion on Spark:** many tables run in one OCI Data Flow application instead of one application per
  table. Each table stays isolated, with its own audit row and watermark. Backfill modes re-make the slices a night
  missed.
- **Reloads and backfills without Spark:** pyarrow tools on a VM reload tables, extract custom date ranges and re-make
  RAW slices. Each result is checked slice by slice and hash by hash against what Spark would have written. Oracle
  and SQL Server sources are both supported.
- **Airflow 3 driven by metadata:** project DAGs are generated from the warehouse's job registry. They took over every
  scheduled ingestion group from the previous scheduler, first in shadow and then as the real launcher. Each step has
  a rollback script.
- **Data correctness checks:** key-count tests compare the distinct MERGE keys in BASE with the source keys. A daily
  read-only sweep classifies Spark commit errors and lists the slices that need a re-make.
- **dbt on Oracle ADW:** a target guard refuses to build on the wrong database, and physical constraints are managed
  as code. An incremental MERGE macro handles updates, and reader schemas give each consumer only what it needs.
- **Near-real-time replication:** the replicator reads windows from a read-only standby, by update stamp, creation
  date, key range or the full table. It diffs them against a snapshot and appends the changes to `LIVE_*` tables in
  15-minute cycles; a `CUR_*` view returns the newest version of each key. Pilot scope.
- **Production operations:** two VMs run active/standby, with a PostgreSQL streaming replica and a failover runbook.
  Access goes through a private API gateway with internal-CA TLS, and a self-contained status page is re-rendered on a
  timer.
- **AI-assisted operations with guardrails:** hooks block credential files, pushes to `main` and writes on an unknown
  database, and ask before a production write.
  [`docs/ai-assisted-workflow.md`](docs/ai-assisted-workflow.md) describes the setup.

## Tech stack

| Area | Tools |
|---|---|
| Languages | Python 3.11, SQL and PL/SQL (Oracle), T-SQL, Bash, Jinja |
| Data processing | Apache Spark 3.5 (OCI Data Flow), pyarrow, pandas, parquet |
| Orchestration | Apache Airflow 3.3 (LocalExecutor, DAGs generated from metadata), OCI Data Integration (launcher) |
| Transformation | dbt Core with dbt-oracle |
| Sources | Oracle Database 19c, Oracle E-Business Suite, Microsoft SQL Server, SharePoint lists |
| Storage and databases | OCI Object Storage (data lake), Oracle Autonomous Data Warehouse, Autonomous Data Guard, PostgreSQL (Airflow metadata) |
| Cloud and infrastructure | OCI Compute, API Gateway, Vault, IAM, nginx, systemd, firewalld |
| Consumers | Power BI Report Server, SQL clients, reader schemas |
| Quality and delivery | pytest, GitHub Actions, feature branches and pull requests, release packages with guards and rollback |
| AI tooling | Claude Code: hooks, skills and sub-agents for guarded operations |

## Technical decisions

- **Many tables per Spark application.** Starting one Data Flow application per table made start-up time and pool
  capacity the bottleneck. The batch runner runs a group of tables in one Spark session and leaves the existing job
  code unchanged: a build step embeds it and checks its sha256 (the job code itself is not part of this repository). One table's failure does not stop the
  rest of the group.
- **VMs instead of Spark pools for backfills.** Most reloads touch a few slices of a few tables. pyarrow on a VM that
  already exists was faster and cheaper than starting a pool. Before anything is replaced, the tools prove the result
  equals the Spark output, with a row-level anti-join on the row hash.
- **The parquet calendar trap.** Spark 3 writes dates in the proleptic Gregorian calendar, but the warehouse reads
  them in the hybrid Julian calendar, so dates before 1582 move by a few days. The fix was to set the LEGACY rebase on
  *every* write route, and to add a guard in the hard-delete flow for keys with such dates.
- **MERGE keys follow source keys.** A target keyed differently from its source fans out rows or misses deletes. Automated
  key-count tests enforce the rule, so it does not depend on review.
- **Airflow without touching the shared scheduler objects.** The new DAGs call warehouse procedures that create the
  runs and write the audit rows. The legacy schedules were disabled one project at a time and never edited, so every
  step could be rolled back.
- **HA within the limits of the stack.** Running several Airflow schedulers needs one shared metadata database. Until
  that exists, the two VMs run active/standby with a streaming replica and a documented failover.

## Repository layout

| Path | What it shows | Runs locally |
|---|---|---|
| [`ingestion/batch-runner/`](ingestion/batch-runner) | Many tables in one Spark application; backfill modes | Reference only (needs the ingestion framework) |
| [`ingestion/vm-backfill/`](ingestion/vm-backfill) | Reload, extract and RAW re-make with pyarrow; slice comparison | ✅ 29 tests |
| [`ingestion/raw-query/`](ingestion/raw-query) | Packaged CLI for read-only queries on lake parquet | ✅ 12 tests |
| [`orchestration/airflow/`](orchestration/airflow) | Project DAGs; reload, key-count and commit-error DAGs; PROD VM setup | ✅ 33 logic tests; the DAGs need Airflow on Linux |
| [`transformation/dbt/`](transformation/dbt) | Target guard, constraints, incremental MERGE, example mart | Reference only (needs ADW) |
| [`realtime/`](realtime) | Near-real-time replicator with windows, state and cycles | ✅ 84 tests |
| [`dashboard/`](dashboard) | Status page renderer, systemd timer, nginx | ✅ 28 tests + demo |
| [`ops/`](ops) | Daily commit-error sweep | Reference only |
| [`ai-workflow/`](ai-workflow) | Rules file, guard and scope hooks, two skills, two sub-agents | Reference only |
| [`docs/`](docs) | Architecture and workflow write-ups, diagrams | — |

## Local setup

You need Python 3.11 and git. The steps below need no cloud account and no database.

```bash
git clone https://github.com/EBoiSha/oci-data-platform-showcase.git
cd oci-data-platform-showcase
python3.11 -m venv .venv
source .venv/bin/activate            # Windows: .venv\Scripts\activate
python -m pip install --upgrade pip
```

Run the test suites:

```bash
pip install -e "ingestion/raw-query[test]"
(cd ingestion/raw-query && python -m pytest -q)

pip install -r ingestion/vm-backfill/requirements.txt pytest
(cd ingestion/vm-backfill && python -m pytest -q)

pip install -e "realtime[dev]"
(cd realtime && python -m pytest -q)

pip install -r dashboard/requirements.txt
(cd dashboard && python -m pytest -q)

(cd orchestration/airflow && python -m pytest -q tests/test_project_logic.py)   # no Airflow needed
```

Render the status dashboard from synthetic data and open it in a browser:

```bash
cd dashboard
python demo/make_sample_data.py > demo/sample_data.json
python app/edpmon_render.py --from-json demo/sample_data.json --out demo/index.html
# then open demo/index.html
```

Environment variables matter only against real infrastructure. These templates list every setting:
`orchestration/airflow/infra/airflow.env.template`, `transformation/dbt/infra/dbt.env.template` and
`ingestion/vm-backfill/vmbf_config.example.json`. The dashboard's database mode reads `EDPMON_DB_USER`,
`EDPMON_DB_PASSWORD`, `EDPMON_DB_DSN`, `EDPMON_WALLET_DIR` and `EDPMON_WALLET_PASSWORD`. Secrets always come from the
environment or from root-only files, never from the repository.

## My role and the team

The platform already existed when I took over ownership; I then redesigned most of it. The batch runner is my own design
and build. I re-architected the orchestration, first moving the ingestion groups to the batch runner and then their
scheduling to Airflow, and added the backfill tooling, the data-correctness checks and the status dashboard.

I led a team of full-time engineers and interns. They tested changes before each rollout, supported the platform in daily
operation and built and extended parts of it. Nightly operations and incident analysis were shared across the team.
