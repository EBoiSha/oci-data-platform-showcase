# Architecture

The production platform after its redesign, written as an architecture decision record. I took the platform over as a
running system and rewrote most of its design; the decisions below are from that phase. Names are generic.

![Production data platform end to end](images/architecture.svg)

The diagram shows production end to end: the Airflow and dbt VM pair, the vendor source databases behind a read-only
standby, Spark ingestion launched through OCI Data Integration, RAW parquet in Object Storage, the BASE layer and dbt
marts in Autonomous Data Warehouse, the consumers, the side flows and the disaster-recovery region.

## Layers

| Layer | Technology | Role |
|---|---|---|
| Sources | Oracle Database 19c (core applications), Oracle E-Business Suite, Microsoft SQL Server, SharePoint lists | Read over JDBC from read-only standbys / replicas; deltas by change column or `ORA_ROWSCN` |
| Ingestion | OCI Data Flow (Spark 3.5) batch runner; VM tools (pyarrow) for reloads and backfills | Delta extraction into `_DELTA` slices, post-processing into RAW parquet partitioned by `load_dt` |
| Lake | OCI Object Storage | `TABLE_DELTA/load_dt=…` and `TABLE/load_dt=…`, external partitioned tables in the warehouse |
| Warehouse | Autonomous Data Warehouse | `BASE_*` schemas built by MERGE scripts from RAW; DWH audit and context tables |
| Transformation | dbt Core (dbt-oracle) | New reporting models in an own schema; readers use schema-only views per use case |
| Orchestration | Apache Airflow 3 on two VMs | Project DAGs launch ingestion groups, run MERGEs and dbt builds |
| Near real time | Python replicator on a VM (pilot) | Windowed reads of selected tables every 15 minutes, appended to `LIVE_*` tables; a `CUR_*` view returns the newest version per key |
| Monitoring | Static dashboard rendered from audit tables; Airflow run history | Nightly status, durations against a 7-day median |
| Consumers | Power BI Report Server, analysts, business reports | One read-only view schema and role per use case |

## Decisions (D1–D10)

| # | Topic | Decision | As built |
|---|---|---|---|
| D1 | Runtime | One VM shape for dbt + Airflow, deployed as an HA pair | Two identical VMs in different fault domains; one active |
| D2 | Airflow metadata | PostgreSQL on the VMs first, managed PostgreSQL later | Primary on VM 1, streaming replica on VM 2; Airflow stopped on VM 2 |
| D3 | Identity and secrets | VM instance principal + Vault; Airflow calls warehouse procedures that create the task runs | Launch through warehouse procedures; no cloud credential and no ETL password in Airflow |
| D4 | Orchestration scope | Per project first, then Airflow replaces Data Integration | All scheduled ingestion groups launched by generated project DAGs; legacy schedules disabled |
| D5 | Promotion | One repository per tool; `main` = PROD; PROD code under `infra/prod/` | Pull requests into `main` (squash); release = package of both `main` commits installed on both VMs |
| D6 | Where dbt writes | Own schema first, BASE tables after cut-over | Dashboard, KPI and workflow-report marts live in the dbt schema, read through reader schemas |
| D7 | Network | Private API Gateway with internal-CA certificate on 443 | `/airflow` and `/airflow/dbt-docs` behind the gateway, personal Airflow accounts |
| D8 | Observability | Audit tables first, one status page on top | Project DAGs fail a report task on errors; status dashboard re-rendered every 15 minutes |
| D9 | Disaster recovery | HA pair covers VM loss; Autonomous Data Guard covers the warehouse | Failover runbook; cross-region standby |
| D10 | Data protection | Re-grant procedures, separate technical users per tool, one read-only schema and role per use case | As decided |

## Nightly flow

```mermaid
sequenceDiagram
  participant AF as Airflow project DAG
  participant ADW as Warehouse (ETL procedures)
  participant DI as Data Integration
  participant DF as Data Flow batch runner
  participant OS as Object Storage
  AF->>ADW: launch group (procedure, audit row)
  ADW->>DI: create task run
  DI->>DF: start batch application (N tables)
  DF->>OS: write _DELTA slice, then RAW slice
  DF->>ADW: job audit (status, counts, watermark)
  AF->>ADW: poll audit until the group is done
  AF->>ADW: run the project's MERGE scripts (BASE_*)
  AF->>ADW: dbt build for marts that depend on it
```

## High availability

- Both VMs carry the same code at the same commit and are deployed in the same release batch.
- Airflow runs active/standby until the metadata database is shared, because several schedulers need one database.
- Failover: promote the PostgreSQL replica, start Airflow on VM 2, switch the gateway back end (runbook in
  `orchestration/airflow/infra/prod/README.md`).

## Sizing the runtime

dbt runs its SQL in the warehouse, so the VMs mainly parse, schedule and run one process per task. Levers:
light DAG files generated from metadata without top-level queries, `parallelism` and pools per source/target,
one dbt call per DAG with a selector, partial parsing, and database sessions per dbt thread counted against the
warehouse consumer group.

## Migration path for one project

1. **Takeover with unchanged logic:** the project DAG runs in shadow next to the old schedule, then takes over;
   the old schedule is disabled with a rollback script.
2. **MERGEs in Airflow:** the project's existing MERGE procedures run right after its own ingestion.
3. **dbt cut-over (gated):** a dbt model replaces a BASE MERGE once key, grain, hard-delete flow and dependents
   pass their gates; consumers keep the same table name.

## Lessons learned

- After a DR role switch, check the database role before the first write.
- Spark writes parquet dates with the proleptic calendar; old dates shift unless the LEGACY rebase is set on every
  write route, not only the new ones.
- A MERGE key must follow the source table's key; key-count tests of BASE vs source check it.
- Hard-delete flows that compare full key sets need a size guard and a guard for keys the source never lists.
- Backfills and reloads run faster and cheaper on a VM with pyarrow than on a Spark pool for this data size.

## Role and team

The platform already existed when I took over ownership. I redesigned most of it: batch ingestion,
orchestration, backfill tooling, data-correctness checks and the runtime described here. I led a team of full-time
engineers and interns that tested changes before each rollout, supported nightly operations and built and extended parts
of the platform.
