# Production setup of the dbt + Airflow VM pair

`setup_prod_vm.sh` installs two identical VMs behind a private API gateway: PostgreSQL 16 for Airflow's metadata,
Airflow 3 (LocalExecutor), nginx with TLS, dbt and its static docs. Addresses and names are placeholders.

| | VM 1 | VM 2 |
|---|---|---|
| Role | primary: PostgreSQL primary, Airflow running | standby: PostgreSQL streaming replica, Airflow installed and stopped |
| Placement | fault domain 1 | fault domain 2 |

Airflow must not run on both VMs while each has its own database: every DAG would run twice.

## Files

| File | Purpose |
|---|---|
| `setup_prod_vm.sh` | all phases; takes the role from the VM's own IP; re-runnable; one log per phase |
| `airflow.env.prod.template` | settings; secrets are generated on VM 1 and copied to VM 2, never displayed |
| `nginx/airflow-prd.conf` | HTTPS front: `/airflow/` → Airflow on loopback, `/airflow/dbt-docs/` → static dbt docs behind the Airflow sign-in |
| `db/` | launch procedures the DAGs call in the warehouse |
| `vm_reload/` | installer of the VM reload tool used by the DAG `edp_vm_reload` |
| `../gateway/*.deployment.json` | the gateway deployments |

## Order of the phases

| # | VM 1 | VM 2 |
|---|---|---|
| 1 | `preflight`, `data`, `packages` | `preflight`, `data`, `packages` |
| 2 | `postgres`, `airflow`, `tls`, `nginx`, `firewall`, `verify` | |
| 3 | | `airflow` (installs, then stops at the missing settings) |
| 4 | `peer-key` | `peer-trust '<public key>'` |
| 5 | `sync-secrets` (copies the settings, compares checksums, deletes the key) | `peer-untrust` |
| 6 | | `postgres` (replica), `airflow`, `tls`, `nginx`, `firewall`, `verify` |
| 7 | `dbt`, `dags`, `docs`, `users` | `dbt`, `dags`, `docs` |

Every phase checks before it changes anything and stops at the first problem with the instruction to fix it.

## Design points

- **Two internal CAs.** Each VM issues its own certificate, so no CA key leaves its VM. The gateway trusts both, which
  reduces a failover to switching the back end.
- **One sign-in for Airflow and the dbt docs.** nginx asks Airflow (`auth_request`) whether the session cookie belongs
  to a signed-in user before it serves the static docs.
- **Personal accounts.** Phase `users` creates missing accounts with a random password that nobody sees; an Airflow
  admin sets the first one in the UI. No password passes through a command line or a file.
- **Released code only.** Production has no feature-branch DAG bundle; the package names the commits it was built from.

## Failover (manual)

1. VM 2: `sudo -u postgres /usr/bin/pg_ctl promote -D /data/pgsql/data`
2. VM 2: `sudo systemctl enable --now airflow-api airflow-scheduler airflow-dag-processor airflow-triggerer`
3. Point the gateway deployments at VM 2 (its CA is already trusted).
4. Rebuild VM 1 as the new standby before relying on the pair again.
