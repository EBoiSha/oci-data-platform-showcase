# Status dashboard

One web page for the nightly loads and the index + statistics maintenance, with an overview row for managers.

```
Warehouse  EDPMON_* tables + views   <-- filled every 15 min by a capture job (PL/SQL package)
   | SELECT only, own read-only user, python-oracledb thin
VM         edpmon-render.timer (3 min after each capture) -> one self-contained index.html
   | nginx, own server block with sign-in
Gateway    private API gateway  <-- office browsers
```

The database side (tables, views, package, jobs, role) is a separate release package and not part of this repository.

## Layout

| Path | What |
|---|---|
| `app/edpmon_render.py` | Builds the page: one HTML file with CSS, JS, inline SVG and data, nothing loaded from outside |
| `app/edpmon_db.py` | The store reader: SELECTs on the dashboard's own tables only |
| `app/templates/` | The page and the BatchRunner documentation tab |
| `infra/` | VM installer by phase, nginx server, hardened systemd service and timer |
| `demo/make_sample_data.py` | Synthetic data for a local render |
| `docs/EDP_Status_Dashboard_Runbook.md` | Operations: checks, failover, troubleshooting, rollback |
| `tests/` | Renderer and reader tests on synthetic data |

## Run locally

```bash
python -m pip install -r requirements.txt
python -m pytest -q
python demo/make_sample_data.py > demo/sample_data.json
python app/edpmon_render.py --from-json demo/sample_data.json --out demo/index.html
```

## Design points

- **The page only reads.** Its user can SELECT from the dashboard store and nothing else; it never touches a source
  table, the ingestion framework or the maintenance jobs.
- **Capture and render are separate.** History lives in the warehouse, so the page can be rebuilt on either VM.
- **Stale data is visible.** A banner appears when the page is older than 45 minutes or the last capture failed.
- **No secret in the repository.** Passwords are generated where they are used.
