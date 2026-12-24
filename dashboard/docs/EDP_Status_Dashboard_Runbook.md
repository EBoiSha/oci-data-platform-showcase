# Status dashboard: runbook

Commands run on the VM from the unpacked package. Times are local unless marked UTC.

## What runs when

| What | When | Notes |
|---|---|---|
| `EDPMON_CAPTURE` | :00 :15 :30 :45 | Night D is re-captured from 23:50 and frozen at 11:45; morning figures kept from the first capture after 07:00 |
| `EDPMON_DWHM_DAILY` | once a day | registry, freshness and coverage snapshot, purge |
| `edpmon-render.timer` | :03 :18 :33 :48 | reads the store, writes `index.html` |

## Daily check

```bash
bash infra/setup_vm.sh status          # timer, last renders, page age, read test
```

## Failover

1. On the standby VM: `FORCE=1 bash infra/setup_vm.sh enable`, then point the gateway at it.
2. No data is lost: the history lives in the warehouse and the page is rebuilt on the next tick.
3. Back to normal: `bash infra/setup_vm.sh disable` on the standby and switch the gateway back.

## Troubleshooting

| Symptom | Check |
|---|---|
| stale banner on the page | `systemctl list-timers edpmon-render.timer`, `journalctl -u edpmon-render.service -n 50` |
| render fails with `ORA-01017` / `ORA-28001` | password wrong or expired: rotate it |
| render fails with `DPY-6005` / timeout | is the warehouse's private endpoint reachable? |
| "capture failed" banner | `EDPMON_CAPTURE_LOG`, rows with status `ERROR` |
| a night stays PROVISIONAL after 14:00 | the 11:45-14:00 captures did not run; the next capture freezes it |
| gateway 502 / 504 | `bash infra/setup_vm.sh verify` on the active VM |
| nginx does not start after a change | `sudo nginx -t`; `bash infra/setup_vm.sh remove` takes the dashboard's file out |

## Rollback

`bash infra/setup_vm.sh remove` on both VMs, delete the gateway deployment, then run the database package's rollback
script. No source table is touched.
