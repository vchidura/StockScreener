# Azure Development Deployment

This deployment runs the supported Advanced Realtime V3 Compose topology on one
market-hours Azure development VM. It is not a second provider-owning runtime:
cut over ownership from the local runtime before starting Azure provider roles.

## Approved shape

- East US, availability zone 1.
- `Standard_F8as_v7` (8 physical-core vCPU, 32 GiB), NVMe controller.
  `Standard_D8as_v5` is retained only as the SCSI rollback target.
- Ubuntu 24.04 LTS with Trusted Launch.
- 128-GiB P10 Premium SSD OS disk.
- 512-GiB Premium SSD v2 data disk at 6,000 IOPS and 200 MB/s.
- PostgreSQL 17 and Docker data on the persistent data disk.
- PostgreSQL uses 8 GiB `shared_buffers`, 20 GiB `effective_cache_size`, and
  16 GiB `max_wal_size`.
- Start at 08:30 ET, verify running at 08:35 ET, and shut down at 17:30 ET.
  The owner accepted that this shutdown can terminate or skip late AFTER_CLOSE
  work. Database backups are on demand.
- SSH permitted only from the deployment operator CIDR.
- HTTP/HTTPS permitted only from the published Cloudflare IPv4 ranges.
- Caddy terminates TLS and reverse-proxies the portal/API.
- Cloudflare Access is the portal's authentication layer.

The Visual Studio Enterprise subscription spending limit is removed. Budget
alerts are the cost guard. Using November 22, 2026 East US retail rates and a
worst-case 23-weekday month:

| Resource | Monthly estimate |
| --- | ---: |
| F8as v7, 207 hours at $0.546/hour | $113.02 |
| 512-GiB Premium SSD v2, 6,000 IOPS, 200 MB/s | $59.45 |
| 128-GiB P10 OS disk | $19.71 |
| Standard static IPv4 | $3.65 |
| **Priced total / budget** | **$195.83 / $247** |

The estimate excludes variable egress, taxes, and optional snapshots. The
`alphaprocreener-dev-monthly` budget alerts at 80 percent actual, 93 percent
forecast, and 100 percent actual.

`restore-and-configure.sh` generates the root-only Caddyfile from the local
deployment secret bundle. `docker-compose.edge.yml` receives only its path; no
plaintext portal credential is stored in the repository or Compose environment.

The database, Advanced journals, reports, and retention volume must be captured
at one graceful local drain boundary and restored together. Keep local provider
owners stopped while Azure owns the Massive connections.

## Runtime parity

Do not rebuild runtime images on Azure. `build-images.sh` is diagnostic only.
The cutover uses the exact image IDs in the frozen local
`compose.stable.json`:

1. Run `sync-deployment-bundle-to-azure.sh`. The VM bundle contains only
   `infra/azure/`, `backend/.env.live-switches`, and
   `frontend/nginx.realtime-v2.conf`. Never mirror the repository, backups,
   dotenv files, test caches, logs, or browser state.
2. Run `prepare-runtime-parity.py` against the frozen Compose file and
   `backend/.env.live-switches`.
3. Treat `.env.live-switches` as a validation snapshot, not a dotenv file. Its
   sectioned syntax is intentionally not loaded into `backend/.env`.
4. Run `Ship-AzureRuntimeImages.ps1` to `docker save`, transfer, and
   `docker load` every unique immutable image ID.
5. Start Azure with `/data/runtime/compose.azure.json`.
6. Use `runtime-parity.py` to snapshot both hosts and compare every service's
   image ID and environment.

The only allowed parity differences are:

- database endpoints and credentials held inside Docker secret files;
- host-side source paths for secret and bind mounts; and
- Docker-generated `HOSTNAME` values.

Container paths, mount targets and types, all other environment values, service
membership, and image IDs must match. `REALTIME_V2_ADVANCED_OPTIONS_READS`
remains `ENABLED`.

Before the final drain, take a practice dump while local remains live and run
the complete Azure restore, security, credential, Docker-secret, parity-manifest,
and volume-population path. Time it and validate the restored database, but do
not start Azure runtime containers. Drop the practice `stocks_realtime_v2`
database afterward; `restore-and-configure.sh` intentionally refuses to
overwrite it, and the final dump must be restored from the later no-writer
boundary.

## Provision

Use a dedicated SSH key outside the repository, then run:

```powershell
.\infra\azure\Deploy-AzureDevelopment.ps1 `
  -SubscriptionId "<subscription-id>" `
  -SshPublicKeyPath "$HOME\.ssh\alphaprocreener-dev.pub"
```

The script validates the Bicep deployment before creating the VM. It discovers
the current operator IPv4 address when `-SshSourceCidr` is omitted.

If the operator IP changes, rerun the deployment from any Azure-authenticated
machine with the new `/32`:

```powershell
.\infra\azure\Deploy-AzureDevelopment.ps1 `
  -SubscriptionId "<subscription-id>" `
  -SshPublicKeyPath "$HOME\.ssh\alphaprocreener-dev.pub" `
  -SshSourceCidr "<new-public-ip>/32"
```

This updates the NSG without requiring existing SSH access. Do not add a broad
SSH source range as a recovery shortcut.

## Cutover order

The current copies are pre-seeds only. A successful pre-seed is not a capture
boundary.

The November 22 cutover has a hard rollback cut-off at **02:00 ET on November
23, 2026**. If Azure is not healthy and READY by then, stop Azure and start the
frozen local 20-service stack for Monday. Before Azure provider roles have
started, no data needs to move back.

1. Verify the selected Options generation is
   `4fe3a5c4-4d4b-55d6-ac67-33b1b9ab9aea`.
2. Load all frozen local image IDs on Azure. Do not start Azure runtime
   containers.
3. Generate and validate the Azure parity manifest.
4. Record local stored status and the local runtime parity snapshot.
5. Gracefully stop the exact 20 services from the frozen Compose file.
6. Run `docker compose down` locally so `restart: unless-stopped` cannot reclaim
   provider sockets after a PC reboot.
7. With the local stack stopped, run exactly one selected-journal rsync, then
   one reports rsync, then one retention rsync. Do not overlap rsync writers.
8. Create the PostgreSQL dump at this same no-writer boundary and transfer it.
9. Compare local and Azure generation file counts, bytes, and manifest SHA-256.
10. Run `validate-selected-journals.sh` on Azure. Every SQLite database must
    return `PRAGMA integrity_check = ok`.
11. Restore PostgreSQL and the three Docker volumes. Validate stored-only state.
12. Install the systemd units and start Azure provider roles only after steps
    5-11 pass.
13. Capture the Azure parity snapshot and require `runtime-parity.py compare`
    to pass.
14. Verify all 20 runtime containers are healthy and READY, then verify the
    portal edge.
15. Switch Cloudflare DNS to the Azure origin, confirm the on-demand backup
    service, and enable the 17:30 ET auto-shutdown.

## Backups and package updates

Automatic database backups are disabled. Run an on-demand PostgreSQL backup
with:

```bash
sudo systemctl start alphaprocreener-backup.service
sudo journalctl -u alphaprocreener-backup.service -n 20 --no-pager
```

The service creates a custom-format dump under `/data/backups`, validates it
with `pg_restore --list`, and deletes dumps older than 14 days. Record the
`DATABASE_BACKUP_COMPLETE` path, size, and SHA-256 for every operational
boundary. Backups remain on the single LRS data disk; add an Azure disk snapshot
or off-VM copy to protect against disk loss.

Docker CE, containerd, Docker Compose, PostgreSQL 17 server, and PostgreSQL 17
client packages are held with `apt-mark`. Apply upgrades only in a planned
maintenance window, then revalidate the runtime before the next session.

## Portal access

The current Azure design is a proxied apex A record to Caddy. Cloudflare Access
is the only interactive authentication layer; Caddy does not add Basic Auth.
The NSG accepts 80/443 only from Cloudflare IPv4 prefixes. The previous Tunnel
record is no longer the apex DNS target.

## Local tooling after cutover

- The local Advanced Realtime V3 Compose project stays down and removed.
- Local watchers, scheduled tasks, and cron-like runners must not launch the
  `advanced-realtime-v3` profile or any provider-owning role.
- `backend/.env.live-switches` remains a read-only snapshot. Regenerate parity
  evidence from the active Azure Compose state; do not load the file into local
  tools.
- Handover is always stop/down current owner, capture one no-writer boundary,
  restore/validate the target, then start the new owner.
- Local tests use a dedicated non-production database. They must not point at
  the Azure `stocks_realtime_v2` database or Azure provider secrets.

## Rollback

Rollback reverses provider ownership; it never starts local and Azure provider
roles at the same time.

1. Stop and disable `alphaprocreener.service` and
   `alphaprocreener-edge.service` on Azure.
2. Run Azure `docker compose down` with the frozen Azure parity manifest and
   verify no Azure provider container remains.
3. If Azure accepted any writes, create an Azure database dump and sequentially
   sync the selected journals, reports, and retention back to local while both
   runtimes are stopped.
4. Restore the local database and volumes at that new boundary. Re-run file
   inventory and SQLite integrity checks.
5. Start the exact frozen local 20-service Compose project and verify its
   health, READY state, parity, and sole provider ownership.
6. Point Cloudflare back to the local edge.
7. Keep Azure runtime services disabled until a new authorized cutover.

## Sizing decision and controller rollback

The November 22 capacity gate selected F8as v7 because it provides eight
non-SMT physical cores and met both the single-core and all-vCPU contention
thresholds. D16as v5 is not a resize path because it retains the slower v5 CPU
generation.

F8as v7 is NVMe-only. Use Microsoft's `Azure-NVMe-Conversion.ps1` for both
directions; never use a plain resize across controller types. Rollback is:

```powershell
.\Azure-NVMe-Conversion.ps1 `
  -ResourceGroupName rg-alphaprocreener-dev `
  -VMName vm-alphaprocreener-dev `
  -NewControllerType SCSI `
  -VMSize Standard_D8as_v5 `
  -StartVM
```
