# VPS server setup — SODOM / UETS

This is the live-server playbook. It covers installing UETS on a Ubuntu/Debian or Amazon Linux 2023 VPS, running it, keeping it updated, and archiving sealed days to S3. It is written for the person on-call, not for an auditor.

OCI Cloud is no longer supported — this is AWS-only now.

## One-line install (Ubuntu / Debian)

Run as root on a fresh VPS:

```bash
sudo apt update
sudo apt install -y ca-certificates curl
curl -fsSL https://raw.githubusercontent.com/hmzk1422/osadp-core/main/deploy/install_vps.sh -o install_vps.sh
sudo bash install_vps.sh --strategy ofmr@btcusdt --archive-uri s3://YOUR_BUCKET/cold-sst --region ap-southeast-2
```

Use an EC2 IAM instance profile for S3 access — do not bake AWS keys into the instance.

After install:

```bash
# Attach to the live TUI
sudo -u uets tmux attach -t uets

# Service status
systemctl status uets-tmux --no-pager

# Automatic daily updates
systemctl status uets-update.timer --no-pager

# S3 archival (only if --archive-uri was passed)
systemctl status uets-cloud-archive.timer --no-pager
```

## What the installer does

`deploy/install_vps.sh` is the source of truth. On first run it:

- Creates the `uets` system user and group.
- Installs the UETS release bundle under `/opt/uets/uets-linux-x86_64/`.
- Writes runtime config to `/etc/uets/uets.env` (the `UETS_STRATEGY`, default `ofmr@btcusdt`).
- Installs systemd units: `uets-tmux.service`, `uets-cloud-archive.service/timer`, `uets-update.service/timer`.
- If `--archive-uri` is given, writes `/etc/uets/archive.env` and enables the cloud-archive timer.
- Runtime data (RocksDB, logs, telemetry) lives under `/var/lib/uets/` and survives restarts and updates.

The bundle requires `x86_64` and systemd. Supported hosts: Ubuntu, Debian, Amazon Linux 2023.

## Directory layout on the VPS

| Path | Purpose |
|---|---|
| `/opt/uets/uets-linux-x86_64/` | Installed UETS release bundle (`bin/uets`, config, deploy scripts) |
| `/etc/uets/uets.env` | Runtime env: `UETS_STRATEGY` |
| `/etc/uets/archive.env` | S3 archival env (only when `--archive-uri` was used) |
| `/var/lib/uets/live_db/` | Live RocksDB: daily telemetry, portfolio, trades (UTC-partitioned) |
| `/var/lib/uets/logs/uets/` | Worker and feed logs |
| `/var/lib/uets/run/` | PID file, watchdog lock |

## Configuration

Edit these files on the VPS, then restart the relevant process:

- `/etc/uets/uets.env` — `UETS_STRATEGY=ofmr@btcusdt` (or any registered `strategy@ticker`)
- `/opt/uets/uets-linux-x86_64/uets_hot/config/execution.yaml` — execution mode
- `/opt/uets/uets-linux-x86_64/uets_hot/strategy/ofmr/trade.yaml` — OFMR parameters

The binary reads config at startup, so restart after changing a file. Set `UETS_HOME` to the deployment directory when launching from elsewhere; `UETS_EXECUTION_CONFIG` and `OFMR_SETTINGS_PATH` can point to alternate YAML files.

## Execution modes and credentials

Three modes live in `execution.yaml`:

- `live-test` — real-time public market data, simulated orders locally. Default. No exchange credentials needed.
- `testnet` — sends orders to the exchange test network. Needs `BINANCE_API_KEY` / `BINANCE_API_SECRET`.
- `live-trade` — sends real orders. Needs `BINANCE_API_KEY` / `BINANCE_API_SECRET` **and** `allow_live_trading: true`.

Provide credentials only through environment variables or Docker Compose secrets — never in the bundle.

> Live routing is not yet production-ready: fill/account reconciliation and authoritative portfolio persistence are not connected. Trade, portfolio, and telemetry RocksDB records are best-effort development records, not a reconciled account ledger. Do not connect this worker to mainnet orders until durable accounting, position reconciliation, persistence integration, and operational safeguards are implemented.

## Running and managing UETS

### systemd (recommended on the VPS)

```bash
systemctl start uets-tmux
systemctl stop uets-tmux
systemctl restart uets-tmux
systemctl status uets-tmux --no-pager
journalctl -u uets-tmux -n 100 --no-pager
```

The tmux service owns strategy lifecycle and uses Unix-domain sockets. Attach to the interactive TUI:

```bash
sudo -u uets tmux attach -t uets
```

Inside the TUI: `j`/`k` and Enter select an instance; `Escape` returns to aggregate view; `q` exits, stops the watchdog, and retires the current-session marker.

### Manual run (debugging)

From the extracted bundle directory:

```bash
./bin/uets run ofmr@btcusdt
```

The watchdog (`deploy/restart_uets.sh`) restarts unexpected exits with exponential backoff (5s → 300s max), reuses the RocksDB session, and fails closed if it can't isolate the process group. Set `UETS_MAX_RESTARTS` for a finite retry limit; `UETS_RESTART_DELAY_SECONDS`, `UETS_MAX_RESTART_DELAY_SECONDS`, and `UETS_STABLE_SECONDS` control backoff.

### Logs

- Worker/feed stderr/stdout: `logs/uets_hot/strategy_<strategy>_<asset>.log` and `logs/uets_hot/feed_<asset>.log` (each start overwrites its own file)
- Watchdog: `logs/uets/watchdog.log`
- systemd journal: `journalctl -u uets-tmux -n 100 --no-pager`

## S3 archival of sealed days

`deploy/cloud.sh` runs on a daily systemd timer (`uets-cloud-archive.timer`). It checkpoints completed UTC days whose databases carry a `.sealed` marker, tars + zstd-compresses them, uploads to `s3://<bucket>/daily/YYYY-MM-DD/uets_YYYY-MM-DD.tar.zst` at `GLACIER_IR` storage class, then downloads and SHA-256-verifies the round-trip before removing the local copy. The live database is never removed.

Requirements: `AWS_ARCHIVE_URI`, `AWS_REGION`, and `UETS_LIVE_DB` (set in `/etc/uets/archive.env` by the installer). Use an IAM instance profile for S3 access.

```bash
# Archive one specific sealed day manually
./cloud.sh 2026-11-30

# Otherwise it runs under disk pressure: archives oldest eligible sealed days
# while disk usage is >= DISK_THRESHOLD_PERCENT (default 90)
```

A day is eligible only when it is a completed UTC day (before today), sealed, and not among the newest `UETS_KEEP_RECENT_DAYS` (default 1) kept for worker recovery. Nothing in cloud.sh talks to tmux or the running UETS.

## Automatic updates

`uets-update.timer` checks daily for a newer release and installs it via `install_vps.sh --update`. Runtime data under `/var/lib/uets` is preserved across updates; the previous bundle is kept as a timestamped backup and removed on success.

```bash
systemctl status uets-update.timer --no-pager
systemctl status uets-update.service --no-pager
```

To force a check:

```bash
sudo bash /opt/uets/uets-linux-x86_64/deploy/install_vps.sh --update
```

## Crash recovery

The watchdog passes `--reuse-rocksdb` on each relaunch, so workers restore persisted account, open position, order quantity, barrier levels, and latest market mark from RocksDB; cash and unrealized PnL survive an unexpected restart. If recovery state is missing while old trade records exist, the worker fails closed rather than silently resetting the account.

Older sessions created before account recovery was added need an intentional fresh session — their records cannot safely reconstruct an open position.

The Linux Docker OOM supervisor fixture is at `unit-tests/production_check/crash_recovery_test.sh`.

## Safety notes

- The end-to-end trading stack is not production-ready. There is no authoritative portfolio PnL stream and no reconciled exchange account ledger.
- `live-test` simulates orders; `testnet` and `live-trade` route to the exchange. `live-trade` additionally requires `allow_live_trading: true`.
- On Windows, UETS runtime paths that need Unix-domain sockets must run in the repository's Linux Docker environment (`docker-compose.dev.yml`), not natively.