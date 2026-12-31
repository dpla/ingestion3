# DPLA Ingestion Scripts

Shell scripts for running the DPLA ingestion3 pipeline. All scripts are cross-platform compatible with macOS and Ubuntu Linux.

## Script locations

Scripts are grouped by purpose. Run from repo root (e.g. `./scripts/ingest.sh maryland` or `./scripts/harvest/nara-ingest.sh --month=202601`).

| Folder | Purpose | Scripts |
|--------|---------|---------|
| **scripts/** (root) | Core pipeline, batch, S3, monitoring | `ingest.sh`, `harvest.sh`, `remap.sh`, `mapping.sh`, `enrich.sh`, `jsonl.sh`, `auto-ingest.sh`, `batch-ingest.sh`, `s3-sync.sh`, `common.sh`, `ingest-watchdog.sh`, `generate_hub_stats.py`, `export_item_attribution.py` |
| **scripts/communication/** | Schedule, email, Slack | `schedule.sh`, `send-ingest-email.sh`, `notify-harvest-failure.sh`, `send-harvest-failure-email.py` |
| **scripts/delete/** | Record removal | `delete-by-id.sh`, `delete-from-jsonl.sh`, `delete-from-jsonl.py` |
| **scripts/harvest/** | Harvest helpers, NARA, Tennessee delta, Community Webs, SI, VA | `nara-ingest.sh`, `tn-delta-ingest.sh`, `community-webs-export.sh`, `community-webs-ingest.sh`, `community-webs-validate-jsonl.py`, `fix-si.sh`, `harvest-va.sh` |
| **scripts/mississippi/** | One-off Mississippi Primo enumeration and verification, run by hand; not part of the pipeline | `msharvest.py`, `msrefresh.py` |
| **scripts/status/** | Status and sync checks | `ingest-status.sh`, `check-jsonl-sync.sh`, `monitor-pipeline.sh`, `monitor-remap.sh`, `hub-info.sh`, `s3-latest.sh`, `staged-report.sh`, `oai-harvest-watch.sh`, `watch-oai-harvest.py`, `watch-oai-harvest-pages.py` |

## Quick Reference

| Script | Purpose | Usage |
|--------|---------|-------|
| `ingest.sh` | Full pipeline (harvest → map → enrich → jsonl → S3 sync); syncs each step's output to S3 as it finishes; self-re-execs under `setsid` to escape SSM's 60-min process-group kill | `./scripts/ingest.sh <hub> [--prune]` |
| `cleanup-box.sh` | Find and delete old data on the box across all hubs. Run it through `cleanup_box.py`, which asks first | `./scripts/cleanup-box.sh auto\|list\|delete` |
| `prune-hub-data.sh` | Delete a hub's old runs from the box: keeps the newest 2 complete per step, deletes older ones once they're in S3 | `./scripts/prune-hub-data.sh <hub> [--dry-run] [--no-upload] [--keep N]` |
| `ingest-watchdog.sh` | Cron watchdog: detects ingests killed by SIGKILL and alerts Slack | `*/5 * * * * /home/ec2-user/ingestion3/scripts/ingest-watchdog.sh` (via crontab) |
| `harvest.sh` | Harvest records from OAI/API/file source | `./scripts/harvest.sh <hub>` |
| `discover.sh` | Bank new record ids from a Primo hub's `newrecords` facet (ids only, no records) | `./scripts/discover.sh [<hub>\|all]` |
| `remap.sh` | Re-run mapping → enrichment → jsonl | `./scripts/remap.sh <hub>` |
| `mapping.sh` | Transform harvested records to DPLA MAP | `./scripts/mapping.sh <hub>` |
| `enrich.sh` | Enrich/normalize DPLA MAP records | `./scripts/enrich.sh <hub>` |
| `jsonl.sh` | Export enriched records to JSON-L | `./scripts/jsonl.sh <hub>` |
| `auto-ingest.sh` | Automated monthly ingestion | `./scripts/auto-ingest.sh [--hub=<hub>]` |
| `batch-ingest.sh` | Run pipeline for multiple hubs | `./scripts/batch-ingest.sh <hub1> <hub2>...` |
| `harvest/nara-ingest.sh` | NARA delta ingest pipeline | `./scripts/harvest/nara-ingest.sh <nara-export.zip>` |
| `harvest/tn-delta-ingest.sh` | Tennessee delta ingest: re-harvest only the listed OAI sets, merge into the last harvest, run the rest of the pipeline | `./scripts/harvest/tn-delta-ingest.sh` (sets in `DELTA_SETS` at the top of the script) |
| `harvest/community-webs-export.sh` | Export Community Webs SQLite DB to JSONL/ZIP | `./scripts/harvest/community-webs-export.sh [--db=PATH]` |
| `harvest/community-webs-ingest.sh` | Community Webs ingest: export + harvest (+ optional full pipeline) | `./scripts/harvest/community-webs-ingest.sh [--full]` |
| `communication/schedule.sh` | Query hub ingest schedules | `./scripts/communication/schedule.sh [month\|hub]` |
| `s3-sync.sh` | Sync hub data to S3 | `./scripts/s3-sync.sh <hub> [subdir]` |
| `harvest/fix-si.sh` | Preprocess Smithsonian data | `./scripts/harvest/fix-si.sh <folder>` |
| `harvest/harvest-va.sh` | Download Digital Virginias repos | `./scripts/harvest/harvest-va.sh [output-dir]` |
| `status/check-jsonl-sync.sh` | Check JSONL sync status with S3 | `./scripts/status/check-jsonl-sync.sh` |
| `delete/delete-by-id.sh` | Delete records from Elasticsearch | `./scripts/delete/delete-by-id.sh <id>...` |
| `delete/delete-from-jsonl.sh` | Delete records from S3 JSONL files | `./scripts/delete/delete-from-jsonl.sh --hub <hub> <id>...` |
| `communication/send-ingest-email.sh` | Send ingest summary email | `./scripts/communication/send-ingest-email.sh [--yes] <hub>` |
| `generate_hub_stats.py` | Rebuild dashboard hub stats + GA4 item mapping in S3 | `./venv/bin/python scripts/generate_hub_stats.py` |
| `generate_tag_sitemap.py` | Build aviation/bws item sitemaps from ES into s3://sitemaps.dp.la (run by `ingest_pipeline_python/5_post_indexer.py`) | `python3 scripts/generate_tag_sitemap.py --hub aviation\|bws [--dry-run]` |
| `curated_membership.py` | Refresh the exhibition/source-set membership snapshot used by the JSONL export | `python3 scripts/curated_membership.py` |
| *scheduling_emails* (Python) | Monthly pre-scheduling email to hub contacts | `./venv/bin/python -m scheduler.orchestrator.scheduling_emails [--month=N] --dry-run \| --draft \| --send` |
| `status/ingest-status.sh` | Check ingest status (orchestrator or manual runs) | `./scripts/status/ingest-status.sh` |
| *cleanup_box.py* (Python) | Free up disk on the ingest box: `--auto` prunes every hub's old runs, `--manual` lists the biggest things to pick from. Shows what would go, then asks | `python3 ingest_pipeline_python/helper_scripts/cleanup_box.py --auto\|--manual` |
| *skip_safety_check.py* (Python) | Publish an ingest the >5% safety check blocked, after review: shows counts, asks, syncs only that snapshot, asks before the partner email. Refuses unfinished, empty, non-unique (or unchecked), already-synced or older-than-S3 snapshots, unreadable S3 state or previous count, and Community Webs/NARA. See `ingest_pipeline_python/README.md` | `python3 ingest_pipeline_python/helper_scripts/skip_safety_check.py <hub> [--snapshot <dir>]` |
| *takedown.py* (Python) | Take items down from S3 and the live index with the dpla-takedown checks (source check, exact live-index count, asks before deleting, S3 before the live index, API verification; exits nonzero unless the final API checks pass. An S3 removal count that differs from the number expected doesn't change the exit status once you confirm continuing). See `ingest_pipeline_python/README.md` | `./venv/bin/python ingest_pipeline_python/helper_scripts/takedown.py <id>... \| -f ids.txt [--dry-run]` |
| `communication/notify-harvest-failure.sh` | Send Slack and email (tech@dp.la) on harvest failure | `./scripts/communication/notify-harvest-failure.sh <hub> "<error>"` |
| `status/hub-info.sh` | Show hub config from i3.conf | `./scripts/status/hub-info.sh <hub>` |
| `status/s3-latest.sh` | Show latest S3 data for a hub (harvest/mapping/jsonl) | `./scripts/status/s3-latest.sh <hub>` |
| `status/staged-report.sh` | Report hubs with JSONL staged in S3 for a month | `./scripts/status/staged-report.sh [month]` |
| `status/oai-harvest-watch.sh` | Run OAI harvest and watch set-by-set progress + ETA | `./scripts/status/oai-harvest-watch.sh <hub>` |
| `status/monitor-remap.sh` | Poll mapping/enrichment/jsonl stage outputs during manual remap | `./scripts/status/monitor-remap.sh <hub>` |
| `mississippi/msharvest.py` | One-off: enumerate Mississippi's Primo collection by title-prefix buckets (builds a first seed from nothing) | `MS_PRIMO_API_KEY=… python3 scripts/mississippi/msharvest.py` |
| `mississippi/msrefresh.py` | One-off: look up every id in `union-ids.txt` and compare the count with the live total | `MS_PRIMO_API_KEY=… python3 scripts/mississippi/msrefresh.py` |

## Environment Variables

All scripts use these environment variables (with sensible defaults):

| Variable | Description | Default |
|----------|-------------|---------|
| `I3_HOME` | Ingestion3 repository root | Auto-detected from script location |
| `DPLA_DATA` | Data output directory | `$HOME/dpla/data` |
| `I3_CONF` | Path to i3.conf configuration | `$HOME/dpla/code/ingestion3-conf/i3.conf` |
| `JAVA_HOME` | Java installation directory | Auto-detected |
| `SPARK_MASTER` | Spark execution mode (pipeline parallelism) | `local[4]` |
| `AWS_PROFILE` | AWS credentials profile. `common.sh` exports it only when set; otherwise the AWS CLI uses ambient credentials (the instance role on EC2). | unset |
| `I3_JAR` | Override path to ingestion3 fat JAR | `$I3_HOME/target/scala-2.13/ingestion3-assembly-0.0.1.jar` |

All scripts use the fat JAR via `run_entry` in common.sh. **The JAR is built automatically** when it is missing or when any Scala source under `src/main/scala` is newer than the JAR, so running `./scripts/harvest.sh indiana` (or ingest.sh, remap.sh, etc.) will run `sbt assembly` first when needed and then use the JAR. You can still build once manually to avoid a build delay on the first run:

```bash
cd "$I3_HOME" && sbt assembly
./scripts/remap.sh maryland
```

## Shared Configuration (common.sh)

All scripts source `common.sh` which provides:

- **Env file:** When `$I3_HOME/.env` exists, `common.sh` sources it during init, so `SLACK_BOT_TOKEN`, `JAVA_HOME`, and other vars are set for pipeline runs and Slack notifications without needing to run `source .env` first. `.env` overrides variables already in your environment, except `DPLA_DATA`, `I3_CONF` and `SPARK_MASTER`: if you set one of those (non-empty) before running a script, your value wins, e.g. `DPLA_DATA=/tmp/data ./scripts/s3-sync.sh hub`.

- **Platform detection**: `$PLATFORM` is set to `macos` or `linux`
- **Portable utilities**: `sed_i`, `get_script_dir`, `get_common_dir`
- **Java setup**: `setup_java <memory>` auto-detects Java and sets up environment
- **Logging**: `log_info`, `log_warn`, `log_error`, `log_success`, `print_step`
- **Validation**: `require_command`, `require_file`, `require_dir`, `die`
- **Hub helpers**: `get_provider_name`, `get_hub_email`, `get_harvest_type`
- **Process management**: `kill_tree <pid>` — recursively kill a process and all its descendants (prevents orphan JVMs)
- **Entry runner**: `run_entry <EntryClass> [--arg=val ...]` — runs any Scala entry class via JAR; builds the JAR first if missing or if Scala sources are newer than the JAR
- **IngestRemap runner**: `run_ingest_remap <input> <output> <conf> <name>` — convenience wrapper for IngestRemap
- **Status writer**: `write_hub_status <hub> <status> [--error=msg]` — writes per-hub `.status` file for ingest-status.sh and check_ingest.py (used by ingest.sh, harvest.sh, remap.sh). `started_at` is when the script started, the same in every status of a run
- **Data finder**: `find_latest_data <provider> <step>` — finds the most recent timestamped directory for a pipeline step
- **Run-dir S3 helpers**: `sync_run_to_s3 <hub> <step> <run dir>` uploads one complete run with its `_SUCCESS` last, removing any `_SUCCESS` already in S3 for that run first, so a run counts as in S3 only once the upload finished (a repeat upload included). It records `SYNCED` or `SYNC FAILED` with `record_data_history <hub> <action> <detail>`, which appends to `$I3_HOME/logs/data-history/<hub>.log`. `list_s3_stage_keys <hub> <step>` lists every object under the step as `<run>/<path>`. `list_s3_complete_runs <hub> <step>` lists the runs with a `_SUCCESS` in S3. Both return 1 if S3 can't be listed. `run_files_missing_in_s3 <run dir> <keys>` prints the run's local files that aren't in S3. `s3_stage_uri <hub> <step>` gives `s3://dpla-master-dataset/<prefix>/<step>`

### Example: Using common.sh in a new script

```bash
#!/usr/bin/env bash
set -euo pipefail

# Source common configuration
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "$SCRIPT_DIR/common.sh"

# Setup Java (4g memory)
setup_java "4g" || die "Failed to setup Java"

# Use provided variables and functions
log_info "I3_HOME is: $I3_HOME"
log_info "Platform is: $PLATFORM"
```

## Script Details

### cleanup-box.sh - Clean up the box across all hubs

Run it from your machine; it shows what would go and asks before deleting:

```bash
cd ingest_pipeline_python
python3 helper_scripts/cleanup_box.py --auto               # every hub's old runs
python3 helper_scripts/cleanup_box.py --auto --keep 1      # keep 1 complete run per step instead of 2
python3 helper_scripts/cleanup_box.py --manual             # biggest things on the box; pick by number
python3 helper_scripts/cleanup_box.py --manual --hub ohio  # only ohio, e.g. to remove a bad run
```

- **`--auto`** runs `prune-hub-data.sh` (below) for every hub in i3.conf. NARA always keeps 1 run per step, and its runs that aren't in S3 are kept, not uploaded. It also lists the biggest leftovers that aren't runs (old deliveries, test checkouts, temp folders) but never deletes them.
- **`--manual`** shows each item's size and date. For runs it also shows whether every file is in S3, whether it's unfinished, the newest on the box, or the JSONL the indexer uses. It deletes whatever you pick, even if it isn't in S3, after a warning. It never offers `discovery/` ids or the `ingestion3` and `ingestion3-conf` checkouts.

Nothing is deleted from S3, so removing a bad run from the box doesn't unpublish it. Neither mode deletes while the pipeline is running on the box. Like the prune, it checks once and holds no lock, so don't start an ingest during a cleanup. Deletes run in the background on the box, log to `logs/cleanup-box-<time>.log`, and are recorded in `logs/data-history/` (`box.log` for things that aren't runs).

Environment variables:
- `PRUNE_ONLY`: the runs `prune-hub-data.sh` may delete, as full paths, one per line. `cleanup-box.sh auto --only` sets it, so only what you confirmed is deleted. Unset, the prune works normally; empty, it deletes nothing. Listed runs still go through every other check.
- `CLEANUP_TMP`: used instead of `/tmp` when listing temp folders. Only for the tests.

### prune-hub-data.sh - Delete a hub's old runs from the box

Frees disk on the ingest EC2. For `nara` it reads mapping, enrichment and jsonl from `nara/nara/`, and treats a failed merge as incomplete. A NARA launch uses its own prune instead (`launch_nara.py` step 1b).

```bash
./scripts/prune-hub-data.sh <hub> --dry-run   # show what would happen; change nothing
./scripts/prune-hub-data.sh <hub>             # do it
./scripts/prune-hub-data.sh <hub> --keep 3    # keep 3 complete runs per step instead of 2
```

For each of `$DPLA_DATA/<hub>/{harvest,mapping,enrichment,jsonl}`:

| Run | What happens |
|-----|--------------|
| One of the newest N with `_SUCCESS` (N = `--keep`, default 2) | Kept |
| No `_SUCCESS` (incomplete) | Deleted |
| Older, `_SUCCESS` and every local file of the run in `s3://dpla-master-dataset/<prefix>/<step>/<run>/` | Deleted |
| Older, `_SUCCESS` in S3 but some files missing there (an interrupted sync) | Kept |
| Older harvest/mapping/enrichment run, not in S3 | Synced to S3 (`_SUCCESS` last), then deleted. If the sync fails, kept. With `--no-upload` (what `ingest.sh --prune --skip-s3-sync` passes), kept |
| Older JSONL snapshot, not in S3 | Kept, and never uploaded by the prune. The indexer reads each hub's newest JSONL in S3, and a snapshot that isn't there was held back on purpose (safety check, `--skip-s3-sync`) |
| Step where S3 can't be listed | Complete runs kept |
| Step with no complete run | Everything kept |

Before it starts, it checks once whether a pipeline step for the hub is running (a Spark entry with `--name=<hub>`, or `ingest.sh`/`harvest.sh`/`remap.sh`/… for the hub), and does nothing if one is. It holds no lock, so a step started after that check isn't stopped and isn't seen; don't start one by hand during a prune. It exits 1 if a sync or S3 listing failed or a run was only partly in S3, so some runs were kept.

**History:** every run it deletes, and every run synced to S3 by it or by `ingest.sh`'s step syncs, is appended to `$I3_HOME/logs/data-history/<hub>.log` on the box (`record_data_history` in `common.sh`). One tab-separated line each: UTC time, hub, `SYNCED` / `SYNC FAILED` / `DELETED`, and the path (with the S3 destination, or why it was deleted). Unlike `<hub>-ingest.log`, which each launch overwrites, it's never cleared. A `--dry-run` writes nothing.

```bash
tail -n 50 /home/ec2-user/ingestion3/logs/data-history/<hub>.log
```

**How it's run:**
- **Launcher:** `3_launch_ingest.py` shows the `--dry-run` output and asks. On yes, it launches `ingest.sh <hub> --prune`, which runs the prune before the harvest. A failed prune is a Slack warning, not a failure, and the disk checks still apply.
- **CI:** `--non-interactive` launches (GitHub Actions) never prune.
- **Manually:** on the box, as `ec2-user`, from the ingestion3 checkout.

**Step syncs:** so that old runs can be deleted, `ingest.sh` syncs each step's output to S3 as soon as the step finishes: harvest, mapping, enrichment (`sync_run_to_s3`). The JSONL is synced in step 5 as before, after the safety checks. A failed step sync is a Slack warning and the run continues; the next prune syncs it instead. `--skip-s3-sync` skips the step syncs too.

### ingest-watchdog.sh - SIGKILL Watchdog

Runs every 5 minutes via cron. Detects ingests that were killed with SIGKILL
(e.g. cgroup eviction), which bypasses bash EXIT traps and leaves no failure
notification. When a dead ingest is found, sends a Slack alert to `#tech-alerts`
via `SLACK_BOT_TOKEN`.

**Install** (ec2-user crontab):
```
*/5 * * * * /home/ec2-user/ingestion3/scripts/ingest-watchdog.sh
```

**How it works:**
1. Scans `$I3_HOME/logs/status/*.status` for in-progress statuses (`harvesting`,
   `remapping`, `enriching`, `jsonl`, `syncing`).
2. Skips status files updated within the last 5 minutes (buffer for the gap
   between pipeline steps).
3. Skips hubs where an `ingest.sh <hub>` process is still running.
4. Alerts Slack and touches `$STATUS_DIR/<hub>.watchdog-alerted` (sentinel file).

**Deduplication via sentinel file:**
Once alerted, the sentinel file's mtime is compared to the status file's mtime on
every subsequent run. If the sentinel is newer, the alert is suppressed — the
death event has already been reported. When a new ingest starts, `write_hub_status`
updates the status file's mtime, making the sentinel stale and re-arming the
watchdog automatically.

**Required env vars** (loaded from `$I3_HOME/.env`):

| Variable | Description |
|----------|-------------|
| `SLACK_BOT_TOKEN` | Bot token for Slack `chat.postMessage` API |
| `SLACK_CHANNEL` | Channel ID to post to (default: `C02HEU2L3` = `#tech-alerts`) |
| `SLACK_MIRROR_WEBHOOK` | Optional Incoming Webhook URL for a second workspace; every `slack_notify` / watchdog / orchestrator message is also posted there (best-effort) |
| `TEAMS_MIRROR_WEBHOOK` | Optional Microsoft Teams channel webhook (Workflows app); the same messages are also posted there as Teams cards, converted by `scheduler/orchestrator/teams.py` (best-effort) |

### ingest.sh - Full Pipeline

Runs the complete ingestion pipeline for a hub:

```bash
./scripts/ingest.sh maryland                  # Full pipeline
./scripts/ingest.sh maryland --skip-harvest   # Use existing harvest data
./scripts/ingest.sh maryland --harvest-only   # Only harvest
```

#### SSM Run Command and the 60-minute kill

When `ingest.sh` is launched via AWS SSM Run Command (`AWS-RunShellScript`), the SSM document worker tracks the process group and sends **SIGKILL to the entire group after 60 minutes**, even if the foreground shell already reported `Success`. This terminates a long-running harvest (e.g. Minnesota's 1M-record API harvest) at exactly the 60-minute mark.

`ingest.sh` escapes this by calling `setsid` early — before sourcing `common.sh` — to create a new OS session with a fresh process group ID that the SSM worker is not tracking:

```bash
if [ "$(ps -o sid= -p $$ | awk '{print $1}')" != "$$" ]; then
    exec setsid bash "$0" "$@"
fi
```

**How it works:**
- `ps -o sid= -p $$` returns the session ID (SID) of the current process, space-padded to a fixed-width column; `awk '{print $1}'` extracts the numeric field before the comparison.
- If `SID != PID`, this process is not the session leader — re-exec under `setsid`, which creates a new session where `PID == SID`.
- The `exec` replaces the shell in place, so arguments, file descriptors, and exit status are all preserved.
- The check is a no-op when `ingest.sh` is run directly from a terminal (already session leader), so normal developer usage is unaffected.

**Normalization is required:** `ps -o sid=` space-pads the output to a fixed-width column, e.g. `  1234`. Comparing that directly with the bare integer `$$` (`1234`) always evaluates as unequal, causing an infinite re-exec loop. `| awk '{print $1}'` extracts the numeric field and removes surrounding whitespace.

#### File hubs: which delivery is harvested

For a hub with `harvest.type = "file"` and an `s3://` endpoint, `ingest.sh` and `harvest.sh` don't harvest the i3.conf endpoint as written. They harvest the **newest delivery** in the bucket it names, so i3.conf only needs the bucket (e.g. `florida.harvest.endpoint = "s3://dpla-hub-fl/"`). An endpoint that still names a dated folder or file works too: only its bucket is used. Hubs with a local-path endpoint (ct, community-webs, virginias, ...) are unaffected.

Deliveries can be dated folders (`2026-11-02/`, `20261102/`, `11022026/`) or files (`SSDN-2026-11-03.jsonl`). Each is dated by the date in its name. As a fallback, a **file** with no date in its name (`SSDN-2026-Q4-submission.jsonl`) is dated by when it was uploaded to S3, so the most recently added one wins; on the same day, a dated name wins. **Folders** with no date in their name (`archive/`) are never picked, since S3 listings give them no date and old files moved into one would look new. They're listed in the log and in the Slack message when the harvest stops; to harvest one, use `FILE_DELIVERY` (below).

| Newest delivery | What happens |
|---|---|
| Older than (or the same age as) a different delivery the newest JSONL snapshot was built from | The harvest **fails** before starting: there's nothing newer. This stops a later run going back to an older delivery after a newer one was harvested with `FILE_DELIVERY`. If that delivery's date can't be worked out, it also fails and asks for `FILE_DELIVERY`. |
| From the current month | Harvested. Rerunning in the same month is fine. |
| From an earlier month, not published yet | Harvested, with a Slack warning that it's from an earlier month. |
| From an earlier month, already published | The harvest **fails** before starting: there's no new delivery. |
| None (empty bucket, or only undated folders), the bucket can't be listed, or no endpoint in i3.conf | The harvest **fails** before starting: there's nothing to harvest. |
| Any, when the hub's JSONL in `dpla-master-dataset` can't be listed (e.g. access denied) | The harvest **fails** before starting, rather than risk re-publishing it. |

"Already published" means the delivery is in the hub's **newest JSONL snapshot** in `s3://dpla-master-dataset/<hub>/jsonl/`, the one the index rebuild reads (sparkindexer takes each hub's last snapshot in sort order). Harvests aren't checked: a harvest isn't necessarily published, and harvests made before `ingest.sh` began syncing each step aren't in S3.

To know which delivery a snapshot came from, file harvests record it as `Endpoint:` in their `_MANIFEST`, and `ingest.sh` copies that into the JSONL snapshot as a `_DELIVERY` file that syncs to S3 with it (`write_delivery_marker` in `common.sh`). Runs that reuse a harvest (`--skip-harvest`, `--resume-from`) carry it over too. Snapshots without `_DELIVERY` (made before this, or by the orchestrator, which doesn't write it) fall back to dates: a snapshot made on or after the delivery's date counts as having published it. A remap made after a new delivery arrived but before it was harvested would wrongly count it, so for those older snapshots check the hub's JSONL dates against its deliveries if a result looks off.

To harvest a specific delivery anyway (e.g. to re-publish one that's already in the index), set `FILE_DELIVERY`:

```bash
FILE_DELIVERY=s3://dpla-hub-ohio/2026-09-16/ ./scripts/ingest.sh ohio
```

From your machine, `ingest_pipeline_python/3_launch_ingest.py <hub> --delivery s3://…` does the same on EC2. This is also the way to harvest an undated folder, or a delivery in a subfolder, which the search never picks.

This skips the search and the already-published check. The harvest reads a temporary copy of i3.conf pointing at the chosen delivery; i3.conf itself is never changed. The logic is in `ingest_pipeline_python/helper_scripts/resolve_file_delivery.py`, called through `resolve_file_delivery` in `common.sh`. To see what each file hub's next harvest would pick without running anything, use `python3 ingest_pipeline_python/helper_scripts/file_deliveries.py [--month N]`.

#### IP-restricted hubs (TAILSCALE_EXIT_NODE)

Some partners whitelist specific source IPs on their OAI endpoints. For those hubs, `ingest.sh` automatically routes harvest traffic through a Tailscale exit node that holds the whitelisted IP. The exit node is set before the harvest step and cleared (and tailscaled stopped) immediately after, so downstream steps (mapping, enrichment, S3 sync) use normal routing. On failure, the same cleanup runs best-effort via an EXIT trap — it attempts to clear the exit node and stop `tailscaled` even when the harvest fails.

Before setting the exit node, `ingest.sh` waits up to 30s for Tailscale to report `Running`, then up to 30s more for the exit node to appear in the box's peer list. Tailscale reports `Running` before the peer list has loaded, and setting the exit node too early fails with `no node found in netmap with IP …`. If the node never appears, the harvest stops with `Tailscale exit node … didn't appear in this box's peer list within 30s`; check `tailscale status` on the box and that `main-vpc` is online.

The exit node is configured per-provider in a `case` block near the top of `ingest.sh`:

```bash
case "$PROVIDER" in
    getty|njde) TAILSCALE_EXIT_NODE="100.82.233.38" ;;  # main-vpc; whitelisted by Getty and Rutgers
esac
```

**Current IP-restricted hubs:**

| Hub | Partner | Whitelisted IP | Tailscale exit node |
|-----|---------|---------------|---------------------|
| `getty` | J. Paul Getty Trust (ExLibris Primo API) | `100.82.233.38` | `main-vpc` |
| `njde` | Rutgers (NJ Digital Library) | `100.82.233.38` | `main-vpc` |

**Prerequisites** for IP-restricted hubs:
- Tailscale must be installed on the EC2 (`tailscale` command on PATH)
- The exit node machine (`main-vpc` at `100.82.233.38`) must have exit node routes advertised (`tailscale set --advertise-exit-node` on main-vpc) and approved in the Tailscale admin console (tailscale.com/admin → Machines → main-vpc → Edit route settings)
- `ec2-user` must have passwordless sudo for `systemctl` (standard on the ingest EC2)
- Tailscale authentication is per-machine (stored in `/var/lib/tailscale/` on the EC2 EBS volume) — no per-operator credentials needed

**Node key rotation (important — ~180 day maintenance task):**

Tailscale node keys expire approximately every 180 days. When the ingest EC2's key expires, the njde harvest will fail immediately with a clear error message:

```
Tailscale node key has expired on this EC2. Re-authenticate with:
  sudo tailscale up --auth-key=<key>
```

To fix: generate a reusable pre-auth key at tailscale.com/admin → Settings → Keys, then SSH or SSM into the EC2 and run:

```bash
sudo tailscale up --auth-key=<your-reusable-key>
```

This is a one-time re-authentication of the EC2 machine — not tied to any individual operator. After re-authenticating, re-run the njde ingest normally.

### auto-ingest.sh - Automated Monthly Ingestion

Processes hubs scheduled for the current month:

```bash
./scripts/auto-ingest.sh                    # All scheduled hubs
./scripts/auto-ingest.sh --hub=maryland     # Single hub
./scripts/auto-ingest.sh --month=3          # March hubs
./scripts/auto-ingest.sh --dry-run          # Preview only
./scripts/auto-ingest.sh --skip-harvest     # Skip harvest step
./scripts/auto-ingest.sh --no-email         # Skip email notifications
./scripts/auto-ingest.sh --no-s3-sync       # Skip S3 sync
```

### nara-ingest.sh - NARA Delta Ingest

Handles NARA's large dataset with delta updates. Located in `scripts/harvest/`:

```bash
./scripts/harvest/nara-ingest.sh --month=202602
./scripts/harvest/nara-ingest.sh --month=202602 --skip-preprocess  # delta dir already exists
./scripts/harvest/nara-ingest.sh --month=202602 --force-sync       # re-download base from S3
./scripts/harvest/nara-ingest.sh --skip-to-pipeline --harvest=/path/to/merged.avro
./scripts/harvest/nara-ingest.sh --month=202512,202602             # multi-month
./scripts/harvest/nara-ingest.sh --month=202602 --run-id=20261021  # resume an earlier run
./scripts/harvest/nara-ingest.sh --month=202512,202602 --run-id=20261021 --skip-delete-check-month=202512  # resume past the zero-delete gate for 202512 only
```

Each run works in `delta/<month>/<run id>/` (default run id: today, `YYYYMMDD`),
so rerunning a month never reuses an earlier run's preprocessing, delta harvest,
or delete files. Steps are skipped only when they already finished in the same run:
preprocessing once it wrote `.preprocess_complete`, the delta harvest once it has a
`_MANIFEST`, and the merge once its `_SUMMARY.txt` names the same delta and (with
`--base`, or for later months of a multi-month run) the same base.
A run id that isn't a `YYYYMMDD` date also needs `--datestamp=YYYYMMDD`.

After a zero-delete gate halt, the halt message prints the resume command. For
`--month` runs it adds `--skip-delete-check-month=<halted month>`, so later months
in the rerun are still checked (`--skip-delete-check` turns the gate off for all).
Tests: `./scripts/tests/test-nara-gate.sh`.

`--force-sync` downloads only the **single latest** merged base harvest from S3
(~34 GB) rather than the full historical prefix. Only the most recent base is
needed since each merged harvest is a complete snapshot of all NARA records.

### tn-delta-ingest.sh - Tennessee Delta Ingest

Tennessee sometimes asks for only some sets to be re-harvested: the ones they
changed, plus any new ones. This harvests just those sets and keeps every other
set as it was in the last harvest. Located in `scripts/harvest/`.

The sets are `DELTA_SETS` at the top of the script; update it for each delta
ingest. `TN_DELTA_SETS=<set,set,...>` overrides it for one run.

```bash
./scripts/harvest/tn-delta-ingest.sh --dry-run
./scripts/harvest/tn-delta-ingest.sh
./scripts/harvest/tn-delta-ingest.sh --skip-ingest   # stop after the merge
```

Steps:

1. Checks every set against the endpoint's `ListSets` and stops on any it
   doesn't list. Warns about sets missing from `tn.harvest.setlist`: the next
   full harvest will drop them unless they're added to i3.conf.
2. Picks the base: the newest tn harvest with `_SUCCESS`, on the box or in S3
   (`s3://dpla-master-dataset/tennessee/harvest/`), downloading it if it's only
   in S3. `--base=<dir>` overrides.
3. Harvests just those sets (a temp copy of i3.conf with the setlist replaced)
   into `$DPLA_DATA/tn/delta/<run id>/`.
4. Merges with `dpla.ingestion3.utils.OaiSetDeltaMergeUtil` into a new
   `$DPLA_DATA/tn/harvest/<timestamp>-tn-OriginalRecord.avro`:
   - a base record is kept if it's in at least one set that wasn't re-harvested;
     a record only in re-harvested sets is dropped (the delta has it if it's
     still published)
   - a base record with no set is kept
   - when an id is in both, the delta copy wins
   - a record's sets come from the `setSpec`s in its stored OAI header and the
     set it was harvested from (`<about><request set=...>`)

   The merge fails, writing nothing, if a set had records in the base but none
   in the delta, since that would drop the whole set. If the set really is empty
   now, rerun with `--allow-emptied-sets`. `_SUMMARY` in the output has the
   counts, with base and delta records for each re-harvested set.
5. Syncs the merged harvest to S3 (`ingest.sh --skip-harvest` doesn't).
6. Runs `ingest.sh tn --skip-harvest`: mapping, enrichment, JSON-L, the >5%
   safety check, S3 sync and the hub email. `--skip-email` and `--skip-s3-sync`
   are passed on.

Tests: `./scripts/tests/test-tn-delta-ingest.sh` (set check and base selection)
and `sbt "testOnly dpla.ingestion3.utils.OaiSetDeltaMergeUtilTest"` (merge rules).

### schedule.sh - Query Schedules

Query hub ingest schedules from i3.conf. Located in `scripts/communication/`:

```bash
./scripts/communication/schedule.sh              # Full year schedule
./scripts/communication/schedule.sh feb          # February hubs
./scripts/communication/schedule.sh 2            # Month 2 hubs
./scripts/communication/schedule.sh virginias   # Single hub schedule
```

### fix-si.sh - Smithsonian Preprocessing

Preprocess Smithsonian XML files before harvest. Located in `scripts/harvest/`:

```bash
./scripts/harvest/fix-si.sh --list        # List available folders
./scripts/harvest/fix-si.sh 20260201      # Process specific folder
```

### community-webs-export.sh - Community Webs DB Export

Export Community Webs SQLite database to JSONL and ZIP for harvest. Internet Archive sends a SQLite database; this script runs the intermediate step (sqlite3 + jq + zip) automatically.

**Prerequisites:** `sqlite3`, `jq` (brew install sqlite3 jq / apt install sqlite3 jq)

```bash
./scripts/harvest/community-webs-export.sh                        # Auto-detect latest *.db
./scripts/harvest/community-webs-export.sh --db=/path/to/file.db  # Explicit DB path
./scripts/harvest/community-webs-export.sh --skip-validate        # Skip JSONL schema validation (not recommended)
```

Output: `$DPLA_DATA/community-webs/originalRecords/<YYYYMMDD>/community-webs-<timestamp>.zip`

The script validates the JSONL against the expected harvest schema (required `id` field) before zipping. Use `community-webs-ingest.sh` for the full flow.

### community-webs-ingest.sh - Community Webs Ingest

Runs export + harvest + mapping + enrichment + jsonl + safety check, then stops for review. Nothing is published to `dpla-master-dataset` or emailed to the hub contacts until `--send`, which syncs only the reviewed snapshot. Slack reports every stage, including export and harvest. Located in `scripts/harvest/`; normally launched with `ingest_pipeline_python/special_cases/community-webs/launch_cw.py`.

```bash
./scripts/harvest/community-webs-ingest.sh --db=/path/to/db   # Full run, stops for review
./scripts/harvest/community-webs-ingest.sh --skip-export      # Same, reusing the current ZIP
./scripts/harvest/community-webs-ingest.sh --send             # After review: S3 sync + partner email
./scripts/harvest/community-webs-ingest.sh --send --force     # Send despite a blocked safety check
```

`community-webs.harvest.endpoint` stays fixed at `$DPLA_DATA/community-webs/originalRecords/`, and the script stops if it points anywhere else. The export copies the newest ZIP to the top of that folder, replacing the previous one, and keeps a dated copy.

`ingest.sh --skip-email` skips the partner email for any hub. `ingest.sh --outputs-file <path>` records the run's JSON-L and mapping dirs, which `community-webs-ingest.sh` uses to pair them.

### delete-by-id.sh - Elasticsearch Delete

Delete records from Elasticsearch by DPLA ID. Located in `scripts/delete/`:

```bash
./scripts/delete/delete-by-id.sh <id1> <id2> ...
./scripts/delete/delete-by-id.sh -f ids-to-delete.txt
cat ids.txt | ./scripts/delete/delete-by-id.sh -f -

# Preview without deleting
DRY_RUN=true ./scripts/delete/delete-by-id.sh -f ids.txt
```

### delete-from-jsonl.sh - S3 JSONL Delete

Delete records from JSONL files in S3. Located in `scripts/delete/`:

```bash
./scripts/delete/delete-from-jsonl.sh --hub cdl -f ids-to-delete.txt
./scripts/delete/delete-from-jsonl.sh --hub cdl <id1> <id2> ...

# Preview without modifying
DRY_RUN=true ./scripts/delete/delete-from-jsonl.sh --hub cdl -f ids.txt
```

> **Note**: For better performance, use `delete-from-jsonl.py` instead.

`delete-from-jsonl.py --dry-run` (or `DRY_RUN=true`) reads every file without modifying S3 and prints `Total matching records` and `Matches per ID`, so it doubles as a read-only check of whether IDs are still in a hub's newest JSONL. Trust a 0 only if the run exits 0 with no file errors. Pass `--bucket dpla-master-dataset` explicitly so an exported `S3_BUCKET` can't redirect it. It reads `.gz`, `.jsonl` and `.json` files; blank lines aren't counted as records. Lines that aren't valid JSON are kept as-is but reported as `Unparseable lines`, and the script exits 1, since their IDs weren't checked.

### generate_hub_stats.py - Dashboard Hub Stats and Item Mapping

Rebuilds the three dashboard-analytics inputs in `s3://dashboard-analytics/hub-stats/` after each monthly index rebuild:

- `hub_stats.json` / `hub_stats_bws.json` — item and contributor counts per hub, from the live ES index
- `item_data_providers.json` — cumulative GA4 item id → contributor name mapping

```bash
./venv/bin/python scripts/generate_hub_stats.py
```

Run on the ingest EC2 on day 5 of the month or later (GA4 settles the prior month for ~72 hours; the script warns on earlier runs). `ingest_pipeline_python/5_post_indexer.py` step 4 runs it via SSM with system `python3`, so its dependencies (`boto3`, `google-analytics-data`) must be installed for that interpreter on the EC2. The two hub stats files upload first; if `item_data_providers.json` cannot be updated the script exits non-zero so post_indexer alerts.

**Environment**: `ES_HOST`, `ES_PORT`, `AWS_PROFILE` (omit on EC2), `GA4_PROPERTY_ID` (required for the item mapping), `GA4_SECRET_NAME` (default `dpla/ga4-service-account`), `GA4_HISTORY_START` (default `2025-07-18`, the `event_label` custom dimension's registration date — GA4 returns nothing before it).

### curated_membership.py - Exhibition and Primary Source Set Membership

Regenerates `src/main/resources/curated/curated-membership.json`, the snapshot the JSONL export uses to stamp `exhibitions` and `primarySourceSets` fields onto index records. It crawls the two curated-content sources:

- Exhibitions: `dpla/dpla-frontend` `exhibitions-data/` — item IDs come from `element_texts` entries named "Has Version"
- Primary source sets: `dpla/pss-json` `data/` — item IDs come from each source's citation (`dp.la/item/{id}`), falling back to the 32-hex segment of the media `contentUrl`

```bash
python3 scripts/curated_membership.py [output-path]
```

Uses only the Python standard library; needs network access to `raw.githubusercontent.com` and `api.github.com`. Re-run when exhibitions or source sets change, then commit the updated snapshot and rebuild the JAR (`sbt assembly`) so the next index build picks it up. Items whose IDs are absent from the index are harmless: the join happens per record at export time, so unmatched IDs are simply never emitted.

**Propagating a refresh:** stamping happens at JSONL export, so after re-running the script and rebuilding the JAR, a JSONL re-export from each hub's latest enrichment output is enough: `./scripts/jsonl.sh <hub>`, then the regular S3 sync and index rebuild. No harvest or full re-ingest is needed. Hubs that are not re-exported keep the old stamp until their next export. The JSONL step logs the snapshot's `generated` timestamp and writes it to the `_MANIFEST`, so a stale JAR is visible after the fact.

**Failure behavior:** fetches retry transient errors (5xx, 429, dropped connections) with backoff; if any slug still fails, the script reports every failure, writes nothing, and exits non-zero, so a partial snapshot cannot be committed by accident. Five consecutive failures abort the run early. It prints a warning for each recovered or unusable item ID (curator typos upstream), for each source that falls back to the media-filename hash, and for slugs outside the usual `[a-z0-9-]` shape — review the warnings after each run. Set `GITHUB_TOKEN` if the unauthenticated GitHub API rate limit is a problem.

## Testing

Run the test suite to verify scripts work correctly:

```bash
./scripts/tests/test-scripts.sh           # Full test suite
./scripts/tests/test-scripts.sh --quick   # Syntax checks only
./scripts/tests/test-scripts.sh --verbose # Show detailed output
```

Tests verify:
- All scripts have valid bash syntax
- All scripts source common.sh correctly
- Environment variable defaults work
- Cross-platform functions work (sed_i, get_script_dir)
- Help/usage outputs work
- No hardcoded `/Users/scott` paths remain

## Platform Notes

### macOS vs Ubuntu Differences

| Feature | macOS | Ubuntu | Solution |
|---------|-------|--------|----------|
| `sed -i` | `sed -i '' ...` | `sed -i ...` | Use `sed_i` function |
| `readlink -f` | Not available | Works | Use `get_script_dir` function |
| Java location | `/Library/Java/...` | `/usr/lib/jvm/...` | Use `setup_java` function |

### Java Detection

The `setup_java` function automatically detects Java:

- **macOS**: Uses `/usr/libexec/java_home` or searches common locations
- **Ubuntu**: Searches `/usr/lib/jvm/`, `/opt/java/`, or uses `which java`

Override by setting `JAVA_HOME` before running scripts.

## Python Orchestrator (Parallel Ingests)

For parallel hub processing, use the Python orchestrator instead of `auto-ingest.sh`:

```bash
# Activate venv
source ./venv/bin/activate

# Current month, sequential (default)
python -m scheduler.orchestrator.main

# Run 3 hubs concurrently
python -m scheduler.orchestrator.main --parallel=3

# Specific hubs
python -m scheduler.orchestrator.main --hub=mi,va,mn --parallel=3

# Preview execution plan
python -m scheduler.orchestrator.main --dry-run --parallel=3

# Retry failures from last run
python -m scheduler.orchestrator.main --retry-failed

# Check status
python -m scheduler.orchestrator.main --status
```

Resource budgeting is automatic: `--parallel=2` gives each hub `local[2]` and ~4g heap, `--parallel=3` gives `local[2]` and ~4g heap each. Per-hub status files are written to `logs/status/<hub>.status`.

### send-ingest-email.sh - Send Summary Emails

Sends ingest summary emails to hub contacts on demand. Useful for re-sending emails or sending summaries after manual ingests.

**Purpose:**
- Reads hub email from i3.conf (e.g., `nara.email = "contact@nara.gov"`)
- Finds the most recent mapping output directory
- Sends an email with:
  - Mapping summary (attempted, successful, failed counts)
  - Error/warning details from `_SUMMARY`
  - Pre-signed S3 links to full logs (7-day expiration)

**Usage:** (script in `scripts/communication/`)
```bash
# Latest mapping for a hub
./scripts/communication/send-ingest-email.sh maryland

# Skip confirmation prompt (for automation)
./scripts/communication/send-ingest-email.sh --yes nara

# Specific mapping directory
./scripts/communication/send-ingest-email.sh maryland /path/to/mapping/20260201_120000-maryland-MAP.avro

# Bulk send (with --yes to avoid multiple prompts)
./scripts/communication/send-ingest-email.sh --yes wisconsin
./scripts/communication/send-ingest-email.sh --yes p2p
./scripts/communication/send-ingest-email.sh --yes maryland
```

**Options:**
- `--yes` or `-y`: Skip the confirmation prompt and send immediately

**Requirements:**
- Hub must have email configured in i3.conf:
  ```hocon
  hub.email = "contact@example.com"
  # Multiple recipients supported:
  hub.email = "person1@example.com,person2@example.com"
  ```
- Mapping output with `_SUMMARY` file must exist
- Java 11+ and sbt must be available

**Email Content:**
- Subject: `DPLA Ingest Summary for [Provider] - [Month Year]`
- Body includes:
  - Full `_SUMMARY` content (harvest count, mapping stats, error breakdown)
  - Pre-signed S3 links to:
    - `_SUMMARY` file
    - Error logs ZIP (if there are failed records)

**Integration:**
- Orchestrator creates **email drafts** at `logs/hub-emails-<run_id>/` after runs
- Use this script to manually send emails from those drafts
- See [.claude/skills/send-email/](../.claude/skills/send-email/) for Claude Code skill

**Related:**
- Scala Emailer: `src/main/scala/dpla/ingestion3/utils/Emailer.scala`
- Orchestrator email drafts: `scheduler/orchestrator/notifications.py` (line 790+)

### Scheduling emails (monthly pre-scheduling notification)

One summary email to all contacts of hubs scheduled for a given month. Sent at the start of the month to notify hubs that ingests will run during the **last calendar week** of that month. Uses **i3.conf** for schedule (`<hub>.schedule.months`) and contacts (`<hub>.email`). CC on every send: ingest@dp.la, dominic@dp.la.

**Entry point:** `./venv/bin/python -m scheduler.orchestrator.scheduling_emails`

**Usage:**
```bash
# Preview: date range, hubs list, To/CC, and full body (no file, no send)
./venv/bin/python -m scheduler.orchestrator.scheduling_emails --month=2 --dry-run

# Write draft to scheduler/emails/scheduling-YYYY-MM.txt
./venv/bin/python -m scheduler.orchestrator.scheduling_emails --month=2 --draft

# Send via SES (after preview)
./venv/bin/python -m scheduler.orchestrator.scheduling_emails --month=2 --send
```

**Options:**
- `--month=N` — Target month 1–12 (default: current month).
- `--dry-run` — Print preview (date range, hubs included, hubs with no email noted) and full email; no draft or send.
- `--draft` — Print preview and write a single draft file to `scheduler/emails/scheduling-YYYY-MM.txt`.
- `--send` — Print preview and send via AWS SES. Requires boto3 and `--aws-profile dpla` (or `AWS_PROFILE`).
- `--i3-conf PATH` — Path to i3.conf (default: from env `I3_CONF`).
- `--aws-profile NAME` — AWS profile for SES (default: dpla).

**Preview:** Every run (dry-run, draft, send) prints a **Preview** block with the date range (e.g. "February 23 – February 28, 2026") and the list of hubs included; hubs without email in i3.conf are marked "(no email in i3.conf – add manually if needed)".

**Skill:** See [.cursor/skills/dpla-monthly-emails/SKILL.md](../.cursor/skills/dpla-monthly-emails/SKILL.md). The agent should always show the preview (hubs + date range) before sending.

### notify-harvest-failure.sh and send-harvest-failure-email.py - Harvest Failure Alerts

Invoked by `HarvestExecutor` when an OAI (or other) harvest fails. Sends email to tech@dp.la. Slack alerts are handled separately by the Tech Reports bot.

**Email body is built in Scala:** `OaiHarvestException.buildEmailBody` (in `OaiResponse.scala`) produces the complete email body (hub name, human-readable error details, footer). `HarvestExecutor` passes this body as a third argument to `notify-harvest-failure.sh`, which forwards it to `send-harvest-failure-email.py`. The Python script sends the body as-is — no template wrapping. This makes Scala the single source of truth for notification content.

**Email:** Always attempts to send to **tech@dp.la** via AWS SES using `scripts/communication/send-harvest-failure-email.py` (requires project venv and boto3; uses `AWS_PROFILE`, default `dpla`). Best-effort: if email fails (e.g. no credentials), a warning is printed and the script still exits 0.

**Usage:** Normally called by the JVM on harvest failure; can be run manually (script in `scripts/communication/`):
```bash
# With Scala-provided email body (3 args)
./scripts/communication/notify-harvest-failure.sh indiana "OAI Error: badArgument ..." "DPLA OAI Harvest Failure..."

# Without email body (2 args, backward-compat: Python wraps error in default template)
./scripts/communication/notify-harvest-failure.sh indiana "OAI Error: badArgument ..."
```

**Environment:** `AWS_PROFILE` (for email, default `dpla`), `I3_HOME` (default: derived from script path).

## Workflow Diagrams

### Standard Ingest Pipeline

```
┌─────────┐    ┌─────────┐    ┌─────────┐    ┌─────────┐
│ Harvest │ -> │ Mapping │ -> │ Enrich  │ -> │  JSONL  │
└─────────┘    └─────────┘    └─────────┘    └─────────┘
     │              │              │              │
     v              v              v              v
  harvest/       mapping/     enrichment/      jsonl/
```

### Script Relationships

```
auto-ingest.sh
     │
     ├── harvest.sh (or S3 download for file hubs)
     │
     └── remap.sh
           │
           └── IngestRemap (mapping + enrichment + jsonl)

ingest.sh
     │
     ├── HarvestEntry
     │
     └── IngestRemap

batch-ingest.sh
     │
     └── ingest.sh (for each hub)
```

### Primo hubs (Getty, Mississippi)

**These are harvested by Scala, not by a script here.** Both use
`src/main/scala/dpla/ingestion3/harvesters/api/PrimoRefreshHarvester.scala`, and
`./scripts/ingest.sh <hub>` is all you need. (For Getty it still routes through
the Tailscale exit node; see the IP-restricted hubs section above.)

It is worth knowing *why* they are unusual, because the failure mode is silent.
The Primo Search API caps how deep one query can page: `offset + limit <= 2000`
as documented, 2,999 in practice for Getty, and 500 for Mississippi, whose key is
served on the guest tier. An offset-paging harvester therefore returns the first
few hundred or few thousand records **and reports success** — which is how a 98%
Getty shortfall reached production in February 2026.

`PrimoRefreshHarvester` works in three steps:

1. **Slice.** `PrimoSlicePass` cuts the hub's published set into slices one
   query can page — by creation date, then by title prefix to any depth — and
   writes every record on every page. A page is one request for many records,
   so this costs about a tenth of the requests of looking each record up
   (about 0.09 per record, measured on MWDL in December 2026). The `newrecords`
   discovery pass runs with it. Ids slicing reads that are held nowhere else
   are banked to `<hub>/discovery/sliced-*.ids`, so a run that fails later does
   not lose them. A tenant that cannot be sliced is recognised
   from its own counts, in about 40 requests, and logs `<HUB> NOT SLICED`.
   Getty is one. No hub needs configuring for this.
2. **Look up.** Every id held that step 1 did not return is looked up directly,
   one record per request, with no offset involved: the previous harvest's ids,
   ids banked by discovery, and ids that records read so far name as merged
   with them. An id that returns nothing is not dropped on that one answer: it
   goes on `<hub>/discovery/_NOT_FOUND.tsv` and is asked for again by later
   harvests until it is found. Nothing is retired automatically; the list
   records how many harvests in a row each id has been missing from.
3. **Compare.** What was read is checked against the hub's published total,
   counting a group of merged records once, as the hub does.

Two things about step 2 are easy to miss. A tenant that merges duplicate-looking
records lists **one record per group** in search results, so slicing never sees
the others; on MWDL that hid 7% of one source. The listed record names them
(`pnx.display.dedupmemberids`) and each is looked up. And the published total
counts groups, so the tally counts them the same way: it checks that every
group was reached, and says nothing about whether every merged record was.

A title slice replaces the hub's base query in the request, so it is only used
when `partitionBaseFacets` restates that query or the query is a bare wildcard
(the whole view). Otherwise the harvest logs `<HUB> NOT CUT BY TITLE` and
slices by date alone, or not at all if dates do not divide the set.

**The request allowance.** Ex Libris counts every request against a daily
allowance that belongs to the hub's whole institution — all its keys, the
library's own integrations included — and resets it at midnight GMT. When it is
spent, everything is refused with a 429 until then. Measured in December 2026:
Mississippi 200,000 a day, MWDL 520,000, Getty 1,000,000. The harvester reads
what is left from each response (`X-Exl-Api-Remaining`) and stops itself, with
an error naming `harvest.quota.reserve`, while that many requests remain.
Re-run after midnight GMT. Every request of a harvest is behind that guard,
discovery's included. It goes by what the last response reported, so requests
already on their way when it trips still go: the reserve can be passed by up
to one request per worker.

**A hub needs one thing in `i3.conf`, its view, and a second if it publishes
less than the whole of it: its base query** (and `partitionBaseFacets`, below,
when that query narrows the view, or `alwaysFacets` when the set is narrowed by
something a query cannot say).
Everything else the tenant differs on is worked out against it on each run,
because none of it can be relied on to stay put — Ex Libris changed the paging
cap twice in 2026 — and because what works on one tenant does not on the next.

| Worked out per run | How |
|--------------------|-----|
| How the whole view is asked for, for a hub with no `harvest.query` | `any,contains,**` is asked for a count. If the tenant answers with a total of none, which is what a large view does when it abandons the search, `title,contains,**` is asked. The first to return a count is the hub's base query for the run. Moving to the title field logs `<HUB> WHOLE VIEW READ AS title,contains,**`: slicing, discovery and the tally target then cannot see a record with no title. One already held is still looked up by id and counted, so the tally can come out that many records too generous. If the first request fails, nothing is chosen and the usual checks on the base query apply. Once `any,contains,**` has been answered with none, only a count from `title,contains,**` lets the run go on: another none, or a request that fails, stops it there, as for any base query that counts zero. |
| How one record is asked for | The lookup forms in `LookupCandidates` are tried on a sample of ids already held; the first to return the very record asked for leads. An id it does not find is tried on the other forms before it is believed gone. (Seen so far: one tenant answers `rid,exact,<id>`, another only a keyword search on the id's bare number.) |
| How deep one query may page | A configured cap is tried; if the tenant refuses it, or none is set, the deepest offset served is found by bisection and the cap derived from it. A refused configured cap logs `<HUB> PAGING CAP CHANGED`. |
| Which `newrecords` window to read | The narrowest that reaches back to the last complete discovery run — a week, on the weekly schedule — or the widest if there is no such run. |
| How to slice a window too large to page | By whichever method is shown to cover it: a facet the tenant returned for that result, or a leading-character title prefix. A method is believed only on evidence: its slices add up to exactly the whole and share no record, or as many distinct ids came back as the whole has rows. Adding up alone is not enough, since two overlapping slices can add up while a record sits in neither. Ids are kept from every method tried, and only the method finally relied on decides whether the run is complete. `begins_with` is a character prefix on one tenant and a whole-word match on another, so no single method can be assumed. A run stops slicing after 1,500 requests and reports what it could not reach. |

| Key | Purpose | Getty | Mississippi |
|-----|---------|-------|-------------|
| `harvest.query` | The hub's whole published set; with `alwaysFacets`, the tally target. **Leave it unset for a hub that publishes its whole view**: the query for that is worked out per run (above). A whole-view query written here is used as written, with no second form tried | `facet_local5,exact,DPLA` | `any,contains,**` |
| `harvest.discovery.viewParams` | **Required.** The Primo view | `vid=DPLA,...` | `vid=01USM_INST:MDL,...` |
| `harvest.discovery.partitionBaseFacets` | The base query restated as facets; added to every lookup and every title-prefix slice. **Needed whenever `harvest.query` narrows the view**: without it lookups see the whole view, and nothing is cut by title | `facet_local5,include,DPLA` | unset |
| `harvest.discovery.alwaysFacets` | Facets added to **every** request, the count of the whole set included, joined by `\|,\|`. For narrowing a set in a way the tenant has no `q` form for, such as leaving a source out (MWDL: `facet_data_source,exclude,DIGCOLL_BYU_25\|,\|...`). Check each clause against the tenant before relying on it: a facet it does not know is ignored without an error | unset | unset |
| `harvest.discovery.maxOffset` / `pageLimit` | Paging cap, as a hint to try first | `1999` / `1000` | `400` / `100` |
| `harvest.lookup.query` (+ `digitsOnly`, `limit`) | Pins the lookup form instead of finding it | unset | unset |
| `harvest.lookup.workers` | Concurrent requests, slicing and lookups alike | default `12` | default |
| `harvest.slice.enabled` | Override: `false` forces a harvest by lookups alone, for a tenant whose slicing misbehaves in a way its counts do not show | unset | unset |
| `harvest.quota.reserve` | Requests of the institution's daily allowance to leave unspent | default `20000` | default |
| `harvest.lookup.maxShortfall` | Tally tolerance | default `0.005` | default |

**Where the ids for step 2 come from.** The seed is the previous harvest plus
every id banked by discovery. A hub whose set can be sliced needs no seed for
its first run; one that cannot does (`harvest.seed`).

- *Previous harvest.* The harvester lists `$DPLA_DATA/<hub>/harvest/` and takes
  the newest directory carrying a `_SUCCESS` marker. Each run's output is the
  next run's seed, with nothing to configure.
- *Discovery.* `PrimoIdDiscovery` asks the tenant's `newrecords` facet for
  everything added since its last complete run — the narrowest window that
  reaches back that far, 90 days at most — and writes the ids to
  `$DPLA_DATA/<hub>/discovery/*.ids`. A routine weekly run reads a week; it
  does not re-read the full 90 days. It runs weekly from GitHub Actions
  (`discover.sh`, for hubs with `harvest.discovery.enabled = true`) and once at
  the start of every harvest, whatever that flag says. The harvester runs that
  pass itself; `ingest.sh` does not call `discover.sh`. A window that cannot be read in full is
  still read as far as it goes, and the run is reported `INCOMPLETE` with what
  was missed.

**Both halves of the seed are kept in S3, and brought back when the box has
lost them.** The harvester reads the seed from the box's disk, which is not
durable. So `ingest.sh` syncs each harvest to S3 as it always has, uploads
`<hub>/discovery/` as soon as the harvest step ends — whether it succeeded or
failed, since ids are banked before the lookups that can still fail — and
before the next one restores from S3
whatever is missing: banked ids always (`restore_discovery_ids`), and the newest
complete harvest only when the box holds none (`restore_seed_harvest`).
`discover.sh` restores banked ids before each run and uploads them after.
The list of ids not found (`_NOT_FOUND.tsv`) travels with the id files, but
it is rewritten by every harvest, so S3's copy is folded into the box's
(`merge_not_found_list`) and never copied over it. If S3's copy cannot be read,
the box's list is not uploaded until it has been: a `_NOT_FOUND.unmerged`
file on the box marks that. A harvest that cannot save the list fails.
In both directions the id files travel first and `_LAST_COMPLETE_RUN` only once
they have all arrived (`restore_discovery_ids`, `upload_discovery_ids`): that
marker is what lets the next run narrow its window, so it must never be
anywhere ahead of the ids it vouches for.
`prune-hub-data.sh` never touches `discovery/` and always keeps the newest
harvests.

**A hub that cannot be sliced needs a seed handed to it for its first run**,
because there is no id-keyed harvest to find. Set `<hub>.harvest.seed` to a harvest activity directory or a
newline-delimited id file ending `.txt` or `.ids` — the extension is the only
signal, so a `.csv` would be handed to the Avro reader and fail. Remove the
override once a harvest has completed. Use it for first runs and for backfilling
from a specific older harvest, never for routine ingests.

**A record that leaves the published set is dropped.** Where a hub's base query
has a facet form (`partitionBaseFacets`), every lookup carries it, so a record
whose id still resolves but which the hub no longer publishes to DPLA reads as
gone. The same goes for a record that `alwaysFacets` leaves out: an id already
held from a source that is later excluded is not found, and is asked for again
on each harvest like any other id that is not found.

**What stops a bad harvest from publishing:**

- a seed that would fall short of the hub's published total by more than
  `maxShortfall` even if every id resolved — checked with one request before
  any lookups are made;
- a published total of zero for `harvest.query`, wherever it is read: before
  any other request, when slicing starts, before the lookups and at the end.
  No hub publishes nothing; it is what a tenant reports when it gives up on
  the query (MWDL's whole-view query did, for days in December 2026, with a
  200). Slicing, discovery and the tally all stand on that query, so the
  harvest stops; re-run when the query counts again. A discovery run on its
  own (`discover.sh`) stops the same way, and is not recorded as complete;
- any lookup that neither resolved nor came back absent. A search the tenant
  abandoned is one of these, though it looks like "absent": Primo VE stops a
  search at 30 seconds and answers 200 with a total of 0 and no records, and
  only `info.totalResultsLocal` of -1 (0 for a search that found nothing)
  says so. Every count and every list of records is checked for it, so an
  abandoned search is a request that failed. In a harvest it is asked again,
  then reported: a slice that could not be counted or read in full
  (`SLICING INCOMPLETE`), or a lookup that did not resolve, which stops the
  harvest. In discovery it makes the run incomplete;
- three consecutive 403s (our egress is no longer accepted);
- fewer than half the seeded ids resolving. An id that `alwaysFacets` leaves
  out counts as not resolving, on purpose: a wrong clause there (an `include`
  that matches nothing) empties every lookup, and this is what stops that
  publishing. Excluding more than half of what a hub already holds therefore
  needs a new seed (`harvest.seed`) for the first run after the change;
- **the tally check**: the record count is compared with the tenant's own
  `info.total` for `harvest.query`. Up to `maxShortfall` short logs a
  `<HUB> TALLY GAP` warning and the harvest stands; more than that fails it. If
  the total cannot be read after retries the harvest stands but logs
  `<HUB> TALLY NOT VERIFIED` — treat that run's completeness as unconfirmed.
  The figures are kept with the harvest, in its `_MANIFEST`: `Published total`,
  `Harvested of published`, `Tally gap`, `Tally gap percent` and
  `Merged records` (records written beyond those the total counts, which the
  hub merges with another and does not list). `Tally gap: not verified` stands
  for a total that could not be read. The Slack "harvest complete" message
  repeats them (`harvest_tally_note` in `common.sh`), and the partner summary
  email gains a "Harvest Completeness" section. The mapping copies the tally
  lines into its own `_MANIFEST` when it reads the harvest, and `Emailer` reads
  them from there, so the email can be sent after the harvest has been pruned
  from the box.

Discovery problems are warnings, not failures, because discovery is additive:
`<HUB> DISCOVERY GAP` (more than the window has passed since the last complete
discovery run — it names the date range that was lost), `DISCOVERY INCOMPLETE`,
`DISCOVERY FAILED`. **If you see one, the run cannot be treated as complete.**

**The Mississippi one-off scripts.** `scripts/mississippi/msharvest.py` and
`msrefresh.py` are run by hand; nothing calls them. Steps, outputs and resumability are in
[scripts/mississippi/README.md](mississippi/README.md). Both read:

| Variable | Purpose |
|----------|---------|
| `MS_PRIMO_API_KEY` | Required. Mississippi's Primo key (`mississippi.harvest.apiKey` in `i3.conf`). |
| `MS_DIR` | Working directory for plans, checkpoints and output. Default `/home/ec2-user/mississippi-2026`. |

Their offline tests are `scripts/tests/test-mississippi-scripts.py`, run by
`test-scripts.sh`.

**Getty is scheduled bi-monthly, not quarterly.** Until its weekly discovery is
switched on, the in-harvest pass is the only one it gets, and a quarterly cadence
sits right on the edge of the 90-day window.

**This is a workaround with real gaps**, most of them on a hub that cannot be
sliced, where a record enters only through the seed or `newrecords`:

- On a hub that can be sliced, a tenant that merges duplicate-looking records
  hides the merged ones from search and from the published total. They are
  found only when a record that was read names them. One we have never held,
  that nothing read names, is missed and no check notices.
- `newrecords` only flags records that are new to Primo. A record that already
  existed and was later added to what the hub publishes to DPLA is never in the
  window. Measured on Getty in November 2026: 65 long-standing Rosetta records
  had entered the DPLA facet this way. Only the tally check notices, and it
  cannot say which records they are.
- Finding them means enumerating the collection, which needs something to
  partition on. Getty's Rosetta side can be sliced by creation-date range;
  Getty's OCP side (78,613 records) carries no usable facets at all.

It keeps the aggregation from drifting; it does not guarantee DPLA holds every
record a hub publishes. Ex Libris has said the offset cap will not be lifted,
so the only real fix is the hub providing a bulk feed.

## Updating This Documentation

When adding or modifying scripts:

1. **Document:** Add any new script to the Quick Reference table and, if non-trivial, to Script Details (purpose, usage, and env vars if relevant). Update existing entries when behavior changes.
2. **Tests:** For new or changed scripts, add or update tests in `scripts/tests/test-scripts.sh` (or under `scripts/tests/` as appropriate). Run the suite before committing:
   - `./scripts/tests/test-scripts.sh` (full), or `./scripts/tests/test-scripts.sh --quick` for syntax/quick checks.
3. Update environment variables in this doc if new ones are added.
4. Test on both macOS and Ubuntu if possible.
