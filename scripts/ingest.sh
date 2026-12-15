#!/usr/bin/env bash
# i3-ingest - Run full DPLA ingestion3 pipeline (harvest → mapping → enrichment → jsonl → S3 sync)
# This is the "fire and forget" script for a complete provider ingest
#
# IMPORTANT: --output must be $DPLA_DATA (data root), not $DPLA_DATA/$PROVIDER.
# OutputHelper builds root/shortName/activity/..., so provider subdir would double-nest.

set -eo pipefail  # Exit on any error; propagate failures through pipes

# Ensure we run as a session leader so that SSM Run Command's process-group
# cleanup (which fires after ~60 min) cannot kill a long-running harvest.
# If we are not already the session leader, re-exec under setsid.
if [ "$(ps -o sid= -p $$ | awk '{print $1}')" != "$$" ]; then
    exec setsid bash "$0" "$@"
fi

# Source common configuration
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "$SCRIPT_DIR/common.sh"

# Setup Java environment (8g default memory)
setup_java "8g" || die "Failed to setup Java environment"

# slack_notify_resilient — sends a Slack notification with one retry on failure.
# slack_notify now returns 0 on API success (ok:true) and 1 on failure.
# The retry only fires if the first attempt failed, so no duplicate posts
# on a healthy connection.
slack_notify_resilient() {
    if ! slack_notify "$@"; then
        sleep 15
        # The first attempt already mirrored; retry the primary post only.
        SLACK_MIRROR_WEBHOOK="" TEAMS_MIRROR_WEBHOOK="" slack_notify "$@" || log_warn "Slack notify failed on retry (message: ${1:-})"
    fi
}

usage() {
    echo "Usage: ingest.sh <provider-name> [options]"
    echo ""
    echo "Options:"
    echo "  --skip-harvest          Skip harvest step (use existing harvest data)"
    echo "  --harvest-only          Only run harvest step"
    echo "  --mapping-only          Only run mapping step (implies --skip-harvest)"
    echo "  --skip-s3-sync          Skip all S3 syncs (each step's output and the JSONL)"
    echo "  --prune                 Before starting, delete this hub's old runs from the box"
    echo "                          (scripts/prune-hub-data.sh: keeps the newest 2 per step)"
    echo "  --skip-email            Skip the partner summary email"
    echo "  --outputs-file <path>   Write this run's JSON-L and mapping dirs to <path>"
    echo "                          (one per line) once JSON-L is done, for wrapper scripts"
    echo "  --resume-from <step>    Resume from a specific step, reusing existing outputs"
    echo "                          for all preceding steps. Valid steps: mapping,"
    echo "                          enrichment, jsonl. Implies --skip-harvest."
    echo "  --help                  Show this help message"
    echo ""
    echo "Examples:"
    echo "  ./ingest.sh maryland                          # Full pipeline"
    echo "  ./ingest.sh maryland --skip-harvest           # Use existing harvest"
    echo "  ./ingest.sh maryland --harvest-only           # Only harvest"
    echo "  ./ingest.sh maryland --mapping-only           # Only mapping (verify count)"
    echo "  ./ingest.sh maryland --skip-s3-sync           # Skip S3 upload"
    echo "  ./ingest.sh maryland --resume-from enrichment # Skip harvest+mapping, reuse"
    echo "                                                #   existing mapping output"
    echo "  ./ingest.sh maryland --resume-from jsonl      # Skip to JSONL, reuse existing"
    echo "                                                #   enrichment output"
    echo ""
    echo "Available providers: artstor, bhl, community-webs, ct, florida, georgia,"
    echo "  getty, gpo, harvard, hathi, heartland, ia, il, indiana, jh3, lc,"
    echo "  maryland, mi, minnesota, mississippi, mt, mwdl, nara, digitalnc,"
    echo "  njde, northwest-heritage, nypl, ohio, oklahoma, p2p, pa, david-rumsey,"
    echo "  scdl, sd, smithsonian, texas, tennessee, txdl, virginias, vt, wisconsin"
    exit 1
}

if [ -z "$1" ] || [ "$1" == "--help" ]; then
    usage
fi

PROVIDER="$1"
shift

SKIP_HARVEST=false
HARVEST_ONLY=false
MAPPING_ONLY=false
SKIP_S3_SYNC=false
SKIP_EMAIL=false
PRUNE=false
OUTPUTS_FILE=""
RESUME_FROM=""

# Minimum free disk space (GB) required before starting each step.
# Enrichment needs more headroom — it expands enriched Avro alongside the mapping input.
DISK_MIN_GB=20
DISK_MIN_ENRICHMENT_GB=30

while [[ $# -gt 0 ]]; do
    case $1 in
        --skip-harvest)
            SKIP_HARVEST=true
            shift
            ;;
        --harvest-only)
            HARVEST_ONLY=true
            shift
            ;;
        --mapping-only)
            MAPPING_ONLY=true
            SKIP_HARVEST=true
            shift
            ;;
        --skip-s3-sync)
            SKIP_S3_SYNC=true
            shift
            ;;
        --skip-email)
            SKIP_EMAIL=true
            shift
            ;;
        --prune)
            PRUNE=true
            shift
            ;;
        --outputs-file)
            OUTPUTS_FILE="${2:-}"
            if [[ -z "$OUTPUTS_FILE" ]]; then
                log_error "--outputs-file requires a path"
                usage
            fi
            shift 2
            ;;
        --resume-from)
            RESUME_FROM="${2:-}"
            if [[ ! "$RESUME_FROM" =~ ^(mapping|enrichment|jsonl)$ ]]; then
                log_error "--resume-from requires a step: mapping, enrichment, or jsonl"
                usage
            fi
            SKIP_HARVEST=true
            shift 2
            ;;
        *)
            log_error "Unknown option: $1"
            usage
            ;;
    esac
done

# Block delta providers — they require a dedicated script that runs a merge step
# before mapping. Running ingest.sh on a delta harvest produces only the delta
# records, not the full merged dataset.
HARVEST_TYPE=$(get_harvest_type "$PROVIDER")
if [[ "$HARVEST_TYPE" == *"delta"* ]]; then
    die "Provider '$PROVIDER' uses delta harvesting ($HARVEST_TYPE) and cannot be run with ingest.sh. Use the dedicated script instead (e.g. scripts/harvest/nara-ingest.sh)."
fi

# Some partners whitelist specific source IPs on their OAI endpoints. For those
# hubs, we route harvest traffic through a Tailscale exit node that holds the
# whitelisted IP. The exit node is cleared after harvest so downstream pipeline
# steps (mapping, enrichment, S3 sync) use normal routing.
TAILSCALE_EXIT_NODE=""
case "$PROVIDER" in
    getty|njde) TAILSCALE_EXIT_NODE="100.82.233.38" ;;  # main-vpc; whitelisted by Getty and Rutgers
esac

# Setup paths
PROVIDER_DATA="$DPLA_DATA/$PROVIDER"
HARVEST_DIR="$PROVIDER_DATA/harvest"
INGEST_LOG="$DPLA_DATA/${PROVIDER}-ingest.log"
# Truncate at run start so heartbeat reads don't pick up stale harvest progress
# from previous ingest runs of the same provider. Skip truncation when resuming
# mid-pipeline so the existing log context is preserved.
if [[ -z "$RESUME_FROM" && "$SKIP_HARVEST" = false ]]; then
    : > "$INGEST_LOG"
fi

# Track provider for status file (ingest-status.sh); trap writes failed + notifies on error
INGEST_PROVIDER="$PROVIDER"
TRAP_HANDLED=false  # set to true when we handle notification+status explicitly before exit
trap 'err=$?
     [ -n "${TAILSCALE_EXIT_NODE:-}" ] && sudo tailscale set --exit-node= 2>/dev/null || true
     [ -n "${TAILSCALE_EXIT_NODE:-}" ] && sudo systemctl stop tailscaled 2>/dev/null || true
     stop_heartbeat 2>/dev/null || true
     [[ -n "${HARVEST_CONF:-}" && "${HARVEST_CONF}" != "${I3_CONF:-}" ]] && rm -f "$HARVEST_CONF"
     if [[ $err -ne 0 && -n "${INGEST_PROVIDER:-}" && "$TRAP_HANDLED" != "true" ]]; then
         slack_notify ":x: *$INGEST_PROVIDER ingest FAILED* (exit $err)"
         write_hub_status "$INGEST_PROVIDER" failed --error="Exit $err" || true
     fi' EXIT
# Without explicit SIGTERM/SIGINT traps, bash exits immediately on those signals
# and skips the EXIT trap above. These traps call exit() to ensure EXIT fires.
trap 'exit 130' INT
trap 'exit 143' TERM

echo ""
echo "=============================================="
echo "  DPLA Ingestion3 Pipeline"
echo "=============================================="
echo "Provider:     $PROVIDER"
echo "Data Dir:     $PROVIDER_DATA"
echo "Config:       $I3_CONF"
echo "Spark Master: $SPARK_MASTER"
echo "Java:         $JAVA_HOME"
echo "=============================================="
echo ""

START_TIME=$(date +%s)

cd "$I3_HOME"

# Upload one finished step's output to S3, so prune-hub-data.sh can delete it
# from the box later. Non-fatal: the JSONL sync in step 5 is what publishes,
# and a step that didn't sync is synced by the next prune instead.
sync_step_to_s3() {
    local stage="$1" dir="$2"
    [ "$SKIP_S3_SYNC" = true ] && return 0
    log_info "Syncing $stage $(basename "$dir") to S3"
    if sync_run_to_s3 "$PROVIDER" "$stage" "$dir"; then
        log_info "Synced $stage to $(s3_stage_uri "$PROVIDER" "$stage")/$(basename "$dir")/"
    else
        log_warn "Couldn't sync $stage $(basename "$dir") to S3 (continuing)"
        slack_notify_resilient ":warning: *$PROVIDER*: couldn't sync $stage \`$(basename "$dir")\` to S3 — continuing. It stays on the box until a prune syncs it."
    fi
}

# Optional prune of this hub's old runs (3_launch_ingest.py adds --prune after
# showing the dry run and asking). Non-fatal: the disk checks below still stop
# the run if there isn't room.
if [ "$PRUNE" = true ]; then
    print_step "Pruning old $PROVIDER runs from the box..."
    # --skip-s3-sync means nothing goes to S3, so the prune mustn't upload
    # either: runs that aren't in S3 are kept.
    _prune_args=()
    [ "$SKIP_S3_SYNC" = true ] && _prune_args+=(--no-upload)
    if ! "$SCRIPT_DIR/prune-hub-data.sh" "$PROVIDER" "${_prune_args[@]}"; then
        log_warn "Prune didn't finish cleanly — some old runs were kept (see above). Continuing."
        slack_notify_resilient ":warning: *$PROVIDER*: prune of old runs didn't finish cleanly — some were kept. See the ingest log. Continuing."
    fi
fi

_triggered_by=""
[[ -n "${GHA_ACTOR:-}" ]] && _triggered_by=" via GHA (triggered by $GHA_ACTOR)"

if [[ -n "$RESUME_FROM" ]]; then
    slack_notify ":arrow_forward: *$PROVIDER ingest resuming from $RESUME_FROM*${_triggered_by}"
elif [[ "$MAPPING_ONLY" = true ]]; then
    slack_notify ":arrow_forward: *$PROVIDER mapping-only run started*${_triggered_by}"
else
    slack_notify ":arrow_forward: *$PROVIDER ingest started*${_triggered_by} | harvest → map → enrich → jsonl → s3"
fi

# Step 1: Harvest
if [ "$SKIP_HARVEST" = false ] && [[ -z "$RESUME_FROM" ]]; then
    check_disk_space $DISK_MIN_GB
    write_hub_status "$PROVIDER" harvesting
    print_step "Step 1/5: Harvesting $PROVIDER..."

    # File hubs: pick the newest delivery in the hub's bucket (i3.conf only
    # names the bucket). Fails if there's nothing to harvest, or if an older
    # delivery was already published.
    _fd_rc=0
    resolve_file_delivery "$PROVIDER" || _fd_rc=$?
    # Undated folders the search skips: if the one you
    # expected is here, harvest it with FILE_DELIVERY (launcher: --delivery).
    _skipped_note=""
    if [[ -n "$FILE_DELIVERY_SKIPPED" ]]; then
        _skipped_note=" Not treated as deliveries (folders with no date in the name): \`$FILE_DELIVERY_SKIPPED\`."
    fi
    _published_from=""
    if [[ -n "$FILE_DELIVERY_LAST_DELIVERY" && "$FILE_DELIVERY_LAST_DELIVERY" != "$FILE_DELIVERY_URI" ]]; then
        _published_from=" (built from \`$FILE_DELIVERY_LAST_DELIVERY\`, which is as new or newer)"
    fi
    case "$_fd_rc" in
        0) ;;
        2)
            log_error "Nothing to harvest for $PROVIDER: $FILE_DELIVERY_REASON"
            slack_notify ":x: *$PROVIDER ingest FAILED* — nothing to harvest: $FILE_DELIVERY_REASON.$_skipped_note"
            write_hub_status "$PROVIDER" failed --error="Nothing to harvest: $FILE_DELIVERY_REASON"
            TRAP_HANDLED=true
            exit 1
            ;;
        3)
            log_error "No new delivery for $PROVIDER: newest is $FILE_DELIVERY_URI, already published in JSONL snapshot $FILE_DELIVERY_LAST"
            slack_notify ":x: *$PROVIDER ingest FAILED* — no new delivery. Newest in the bucket is \`$FILE_DELIVERY_URI\`; the published JSONL snapshot \`$FILE_DELIVERY_LAST\`$_published_from already covers it. To re-harvest it anyway, rerun with FILE_DELIVERY=$FILE_DELIVERY_URI (launcher: --delivery).$_skipped_note"
            write_hub_status "$PROVIDER" failed --error="No new delivery (newest already published)"
            TRAP_HANDLED=true
            exit 1
            ;;
        *)
            log_error "Couldn't pick a delivery for $PROVIDER (exit $_fd_rc)"
            slack_notify ":x: *$PROVIDER ingest FAILED* — couldn't pick a delivery to harvest (exit $_fd_rc). Check the ingest log."
            write_hub_status "$PROVIDER" failed --error="Couldn't pick a delivery (exit $_fd_rc)"
            TRAP_HANDLED=true
            exit 1
            ;;
    esac
    _delivery_note=""
    if [[ "$FILE_DELIVERY_RESULT" == "ok" ]]; then
        log_info "Harvesting delivery: $FILE_DELIVERY_URI"
        _delivery_note=" from \`$FILE_DELIVERY_URI\`"
        if [[ "$FILE_DELIVERY_CURRENT" == "no" ]]; then
            slack_notify_resilient ":warning: *$PROVIDER*: newest delivery \`$FILE_DELIVERY_URI\` is from an earlier month but hasn't been published yet — harvesting it"
        fi
        if [[ -n "$FILE_DELIVERY_SKIPPED" ]]; then
            log_warn "Not treated as deliveries for $PROVIDER: $FILE_DELIVERY_SKIPPED"
        fi
    fi

    HARVEST_LOG="$I3_HOME/logs/harvest-${PROVIDER}-$(date +%Y%m%d_%H%M%S).log"
    mkdir -p "$I3_HOME/logs"
    start_heartbeat "$PROVIDER" "harvest" "$HARVEST_LOG"

    if [ -n "$TAILSCALE_EXIT_NODE" ]; then
        require_command tailscale "Tailscale is required for $PROVIDER (endpoint is IP-restricted) but not installed"
        log_info "Starting tailscaled for $PROVIDER harvest"
        sudo systemctl start tailscaled \
            || die "Failed to start tailscaled — required for $PROVIDER endpoint routing"
        # Wait up to 30s for Tailscale to connect; break early if key expired
        for _i in $(seq 1 30); do
            _ts_state=$(tailscale status --json 2>/dev/null \
                | python3 -c "import json,sys; print(json.load(sys.stdin).get('BackendState',''))" 2>/dev/null || true)
            [ "$_ts_state" = "Running" ] && break
            [ "$_ts_state" = "NeedsLogin" ] && break
            sleep 1
        done
        _ts_state=$(tailscale status --json 2>/dev/null \
            | python3 -c "import json,sys; print(json.load(sys.stdin).get('BackendState',''))" 2>/dev/null || true)
        if [ "$_ts_state" = "NeedsLogin" ]; then
            die "Tailscale node key has expired on this EC2. Re-authenticate with:
  sudo tailscale up --auth-key=<key>
Generate a reusable key at tailscale.com/admin → Settings → Keys, then re-run the ingest.
Node keys rotate every ~180 days; see scripts/SCRIPTS.md for details."
        elif [ "$_ts_state" != "Running" ]; then
            die "Tailscale failed to connect within 30s (state: ${_ts_state:-unknown})"
        fi
        # "Running" comes before the peer list has loaded; setting the exit node
        # then fails with "no node found in netmap". Wait for it to appear.
        _ts_peer=""
        for _i in $(seq 1 30); do
            _ts_peer=$(tailscale status --json 2>/dev/null \
                | python3 -c "import json,sys; ip=sys.argv[1]; d=json.load(sys.stdin); print('yes' if any(ip in (p.get('TailscaleIPs') or []) for p in (d.get('Peer') or {}).values()) else '')" \
                    "$TAILSCALE_EXIT_NODE" 2>/dev/null || true)
            [ "$_ts_peer" = "yes" ] && break
            sleep 1
        done
        if [ "$_ts_peer" != "yes" ]; then
            die "Tailscale exit node $TAILSCALE_EXIT_NODE didn't appear in this box's peer list within 30s. Check it's online: tailscale status"
        fi
        log_info "Setting Tailscale exit node $TAILSCALE_EXIT_NODE for $PROVIDER harvest"
        sudo tailscale set --exit-node="$TAILSCALE_EXIT_NODE" \
            || die "Failed to set Tailscale exit node — $PROVIDER endpoint requires whitelisted IP"
    fi

    # Hubs harvested by id read their seed from this box's disk: the previous
    # harvest, plus ids banked by discovery. Bring back from S3 whatever a
    # replaced box has lost -- banked ids always, and the previous harvest only
    # if no complete one is here. The harvester makes its own discovery pass
    # before it reads the seed, so nothing else needs running first.
    if is_id_seeded_hub "$PROVIDER"; then
        restore_discovery_ids "$PROVIDER" \
            || log_warn "Could not restore banked ids for $PROVIDER from S3; using what is on this box"
        restore_seed_harvest "$PROVIDER" \
            || log_warn "No previous $PROVIDER harvest to seed from; the harvest will stop unless $PROVIDER.harvest.seed is set"
    fi

    SBT_OPTS="-Xmx15g"
    HARVEST_RC=0
    run_entry dpla.ingestion3.entries.ingest.HarvestEntry \
        --output="$DPLA_DATA" \
        --conf="$HARVEST_CONF" \
        --name="$PROVIDER" \
        --sparkMaster="$SPARK_MASTER" 2>&1 | tee "$HARVEST_LOG" || HARVEST_RC=$?
    if [[ "$HARVEST_CONF" != "$I3_CONF" ]]; then rm -f "$HARVEST_CONF"; fi

    # The harvest's own discovery pass may have banked ids, and it banks them
    # before the lookups that can still fail. Keep S3's copy current whether or
    # not the harvest went on to succeed: ids left only on this box are lost
    # with it.
    if [ "$SKIP_S3_SYNC" != true ] && is_id_seeded_hub "$PROVIDER"; then
        upload_discovery_ids "$PROVIDER" \
            || log_warn "Couldn't sync $PROVIDER discovery ids to S3 (continuing)"
    fi
    # Leave as the failed harvest would have, for the EXIT trap to report.
    if [[ $HARVEST_RC -ne 0 ]]; then exit "$HARVEST_RC"; fi

    if [ -n "$TAILSCALE_EXIT_NODE" ]; then
        log_info "Clearing Tailscale exit node and stopping tailscaled after $PROVIDER harvest"
        sudo tailscale set --exit-node= || log_warn "Failed to clear Tailscale exit node"
        sudo systemctl stop tailscaled || log_warn "Failed to stop tailscaled"
    fi
    stop_heartbeat

    HARVEST_TS_DIR=$(find_latest_data "$PROVIDER" harvest)
    log_info "Harvest complete: $(basename "$HARVEST_TS_DIR")"

    HARVEST_RECORD_COUNT=$(read_manifest_count "$HARVEST_TS_DIR/_MANIFEST")
    _tally_note=$(harvest_tally_note "$HARVEST_TS_DIR/_MANIFEST")
    if [[ "$HARVEST_RECORD_COUNT" -eq 0 ]]; then
        slack_notify ":x: *$PROVIDER ingest FAILED* — harvest produced 0 records. Check harvester config and source data."
        write_hub_status "$PROVIDER" failed --error="Harvest produced 0 records"
        TRAP_HANDLED=true
        exit 1
    fi
    sync_step_to_s3 harvest "$HARVEST_TS_DIR"

    slack_notify_resilient ":white_check_mark: *$PROVIDER harvest complete* (${HARVEST_RECORD_COUNT} records${_delivery_note}${_tally_note}) — starting mapping"
else
    print_step "Skipping harvest (using existing data)..."
    HARVEST_TS_DIR=$(find_latest_data "$PROVIDER" harvest) \
        || die "No existing harvest data for $PROVIDER — run without --skip-harvest first"
fi

if [ "$HARVEST_ONLY" = true ]; then
    write_hub_status "$PROVIDER" complete
    slack_notify ":white_check_mark: *$PROVIDER harvest complete* (${HARVEST_RECORD_COUNT} records${_tally_note:-})"
    log_info "Harvest-only mode - stopping here"
    END_TIME=$(date +%s)
    DURATION=$((END_TIME - START_TIME))
    echo ""
    echo "=============================================="
    echo "  Harvest completed in $((DURATION / 60))m $((DURATION % 60))s"
    echo "=============================================="
    TRAP_HANDLED=true
    exit 0
fi

# Step 2: Mapping
if [[ "$RESUME_FROM" =~ ^(enrichment|jsonl)$ ]]; then
    print_step "Skipping mapping (--resume-from $RESUME_FROM)..."
    MAP_TS_DIR=$(find_latest_data "$PROVIDER" mapping) \
        || die "No existing mapping data for $PROVIDER — cannot resume from $RESUME_FROM"
    log_info "Reusing mapping: $(basename "$MAP_TS_DIR")"
else
    check_disk_space $DISK_MIN_GB
    write_hub_status "$PROVIDER" remapping
    print_step "Step 2/5: Mapping $PROVIDER..."

    start_heartbeat "$PROVIDER" "mapping" "$INGEST_LOG" 3600
    SBT_OPTS="-Xmx15g -Dspark.sql.parquet.enableVectorizedReader=false"
    run_entry dpla.ingestion3.entries.ingest.MappingEntry \
        --output="$DPLA_DATA" \
        --conf="$I3_CONF" \
        --name="$PROVIDER" \
        --input="$HARVEST_TS_DIR" \
        --sparkMaster="$SPARK_MASTER"
    stop_heartbeat

    MAP_TS_DIR=$(find_latest_data "$PROVIDER" mapping)
    log_info "Mapping complete: $(basename "$MAP_TS_DIR")"

    MAP_RECORD_COUNT=$(read_manifest_count "$MAP_TS_DIR/_MANIFEST")
    if [[ "$MAP_RECORD_COUNT" -eq 0 ]]; then
        slack_notify ":x: *$PROVIDER ingest FAILED* — mapping produced 0 records. Check mapper and source data."
        write_hub_status "$PROVIDER" failed --error="Mapping produced 0 records"
        TRAP_HANDLED=true
        exit 1
    fi
    sync_step_to_s3 mapping "$MAP_TS_DIR"

    if [ "$MAPPING_ONLY" = true ]; then
        write_hub_status "$PROVIDER" complete
        slack_notify ":white_check_mark: *$PROVIDER mapping complete* (${MAP_RECORD_COUNT} records)"
        log_info "Mapping-only mode - stopping here"
        END_TIME=$(date +%s)
        DURATION=$((END_TIME - START_TIME))
        echo ""
        echo "=============================================="
        echo "  Mapping completed in $((DURATION / 60))m $((DURATION % 60))s"
        echo "  Records: $MAP_RECORD_COUNT"
        echo "=============================================="
        TRAP_HANDLED=true
        exit 0
    fi

    slack_notify_resilient ":white_check_mark: *$PROVIDER mapping complete* (${MAP_RECORD_COUNT} records) — starting enrichment"
fi

# Step 3: Enrichment
if [[ "$RESUME_FROM" == "jsonl" ]]; then
    print_step "Skipping enrichment (--resume-from jsonl)..."
    ENRICH_TS_DIR=$(find_latest_data "$PROVIDER" enrichment) \
        || die "No existing enrichment data for $PROVIDER — cannot resume from jsonl"
    log_info "Reusing enrichment: $(basename "$ENRICH_TS_DIR")"
    ENRICH_RECORD_COUNT=$(read_manifest_count "$ENRICH_TS_DIR/_MANIFEST")
    if [[ "$ENRICH_RECORD_COUNT" -eq 0 ]]; then
        slack_notify ":x: *$PROVIDER ingest FAILED* — existing enrichment data has 0 records. Cannot resume from jsonl safely. Check the enrichment output at \`$(basename "$ENRICH_TS_DIR")\`."
        write_hub_status "$PROVIDER" failed --error="Enrichment has 0 records"
        TRAP_HANDLED=true
        exit 1
    fi
else
    check_disk_space $DISK_MIN_ENRICHMENT_GB
    print_step "Step 3/5: Enriching $PROVIDER..."

    start_heartbeat "$PROVIDER" "enrichment" "$INGEST_LOG" 3600
    SBT_OPTS="-Xmx18g"
    run_entry dpla.ingestion3.entries.ingest.EnrichEntry \
        --output="$DPLA_DATA" \
        --conf="$I3_CONF" \
        --name="$PROVIDER" \
        --input="$MAP_TS_DIR" \
        --sparkMaster="$SPARK_MASTER"
    stop_heartbeat

    ENRICH_TS_DIR=$(find_latest_data "$PROVIDER" enrichment)
    log_info "Enrichment complete: $(basename "$ENRICH_TS_DIR")"

    ENRICH_RECORD_COUNT=$(read_manifest_count "$ENRICH_TS_DIR/_MANIFEST")
    if [[ "$ENRICH_RECORD_COUNT" -eq 0 ]]; then
        slack_notify ":x: *$PROVIDER ingest FAILED* — enrichment produced 0 records."
        write_hub_status "$PROVIDER" failed --error="Enrichment produced 0 records"
        TRAP_HANDLED=true
        exit 1
    fi
    sync_step_to_s3 enrichment "$ENRICH_TS_DIR"

    slack_notify_resilient ":white_check_mark: *$PROVIDER enrichment complete* (${ENRICH_RECORD_COUNT} records) — starting JSONL export"
fi

# Step 4: JSONL export
check_disk_space $DISK_MIN_GB
print_step "Step 4/5: JSONL export for $PROVIDER..."

start_heartbeat "$PROVIDER" "jsonl export" "$INGEST_LOG" 3600
SBT_OPTS="-Xmx12g"
run_entry dpla.ingestion3.entries.ingest.JsonlEntry \
    --output="$DPLA_DATA" \
    --conf="$I3_CONF" \
    --name="$PROVIDER" \
    --input="$ENRICH_TS_DIR" \
    --sparkMaster="local[1]"
stop_heartbeat

JSONL_TS_DIR=$(find_latest_data "$PROVIDER" jsonl)
JSONL_TS=$(basename "$JSONL_TS_DIR")
log_info "JSONL export complete: $JSONL_TS"
# File hubs: note which delivery this snapshot came from (synced with it).
write_delivery_marker "$HARVEST_TS_DIR" "$JSONL_TS_DIR"
# Written before the safety check so a wrapper can pair this run's outputs even when it blocks
if [[ -n "$OUTPUTS_FILE" ]]; then
    printf '%s\n%s\n' "$JSONL_TS_DIR" "$MAP_TS_DIR" > "$OUTPUTS_FILE"
fi
slack_notify_resilient ":white_check_mark: *$PROVIDER JSONL export complete* — starting S3 sync"

# Read record count from JSONL manifest
JSONL_RECORD_COUNT=$(read_manifest_count "$JSONL_TS_DIR/_MANIFEST")

# Absolute zero check — catch complete failures regardless of prior snapshot state.
# This fires even when no previous S3 snapshot exists (new hubs, first run).
if [[ "$JSONL_RECORD_COUNT" -eq 0 ]]; then
    slack_notify ":x: *$PROVIDER ingest FAILED* — JSONL export produced 0 records. Snapshot \`$JSONL_TS\` was NOT synced to S3."
    write_hub_status "$PROVIDER" failed --error="JSONL produced 0 records"
    TRAP_HANDLED=true
    exit 1
fi

# Uniqueness check: catch harvester pagination bugs where the same page is fetched
# repeatedly (e.g. wrong offset key), producing a large file full of duplicate records.
_UNIQ_OUT=$(check_id_uniqueness "$JSONL_TS_DIR")
UNIQ_RESULT=$(echo "$_UNIQ_OUT" | head -1)
UNIQ_DETAIL=$(echo "$_UNIQ_OUT" | tail -1)
if [ "$UNIQ_RESULT" = "FAIL" ]; then
    log_warn "Uniqueness check FAILED — $UNIQ_DETAIL"
    slack_notify ":x: *$PROVIDER ingest FAILED* — JSONL uniqueness check failed\n$UNIQ_DETAIL\nLikely cause: harvester pagination bug (same page fetched repeatedly).\nSnapshot \`$JSONL_TS\` was NOT synced to S3."
    write_hub_status "$PROVIDER" failed --error="Uniqueness check: $UNIQ_DETAIL"
    TRAP_HANDLED=true
    exit 1
elif [ "$UNIQ_RESULT" = "SKIP" ]; then
    log_warn "Uniqueness check SKIPPED — sample too small to be meaningful ($UNIQ_DETAIL)"
else
    log_info "Uniqueness check PASSED — $UNIQ_DETAIL"
fi

# Safety check: flag any ingest where the new record count has dropped >5% vs the
# last S3 snapshot. This catches bad harvests (empty results, partial pulls, etc.)
# before the partner email goes out. Skipped on first-ever ingest (no prev snapshot).
S3_PREFIX=$(resolve_s3_prefix "$PROVIDER")
PREV_COUNT=0
if _S3_LS=$(aws s3 ls "s3://dpla-master-dataset/${S3_PREFIX}/jsonl/" 2>&1); then
    # Filtering by pattern ensures stale non-snapshot objects (e.g. takedown CSVs,
    # editor backups) never get picked as the "previous snapshot" and cause the
    # _MANIFEST fetch to fail.
    PREV_SNAP=$(echo "$_S3_LS" \
        | awk '{print $NF}' | sed 's|/||g' \
        | grep -E '^[0-9]{8}_[0-9]{6}-' \
        | sort | tail -1)
    if [ -n "$PREV_SNAP" ]; then
        if _MANIFEST_CONTENT=$(aws s3 cp \
                "s3://dpla-master-dataset/${S3_PREFIX}/jsonl/${PREV_SNAP}/_MANIFEST" - \
                2>/dev/null); then
            PREV_COUNT=$(echo "$_MANIFEST_CONTENT" | read_manifest_count /dev/stdin)
        else
            log_warn "Could not fetch _MANIFEST for previous snapshot '${PREV_SNAP}' — relative safety check will be skipped"
        fi
    fi
else
    log_warn "Could not list S3 snapshots for ${PROVIDER} (aws s3 ls failed) — relative safety check will be skipped"
    log_warn "$_S3_LS"
fi

SAFETY_OK=true
if [ "$PREV_COUNT" -gt 0 ]; then
    _SAFETY_OUT=$(python3 -c "
new  = $JSONL_RECORD_COUNT
prev = $PREV_COUNT
drop = (prev - new) / prev * 100
print('FAIL' if drop > 5 else 'OK')
print(f'New: {new:,} | Prev: {prev:,} | Change: {-drop:+.1f}%')
")
    SAFETY_RESULT=$(echo "$_SAFETY_OUT" | head -1)
    DELTA_LINE=$(echo "$_SAFETY_OUT" | tail -1)
    if [ "$SAFETY_RESULT" = "FAIL" ]; then
        SAFETY_OK=false
        log_warn "Safety check FAILED — >5% record drop. $DELTA_LINE"
        slack_notify ":warning: *$PROVIDER safety check FAILED* — >5% record drop\n$DELTA_LINE\nNew snapshot: \`$JSONL_TS\`\nPartner email and S3 sync suppressed."
    fi
fi

# Abort before S3 sync if safety check failed — do not replace the previous
# snapshot with a potentially bad dataset.
if [ "$SAFETY_OK" = false ]; then
    slack_notify ":x: *$PROVIDER ingest FAILED* — safety check blocked S3 sync\n$DELTA_LINE\nSnapshot \`$JSONL_TS\` was NOT synced to S3."
    write_hub_status "$PROVIDER" failed
    TRAP_HANDLED=true
    exit 1
fi

# Send partner summary email only if safety check passed
HUB_EMAIL=$(get_hub_email "$PROVIDER")
EMAIL_NOTE=""
if [ -n "$HUB_EMAIL" ] && [ "$SKIP_EMAIL" = false ]; then
    SBT_OPTS="-Xmx4g"
    if run_entry dpla.ingestion3.utils.Emailer \
           "$MAP_TS_DIR" "$PROVIDER" "$I3_CONF"; then
        HUB_EMAIL_DISPLAY=$(format_recipients "$HUB_EMAIL")
        EMAIL_NOTE="\nPartner email sent to $HUB_EMAIL_DISPLAY"
        log_info "Partner email sent to $HUB_EMAIL_DISPLAY"
    else
        log_warn "Partner email failed (non-fatal)"
    fi
fi

# Step 5: S3 sync (unless skipped)
if [ "$SKIP_S3_SYNC" = false ]; then
    write_hub_status "$PROVIDER" syncing
    print_step "Step 5/5: Syncing $PROVIDER to S3..."
    "$SCRIPT_DIR/s3-sync.sh" "$PROVIDER" jsonl
    log_info "S3 sync complete"

    # Compute summary stats (S3_PREFIX, PREV_COUNT, and record count already resolved above)
    NEW_COUNT="$JSONL_RECORD_COUNT"
    TOTAL_SIZE=$(aws s3 ls --summarize --recursive \
        "s3://dpla-master-dataset/${S3_PREFIX}/jsonl/${JSONL_TS}/" 2>/dev/null \
        | grep "Total Size" | awk '{print $NF}' || echo "0")
    SUMMARY=$(python3 -c "
new  = int('${NEW_COUNT}'  or 0)
prev = int('${PREV_COUNT}' or 0)
size_mb = int('${TOTAL_SIZE}' or 0) / 1_048_576
delta = new - prev
sign = '+' if delta >= 0 else ''
print(f'Records: {new:,} ({sign}{delta:,} vs prev) | Size: {size_mb:.1f} MB')
")

    slack_notify_resilient "*$PROVIDER ingest complete* :white_check_mark:\nNew snapshot: \`$JSONL_TS\`\n$SUMMARY\nS3: \`s3://dpla-master-dataset/${S3_PREFIX}/jsonl/${JSONL_TS}/\`${EMAIL_NOTE}"
else
    print_step "Skipping S3 sync (--skip-s3-sync)"
    slack_notify_resilient "*$PROVIDER ingest complete* :white_check_mark: _(S3 sync skipped)_\nJSONL: \`$JSONL_TS\`${EMAIL_NOTE}"
fi

write_hub_status "$PROVIDER" complete
END_TIME=$(date +%s)
DURATION=$((END_TIME - START_TIME))

echo ""
echo "=============================================="
echo "  Pipeline completed successfully!"
echo "  Duration: $((DURATION / 60))m $((DURATION % 60))s"
echo "=============================================="
echo ""
echo "Output files:"
echo "  Harvest:    $HARVEST_TS_DIR"
echo "  Mapping:    $MAP_TS_DIR"
echo "  Enrichment: $ENRICH_TS_DIR"
echo "  JSON-L:     $JSONL_TS_DIR"
if [ "$SKIP_S3_SYNC" = false ]; then
    echo "  S3:         synced to dpla-master-dataset/$S3_PREFIX"
fi
echo ""