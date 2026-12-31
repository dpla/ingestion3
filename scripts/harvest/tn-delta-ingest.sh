#!/usr/bin/env bash
# tn-delta-ingest.sh - Tennessee delta ingest.
#
# Re-harvests only the OAI sets Tennessee lists as changed or new, carries
# every other set over from the last harvest, then runs the rest of the
# pipeline on the merged harvest (ingest.sh tn --skip-harvest).
#
# The sets to re-harvest are DELTA_SETS below: update them for each delta
# ingest. TN_DELTA_SETS (comma-separated) overrides them for one run.
#
#   1. Check the sets against the endpoint's ListSets. Warn about any not in
#      tn.harvest.setlist (the next full harvest won't include them).
#   2. Pick the base: the newest complete tn harvest on the box or in S3
#      (downloaded if it is only in S3), or --base.
#   3. Harvest just those sets into $DPLA_DATA/tn/delta/<run id>/.
#   4. Merge (dpla.ingestion3.utils.OaiSetDeltaMergeUtil) into a new
#      $DPLA_DATA/tn/harvest/<timestamp>-tn-OriginalRecord.avro: base records
#      that are only in re-harvested sets are replaced by the delta.
#   5. Sync the merged harvest to S3 (ingest.sh --skip-harvest doesn't).
#   6. ingest.sh tn --skip-harvest: mapping, enrichment, JSON-L, the >5%
#      safety check, S3 sync and the hub email.
#
# Usage: see --help. Docs: scripts/SCRIPTS.md, docs/ingestion/README_INGESTS.md.

set -eo pipefail

HUB="tn"

# Sets to re-harvest: changed and new sets, from Tennessee's request.
# December 2026: DigitalLibraryofTennessee/DLTN_XSLT#332. The issue says
# utc_p16877coll2; the endpoint only lists p16877coll2.
DELTA_SETS="
utc_p16877coll48
p16877coll2
utc_p16877coll12
utc_p16877coll23
utc_p16877coll37
utc_p16877coll40
utc_p16877coll52
utc_p16877coll63
utc_p16877coll64
utc_p16877coll65
utc_p16877coll67
"

usage() {
    cat <<'EOF'
Usage: tn-delta-ingest.sh [options]

Re-harvest only the Tennessee OAI sets in DELTA_SETS (top of this script),
merge them into the last harvest, and run the rest of the ingest on the result.
TN_DELTA_SETS=<set,set,...> overrides DELTA_SETS for one run.

Options:
  --base=<dir>            Harvest to merge into. Default: newest complete tn
                          harvest on the box or in S3.
  --run-id=<id>           Name of the delta work dir under $DPLA_DATA/tn/delta/
                          (default: now, YYYYMMDD_HHMMSS).
  --allow-emptied-sets    Let the merge drop a set that had records in the base
                          but none in the delta. Without it the merge fails.
  --skip-ingest           Stop after the merge (and its S3 sync).
  --skip-s3-sync          Don't sync anything to S3 (passed on to ingest.sh).
  --skip-email            Don't send the hub email (passed on to ingest.sh).
  --dry-run               Check the sets and pick the base, then stop.
  --help                  Show this help.

Examples:
  ./scripts/harvest/tn-delta-ingest.sh --dry-run
  ./scripts/harvest/tn-delta-ingest.sh
EOF
}

BASE=""
RUN_ID=""
ALLOW_EMPTIED=false
SKIP_INGEST=false
SKIP_S3_SYNC=false
SKIP_EMAIL=false
DRY_RUN=false

for arg in "$@"; do
    case "$arg" in
        --base=*) BASE="${arg#--base=}" ;;
        --run-id=*) RUN_ID="${arg#--run-id=}" ;;
        --allow-emptied-sets) ALLOW_EMPTIED=true ;;
        --skip-ingest) SKIP_INGEST=true ;;
        --skip-s3-sync) SKIP_S3_SYNC=true ;;
        --skip-email) SKIP_EMAIL=true ;;
        --dry-run) DRY_RUN=true ;;
        --help|-h) usage; exit 0 ;;
        *) echo "Unknown option: $arg" >&2; usage >&2; exit 1 ;;
    esac
done

# A harvest can outlive SSM Run Command's process-group cleanup; run as a
# session leader, as ingest.sh does. setsid isn't on macOS; skip it there.
if [[ "$DRY_RUN" = false ]] && command -v setsid >/dev/null 2>&1 \
    && [ "$(ps -o sid= -p $$ | awk '{print $1}')" != "$$" ]; then
    exec setsid bash "$0" "$@"
fi

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "$SCRIPT_DIR/../common.sh"

# normalize_sets <list, comma- or newline-separated> — trimmed, blanks dropped, duplicates removed,
# first-seen order kept; one per line.
normalize_sets() {
    printf '%s\n' "$1" | tr ',' '\n' | sed 's/^[[:space:]]*//; s/[[:space:]]*$//' \
        | awk 'NF && !seen[$0]++'
}

# conf_value <key> — a flat `key = "value"` from $I3_CONF.
conf_value() {
    grep "^$1[[:space:]]*=" "$I3_CONF" 2>/dev/null | tail -1 \
        | sed 's/^[^=]*=[[:space:]]*"//; s/"[[:space:]]*$//'
}

# endpoint_sets <endpoint> — every setSpec the OAI endpoint lists, one per
# line, following resumption tokens. Fails on an HTTP or OAI error.
endpoint_sets() {
    local endpoint="$1" page token="" n=0
    while :; do
        n=$((n + 1))
        [[ $n -le 500 ]] || { log_error "ListSets: more than 500 pages; giving up"; return 1; }
        if [[ -z "$token" ]]; then
            page=$(curl -fsS --retry 3 --max-time 120 -G "$endpoint" \
                --data-urlencode "verb=ListSets") || return 1
        else
            page=$(curl -fsS --retry 3 --max-time 120 -G "$endpoint" \
                --data-urlencode "verb=ListSets" --data-urlencode "resumptionToken=$token") || return 1
        fi
        if printf '%s' "$page" | grep -q '<error'; then
            log_error "ListSets returned an OAI error: $(printf '%s' "$page" | grep -o '<error[^<]*</error>' | head -1)"
            return 1
        fi
        printf '%s' "$page" | tr -d '\r\n' | grep -o '<setSpec>[^<]*</setSpec>' \
            | sed 's/<setSpec>//; s/<\/setSpec>//; s/^[[:space:]]*//; s/[[:space:]]*$//' || true
        token=$(printf '%s' "$page" | tr -d '\r\n' | grep -o '<resumptionToken[^>]*>[^<]*</resumptionToken>' \
            | sed 's/<resumptionToken[^>]*>//; s/<\/resumptionToken>//' | head -1) || true
        [[ -n "$token" ]] || return 0
    done
}

# newest_complete_local — newest tn harvest on the box with _SUCCESS (name only).
newest_complete_local() {
    local d run_re="^[0-9]{8}_[0-9]{6}-${HUB}-OriginalRecord\\.avro\$"
    for d in "$DPLA_DATA/$HUB/harvest"/*/; do
        [[ -f "${d}_SUCCESS" ]] && basename "$d"
    done 2>/dev/null | grep -E -- "$run_re" | sort | tail -1 || true
}

# =============================================================================
# 1. Sets
# =============================================================================
[[ -f "$I3_CONF" ]] || die "Can't read i3.conf at '$I3_CONF' (set I3_CONF in .env)"
harvest_type=$(get_harvest_type "$HUB")
[[ "$harvest_type" == "localoai" ]] \
    || die "$HUB.harvest.type is '$harvest_type'; this script only handles localoai"
ENDPOINT=$(conf_value "$HUB.harvest.endpoint")
[[ -n "$ENDPOINT" ]] || die "No $HUB.harvest.endpoint in $I3_CONF"

SETS=$(normalize_sets "${TN_DELTA_SETS:-$DELTA_SETS}")
[[ -n "$SETS" ]] || die "No sets to re-harvest: set DELTA_SETS in this script, or TN_DELTA_SETS"
SETS_CSV=$(printf '%s\n' "$SETS" | paste -sd, -)
SET_COUNT=$(printf '%s\n' "$SETS" | wc -l | tr -d ' ')

print_step "Checking $SET_COUNT set(s) against $ENDPOINT"
LISTED=$(endpoint_sets "$ENDPOINT") || die "Couldn't list the sets at $ENDPOINT"
[[ -n "$LISTED" ]] || die "$ENDPOINT listed no sets"
UNKNOWN=$(printf '%s\n' "$SETS" | grep -vxF -f <(printf '%s\n' "$LISTED") || true)
[[ -z "$UNKNOWN" ]] \
    || die "Not listed by the endpoint (check the names with Tennessee): $(printf '%s\n' "$UNKNOWN" | paste -sd, - | sed 's/,/, /g')"
log_info "All $SET_COUNT set(s) are listed by the endpoint"

CONF_SETLIST=$(conf_value "$HUB.harvest.setlist" | tr ',' '\n' | sed 's/^[[:space:]]*//; s/[[:space:]]*$//')
NOT_IN_CONF=$(printf '%s\n' "$SETS" | grep -vxF -f <(printf '%s\n' "$CONF_SETLIST") || true)
if [[ -n "$NOT_IN_CONF" ]]; then
    log_warn "Not in $HUB.harvest.setlist, so the next full harvest will drop them unless they're added to i3.conf: $(printf '%s\n' "$NOT_IN_CONF" | paste -sd, - | sed 's/,/, /g')"
fi

# =============================================================================
# 2. Base harvest
# =============================================================================
BASE_FROM_S3=""
if [[ -n "$BASE" ]]; then
    BASE="${BASE%/}"
    [[ -f "$BASE/_SUCCESS" ]] || die "--base has no _SUCCESS (incomplete or not a harvest): $BASE"
else
    local_newest=$(newest_complete_local)
    s3_newest=""
    if s3_runs=$(list_s3_complete_runs "$HUB" harvest); then
        s3_newest=$(printf '%s\n' "$s3_runs" \
            | grep -E -- "^[0-9]{8}_[0-9]{6}-${HUB}-OriginalRecord\\.avro\$" | sort | tail -1) || true
    else
        log_warn "Couldn't list $HUB harvests in S3; choosing from the box only"
    fi
    if [[ -n "$s3_newest" && "$s3_newest" > "$local_newest" ]]; then
        BASE_FROM_S3="$s3_newest"
        BASE="$DPLA_DATA/$HUB/harvest/$s3_newest"
    elif [[ -n "$local_newest" ]]; then
        BASE="$DPLA_DATA/$HUB/harvest/$local_newest"
    else
        die "No complete $HUB harvest on the box or in S3 to merge into; pass --base"
    fi
fi
if [[ -n "$BASE_FROM_S3" ]]; then
    log_info "Base: $BASE_FROM_S3 (newest complete harvest; in S3, not on this box yet)"
else
    log_info "Base: $BASE"
fi

RUN_ID="${RUN_ID:-$(date +%Y%m%d_%H%M%S)}"
DELTA_ROOT="$DPLA_DATA/$HUB/delta/$RUN_ID"
# Before anything is downloaded, posted or written.
[[ ! -e "$DELTA_ROOT" ]] || die "$DELTA_ROOT already exists; pass a new --run-id"

if [[ "$DRY_RUN" = true ]]; then
    echo ""
    echo "Dry run. Would:"
    [[ -n "$BASE_FROM_S3" ]] && echo "  - download $(s3_stage_uri "$HUB" harvest)/$BASE_FROM_S3"
    echo "  - harvest $SET_COUNT set(s) into $DELTA_ROOT: $SETS_CSV"
    echo "  - merge into $BASE"
    echo "    writing $DPLA_DATA/$HUB/harvest/<now>-$HUB-OriginalRecord.avro"
    [[ "$SKIP_S3_SYNC" = false ]] && echo "  - sync the merged harvest to $(s3_stage_uri "$HUB" harvest)/"
    [[ "$SKIP_INGEST" = false ]] && echo "  - run ingest.sh $HUB --skip-harvest"
    exit 0
fi

# =============================================================================
# Real run from here
# =============================================================================
setup_java "8g" || die "Failed to setup Java environment"

DELTA_CONF=""
cleanup() {
    local err=$?
    stop_heartbeat 2>/dev/null || true
    [[ -n "$DELTA_CONF" ]] && rm -f "$DELTA_CONF"
    if [[ $err -ne 0 ]]; then
        slack_notify ":x: *$HUB delta ingest FAILED* (exit $err) — check the log" || true
        write_hub_status "$HUB" failed --error="Delta ingest exit $err" || true
    fi
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

slack_notify ":arrows_counterclockwise: *$HUB delta ingest starting* — re-harvesting $SET_COUNT set(s): \`$SETS_CSV\`" || true

if [[ -n "$BASE_FROM_S3" ]]; then
    print_step "Downloading base $BASE_FROM_S3 from S3"
    src="$(s3_stage_uri "$HUB" harvest)/$BASE_FROM_S3"
    mkdir -p "$BASE"
    # _SUCCESS last, so a download that is cut short never looks complete.
    aws s3 sync "$src/" "$BASE/" --exclude "_SUCCESS" --only-show-errors \
        && aws s3 cp "$src/_SUCCESS" "$BASE/_SUCCESS" --only-show-errors \
        || die "Couldn't download $src"
    record_data_history "$HUB" RESTORED "$src/ -> $BASE"
fi

# =============================================================================
# 3. Delta harvest
# =============================================================================
check_disk_space 20
write_hub_status "$HUB" harvesting
print_step "Harvesting $SET_COUNT set(s) into $DELTA_ROOT"
mkdir -p "$DELTA_ROOT"

# The harvester reads the setlist from the conf: give it a copy whose setlist
# is just these sets. A later key wins in HOCON. HarvestEntry wants a .conf name.
tmp=$(mktemp "${TMPDIR:-/tmp}/i3-${HUB}-delta.XXXXXX")
DELTA_CONF="$tmp.conf"
mv "$tmp" "$DELTA_CONF"
{ cat "$I3_CONF"; printf '\n%s.harvest.setlist = "%s"\n' "$HUB" "$SETS_CSV"; } > "$DELTA_CONF"

HARVEST_LOG="$I3_HOME/logs/harvest-${HUB}-delta-${RUN_ID}.log"
mkdir -p "$I3_HOME/logs"
start_heartbeat "$HUB" "delta harvest" "$HARVEST_LOG"
run_entry dpla.ingestion3.entries.ingest.HarvestEntry \
    --output="$DELTA_ROOT" \
    --conf="$DELTA_CONF" \
    --name="$HUB" \
    --sparkMaster="$SPARK_MASTER" 2>&1 | tee "$HARVEST_LOG"
stop_heartbeat

DELTA=""
for d in "$DELTA_ROOT/$HUB/harvest"/*/; do
    [[ -f "${d}_SUCCESS" ]] && DELTA="${d%/}"
done
[[ -n "$DELTA" ]] || die "The delta harvest left no complete output under $DELTA_ROOT/$HUB/harvest"
DELTA_COUNT=$(read_manifest_count "$DELTA/_MANIFEST")
log_info "Delta harvest: $DELTA ($DELTA_COUNT records)"
slack_notify ":white_check_mark: *$HUB delta harvest complete* — $DELTA_COUNT records from $SET_COUNT set(s); merging" || true

# =============================================================================
# 4. Merge
# =============================================================================
MERGED="$DPLA_DATA/$HUB/harvest/$(date +%Y%m%d_%H%M%S)-$HUB-OriginalRecord.avro"
print_step "Merging into $MERGED"
merge_args=("$BASE" "$DELTA" "$SETS_CSV" "$MERGED" "$HUB" "$SPARK_MASTER")
[[ "$ALLOW_EMPTIED" = true ]] && merge_args+=("--allow-emptied-sets")
run_entry dpla.ingestion3.utils.OaiSetDeltaMergeUtil "${merge_args[@]}"
[[ -f "$MERGED/_SUCCESS" && -f "$MERGED/_MANIFEST" ]] || die "Merge left no complete output at $MERGED"
BASE_COUNT=$(read_manifest_count "$BASE/_MANIFEST")
MERGED_COUNT=$(read_manifest_count "$MERGED/_MANIFEST")
log_info "Merged harvest: $MERGED ($MERGED_COUNT records; base had $BASE_COUNT)"
slack_notify ":white_check_mark: *$HUB delta merge complete* — $MERGED_COUNT records (base $BASE_COUNT, delta $DELTA_COUNT). Summary: \`$MERGED/_SUMMARY\`" || true

# =============================================================================
# 5. Sync the merged harvest
# =============================================================================
if [[ "$SKIP_S3_SYNC" = false ]]; then
    print_step "Syncing the merged harvest to S3"
    sync_run_to_s3 "$HUB" harvest "$MERGED" || die "Couldn't sync $MERGED to S3"
fi

if [[ "$SKIP_INGEST" = true ]]; then
    # Not complete: mapping, enrichment and JSON-L haven't run yet.
    write_hub_status "$HUB" pending || true
    log_success "Stopped after the merge (--skip-ingest). To finish: ./scripts/ingest.sh $HUB --skip-harvest"
    exit 0
fi

# =============================================================================
# 6. Rest of the pipeline
# =============================================================================
print_step "Running ingest.sh $HUB --skip-harvest"
ingest_args=("$HUB" --skip-harvest)
[[ "$SKIP_S3_SYNC" = true ]] && ingest_args+=(--skip-s3-sync)
[[ "$SKIP_EMAIL" = true ]] && ingest_args+=(--skip-email)
# ingest.sh reports its own failures; don't post a second one from here.
trap - EXIT
[[ -n "$DELTA_CONF" ]] && rm -f "$DELTA_CONF"
export RUN_STARTED_AT  # one run: ingest.sh's statuses keep this script's start
exec bash "$SCRIPT_DIR/../ingest.sh" "${ingest_args[@]}"
