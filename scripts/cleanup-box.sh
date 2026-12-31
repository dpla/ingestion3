#!/usr/bin/env bash
# cleanup-box.sh - Find and delete old data on the ingest box, across all hubs
#
# Runs on the box. Normally called from your machine by
# ingest_pipeline_python/helper_scripts/cleanup_box.py, which shows what would
# be deleted and asks first.
#
# Usage:
#   ./scripts/cleanup-box.sh auto [--dry-run] [--keep N] [--only PATHS]
#       Run prune-hub-data.sh for every hub in i3.conf that has data here. NARA
#       always keeps 1 run per step and is never uploaded from here.
#       --only: delete nothing but these runs (full paths, one per line).
#   ./scripts/cleanup-box.sh list [--hub HUB] [--others] [--top N]
#       Biggest things that can be deleted, with each run's state in S3.
#       --hub: only that hub. --others: only things that aren't pipeline runs.
#   ./scripts/cleanup-box.sh delete PATH...
#       Delete exactly these. Each must be something `list` can show.
#
# auto and delete do nothing while the pipeline is running. S3 is never deleted
# from. Output is tab-separated, for cleanup_box.py:
#   auto:   WOULD DELETE|WOULD SYNC + DELETE|DELETED|SYNCED + DELETED  KB  PATH  WHY
#           NOTE  text
#   list:   KB  run|other  HUB  FLAGS  MODIFIED  PATH
#   delete: DELETED|REFUSED|FAILED  PATH

set -uo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "$SCRIPT_DIR/common.sh"

export DPLA_DATA="${DPLA_DATA%/}"
BOX_TMP="${CLEANUP_TMP:-/tmp}"   # CLEANUP_TMP is only for the tests
TAB=$'\t'

usage() { sed -n '8,20s/^# \{0,1\}//p' "${BASH_SOURCE[0]}"; exit 1; }

is_hub() { grep -q "^[[:space:]]*$1\.provider[[:space:]]*=" "$I3_CONF"; }

kb() { du -skx "$1" 2>/dev/null | cut -f1; }

stop_if_busy() {
    local busy rc=0
    busy=$(pgrep -u "$(id -u)" -f '^([^ ]*/)?bash ([^ ]*/)?(ingest|harvest|remap|mapping|enrich|jsonl|discover|batch-ingest|auto-ingest|s3-sync|prune-hub-data|nara-ingest|tn-delta-ingest|community-webs-ingest|community-webs-export|fix-si|harvest-va)\.sh( |$)|monthly-batch-[A-Za-z0-9]+\.sh|java .*dpla\.ingestion3\.(entries|utils)\.') || rc=$?
    [[ $rc -le 1 ]] || die "Couldn't check whether the pipeline is running (pgrep exit $rc); not deleting anything."
    [[ -z "$busy" ]] || die "The pipeline is running on the box (pid ${busy//$'\n'/, }); not deleting anything."
}

# --- auto --------------------------------------------------------------------

auto() {
    local dry=() keep=2 dir hub args out rc line path why failed=0
    while [[ $# -gt 0 ]]; do
        case "$1" in
            --dry-run) dry=(--dry-run); shift ;;
            --keep)
                keep="${2:-}"
                [[ "$keep" =~ ^[1-9][0-9]*$ ]] || die "--keep needs a whole number of 1 or more"
                shift 2 ;;
            --only) export PRUNE_ONLY="${2:-}"; [[ $# -ge 2 ]] || usage; shift 2 ;;
            *) usage ;;
        esac
    done
    [[ ${#dry[@]} -gt 0 ]] || stop_if_busy

    for dir in "$DPLA_DATA"/*/; do
        hub=$(basename "$dir")
        [[ "$hub" =~ ^[a-z0-9_-]+$ && ! -L "${dir%/}" ]] && is_hub "$hub" || continue
        args=("$hub" --keep "$keep")
        [[ "$hub" != nara ]] || args=(nara --keep 1 --no-upload)
        rc=0
        out=$(bash "$SCRIPT_DIR/prune-hub-data.sh" "${args[@]}" ${dry[@]+"${dry[@]}"} 2>&1) || rc=$?
        while IFS= read -r line; do
            case "$line" in
                "WOULD DELETE: "*|"WOULD SYNC + DELETE: "*|"DELETED: "*|"SYNCED + DELETED: "*)
                    path="${line#*: }"; why=""
                    if [[ "$path" == *" ("* ]]; then why="${path##* (}"; why="${why%)}"; path="${path% (*}"; fi
                    printf '%s\t%s\t%s\t%s\n' "${line%%: *}" "$(kb "$path")" "$path" "$why" ;;
                "KEEP (newest"*) ;;
                KEEP*|SKIP*) printf 'NOTE\t%s\n' "$line" ;;
            esac
        done <<< "$out"
        if [[ $rc -ne 0 ]]; then
            failed=1
            printf 'NOTE\t%s: some runs were kept because of an S3 problem or an error: %s\n' \
                "$hub" "$(printf '%s\n' "$out" | grep -v '^/dev\|^KEEP (newest' | tail -1)"
        fi
    done
    return "$failed"
}

# --- list / delete -----------------------------------------------------------

children() {
    local c
    for c in "$1"/*; do
        if [[ -e "$c" && ! -L "$c" ]]; then printf '%s\n' "$c"; fi
    done
}

# Never offered: the folders the pipeline itself runs from
protected() {
    local p
    for p in "$DPLA_DATA" "$I3_HOME" "$(dirname "$I3_CONF")" "$HOME/data" "$HOME/dpla" \
             "$HOME/ingestion3" "$HOME/ingestion3-conf"; do
        [[ "$p" == "$1" || "$p" == "$1"/* ]] && return 0
    done
    return 1
}

# Everything that may be deleted by hand, one path per line. $1 = a hub, or ''.
candidates() {
    local dir hub sub f
    while IFS= read -r dir; do
        hub=$(basename "$dir")
        [[ -z "${1:-}" || "$hub" == "$1" ]] || continue
        # A folder with discovery/ ids is never offered whole, even if it's not in i3.conf
        if [[ ! -d "$dir" ]] || { ! is_hub "$hub" && [[ ! -e "$dir/discovery" ]]; }; then printf '%s\n' "$dir"; continue; fi
        while IFS= read -r sub; do
            case "$(basename "$sub")" in
                discovery) ;;   # ids Primo harvests are seeded from
                harvest|mapping|enrichment|jsonl|originalRecords|delta) children "$sub" ;;
                nara)
                    while IFS= read -r f; do
                        [[ -z "$f" ]] || children "$f"
                    done <<< "$(children "$sub")" ;;
                *) printf '%s\n' "$sub" ;;
            esac
        done <<< "$(children "$dir")"
    done <<< "$(children "$DPLA_DATA")"
    [[ -z "${1:-}" ]] || return 0
    while IFS= read -r f; do
        [[ -z "$f" ]] || protected "$f" || printf '%s\n' "$f"
    done <<< "$(children "$HOME"; children "$BOX_TMP")" | while IFS= read -r f; do
        if [[ -O "$f" && ( -f "$f" || -d "$f" ) ]]; then printf '%s\n' "$f"; fi
    done
}

# Sets RUN_HUB, RUN_STAGE and returns 0 if $1 is a pipeline run folder
parse_run() {
    local rel="${1#"$DPLA_DATA"/}"
    rel="${rel/#nara\/nara\//nara/}"
    [[ "$rel" =~ ^([a-z0-9_-]+)/(harvest|mapping|enrichment|jsonl)/[0-9]{6,8}_[0-9]{6}-[^/]+$ && -d "$1" ]] || return 1
    RUN_HUB="${BASH_REMATCH[1]}"
    RUN_STAGE="${BASH_REMATCH[2]}"
    is_hub "$RUN_HUB"
}

# Comma-separated: incomplete, newest-here, and one of in-s3, partly-in-s3,
# not-in-s3, s3-unknown; published = the JSONL the indexer will read
run_flags() {
    local dir="$1" run flags="" cache="$CACHE/$RUN_HUB-$RUN_STAGE" missing
    run=$(basename "$dir")
    run_is_complete "$RUN_HUB" "$dir" || flags="incomplete,"
    [[ "$(ls -1 "$(dirname "$dir")" | grep -E '^[0-9]{6,8}_[0-9]{6}-' | grep -v __tmp_ | sort_runs | tail -1)" != "$run" ]] || flags+="newest-here,"
    if [[ ! -e "$cache" && ! -e "$cache.failed" ]]; then
        list_s3_stage_keys "$RUN_HUB" "$RUN_STAGE" > "$cache" 2>/dev/null || mv "$cache" "$cache.failed"
    fi
    if [[ -e "$cache.failed" ]]; then
        flags+="s3-unknown"
    elif ! grep -qF "$run/" "$cache"; then
        flags+="not-in-s3"
    elif ! missing=$(run_files_missing_in_s3 "$dir" "$(cat "$cache")"); then
        flags+="s3-unknown"
    elif [[ -n "$missing" ]]; then
        flags+="partly-in-s3"
    else
        flags+="in-s3"
    fi
    if [[ "$RUN_STAGE" == jsonl && -s "$cache" ]] \
        && [[ "$(cut -d/ -f1 "$cache" | LC_ALL=C sort -u | tail -1)" == "$run" ]]; then
        flags+=",published"
    fi
    printf '%s' "$flags"
}

list() {
    local hub="" others=false top=40 path size kind flags owner
    while [[ $# -gt 0 ]]; do
        case "$1" in
            --hub) hub="${2:-}"; [[ "$hub" =~ ^[a-z0-9_-]+$ ]] || die "Invalid hub name: $hub"; shift 2 ;;
            --others) others=true; shift ;;
            --top) top="${2:-}"; [[ "$top" =~ ^[1-9][0-9]*$ ]] || die "--top needs a whole number"; shift 2 ;;
            *) usage ;;
        esac
    done
    CACHE=$(mktemp -d "${TMPDIR:-/tmp}/cleanup-box.XXXXXX") || die "Couldn't create a temp folder"
    trap 'rm -rf "$CACHE"' EXIT
    candidates "$hub" | while IFS= read -r path; do
        [[ -n "$path" && "$path" != "$CACHE" ]] || continue
        if [[ "$others" == true ]] && parse_run "$path"; then continue; fi
        size=$(kb "$path")
        printf '%s\t%s\n' "${size:-0}" "$path"
    done | sort -rn > "$CACHE/sizes" || die "Couldn't build the list (is the disk completely full?)"
    head -n "$top" "$CACHE/sizes" | while IFS="$TAB" read -r size path; do
        if parse_run "$path"; then
            kind=run; owner="$RUN_HUB"; flags=$(run_flags "$path")
        else
            kind=other; owner="-"; flags="-"
        fi
        printf '%s\t%s\t%s\t%s\t%s\t%s\n' "$size" "$kind" "$owner" "$flags" \
            "$(ls -ld "$path" | awk '{print $6, $7, $8}')" "$path"
    done
}

delete() {
    [[ $# -gt 0 ]] || usage
    stop_if_busy
    local path allowed failed=0
    allowed=$(candidates "")
    for path in "$@"; do
        if ! printf '%s\n' "$allowed" | grep -qxF -- "$path"; then
            printf 'REFUSED\t%s\n' "$path"; failed=1; continue
        fi
        parse_run "$path" || RUN_HUB=box
        if rm -rf -- "$path"; then
            printf 'DELETED\t%s\n' "$path"
            record_data_history "$RUN_HUB" DELETED "$path (chosen by hand)"
        else
            printf 'FAILED\t%s\n' "$path"; failed=1
        fi
    done
    return "$failed"
}

[[ $# -gt 0 ]] || usage
[[ -f "$I3_CONF" ]] || die "i3.conf not found at $I3_CONF"
[[ -d "$DPLA_DATA" ]] || die "Data folder not found: $DPLA_DATA"
MODE="$1"; shift
case "$MODE" in
    auto|list|delete) "$MODE" "$@" ;;
    *) usage ;;
esac
