#!/usr/bin/env bash
# prune-hub-data.sh - Free disk on the ingest box by deleting a hub's old runs
#
# Usage: ./scripts/prune-hub-data.sh <hub> [--dry-run] [--keep N]
#
# For each of $DPLA_DATA/<hub>/{harvest,mapping,enrichment,jsonl}:
#   - keeps the newest N complete runs (dirs with _SUCCESS; default 2)
#   - deletes incomplete runs (no _SUCCESS) outright
#   - deletes older complete runs once they're in S3: _SUCCESS in
#     s3://dpla-master-dataset/<prefix>/<stage>/<run>/ and every local file of
#     the run there too (a _SUCCESS alone can be left by an interrupted sync)
#   - harvest/mapping/enrichment runs that aren't in S3 are synced first, then
#     deleted; if the sync fails the run is kept. --no-upload keeps them instead
#     (ingest.sh passes it with --skip-s3-sync)
#   - jsonl runs that aren't in S3 are kept and never uploaded here: the
#     indexer reads the newest JSONL snapshot in S3, and a snapshot that isn't
#     there was held back on purpose (safety check, --skip-s3-sync)
#
# --dry-run prints what would happen (WOULD DELETE / WOULD SYNC + DELETE) and
# changes nothing.
#
# NARA: mapping, enrichment and jsonl are under $DPLA_DATA/nara/nara/, and a merge
# that failed (a __tmp_* folder beside it, no _LOGS/_SUMMARY.txt) counts as
# incomplete. launch_nara.py has its own prune, which also protects --base.
#
# If PRUNE_ONLY is set (full run paths, one per line), only those can be deleted;
# every check above still applies to them.
#
# Called by ingest.sh --prune, which 3_launch_ingest.py adds after showing you
# the dry run and asking, and by cleanup-box.sh for every hub.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "$SCRIPT_DIR/common.sh"

STAGES="harvest mapping enrichment jsonl"
RUN_RE='^[0-9]{8}_[0-9]{6}-'
NARA_RUN_RE='^[0-9]{6,8}_[0-9]{6}-'   # some NARA merges are named YYYYMM_000000

usage() {
    echo "Usage: $0 <hub> [--dry-run] [--no-upload] [--keep N]"
    echo ""
    echo "Deletes a hub's old runs from \$DPLA_DATA/<hub>/{harvest,mapping,enrichment,jsonl}."
    echo "Keeps the newest N complete runs per step (default 2). Older runs are deleted once"
    echo "they're in S3; harvest/mapping/enrichment runs not in S3 are synced first."
    echo ""
    echo "  --dry-run    Show what would be deleted; change nothing"
    echo "  --no-upload  Never upload: keep runs that aren't in S3 (ingest.sh --skip-s3-sync)"
    echo "  --keep N     Complete runs to keep per step (default 2, minimum 1)"
    exit 1
}

[[ $# -ge 1 && "$1" != "--help" && "$1" != "-h" ]] || usage
HUB="$1"
shift
DRY_RUN=false
NO_UPLOAD=false
KEEP=2
while [[ $# -gt 0 ]]; do
    case "$1" in
        --dry-run) DRY_RUN=true; shift ;;
        --no-upload) NO_UPLOAD=true; shift ;;
        --keep)
            KEEP="${2:-}"
            [[ "$KEEP" =~ ^[1-9][0-9]*$ ]] || die "--keep needs a whole number of 1 or more"
            shift 2
            ;;
        *) log_error "Unknown option: $1"; usage ;;
    esac
done

[[ "$HUB" =~ ^[a-z0-9_-]+$ ]] || die "Invalid hub name: $HUB"
[[ "$HUB" != "nara" ]] || RUN_RE="$NARA_RUN_RE"

HUB_DIR="$DPLA_DATA/$HUB"
if [[ ! -d "$HUB_DIR" ]]; then
    echo "Nothing to prune: $HUB_DIR doesn't exist"
    exit 0
fi

# Don't touch a hub that has a pipeline step running (Spark entry points all
# take --name=<hub>, except the NARA merge). $PPID is ingest.sh when it calls us
# with --prune.
merge=""
[[ "$HUB" != nara ]] || merge="|java .*dpla\.ingestion3\.utils\.NaraMergeUtil"
busy=$(pgrep -u "$(id -u)" -f -- "--name=${HUB}( |\$)|^([^ ]*/)?bash ([^ ]*/)?(ingest|harvest|remap|mapping|enrich|jsonl)\.sh ${HUB}( |\$)|^([^ ]*/)?bash ([^ ]*/)?${HUB}-ingest\.sh( |\$)${merge}" \
    | grep -v -x -e "$PPID" -e "$$" || true)
if [[ -n "$busy" ]]; then
    echo "SKIP: a $HUB pipeline step is running (pid ${busy//$'\n'/, })"
    exit 0
fi

delete_dir() {  # $1 = dir, $2 = why
    if [[ "$DRY_RUN" == true ]]; then
        echo "WOULD DELETE: $1 ($2)"
    else
        rm -rf "$1" && echo "DELETED: $1 ($2)" && record_data_history "$HUB" DELETED "$1 ($2)"
    fi
}

failed=0
for stage in $STAGES; do
    stage_dir="$HUB_DIR/$stage"
    if [[ "$HUB" == nara && "$stage" != harvest ]]; then stage_dir="$HUB_DIR/nara/$stage"; fi
    [[ -d "$stage_dir" ]] || continue

    runs=$(ls -1 "$stage_dir" | grep -E "$RUN_RE" | sort_runs || true)
    [[ -n "$runs" ]] || continue

    keep=$(for r in $runs; do if run_is_complete "$HUB" "$stage_dir/$r"; then echo "$r"; fi; done | tail -n "$KEEP")
    if [[ -z "$keep" ]]; then
        echo "KEEP ALL (no complete run found): $stage_dir"
        continue
    fi
    for r in $keep; do echo "KEEP (newest $KEEP): $stage_dir/$r"; done

    s3_keys=""
    s3_ok=true
    if ! s3_keys=$(list_s3_stage_keys "$HUB" "$stage"); then
        s3_ok=false
        failed=1
    fi

    for r in $runs; do
        d="$stage_dir/$r"
        [[ -d "$d" ]] || continue
        if printf '%s\n' "$keep" | grep -qxF "$r"; then continue; fi

        if [[ -n "${PRUNE_ONLY+set}" ]] && ! printf '%s\n' "$PRUNE_ONLY" | grep -qxF -- "$d"; then
            echo "KEEP (not on the list that was confirmed): $d"
        elif ! run_is_complete "$HUB" "$d"; then
            delete_dir "$d" "incomplete run"
        elif [[ "$s3_ok" != true ]]; then
            echo "KEEP (couldn't list S3): $d"
        elif printf '%s\n' "$s3_keys" | grep -qxF "$r/_SUCCESS"; then
            # _SUCCESS in S3 isn't proof on its own: check every file made it
            if ! missing=$(run_files_missing_in_s3 "$d" "$s3_keys"); then
                echo "KEEP (couldn't compare its files with S3): $d"
                failed=1
            elif [[ -z "$missing" ]]; then
                delete_dir "$d" "in S3"
            else
                echo "KEEP (has _SUCCESS in S3 but $(printf '%s\n' "$missing" | wc -l | tr -d ' ') file(s) missing there): $d"
                failed=1
            fi
        elif [[ "$stage" == "jsonl" ]]; then
            echo "KEEP (not in S3; JSONL is never uploaded by prune): $d"
        elif [[ "$NO_UPLOAD" == true ]]; then
            echo "KEEP (not in S3; --no-upload): $d"
        elif [[ "$DRY_RUN" == true ]]; then
            echo "WOULD SYNC + DELETE: $d (not in S3 yet)"
        elif sync_run_to_s3 "$HUB" "$stage" "$d"; then
            rm -rf "$d" && echo "SYNCED + DELETED: $d" && record_data_history "$HUB" DELETED "$d (synced to S3)"
        else
            echo "KEEP (S3 sync failed): $d"
            failed=1
        fi
    done
done

df -h "$DPLA_DATA" | tail -1
exit "$failed"
