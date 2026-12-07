#!/usr/bin/env bash
#
# test-id-seed-restore.sh - Verify the common.sh helpers that keep an id-seeded
# hub's seed durable: id_seeded_hubs, is_id_seeded_hub,
# restore_discovery_ids, upload_discovery_ids and restore_seed_harvest.
#
# Stubs aws with a fake that maps s3://bucket/key to a local directory, so no
# AWS calls are made. I3_HOME points at an empty temp dir so the repo's .env is
# never loaded.
#
# Usage:
#   ./scripts/tests/test-id-seed-restore.sh

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(dirname "$(dirname "$SCRIPT_DIR")")"
COMMON="$REPO_ROOT/scripts/common.sh"

TMP="$(mktemp -d)"
cleanup() { rm -rf "$TMP"; }
trap cleanup EXIT

FAKE_BIN="$TMP/fake-bin"
mkdir -p "$FAKE_BIN" "$TMP/i3home"

PASS=0
FAIL=0
pass() { echo "[PASS] $1"; PASS=$((PASS + 1)); }
fail() { echo "[FAIL] $1"; FAIL=$((FAIL + 1)); }

# ---------------------------------------------------------------------------
# Fake aws: s3 ls --recursive, s3 sync and s3 cp in either direction.
# FAKE_S3 is the "bucket root"; AWS_FAIL_LS / AWS_FAIL_SYNC force errors, and
# AWS_FAIL_SYNC_IDS=1 fails only a sync that carries id files (any sync but
# the marker's own). sync honours --exclude
# and --include in order, as the real one does, and refuses --delete: every
# caller here is copy-only, and a real --delete would remove files the other
# side does not have.
# ---------------------------------------------------------------------------
cat > "$FAKE_BIN/aws" << 'FAKE'
#!/usr/bin/env bash
loc() { case "$1" in s3://*) echo "${FAKE_S3:?}/${1#s3://}" ;; *) echo "$1" ;; esac; }
[ "$1" = s3 ] || exit 2
case "$2" in
  ls)
    [ "${AWS_FAIL_LS:-0}" = 1 ] && { echo "An error occurred (AccessDenied)" >&2; exit 255; }
    d=$(loc "$3"); [ -d "$d" ] || exit 1
    bucket_root="${FAKE_S3}/$(echo "${3#s3://}" | cut -d/ -f1)"
    (cd "$bucket_root" && find . -type f | sed 's|^\./||' | while read -r k; do
       case "$k" in "${3#s3://*/}"*) echo "2026-11-01 00:00:00 0 $k" ;; esac; done)
    ;;
  sync)
    [ "${AWS_FAIL_SYNC:-0}" = 1 ] && { echo "transfer failed" >&2; exit 1; }
    # AWS_FAIL_NOT_FOUND=1 fails only the download of the not-found list
    case "$3 $*" in s3://*" --exclude * --include _NOT_FOUND.tsv --only-show-errors")
      [ "${AWS_FAIL_NOT_FOUND:-0}" = 1 ] && { echo "transfer failed" >&2; exit 1; } ;; esac
    case " $* " in *" --delete "*) echo "fake aws: --delete is not allowed here" >&2; exit 2 ;; esac
    case " $* " in *" --include _LAST_COMPLETE_RUN "*) ;; *)
      [ "${AWS_FAIL_SYNC_IDS:-0}" = 1 ] && { echo "transfer failed" >&2; exit 1; } ;; esac
    src=$(loc "$3"); dst=$(loc "$4"); mkdir -p "$dst"
    [ -d "$src" ] || exit 0          # a prefix with nothing under it is not an error
    shift 4
    # keep <file> <filters...>: the last --exclude/--include to match decides
    keep() { local f=$1 k=1; shift
      while [ $# -ge 2 ]; do
        case "$1" in --exclude) [[ $f == $2 ]] && k=0 ;; --include) [[ $f == $2 ]] && k=1 ;; esac
        shift
      done; [ "$k" = 1 ]; }
    (cd "$src" && find . -type f | sed 's|^\./||' | while read -r f; do
       keep "$f" "$@" || continue
       mkdir -p "$dst/$(dirname "$f")"; cp "$f" "$dst/$f"; done)
    ;;
  cp)
    src=$(loc "$3"); dst=$(loc "$4"); mkdir -p "$(dirname "$dst")"; cp "$src" "$dst" ;;
  *) exit 2 ;;
esac
FAKE
chmod +x "$FAKE_BIN/aws"

CONF="$TMP/i3home/i3.conf"
cat > "$CONF" << 'CONF'
getty.harvest.type="api"
getty.harvest.discovery.enabled = false
getty.harvest.discovery.viewParams = "vid=DPLA,tab=dpla,scope=DPLA"
mississippi.harvest.discovery.enabled = true
mississippi.harvest.discovery.viewParams = "vid=01USM_INST:MDL,tab=MDL,scope=MDL"
# gettysburg.harvest.discovery.viewParams = "commented out"
ohio.harvest.type = "localoai"
ohio.harvest.discovery.enabled = "true"
CONF

ENVV=(env -i HOME="$HOME" PATH="$FAKE_BIN:$PATH" I3_HOME="$TMP/i3home"
      I3_CONF="$CONF" DPLA_DATA="$TMP/data" FAKE_S3="$TMP/s3" TMPDIR="$TMP")

# call <extra env...> -- <function> <args...>: runs one helper in a clean shell
call() {
  local extra=()
  while [ "$1" != "--" ]; do extra+=("$1"); shift; done
  shift
  "${ENVV[@]}" ${extra[@]+"${extra[@]}"} bash -c 'source "$0" >/dev/null 2>&1; "$@"' "$COMMON" "$@"
}

S3="$TMP/s3/dpla-master-dataset"
OLD="20260912_230733-getty-OriginalRecord.avro"
NEW="20261124_201554-getty-OriginalRecord.avro"
s3_harvest() { mkdir -p "$S3/getty/harvest/$1"; echo data > "$S3/getty/harvest/$1/part-0.avro"; [ "${2:-}" = incomplete ] || touch "$S3/getty/harvest/$1/_SUCCESS"; }
reset() { rm -rf "$TMP/data" "$TMP/s3"; mkdir -p "$TMP/data" "$S3"; }

echo "--- 1. is_id_seeded_hub"
call -- is_id_seeded_hub getty && pass "getty has a Primo view" || fail "getty has a Primo view"
call -- is_id_seeded_hub mississippi && pass "mississippi has a Primo view" || fail "mississippi has a Primo view"
call -- is_id_seeded_hub ohio && fail "ohio is not id-seeded" || pass "ohio is not id-seeded"
call -- is_id_seeded_hub gettysburg && fail "a commented-out key does not count" || pass "a commented-out key does not count"
call -- is_id_seeded_hub get && fail "a name prefix does not match another hub" || pass "a name prefix does not match another hub"

echo "--- 2. id_seeded_hubs"
got=$(call -- id_seeded_hubs | tr '\n' ' ')
[ "$got" = "getty mississippi " ] && pass "lists each hub with a Primo view once, whatever its enabled flag" || fail "id_seeded_hubs (got '$got')"

echo "--- 3. restore_discovery_ids"
reset
mkdir -p "$S3/getty/discovery"; printf 'A\nB\n' > "$S3/getty/discovery/20261101_090000.ids"
mkdir -p "$TMP/data/getty/discovery"; printf 'LOCAL\n' > "$TMP/data/getty/discovery/20261120_090000.ids"
call -- restore_discovery_ids getty && pass "restore succeeds" || fail "restore succeeds"
[ -f "$TMP/data/getty/discovery/20261101_090000.ids" ] && pass "ids banked in S3 are brought down" || fail "ids banked in S3 are brought down"
[ "$(cat "$TMP/data/getty/discovery/20261120_090000.ids")" = "LOCAL" ] && pass "ids only on the box are left alone" || fail "ids only on the box are left alone"
reset
call -- restore_discovery_ids mississippi && pass "a hub with nothing banked in S3 is not an error" || fail "a hub with nothing banked in S3 is not an error"
call AWS_FAIL_SYNC=1 -- restore_discovery_ids getty && fail "a failed download is reported" || pass "a failed download is reported"

MARKER="_LAST_COMPLETE_RUN"
reset
mkdir -p "$S3/getty/discovery"; printf 'A\n' > "$S3/getty/discovery/20261101_090000.ids"; echo 20261101_090000 > "$S3/getty/discovery/$MARKER"
call -- restore_discovery_ids getty && [ -f "$TMP/data/getty/discovery/$MARKER" ] \
  && pass "the complete-run marker comes down with the ids" || fail "the complete-run marker comes down with the ids"
reset
mkdir -p "$S3/getty/discovery"; printf 'A\n' > "$S3/getty/discovery/20261101_090000.ids"; echo 20261101_090000 > "$S3/getty/discovery/$MARKER"
mkdir -p "$TMP/data/getty/discovery"; echo 20260901_090000 > "$TMP/data/getty/discovery/$MARKER"
call AWS_FAIL_SYNC_IDS=1 -- restore_discovery_ids getty && fail "ids that do not arrive fail the restore" || pass "ids that do not arrive fail the restore"
[ "$(cat "$TMP/data/getty/discovery/$MARKER")" = "20260901_090000" ] \
  && pass "the marker on the box is left alone when the ids did not arrive" || fail "the marker on the box is left alone when the ids did not arrive"

echo "--- 3b. upload_discovery_ids"
reset
mkdir -p "$TMP/data/getty/discovery"; printf 'A\n' > "$TMP/data/getty/discovery/20261120_090000.ids"; echo 20261120_090000 > "$TMP/data/getty/discovery/$MARKER"
printf 'B\n' > "$TMP/data/getty/discovery/sliced-20261120_100000.ids"
printf 'GETTY_X\t2\t2026-09-12\n' > "$TMP/data/getty/discovery/_NOT_FOUND.tsv"
printf 'scratch\n' > "$TMP/data/getty/discovery/notes.txt"
mkdir -p "$S3/getty/discovery"; printf 'OLD\n' > "$S3/getty/discovery/20261001_090000.ids"
call -- upload_discovery_ids getty && pass "upload succeeds" || fail "upload succeeds"
[ -f "$S3/getty/discovery/20261120_090000.ids" ] && [ -f "$S3/getty/discovery/$MARKER" ] \
  && pass "ids and the marker reach S3" || fail "ids and the marker reach S3"
[ -f "$S3/getty/discovery/sliced-20261120_100000.ids" ] && pass "ids banked by slicing reach S3" || fail "ids banked by slicing reach S3"
[ -f "$S3/getty/discovery/_NOT_FOUND.tsv" ] && pass "the not-found list reaches S3" || fail "the not-found list reaches S3"
[ -f "$S3/getty/discovery/notes.txt" ] && fail "nothing else in the directory is uploaded" || pass "nothing else in the directory is uploaded"
[ -f "$S3/getty/discovery/20261001_090000.ids" ] && pass "ids only in S3 are left alone" || fail "ids only in S3 are left alone"
reset
mkdir -p "$TMP/data/getty/discovery"; printf 'A\n' > "$TMP/data/getty/discovery/20261120_090000.ids"; echo 20261120_090000 > "$TMP/data/getty/discovery/$MARKER"
call AWS_FAIL_SYNC_IDS=1 -- upload_discovery_ids getty && fail "ids that do not upload fail the upload" || pass "ids that do not upload fail the upload"
[ -f "$S3/getty/discovery/$MARKER" ] && fail "the marker is not sent ahead of its ids" || pass "the marker is not sent ahead of its ids"
reset
call -- upload_discovery_ids mississippi && pass "a hub with no discovery directory is not an error" || fail "a hub with no discovery directory is not an error"

echo "--- 3c. the not-found list is merged, never copied over"
LIST="_NOT_FOUND.tsv"; UNMERGED="_NOT_FOUND.unmerged"
reset
mkdir -p "$S3/getty/discovery" "$TMP/data/getty/discovery"
printf 'A\t1\t2026-09-01\nC\t2\t2026-07-01\n' > "$S3/getty/discovery/$LIST"
printf 'A\t3\t2026-09-01\nB\t1\t2026-12-01\n' > "$TMP/data/getty/discovery/$LIST"
call -- restore_discovery_ids getty && pass "restore succeeds with a list on both sides" || fail "restore succeeds with a list on both sides"
[ "$(sort "$TMP/data/getty/discovery/$LIST" | tr '\t\n' ' |')" = "A 3 2026-09-01|B 1 2026-12-01|C 2 2026-07-01|" ] \
  && pass "the box keeps its own entries and gains the ids only S3 lists" || fail "the box keeps its own entries and gains the ids only S3 lists"
[ -f "$TMP/data/getty/discovery/$UNMERGED" ] && fail "no unmerged marker after a merge" || pass "no unmerged marker after a merge"
reset
mkdir -p "$S3/getty/discovery"; printf 'A\t1\t2026-09-01\n' > "$S3/getty/discovery/$LIST"
call -- restore_discovery_ids getty && pass "restore brings the list to a box that has none" || fail "restore brings the list to a box that has none"
[ "$(cat "$TMP/data/getty/discovery/$LIST")" = "$(printf 'A\t1\t2026-09-01')" ] && pass "a box with no list gets S3's" || fail "a box with no list gets S3's"
reset
mkdir -p "$TMP/data/getty/discovery"; printf 'B\t1\t2026-12-01\n' > "$TMP/data/getty/discovery/$LIST"
call -- restore_discovery_ids getty && pass "no list in S3 is not an error" || fail "no list in S3 is not an error"
[ "$(cat "$TMP/data/getty/discovery/$LIST")" = "$(printf 'B\t1\t2026-12-01')" ] && pass "the box's list is left alone when S3 has none" || fail "the box's list is left alone when S3 has none"
reset
mkdir -p "$S3/getty/discovery" "$TMP/data/getty/discovery"
printf 'A\t1\t2026-09-01\n' > "$S3/getty/discovery/$LIST"; printf 'B\t1\t2026-12-01\n' > "$TMP/data/getty/discovery/$LIST"
call AWS_FAIL_SYNC=1 -- restore_discovery_ids getty && fail "a restore that cannot read S3 fails" || pass "a restore that cannot read S3 fails"
[ -f "$TMP/data/getty/discovery/$UNMERGED" ] && pass "a restore that failed before the merge leaves the unmerged marker" || fail "a restore that failed before the merge leaves the unmerged marker"
rm -f "$TMP/data/getty/discovery/$UNMERGED"
call AWS_FAIL_SYNC=1 -- merge_not_found_list getty && fail "a merge that cannot read S3 fails" || pass "a merge that cannot read S3 fails"
[ -f "$TMP/data/getty/discovery/$UNMERGED" ] && pass "a failed merge leaves the unmerged marker" || fail "a failed merge leaves the unmerged marker"
[ "$(cat "$TMP/data/getty/discovery/$LIST")" = "$(printf 'B\t1\t2026-12-01')" ] && pass "a failed merge leaves the box's list as it was" || fail "a failed merge leaves the box's list as it was"
rm -f "$TMP/data/getty/discovery/$UNMERGED"
call TMPDIR="$TMP/no-such-dir" -- merge_not_found_list getty && fail "a merge with nowhere to work fails" || pass "a merge with nowhere to work fails"
[ -f "$TMP/data/getty/discovery/$UNMERGED" ] && pass "a merge that could not start leaves the unmerged marker" || fail "a merge that could not start leaves the unmerged marker"
# The harvest then runs on the box's list alone and rewrites it. Uploading
# that as it stands would erase A from S3, the only place it is held.
call -- upload_discovery_ids getty && pass "the next upload merges first and succeeds" || fail "the next upload merges first and succeeds"
[ "$(sort "$S3/getty/discovery/$LIST" | cut -f1 | tr '\n' ' ')" = "A B " ] && pass "S3's list keeps the id only it held" || fail "S3's list keeps the id only it held"
[ -f "$TMP/data/getty/discovery/$UNMERGED" ] && fail "the marker is cleared once merged" || pass "the marker is cleared once merged"
[ -f "$S3/getty/discovery/$UNMERGED" ] && fail "the marker is never uploaded" || pass "the marker is never uploaded"
reset
mkdir -p "$S3/getty/discovery" "$TMP/data/getty/discovery"
printf 'A\t1\t2026-09-01\n' > "$S3/getty/discovery/$LIST"; printf 'B\t1\t2026-12-01\n' > "$TMP/data/getty/discovery/$LIST"
: > "$TMP/data/getty/discovery/$UNMERGED"; printf 'X\n' > "$TMP/data/getty/discovery/20261207_090000.ids"
call AWS_FAIL_NOT_FOUND=1 -- upload_discovery_ids getty && fail "an upload that cannot merge the list reports failure" || pass "an upload that cannot merge the list reports failure"
[ "$(cut -f1 "$S3/getty/discovery/$LIST")" = "A" ] && pass "an unmerged list does not replace S3's" || fail "an unmerged list does not replace S3's"
[ -f "$S3/getty/discovery/20261207_090000.ids" ] && pass "the id files are still uploaded" || fail "the id files are still uploaded"

echo "--- 4. restore_seed_harvest"
reset; s3_harvest "$OLD"; s3_harvest "$NEW"
call -- restore_seed_harvest getty && pass "restores when the box has no harvest" || fail "restores when the box has no harvest"
[ -f "$TMP/data/getty/harvest/$NEW/_SUCCESS" ] && [ -f "$TMP/data/getty/harvest/$NEW/part-0.avro" ] \
  && pass "the newest complete harvest is restored, with _SUCCESS" || fail "the newest complete harvest is restored"
[ -d "$TMP/data/getty/harvest/$OLD" ] && fail "older harvests are not downloaded" || pass "older harvests are not downloaded"

reset; s3_harvest "$OLD"; s3_harvest "$NEW" incomplete
call -- restore_seed_harvest getty >/dev/null 2>&1 \
  && [ -f "$TMP/data/getty/harvest/$OLD/_SUCCESS" ] && [ ! -d "$TMP/data/getty/harvest/$NEW" ] \
  && pass "an incomplete harvest in S3 is never used as a seed" || fail "an incomplete harvest in S3 is never used as a seed"

reset; s3_harvest "$NEW"
mkdir -p "$TMP/data/getty/harvest/$OLD"; touch "$TMP/data/getty/harvest/$OLD/_SUCCESS"
call -- restore_seed_harvest getty && pass "returns success when a harvest is already here" || fail "returns success when a harvest is already here"
[ -d "$TMP/data/getty/harvest/$NEW" ] && fail "nothing is downloaded when a harvest is already here" || pass "nothing is downloaded when a harvest is already here"

reset; s3_harvest "$NEW"
mkdir -p "$TMP/data/getty/harvest/20261130_000000-getty-OriginalRecord.avro"   # crashed run, no _SUCCESS
call -- restore_seed_harvest getty >/dev/null 2>&1 \
  && [ -f "$TMP/data/getty/harvest/$NEW/_SUCCESS" ] && pass "an incomplete local harvest does not count as a seed" || fail "an incomplete local harvest does not count as a seed"

reset; s3_harvest "$NEW"
mkdir -p "$TMP/data/getty/harvest/20261201_000000-getty-test-OriginalRecord.avro"; touch "$TMP/data/getty/harvest/20261201_000000-getty-test-OriginalRecord.avro/_SUCCESS"
call -- restore_seed_harvest getty >/dev/null 2>&1 \
  && [ -f "$TMP/data/getty/harvest/$NEW/_SUCCESS" ] && pass "another hub's harvest on the box does not count as a seed" || fail "another hub's harvest on the box does not count as a seed"

reset; mkdir -p "$S3/getty/harvest/20261201_000000-getty-test-OriginalRecord.avro"; touch "$S3/getty/harvest/20261201_000000-getty-test-OriginalRecord.avro/_SUCCESS"
call -- restore_seed_harvest getty >/dev/null 2>&1 && fail "another hub's harvest is never restored" || pass "another hub's harvest is never restored"

reset
call -- restore_seed_harvest getty >/dev/null 2>&1 && fail "reports failure when there is no harvest anywhere" || pass "reports failure when there is no harvest anywhere"

reset; s3_harvest "$NEW"
call AWS_FAIL_LS=1 -- restore_seed_harvest getty >/dev/null 2>&1 && fail "reports failure when S3 cannot be listed" || pass "reports failure when S3 cannot be listed"

reset; s3_harvest "$NEW"
call AWS_FAIL_SYNC=1 -- restore_seed_harvest getty >/dev/null 2>&1 && fail "reports failure when the download fails" || pass "reports failure when the download fails"
[ -f "$TMP/data/getty/harvest/$NEW/_SUCCESS" ] && fail "a failed download is not left looking complete" || pass "a failed download is not left looking complete"

echo ""
echo "Results: $PASS passed, $FAIL failed"
[ "$FAIL" -eq 0 ]
