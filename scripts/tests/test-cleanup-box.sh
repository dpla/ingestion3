#!/usr/bin/env bash
#
# test-cleanup-box.sh - Verify cleanup-box.sh (auto, list, delete) and that
# prune-hub-data.sh handles NARA's layout.
#
# aws and pgrep are stubs; the "box" is a temp dir. No AWS calls are made.
#
# Usage:
#   ./scripts/tests/test-cleanup-box.sh

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(dirname "$(dirname "$SCRIPT_DIR")")"
CLEANUP="$REPO_ROOT/scripts/cleanup-box.sh"

WORK="$(cd "$(mktemp -d)" && pwd -P)"
trap 'rm -rf "${WORK:?}"' EXIT

PASS=0
FAIL=0
pass() { echo "[PASS] $1"; PASS=$((PASS + 1)); }
fail() { echo "[FAIL] $1"; FAIL=$((FAIL + 1)); echo "$out"; }

mkdir -p "$WORK/bin"
cat > "$WORK/bin/aws" << 'STUB'
#!/usr/bin/env bash
loc() { echo "${FAKE_S3:?}/${1#s3://}"; }
case "$2" in
  ls)
    [ "${AWS_FAIL_LS:-0}" = 1 ] && { echo "AccessDenied" >&2; exit 255; }
    [ -d "$(loc "$3")" ] || exit 1
    cd "$FAKE_S3/dpla-master-dataset" && find "${3#s3://dpla-master-dataset/}" -type f | sed 's|//|/|g; s|^|2026-11-01 00:00:00 0 |' ;;
  sync) mkdir -p "$(loc "$4")"; cp -R "$3"/. "$(loc "$4")"; rm -f "$(loc "$4")/_SUCCESS" ;;
  cp) cp "$3" "$(loc "$4")" ;;
  rm) rm -f "$(loc "$3")" ;;
esac
STUB
cat > "$WORK/bin/pgrep" << 'STUB'
#!/usr/bin/env bash
# FAKE_PS: a running command line, matched against the real pattern (the last arg)
if [ -n "${FAKE_PS:-}" ]; then
  printf '%s\n' "$FAKE_PS" | grep -qE -- "${!#}" && { echo 4242; exit 0; }
  exit 1
fi
exit "${PGREP_RC:-1}"
STUB
chmod +x "$WORK/bin/aws" "$WORK/bin/pgrep"

BOX="" H="" D="" S3="" OH="" NH="" NM=""
run_box() {
  env -i PATH="$WORK/bin:$PATH" HOME="$H" I3_HOME="$H/ingestion3" I3_CONF="$H/ingestion3-conf/i3.conf" \
    DPLA_DATA="$D/" FAKE_S3="$BOX/s3" TMPDIR="$WORK" CLEANUP_TMP="$BOX/boxtmp" \
    FAKE_PS="${FAKE_PS:-}" PGREP_RC="${PGREP_RC:-1}" AWS_FAIL_LS="${AWS_FAIL_LS:-0}" bash "$CLEANUP" "$@" 2>&1
}
mk() { mkdir -p "$1"; echo x > "$1/part-0"; touch "$1/_SUCCESS"; }
has() { printf '%s\n' "$out" | grep -qE -- "$1"; }

fresh_box() {  # a new fake box each time; everything goes when the test exits
  BOX="$(mktemp -d "$WORK/box.XXXXXX")"
  H="$BOX/home"; D="$H/data"; S3="$BOX/s3/dpla-master-dataset"
  OH="$D/ohio/harvest"; NH="$D/nara/harvest"; NM="$D/nara/nara/mapping"
  mkdir -p "$H/ingestion3" "$H/ingestion3-conf" "$S3" "$BOX/boxtmp"
  printf 'ohio.provider = "Ohio"\nnara.provider = "NARA"\ntn.provider = "TN"\n' > "$H/ingestion3-conf/i3.conf"
  for d in 20260101 20260201 20260301 20260401; do mk "$OH/${d}_000000-ohio-OriginalRecord.avro"; done
  mk "$S3/ohio/harvest/20260101_000000-ohio-OriginalRecord.avro"
  mkdir -p "$D/ohio/discovery" "$D/ohio/originalRecords/20260101"; echo ids > "$D/ohio/discovery/ids.txt"
  # NARA: 202608_ is older than 20260826_, though it sorts after some of its month as text
  for r in 202608_000000 20260826_000000; do
    mk "$NH/$r-nara-OriginalRecord.avro"; mk "$S3/nara/harvest/$r-nara-OriginalRecord.avro"
  done
  mk "$NH/20260701_000000-nara-OriginalRecord.avro"       # complete, not in S3
  mk "$NH/20260827_000000-nara-OriginalRecord.avro"       # failed merge
  mk "$NH/20260827_000000-nara-OriginalRecord.avro__tmp_1"
  mk "$NM/20260801_000000-nara-MAP4_0.MAPRecord.avro"; mk "$NM/20260901_000000-nara-MAP4_0.MAPRecord.avro"
  mk "$S3/nara/mapping/20260801_000000-nara-MAP4_0.MAPRecord.avro"
  mkdir -p "$D/fixing" "$H/nara-fix-202606" "$BOX/boxtmp/old"; echo x > "$D/fixing/a"
}

fresh_box
out=$(run_box auto --dry-run)
if has "^WOULD DELETE	[0-9]+	$OH/20260101.*	in S3$" && has "^WOULD SYNC . DELETE	[0-9]+	$OH/20260201" \
   && ! has "^WOULD.*(20260301|20260401)" && [ -d "$OH/20260101_000000-ohio-OriginalRecord.avro" ] \
   && [ ! -e "$S3/ohio/harvest/20260201_000000-ohio-OriginalRecord.avro" ]
then pass "auto --dry-run lists what would go, with sizes, and changes nothing"
else fail "auto --dry-run"; fi

out=$(run_box auto)
if [ ! -e "$OH/20260101_000000-ohio-OriginalRecord.avro" ] && [ ! -e "$OH/20260201_000000-ohio-OriginalRecord.avro" ] \
   && [ -d "$OH/20260301_000000-ohio-OriginalRecord.avro" ] && [ -d "$OH/20260401_000000-ohio-OriginalRecord.avro" ] \
   && [ -f "$S3/ohio/harvest/20260201_000000-ohio-OriginalRecord.avro/_SUCCESS" ] && [ -d "$D/fixing" ]
then pass "auto prunes each hub and leaves everything else"
else fail "auto"; fi
if [ -d "$NH/20260826_000000-nara-OriginalRecord.avro" ] && [ ! -e "$NH/202608_000000-nara-OriginalRecord.avro" ] \
   && [ ! -e "$NH/20260827_000000-nara-OriginalRecord.avro" ] && [ ! -e "$NH/20260827_000000-nara-OriginalRecord.avro__tmp_1" ]
then pass "NARA harvest: keeps the newest by date, removes failed merges"
else fail "NARA harvest"; fi
if [ -d "$NH/20260701_000000-nara-OriginalRecord.avro" ] && [ ! -e "$S3/nara/harvest/20260701_000000-nara-OriginalRecord.avro" ]
then pass "NARA: a run that isn't in S3 is kept and not uploaded"
else fail "NARA not in S3"; fi
if [ ! -e "$NM/20260801_000000-nara-MAP4_0.MAPRecord.avro" ] && [ -d "$NM/20260901_000000-nara-MAP4_0.MAPRecord.avro" ]
then pass "NARA mapping is pruned from nara/nara/mapping"
else fail "NARA mapping"; fi

out=$(printf '%s\n' 20261223_1-x 202612_0-x 20261130_1-x | COMMON_NO_INIT=1 bash -c 'source "$1"; sort_runs' _ "$REPO_ROOT/scripts/common.sh" | tr '\n' ' ')
if [ "$out" = "20261130_1-x 202612_0-x 20261223_1-x " ]; then pass "sort_runs puts YYYYMM_ names at the start of their month"; else fail "sort_runs"; fi

fresh_box
FAKE='bash ./nara-ingest.sh --month=202612'
rc=0; out=$(FAKE_PS="$FAKE" run_box auto) || rc=$?
rc2=0; out="$out$(FAKE_PS="$FAKE" run_box delete "$D/fixing")" || rc2=$?
rc3=0; out="$out$(PGREP_RC=2 run_box delete "$D/fixing")" || rc3=$?
if [ "$rc$rc2$rc3" = 111 ] && [ -d "$D/fixing" ] && [ -d "$OH/20260101_000000-ohio-OriginalRecord.avro" ]
then pass "auto and delete do nothing while the pipeline runs, or if that can't be checked"
else fail "busy ($rc $rc2 $rc3)"; fi

ok=true; bad=""
says() { local o; o=$(FAKE_PS="$cmd" run_box "${@:2}" || true); [[ "$o" == *"$1"* ]]; }
for cmd in "bash ./nara-ingest.sh --month=202612" "bash nara-ingest.sh --month=202612" \
           "/usr/bin/bash /home/ec2-user/ingestion3/scripts/harvest/nara-ingest.sh --month=202612" \
           "bash ./remap.sh nara" "java -cp x dpla.ingestion3.entries.ingest.IngestRemap --name=nara" \
           "java -Xmx12g -cp x dpla.ingestion3.utils.NaraMergeUtil /base.avro /delta.avro /deletes /out.avro local[1]"; do
  says "pipeline is running" delete "$D/nothing" || { ok=false; bad="$bad cleanup-box missed: $cmd"; }
  says "SKIP: a nara pipeline step" auto --dry-run || { ok=false; bad="$bad prune missed: $cmd"; }
done
for cmd in "vim scripts/ingest.sh" "bash scripts/status/ingest-status.sh" "bash scripts/cleanup-box.sh auto"; do
  if says "pipeline is running" delete "$D/nothing"; then ok=false; bad="$bad false match: $cmd"; fi
done
cmd="java -cp x dpla.ingestion3.utils.NaraMergeUtil a b c d"
if says "SKIP: a ohio pipeline step" auto --dry-run; then ok=false; bad="$bad a NARA merge blocked ohio"; fi
if $ok; then pass "running pipeline steps are recognised however they were started"; else out="$bad"; fail "busy patterns"; fi

out=$(run_box auto --only "$OH/20260101_000000-ohio-OriginalRecord.avro
$OH/20260401_000000-ohio-OriginalRecord.avro")
if [ ! -e "$OH/20260101_000000-ohio-OriginalRecord.avro" ] && [ -d "$OH/20260201_000000-ohio-OriginalRecord.avro" ] \
   && [ -d "$OH/20260401_000000-ohio-OriginalRecord.avro" ] && [ -d "$NM/20260801_000000-nara-MAP4_0.MAPRecord.avro" ] \
   && has "^NOTE	KEEP .not on the list that was confirmed.: $OH/20260201"
then pass "auto --only deletes nothing off the list, and still keeps the newest runs"
else fail "auto --only"; fi

fresh_box
mkdir -p "$D/oldprimo/discovery" "$D/oldprimo/harvest/x"

mk "$D/ohio/jsonl/20260101_000000-ohio-MAP3_1.IndexRecord.jsonl"
mk "$S3/ohio/jsonl/20260101_000000-ohio-MAP3_1.IndexRecord.jsonl"
echo x > "$OH/20260101_000000-ohio-OriginalRecord.avro/part-1"
out=$(run_box list)
if has "	run	ohio	partly-in-s3	.*$OH/20260101" && has "	run	ohio	not-in-s3	.*$OH/20260201" \
   && has "	run	ohio	newest-here,not-in-s3	.*$OH/20260401" && has "	run	ohio	newest-here,in-s3,published	" \
   && has "	other	-	-	.*$D/fixing$" && has "$H/nara-fix-202606$" && has "$BOX/boxtmp/old$" \
   && has "	run	nara	incomplete,.*$NH/20260827_000000-nara-OriginalRecord.avro$" \
   && has "	run	nara	not-in-s3	.*$NH/20260701" && has "$D/oldprimo/harvest/x$" \
   && has "	run	nara	in-s3	.*$NM/20260801" && has "$D/ohio/originalRecords/20260101$"
then pass "list shows runs with their S3 state, and leftovers"
else fail "list"; fi
if ! has "discovery|$H/ingestion3|	$D$|$D/ohio$|$D/oldprimo$|cleanup-box\."
then pass "list never offers discovery ids, whole hubs, the checkouts or the data folder"
else fail "list offers something protected"; fi

out=$(run_box list --hub ohio)
if has "$OH/20260401" && ! has "nara|fixing"; then pass "list --hub"; else fail "list --hub"; fi
out=$(run_box list --others)
if has "fixing" && ! has "	run	"; then pass "list --others"; else fail "list --others"; fi
out=$(AWS_FAIL_LS=1 run_box list --hub ohio)
if has "s3-unknown" && ! has "	(newest-here,)?(not-)?in-s3"; then pass "list says when S3 couldn't be checked"; else fail "list without S3"; fi

rc=0
out=$(run_box delete "$D/fixing" "$OH/20260201_000000-ohio-OriginalRecord.avro" "$D/ohio/discovery" "$D" \
  "$H/ingestion3" "$D/ohio/../ohio/harvest" "$OH/20260301_000000-ohio-OriginalRecord.avro/.." "$S3") || rc=$?
if [ "$rc" -eq 1 ] && [ ! -e "$D/fixing" ] && [ ! -e "$OH/20260201_000000-ohio-OriginalRecord.avro" ] \
   && [ -d "$D/ohio/discovery" ] && [ -d "$H/ingestion3" ] && [ -d "$OH/20260301_000000-ohio-OriginalRecord.avro" ] \
   && [ "$(printf '%s\n' "$out" | grep -c '^REFUSED')" -eq 6 ] \
   && grep -q "20260201.*chosen by hand" "$H/ingestion3/logs/data-history/ohio.log"
then pass "delete removes only things list can show, and records them"
else fail "delete (rc=$rc)"; fi

echo ""
echo "Results: $PASS passed, $FAIL failed"
[ "$FAIL" -eq 0 ]
