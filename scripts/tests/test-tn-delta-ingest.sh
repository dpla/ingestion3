#!/usr/bin/env bash
#
# test-tn-delta-ingest.sh - Checks scripts/harvest/tn-delta-ingest.sh up to
# the point it would start harvesting (--dry-run): option handling, the set
# list (DELTA_SETS in the script, TN_DELTA_SETS to override), the check
# against ListSets (with a resumption token), the tn.harvest.setlist warning,
# and picking the base harvest from the box or S3.
#
# Stubs curl (a fake OAI endpoint) and aws (S3 listing from a local dir), so
# nothing goes over the network. I3_HOME points at an empty temp dir so the
# repo's .env is never loaded.
#
# Usage:
#   ./scripts/tests/test-tn-delta-ingest.sh

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(dirname "$(dirname "$SCRIPT_DIR")")"
SUT="$REPO_ROOT/scripts/harvest/tn-delta-ingest.sh"

TMP="$(mktemp -d)"
trap 'rm -rf "$TMP"' EXIT
FAKE_BIN="$TMP/fake-bin"
mkdir -p "$FAKE_BIN" "$TMP/i3home"

PASS=0
FAIL=0
pass() { echo "[PASS] $1"; PASS=$((PASS + 1)); }
fail() { echo "[FAIL] $1"; FAIL=$((FAIL + 1)); }

# Fake OAI endpoint: ListSets in two pages joined by a resumption token.
# FAKE_OAI_ERROR=1 answers with an OAI error; FAKE_CURL_FAIL=1 fails outright.
cat > "$FAKE_BIN/curl" << 'FAKE'
#!/usr/bin/env bash
[ "${FAKE_CURL_FAIL:-0}" = 1 ] && { echo "curl: (7) Failed to connect" >&2; exit 7; }
token=""
for a in "$@"; do case "$a" in resumptionToken=*) token="${a#resumptionToken=}" ;; esac; done
if [ "${FAKE_OAI_ERROR:-0}" = 1 ]; then
  echo '<OAI-PMH><error code="badVerb">Illegal verb</error></OAI-PMH>'
elif [ -z "$token" ]; then
  printf '<OAI-PMH><ListSets>\n<set><setSpec>utc_p16877coll2</setSpec><setName>A</setName></set>\n'
  printf '<set><setSpec>utc_p16877coll12</setSpec></set>\n'
  printf '<resumptionToken completeListSize="4" cursor="0">page 2</resumptionToken></ListSets></OAI-PMH>\n'
elif [ "$token" = "page 2" ]; then
  printf '<OAI-PMH><ListSets><set><setSpec>utc_p16877coll67</setSpec></set>'
  printf '<set><setSpec> bcpl_p17194coll4 </setSpec></set><resumptionToken/></ListSets></OAI-PMH>'
else
  echo "unexpected token: $token" >&2; exit 22
fi
FAKE
# Fake aws: only `s3 ls <uri> --recursive`, listing $FAKE_S3/<bucket>/<prefix>.
cat > "$FAKE_BIN/aws" << 'FAKE'
#!/usr/bin/env bash
[ "$1 $2" = "s3 ls" ] || { echo "fake aws: unexpected call: $*" >&2; exit 2; }
[ "${AWS_FAIL_LS:-0}" = 1 ] && { echo "An error occurred (AccessDenied)" >&2; exit 255; }
path="${3#s3://}"; bucket="${path%%/*}"; prefix="${path#*/}"; prefix="${prefix%/}"
[ -d "$FAKE_S3/$bucket/$prefix" ] || exit 1
(cd "$FAKE_S3/$bucket" && find "$prefix" -type f | while read -r k; do echo "2026-11-01 00:00:00 0 $k"; done)
FAKE
chmod +x "$FAKE_BIN/curl" "$FAKE_BIN/aws"

CONF="$TMP/i3home/i3.conf"
# write_conf [harvest type]. utc_p16877coll67 is listed by the endpoint but
# not in the setlist. The sets to re-harvest are $DELTA, passed as
# TN_DELTA_SETS (not passed when DELTA is unset, so the script's own list applies).
write_conf() {
  cat > "$CONF" << CONF
tn.provider = "Digital Library of Tennessee"
tn.harvest.type = "${1:-localoai}"
tn.harvest.endpoint = "http://oai.example/OAIHandler"
tn.harvest.setlist = "bcpl_p17194coll4,utc_p16877coll2,utc_p16877coll12,p16877coll2,nope"
CONF
}
delta() { DELTA="$1"; }

run() {
  local sets=()
  if [ -n "${DELTA+x}" ]; then sets=(TN_DELTA_SETS="$DELTA"); fi
  env -i HOME="$HOME" PATH="$FAKE_BIN:$PATH" I3_HOME="$TMP/i3home" I3_CONF="$CONF" \
    DPLA_DATA="$TMP/data" FAKE_S3="$TMP/s3" TMPDIR="$TMP" NO_COLOR=1 \
    ${sets[@]+"${sets[@]}"} "$@" \
    bash "$SUT" "${ARGS[@]}" 2>&1
}

S3H="$TMP/s3/dpla-master-dataset/tennessee/harvest"
OLD="20260612_101010-tn-OriginalRecord.avro"
NEW="20260620_101010-tn-OriginalRecord.avro"
local_harvest() { mkdir -p "$TMP/data/tn/harvest/$1"; [ "${2:-}" = incomplete ] || touch "$TMP/data/tn/harvest/$1/_SUCCESS"; }
s3_harvest() { mkdir -p "$S3H/$1"; echo x > "$S3H/$1/part-0.avro"; [ "${2:-}" = incomplete ] || touch "$S3H/$1/_SUCCESS"; }
reset() { rm -rf "$TMP/data" "$TMP/s3"; mkdir -p "$TMP/data" "$TMP/s3"; write_conf; }

# expect <name> <0|nonzero> <text the output must contain, or ''> [env...]
expect() {
  local name="$1" want="$2" text="$3" out rc=0
  shift 3
  out=$(run "$@") || rc=$?
  if { [ "$want" = 0 ] && [ $rc -eq 0 ]; } || { [ "$want" = nonzero ] && [ $rc -ne 0 ]; }; then
    if [ -z "$text" ] || printf '%s' "$out" | grep -qF -- "$text"; then
      pass "$name"; return
    fi
  fi
  fail "$name (exit $rc)"; printf '%s\n' "$out" | sed 's/^/    /'
}

echo "--- options"
reset
ARGS=(--help); expect "--help exits 0" 0 "Usage: tn-delta-ingest.sh"
ARGS=(--bogus); expect "unknown option is refused" nonzero "Unknown option: --bogus"
ARGS=(--dry-run)
unset DELTA; local_harvest "$OLD"
expect "the script's own list is used by default" nonzero "utc_p16877coll48"
delta " , ,"
expect "a TN_DELTA_SETS with no names is refused" nonzero "No sets to re-harvest"

echo "--- set check"
reset; local_harvest "$OLD"
delta "utc_p16877coll2,bcpl_p17194coll4"
expect "sets on both ListSets pages are accepted" 0 "harvest 2 set(s)"
delta "utc_p16877coll2, utc_p16877coll2 ,bcpl_p17194coll4"
expect "duplicates and spaces are dropped" 0 "harvest 2 set(s) into $TMP/data/tn/delta/"
delta "bcpl_p17194coll4"
expect "whitespace around a listed setSpec is ignored" 0 "All 1 set(s) are listed"
delta "utc_p16877coll2,p16877coll2,nope"
expect "sets the endpoint doesn't list are refused, by name" nonzero "p16877coll2, nope"
delta "utc_p16877coll2"
expect "a set name is matched whole, not as a substring" 0 "All 1 set(s)"
delta "utc_p16877coll2,utc_p16877coll67"
expect "a set missing from tn.harvest.setlist is warned about, by name" 0 "will drop them unless they're added to i3.conf: utc_p16877coll67"
delta "utc_p16877coll2"
out=$(run) || true
printf '%s' "$out" | grep -q "Not in tn.harvest.setlist" \
  && fail "no setlist warning when every set is in the setlist" || pass "no setlist warning when every set is in the setlist"
delta "utc_p16877coll2"
expect "an OAI error from ListSets stops the run" nonzero "OAI error" FAKE_OAI_ERROR=1
expect "an unreachable endpoint stops the run" nonzero "Couldn't list the sets" FAKE_CURL_FAIL=1
write_conf oai
expect "a hub that isn't localoai is refused" nonzero "only handles localoai"

echo "--- base harvest"
DELTA="utc_p16877coll2"
ARGS=(--dry-run)
reset; local_harvest "$OLD"; local_harvest "$NEW"
expect "newest complete harvest on the box is the base" 0 "Base: $TMP/data/tn/harvest/$NEW"
reset; local_harvest "$OLD"; local_harvest "$NEW" incomplete
expect "an incomplete harvest is never the base" 0 "Base: $TMP/data/tn/harvest/$OLD"
reset; local_harvest "$OLD"; s3_harvest "$OLD"; s3_harvest "$NEW"
expect "a newer harvest only in S3 is downloaded" 0 "download s3://dpla-master-dataset/tennessee/harvest/$NEW"
reset; local_harvest "$NEW"; s3_harvest "$OLD"
expect "a newer harvest on the box beats an older one in S3" 0 "Base: $TMP/data/tn/harvest/$NEW"
reset; local_harvest "$OLD"; s3_harvest "$NEW" incomplete
expect "an incomplete harvest in S3 is ignored" 0 "Base: $TMP/data/tn/harvest/$OLD"
reset; local_harvest "$OLD"
expect "S3 that can't be listed falls back to the box" 0 "Base: $TMP/data/tn/harvest/$OLD" AWS_FAIL_LS=1
reset
expect "no harvest anywhere stops the run" nonzero "No complete tn harvest"
mkdir -p "$TMP/elsewhere/x"
ARGS=(--dry-run --base="$TMP/elsewhere/x")
expect "--base without _SUCCESS is refused" nonzero "--base has no _SUCCESS"
touch "$TMP/elsewhere/x/_SUCCESS"
expect "--base is used as given" 0 "merge into $TMP/elsewhere/x"

echo "--- run id"
reset; local_harvest "$OLD"; mkdir -p "$TMP/data/tn/delta/used"
ARGS=(--dry-run --run-id=used)
expect "a run id already used is refused before anything else happens" nonzero "already exists; pass a new --run-id"
ARGS=(--dry-run --run-id=fresh)
expect "a new run id is accepted" 0 "into $TMP/data/tn/delta/fresh"

echo ""
echo "tn-delta-ingest.sh: $PASS passed, $FAIL failed"
[ "$FAIL" -eq 0 ]
