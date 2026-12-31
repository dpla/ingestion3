#!/usr/bin/env bash
#
# test-scripts.sh - Verify DPLA ingestion scripts work correctly
#
# This test suite validates:
#   1. All scripts have valid bash syntax
#   2. All scripts source common.sh correctly
#   3. Environment variable defaults work on both platforms
#   4. Help/usage outputs work without errors
#   5. Cross-platform functions work correctly
#
# Usage:
#   ./scripts/tests/test-scripts.sh           # Run all tests
#   ./scripts/tests/test-scripts.sh --quick   # Syntax checks only
#   ./scripts/tests/test-scripts.sh --verbose # Show all output
#

set -euo pipefail

# Get the directory containing this test script
TEST_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
SCRIPTS_DIR="$(dirname "$TEST_DIR")"
I3_HOME="$(dirname "$SCRIPTS_DIR")"

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m'

# Counters
TESTS_RUN=0
TESTS_PASSED=0
TESTS_FAILED=0
TESTS_SKIPPED=0

# Options
QUICK_MODE=false
VERBOSE=false

# Parse arguments
while [[ $# -gt 0 ]]; do
    case $1 in
        --quick) QUICK_MODE=true; shift ;;
        --verbose|-v) VERBOSE=true; shift ;;
        --help|-h)
            echo "Usage: $0 [--quick] [--verbose]"
            echo "  --quick    Only run syntax checks"
            echo "  --verbose  Show detailed output"
            exit 0
            ;;
        *) echo "Unknown option: $1"; exit 1 ;;
    esac
done

# =============================================================================
# Test Framework Functions
# =============================================================================

log_test() {
    echo -e "${BLUE}[TEST]${NC} $1"
}

log_pass() {
    echo -e "${GREEN}[PASS]${NC} $1"
    TESTS_PASSED=$((TESTS_PASSED + 1))
}

log_fail() {
    echo -e "${RED}[FAIL]${NC} $1"
    TESTS_FAILED=$((TESTS_FAILED + 1))
}

log_skip() {
    echo -e "${YELLOW}[SKIP]${NC} $1"
    TESTS_SKIPPED=$((TESTS_SKIPPED + 1))
}

log_info() {
    [[ "$VERBOSE" == "true" ]] && echo -e "${YELLOW}[INFO]${NC} $1"
}

run_test() {
    local name="$1"
    local cmd="$2"
    TESTS_RUN=$((TESTS_RUN + 1))
    
    log_test "$name"
    
    if eval "$cmd" >/dev/null 2>&1; then
        log_pass "$name"
        return 0
    else
        log_fail "$name"
        if [[ "$VERBOSE" == "true" ]]; then
            echo "  Command: $cmd"
            eval "$cmd" 2>&1 | sed 's/^/  /'
        fi
        return 1
    fi
}

assert_equals() {
    local expected="$1"
    local actual="$2"
    local name="${3:-assertion}"
    TESTS_RUN=$((TESTS_RUN + 1))
    
    if [[ "$expected" == "$actual" ]]; then
        log_pass "$name"
        return 0
    else
        log_fail "$name: expected '$expected', got '$actual'"
        return 1
    fi
}

assert_contains() {
    local haystack="$1"
    local needle="$2"
    local name="${3:-assertion}"
    TESTS_RUN=$((TESTS_RUN + 1))
    
    if [[ "$haystack" == *"$needle"* ]]; then
        log_pass "$name"
        return 0
    else
        log_fail "$name: '$haystack' does not contain '$needle'"
        return 1
    fi
}

assert_file_exists() {
    local file="$1"
    local name="${2:-file exists: $file}"
    TESTS_RUN=$((TESTS_RUN + 1))
    
    if [[ -f "$file" ]]; then
        log_pass "$name"
        return 0
    else
        log_fail "$name"
        return 1
    fi
}

# =============================================================================
# Test: common.sh exists and is valid
# =============================================================================

test_common_sh() {
    echo ""
    echo "=========================================="
    echo "  Testing common.sh"
    echo "=========================================="
    
    local common_sh="$SCRIPTS_DIR/common.sh"
    
    # Test file exists
    assert_file_exists "$common_sh" "common.sh exists"
    
    # Test syntax is valid
    run_test "common.sh has valid syntax" "bash -n '$common_sh'"
    
    # Test it can be sourced
    run_test "common.sh can be sourced" "source '$common_sh'"
    
    # Test platform detection works
    if source "$common_sh" 2>/dev/null; then
        TESTS_RUN=$((TESTS_RUN + 1))
        if [[ -n "${PLATFORM:-}" ]]; then
            log_pass "PLATFORM is set: $PLATFORM"
        else
            log_fail "PLATFORM is not set after sourcing common.sh"
        fi
        
        # Test sed_i function exists
        TESTS_RUN=$((TESTS_RUN + 1))
        if declare -f sed_i >/dev/null 2>&1; then
            log_pass "sed_i function is defined"
        else
            log_fail "sed_i function is not defined"
        fi
        
        # Test get_script_dir function exists
        TESTS_RUN=$((TESTS_RUN + 1))
        if declare -f get_script_dir >/dev/null 2>&1; then
            log_pass "get_script_dir function is defined"
        else
            log_fail "get_script_dir function is not defined"
        fi
    fi
}

# =============================================================================
# Test: caller-set DPLA_DATA / I3_CONF / SPARK_MASTER win over .env
# =============================================================================

test_env_precedence() {
    echo ""
    echo "=========================================="
    echo "  Testing .env precedence in common.sh"
    echo "=========================================="

    local common_sh="$SCRIPTS_DIR/common.sh"
    local tmpdir
    tmpdir=$(mktemp -d)
    cat > "$tmpdir/.env" <<'EOF'
DPLA_DATA=/from-dotenv/data
I3_CONF=/from-dotenv/i3.conf
SPARK_MASTER=local[2]
SLACK_CHANNEL=from-dotenv
EOF

    run_test "Caller DPLA_DATA/I3_CONF/SPARK_MASTER beat .env" \
        "env -i HOME=\"\$HOME\" PATH=\"\$PATH\" I3_HOME='$tmpdir' DPLA_DATA='/from caller/data' I3_CONF=/from-caller/i3.conf SPARK_MASTER='local[6]' \
         bash -c 'source \"$common_sh\" && [ \"\$DPLA_DATA\" = \"/from caller/data\" ] && [ \"\$I3_CONF\" = /from-caller/i3.conf ] && [ \"\$SPARK_MASTER\" = \"local[6]\" ]'"

    run_test ".env applies when the caller sets nothing" \
        "env -i HOME=\"\$HOME\" PATH=\"\$PATH\" I3_HOME='$tmpdir' \
         bash -c 'source \"$common_sh\" && [ \"\$DPLA_DATA\" = /from-dotenv/data ] && [ \"\$I3_CONF\" = /from-dotenv/i3.conf ] && [ \"\$SPARK_MASTER\" = \"local[2]\" ]'"

    run_test ".env still wins for other variables" \
        "env -i HOME=\"\$HOME\" PATH=\"\$PATH\" I3_HOME='$tmpdir' SLACK_CHANNEL=from-caller \
         bash -c 'source \"$common_sh\" && [ \"\$SLACK_CHANNEL\" = from-dotenv ]'"

    rm -rf "$tmpdir"
}

# =============================================================================
# Test: resolve_file_delivery (common.sh) reads the resolver's output
# =============================================================================
# A stub venv/bin/python stands in for resolve_file_delivery.py and prints
# whatever STUB_OUT / STUB_RC say, so this checks only the shell wrapper:
# exit codes, the variables it sets, and HARVEST_CONF / temp-file handling.

test_resolve_file_delivery_shell() {
    echo ""
    echo "=========================================="
    echo "  Testing resolve_file_delivery (common.sh)"
    echo "=========================================="

    local common_sh="$SCRIPTS_DIR/common.sh"
    local tmpdir
    tmpdir=$(mktemp -d)
    mkdir -p "$tmpdir/venv/bin"
    cat > "$tmpdir/venv/bin/python" <<'EOF'
#!/usr/bin/env bash
# Write the out-conf like the real resolver does on RESULT=ok.
while [ $# -gt 0 ]; do [ "$1" = "--out-conf" ] && out="$2"; shift; done
printf '%b' "$STUB_OUT"
case "$STUB_OUT" in *RESULT=ok*) echo resolved > "$out" ;; esac
exit "${STUB_RC:-0}"
EOF
    chmod +x "$tmpdir/venv/bin/python"
    cat > "$tmpdir/i3.conf" <<'EOF'
ohio.harvest.type = "file"
ohio.harvest.endpoint = "s3://dpla-hub-ohio/"
gpo.harvest.type = "localoai"
EOF
    local base="env -i HOME=\"\$HOME\" PATH=\"\$PATH\" I3_HOME='$tmpdir' I3_CONF='$tmpdir/i3.conf' TMPDIR='$tmpdir'"

    run_test "resolve_file_delivery: ok sets HARVEST_CONF to the resolved copy" \
        "$base STUB_OUT='RESULT=ok\nDELIVERY=s3://dpla-hub-ohio/2026-11-02/\nCURRENT_MONTH=no\n' \
         bash -c 'source \"$common_sh\" && resolve_file_delivery ohio && [ \"\$HARVEST_CONF\" != \"\$I3_CONF\" ] && [[ \"\$HARVEST_CONF\" == *.conf ]] && [ \"\$(cat \"\$HARVEST_CONF\")\" = resolved ] && [ \"\$FILE_DELIVERY_URI\" = s3://dpla-hub-ohio/2026-11-02/ ] && [ \"\$FILE_DELIVERY_CURRENT\" = no ] && rm -f \"\$HARVEST_CONF\"'"

    run_test "resolve_file_delivery: already published returns 3, no temp conf left" \
        "$base STUB_OUT='RESULT=published\nDELIVERY=s3://dpla-hub-ohio/2026-09-16/\nLAST_SNAPSHOT=20260920_101010-ohio-MAP3_1.IndexRecord.jsonl\n' STUB_RC=3 \
         bash -c 'source \"$common_sh\"; rc=0; resolve_file_delivery ohio || rc=\$?; [ \$rc -eq 3 ] && [ \"\$HARVEST_CONF\" = \"\$I3_CONF\" ] && [ -n \"\$FILE_DELIVERY_LAST\" ] && ! ls \"$tmpdir\"/i3-ohio-conf.* >/dev/null 2>&1'"

    run_test "resolve_file_delivery: nothing to harvest returns 2 with the reason" \
        "$base STUB_OUT='RESULT=none\nREASON=no dated delivery in s3://dpla-hub-ohio/\n' STUB_RC=2 \
         bash -c 'source \"$common_sh\"; rc=0; resolve_file_delivery ohio || rc=\$?; [ \$rc -eq 2 ] && [ \"\$FILE_DELIVERY_REASON\" = \"no dated delivery in s3://dpla-hub-ohio/\" ]'"

    run_test "resolve_file_delivery: non-file hub is left alone" \
        "$base STUB_OUT='should not run' STUB_RC=9 \
         bash -c 'source \"$common_sh\" && resolve_file_delivery gpo && [ \"\$HARVEST_CONF\" = \"\$I3_CONF\" ] && [ -z \"\$FILE_DELIVERY_RESULT\" ]'"

    run_test "resolve_file_delivery: no RESULT line is an error" \
        "$base STUB_OUT='' STUB_RC=0 \
         bash -c 'source \"$common_sh\"; rc=0; resolve_file_delivery ohio || rc=\$?; [ \$rc -eq 1 ]'"

    # write_delivery_marker: copies the harvest manifest's Endpoint into the
    # JSONL snapshot as _DELIVERY (s3:// only).
    mkdir -p "$tmpdir/h-file" "$tmpdir/h-oai" "$tmpdir/h-local" "$tmpdir/j1" "$tmpdir/j2" "$tmpdir/j3"
    printf 'Activity: Harvest\nEndpoint: s3://dpla-hub-nypl/nypl-20260820.zip\nRecord count: 5\n' > "$tmpdir/h-file/_MANIFEST"
    printf 'Activity: Harvest\nRecord count: 5\n' > "$tmpdir/h-oai/_MANIFEST"
    printf 'Activity: Harvest\nEndpoint: /mnt/data/ct/originalRecords/\n' > "$tmpdir/h-local/_MANIFEST"

    run_test "write_delivery_marker: writes the s3 delivery into the snapshot" \
        "$base bash -c 'source \"$common_sh\" && write_delivery_marker \"$tmpdir/h-file\" \"$tmpdir/j1\" && [ \"\$(cat \"$tmpdir/j1/_DELIVERY\")\" = s3://dpla-hub-nypl/nypl-20260820.zip ]'"

    run_test "write_delivery_marker: nothing for harvests without an s3 Endpoint" \
        "$base bash -c 'source \"$common_sh\" && write_delivery_marker \"$tmpdir/h-oai\" \"$tmpdir/j2\" && write_delivery_marker \"$tmpdir/h-local\" \"$tmpdir/j3\" && write_delivery_marker \"$tmpdir/missing\" \"$tmpdir/j3\" && [ ! -e \"$tmpdir/j2/_DELIVERY\" ] && [ ! -e \"$tmpdir/j3/_DELIVERY\" ]'"

    # harvest_tally_note: the Primo harvester's tally, as a Slack phrase.
    mkdir -p "$tmpdir/h-tally" "$tmpdir/h-unverified"
    printf 'Activity: Harvest\nRecord count: 1051518\nPublished total: 972059\nHarvested of published: 971958\nTally gap: 101\nTally gap percent: 0.010\nMerged records: 79560\n' > "$tmpdir/h-tally/_MANIFEST"
    printf 'Activity: Harvest\nRecord count: 10\nHarvested of published: 10\nTally gap: not verified\n' > "$tmpdir/h-unverified/_MANIFEST"

    run_test "harvest_tally_note: reports the gap against the published total" \
        "$base bash -c 'source \"$common_sh\" && [ \"\$(harvest_tally_note \"$tmpdir/h-tally/_MANIFEST\")\" = \"; 971958 of 972059 published, 101 short (0.010%)\" ]'"

    run_test "harvest_tally_note: says when the total was not verified" \
        "$base bash -c 'source \"$common_sh\" && [ \"\$(harvest_tally_note \"$tmpdir/h-unverified/_MANIFEST\")\" = \"; published total not verified\" ]'"

    run_test "harvest_tally_note: nothing for a harvest with no tally or no manifest" \
        "$base bash -c 'source \"$common_sh\" && [ -z \"\$(harvest_tally_note \"$tmpdir/h-oai/_MANIFEST\")\" ] && [ -z \"\$(harvest_tally_note \"$tmpdir/missing/_MANIFEST\")\" ]'"

    rm -rf "$tmpdir"
}

# =============================================================================
# Test: All scripts have valid bash syntax
# =============================================================================

test_syntax() {
    echo ""
    echo "=========================================="
    echo "  Testing Script Syntax"
    echo "=========================================="
    
    # Scripts in root and subfolders (relative to SCRIPTS_DIR)
    local scripts=(
        "auto-ingest.sh"
        "batch-ingest.sh"
        "enrich.sh"
        "harvest.sh"
        "discover.sh"
        "ingest.sh"
        "jsonl.sh"
        "mapping.sh"
        "cleanup-box.sh"
        "prune-hub-data.sh"
        "remap.sh"
        "s3-sync.sh"
        "communication/notify-harvest-failure.sh"
        "communication/schedule.sh"
        "communication/send-ingest-email.sh"
        "delete/delete-by-id.sh"
        "delete/delete-from-jsonl.sh"
        "harvest/community-webs-export.sh"
        "harvest/community-webs-ingest.sh"
        "harvest/fix-si.sh"
        "harvest/harvest-va.sh"
        "harvest/nara-ingest.sh"
        "harvest/tn-delta-ingest.sh"
        "status/check-jsonl-sync.sh"
        "status/ingest-status.sh"
        "status/monitor-pipeline.sh"
    )
    
    for script in "${scripts[@]}"; do
        local script_path="$SCRIPTS_DIR/$script"
        if [[ -f "$script_path" ]]; then
            run_test "Syntax: $script" "bash -n '$script_path'"
        else
            TESTS_RUN=$((TESTS_RUN + 1))
            log_fail "Syntax: $script (file not found)"
        fi
    done
}

# =============================================================================
# Test: Python script syntax
# =============================================================================

test_python_syntax() {
    echo ""
    echo "=========================================="
    echo "  Testing Python Script Syntax"
    echo "=========================================="

    local scripts=(
        "generate_hub_stats.py"
        "generate_tag_sitemap.py"
        "export_item_attribution.py"
        "curated_membership.py"
    )

    for script in "${scripts[@]}"; do
        local script_path="$SCRIPTS_DIR/$script"
        if [[ -f "$script_path" ]]; then
            run_test "Python syntax: $script" "python3 -m py_compile '$script_path'"
        else
            TESTS_RUN=$((TESTS_RUN + 1))
            log_fail "Python syntax: $script (file not found)"
        fi
    done
}

# =============================================================================
# Test: Scripts source common.sh
# =============================================================================

test_common_sourcing() {
    echo ""
    echo "=========================================="
    echo "  Testing common.sh Sourcing"
    echo "=========================================="
    
    local common_sh="$SCRIPTS_DIR/common.sh"
    
    if [[ ! -f "$common_sh" ]]; then
        log_skip "common.sh not found - skipping sourcing tests"
        return
    fi
    
    # Root pipeline scripts and subfolder scripts that source common.sh
    local scripts=(
        "auto-ingest.sh"
        "batch-ingest.sh"
        "enrich.sh"
        "harvest.sh"
        "discover.sh"
        "ingest.sh"
        "jsonl.sh"
        "mapping.sh"
        "remap.sh"
        "communication/send-ingest-email.sh"
        "communication/schedule.sh"
        "delete/delete-by-id.sh"
        "delete/delete-from-jsonl.sh"
        "harvest/community-webs-export.sh"
        "harvest/community-webs-ingest.sh"
        "harvest/fix-si.sh"
        "harvest/harvest-va.sh"
        "harvest/nara-ingest.sh"
        "harvest/tn-delta-ingest.sh"
        "status/check-jsonl-sync.sh"
    )
    
    for script in "${scripts[@]}"; do
        local script_path="$SCRIPTS_DIR/$script"
        TESTS_RUN=$((TESTS_RUN + 1))
        
        if [[ ! -f "$script_path" ]]; then
            log_skip "Sourcing: $script (file not found)"
            continue
        fi
        
        # Accept source "$SCRIPTS_ROOT/common.sh" or source "$SCRIPT_DIR/../common.sh" or similar
        if grep -q 'source.*common\.sh\|\..*common\.sh' "$script_path" 2>/dev/null; then
            log_pass "Sourcing: $script sources common.sh"
        else
            log_fail "Sourcing: $script does not source common.sh"
        fi
    done
}

# =============================================================================
# Test: Help/Usage outputs work
# =============================================================================

test_help_outputs() {
    echo ""
    echo "=========================================="
    echo "  Testing Help/Usage Outputs"
    echo "=========================================="
    
    if [[ "$QUICK_MODE" == "true" ]]; then
        log_skip "Help tests (quick mode)"
        return
    fi
    
    # Scripts that should support --help (paths relative to SCRIPTS_DIR)
    local scripts_with_help=(
        "auto-ingest.sh"
        "batch-ingest.sh"
        "delete/delete-by-id.sh"
        "delete/delete-from-jsonl.sh"
        "ingest.sh"
        "harvest/nara-ingest.sh"
        "harvest/tn-delta-ingest.sh"
        "communication/schedule.sh"
    )
    
    for script in "${scripts_with_help[@]}"; do
        local script_path="$SCRIPTS_DIR/$script"
        TESTS_RUN=$((TESTS_RUN + 1))
        
        if [[ ! -f "$script_path" ]]; then
            log_skip "Help: $script (file not found)"
            continue
        fi
        
        # Try --help (should exit 0 or 1, not crash)
        if "$script_path" --help >/dev/null 2>&1; then
            log_pass "Help: $script --help works"
        elif [[ $? -eq 1 ]]; then
            # Exit 1 is acceptable for help (some scripts do this)
            log_pass "Help: $script --help works (exit 1)"
        else
            log_fail "Help: $script --help failed"
        fi
    done
}

# =============================================================================
# Test: Cross-platform functions work
# =============================================================================

test_cross_platform() {
    echo ""
    echo "=========================================="
    echo "  Testing Cross-Platform Functions"
    echo "=========================================="
    
    local common_sh="$SCRIPTS_DIR/common.sh"
    
    if [[ ! -f "$common_sh" ]]; then
        log_skip "common.sh not found - skipping cross-platform tests"
        return
    fi
    
    # Source common.sh in a subshell to test functions
    (
        source "$common_sh"
        
        # Test sed_i with a temp file
        local tmpfile
        tmpfile=$(mktemp)
        echo "hello world" > "$tmpfile"
        
        if sed_i "s/world/universe/" "$tmpfile" 2>/dev/null; then
            if grep -q "hello universe" "$tmpfile"; then
                echo "PASS: sed_i works correctly"
            else
                echo "FAIL: sed_i did not modify file correctly"
                exit 1
            fi
        else
            echo "FAIL: sed_i command failed"
            exit 1
        fi
        
        rm -f "$tmpfile"
        
        # Test get_script_dir
        local dir
        dir=$(get_script_dir)
        if [[ -n "$dir" && -d "$dir" ]]; then
            echo "PASS: get_script_dir returned valid directory: $dir"
        else
            echo "FAIL: get_script_dir returned invalid: $dir"
            exit 1
        fi
    )
    
    local result=$?
    TESTS_RUN=$((TESTS_RUN + 1))
    if [[ $result -eq 0 ]]; then
        log_pass "Cross-platform functions work"
    else
        log_fail "Cross-platform functions failed"
    fi
}

# =============================================================================
# Test: Environment variable defaults
# =============================================================================

test_env_defaults() {
    echo ""
    echo "=========================================="
    echo "  Testing Environment Variable Defaults"
    echo "=========================================="
    
    local common_sh="$SCRIPTS_DIR/common.sh"
    
    if [[ ! -f "$common_sh" ]]; then
        log_skip "common.sh not found - skipping env tests"
        return
    fi
    
    # Test in a clean subshell with unset variables
    # Use bash explicitly to ensure clean environment
    bash -c "
        unset I3_HOME DPLA_DATA I3_CONF JAVA_HOME
        source '$common_sh'
        
        # I3_HOME should be set
        if [[ -n \"\${I3_HOME:-}\" ]]; then
            echo \"I3_HOME=\$I3_HOME\"
        else
            echo \"FAIL: I3_HOME not set\"
            exit 1
        fi
        
        # DPLA_DATA should be set
        if [[ -n \"\${DPLA_DATA:-}\" ]]; then
            echo \"DPLA_DATA=\$DPLA_DATA\"
        else
            echo \"FAIL: DPLA_DATA not set\"
            exit 1
        fi
        
        # PLATFORM should be set
        if [[ -n \"\${PLATFORM:-}\" ]]; then
            echo \"PLATFORM=\$PLATFORM\"
        else
            echo \"FAIL: PLATFORM not set\"
            exit 1
        fi
    "
    
    local result=$?
    TESTS_RUN=$((TESTS_RUN + 1))
    if [[ $result -eq 0 ]]; then
        log_pass "Environment defaults are set correctly"
    else
        log_fail "Environment defaults failed"
    fi
}

# =============================================================================
# Test: No hardcoded /Users/scott paths
# =============================================================================

test_no_hardcoded_paths() {
    echo ""
    echo "=========================================="
    echo "  Testing for Hardcoded Paths"
    echo "=========================================="
    
    local scripts=(
        "auto-ingest.sh"
        "batch-ingest.sh"
        "enrich.sh"
        "harvest.sh"
        "discover.sh"
        "ingest.sh"
        "jsonl.sh"
        "mapping.sh"
        "remap.sh"
        "s3-sync.sh"
    )
    
    for script in "${scripts[@]}"; do
        local script_path="$SCRIPTS_DIR/$script"
        TESTS_RUN=$((TESTS_RUN + 1))
        
        if [[ ! -f "$script_path" ]]; then
            log_skip "Hardcoded paths: $script (file not found)"
            continue
        fi
        
        # Check for hardcoded /Users/scott (excluding comments)
        if grep -v '^[[:space:]]*#' "$script_path" | grep -q '/Users/scott' 2>/dev/null; then
            log_fail "Hardcoded paths: $script contains /Users/scott"
            if [[ "$VERBOSE" == "true" ]]; then
                grep -n '/Users/scott' "$script_path" | head -5 | sed 's/^/  /'
            fi
        else
            log_pass "Hardcoded paths: $script is clean"
        fi
    done
}

# =============================================================================
# Test: run_entry and kill_tree functions exist in common.sh
# =============================================================================

test_common_functions() {
    echo ""
    echo "=========================================="
    echo "  Testing common.sh Functions"
    echo "=========================================="
    
    local common_sh="$SCRIPTS_DIR/common.sh"
    
    if [[ ! -f "$common_sh" ]]; then
        log_skip "common.sh not found - skipping function tests"
        return
    fi
    
    # Source common.sh in a subshell
    (
        source "$common_sh"
        
        # Test kill_tree exists
        if declare -f kill_tree >/dev/null 2>&1; then
            echo "PASS: kill_tree"
        else
            echo "FAIL: kill_tree not defined"
            exit 1
        fi
        
        # Test run_entry exists
        if declare -f run_entry >/dev/null 2>&1; then
            echo "PASS: run_entry"
        else
            echo "FAIL: run_entry not defined"
            exit 1
        fi
        
        # Test run_ingest_remap exists
        if declare -f run_ingest_remap >/dev/null 2>&1; then
            echo "PASS: run_ingest_remap"
        else
            echo "FAIL: run_ingest_remap not defined"
            exit 1
        fi
        
        # Test find_latest_data exists
        if declare -f find_latest_data >/dev/null 2>&1; then
            echo "PASS: find_latest_data"
        else
            echo "FAIL: find_latest_data not defined"
            exit 1
        fi
    )
    
    local result=$?
    TESTS_RUN=$((TESTS_RUN + 1))
    if [[ $result -eq 0 ]]; then
        log_pass "common.sh has kill_tree, run_entry, run_ingest_remap, find_latest_data"
    else
        log_fail "common.sh missing required functions"
    fi

    # slack_mirror / slack_notify: mirror to SLACK_MIRROR_WEBHOOK (stubbed curl).
    local stubdir
    stubdir=$(mktemp -d)
    cat > "$stubdir/curl" <<'STUB'
#!/usr/bin/env bash
printf '%s\n' "$@" >> "$CURL_LOG"
echo '{"ok":true}'
STUB
    chmod +x "$stubdir/curl"

    run_test "slack_notify mirrors to SLACK_MIRROR_WEBHOOK without a bot token" \
        "rm -f '$stubdir/log'; env -u SLACK_BOT_TOKEN -u SLACK_TOKEN PATH='$stubdir':\"\$PATH\" CURL_LOG='$stubdir/log' I3_HOME='$stubdir' SLACK_MIRROR_WEBHOOK=https://hooks.example/mirror \
         bash -c 'source \"$common_sh\" && slack_notify \"line1\\nline2\"' && grep -q '^https://hooks.example/mirror\$' '$stubdir/log' && grep -q 'line1' '$stubdir/log' && ! grep -q 'chat.postMessage' '$stubdir/log'"

    run_test "slack_notify posts to both primary and mirror when both are set" \
        "rm -f '$stubdir/log'; env PATH='$stubdir':\"\$PATH\" CURL_LOG='$stubdir/log' I3_HOME='$stubdir' SLACK_BOT_TOKEN=xoxb-test SLACK_MIRROR_WEBHOOK=https://hooks.example/mirror \
         bash -c 'source \"$common_sh\" && slack_notify hello' && grep -q '^https://hooks.example/mirror\$' '$stubdir/log' && grep -q 'chat.postMessage' '$stubdir/log'"

    run_test "slack_notify does not call the mirror when SLACK_MIRROR_WEBHOOK is unset" \
        "rm -f '$stubdir/log'; env -u SLACK_MIRROR_WEBHOOK PATH='$stubdir':\"\$PATH\" CURL_LOG='$stubdir/log' I3_HOME='$stubdir' SLACK_BOT_TOKEN=xoxb-test \
         bash -c 'source \"$common_sh\" && slack_notify hello' && grep -q 'chat.postMessage' '$stubdir/log' && ! grep -q 'hooks.example' '$stubdir/log'"

    run_test "slack_mirror strips mentions but keeps links" \
        "rm -f '$stubdir/log'; env PATH='$stubdir':\"\$PATH\" CURL_LOG='$stubdir/log' I3_HOME='$stubdir' SLACK_MIRROR_WEBHOOK=https://hooks.example/mirror \
         bash -c 'source \"$common_sh\" && slack_mirror \"<!here> <@U0ABC123> <!subteam^S0GRP123> <!subteam^S0GRP456|@ops> done <https://example.org|link>\"' && grep -q ': \\\"done <https://example.org|link>\\\"' '$stubdir/log' && ! grep -q -e '!here' -e 'U0ABC123' -e subteam '$stubdir/log'"

    run_test "slack_notify also posts a converted card to TEAMS_MIRROR_WEBHOOK" \
        "rm -f '$stubdir/log'; env -u SLACK_BOT_TOKEN -u SLACK_TOKEN -u SLACK_MIRROR_WEBHOOK PATH='$stubdir':\"\$PATH\" CURL_LOG='$stubdir/log' I3_HOME='$stubdir' TEAMS_MIRROR_WEBHOOK=https://teams.example/hook \
         bash -c 'source \"$common_sh\" && slack_notify \":x: *failed* for \\\`hub\\\`\"' && grep -q '^https://teams.example/hook\$' '$stubdir/log' && grep -q 'AdaptiveCard' '$stubdir/log' && grep -q '\*\*failed\*\* for hub' '$stubdir/log'"

    run_test "slack_notify does not call Teams when TEAMS_MIRROR_WEBHOOK is unset" \
        "rm -f '$stubdir/log'; env -u TEAMS_MIRROR_WEBHOOK PATH='$stubdir':\"\$PATH\" CURL_LOG='$stubdir/log' I3_HOME='$stubdir' SLACK_BOT_TOKEN=xoxb-test \
         bash -c 'source \"$common_sh\" && slack_notify hello' && ! grep -q 'AdaptiveCard' '$stubdir/log'"

    # slack_notify_resilient (ingest.sh) retries a failed primary post once. The
    # retry must not send the mirrors a second time.
    cat > "$stubdir/curl" <<'STUB'
#!/usr/bin/env bash
printf '%s\n' "$@" >> "$CURL_LOG"
case "$*" in
    # Reject the first chat.postMessage (this call is already in the log).
    *chat.postMessage*) [ "$(grep -c chat.postMessage "$CURL_LOG")" -gt 1 ] && echo '{"ok":true}' || echo '{"ok":false}' ;;
    *) echo '{"ok":true}' ;;
esac
STUB
    chmod +x "$stubdir/curl"
    # ingest.sh runs a pipeline when sourced, so lift just the function out of it.
    cat > "$stubdir/resilient.sh" <<'RUNNER'
#!/usr/bin/env bash
source "$1"
eval "$(awk '/^slack_notify_resilient\(\) \{/,/^\}/' "$2")"
sleep() { :; }   # skip the pause before the retry
slack_notify_resilient hello
RUNNER

    run_test "slack_notify_resilient retries the primary post without re-sending the mirrors" \
        "rm -f '$stubdir/log'; env PATH='$stubdir':\"\$PATH\" CURL_LOG='$stubdir/log' I3_HOME='$stubdir' SLACK_BOT_TOKEN=xoxb-test SLACK_MIRROR_WEBHOOK=https://hooks.example/mirror TEAMS_MIRROR_WEBHOOK=https://teams.example/hook \
         bash '$stubdir/resilient.sh' '$common_sh' '$SCRIPTS_DIR/ingest.sh' \
         && [ \"\$(grep -c chat.postMessage '$stubdir/log')\" = 2 ] && [ \"\$(grep -cx 'https://hooks.example/mirror' '$stubdir/log')\" = 1 ] && [ \"\$(grep -cx 'https://teams.example/hook' '$stubdir/log')\" = 1 ]"

    rm -rf "$stubdir"
}

# =============================================================================
# Test: --output path convention (must be $DPLA_DATA, not $DPLA_DATA/$PROVIDER)
# =============================================================================

# A script's code without its comments, line for line (so line numbers still
# match the file). A # opens a comment at the start of a line or after
# whitespace, unless it sits inside quotes. Quoting is tracked within a line
# only: a string or heredoc that spans lines is read as code.
code_of() {
    awk -v sq="'" '{
        out = ""; quote = ""; n = length($0)
        for (i = 1; i <= n; i++) {
            c = substr($0, i, 1)
            if (c == "\\" && quote != sq) { out = out c substr($0, i + 1, 1); i++; continue }
            if (quote == "") {
                if (c == "#" && (i == 1 || substr($0, i - 1, 1) ~ /[ \t]/)) break
                if (c == "\"" || c == sq) quote = c
            } else if (c == quote) quote = ""
            out = out c
        }
        print out
    }' "$1"
}

test_output_path_convention() {
    echo ""
    echo "=========================================="
    echo "  Testing --output Path Convention"
    echo "=========================================="
    
    # These scripts must use OUTPUT="$DPLA_DATA" (not $DPLA_DATA/$PROVIDER)
    local scripts=(
        "mapping.sh"
        "enrich.sh"
        "harvest.sh"
        "discover.sh"
        "remap.sh"
        "jsonl.sh"
    )
    
    for script in "${scripts[@]}"; do
        local script_path="$SCRIPTS_DIR/$script"
        TESTS_RUN=$((TESTS_RUN + 1))
        
        if [[ ! -f "$script_path" ]]; then
            log_skip "Output path: $script (file not found)"
            continue
        fi
        
        # Check for the WRONG pattern: OUTPUT="$DPLA_DATA/$PROVIDER", or the
        # same thing handed straight to the entry point as --output=.
        # Either spelling of the root ($DPLA_DATA, ${DPLA_DATA}) followed by
        # exactly $PROVIDER/$HUB or ${PROVIDER}/${HUB} -- not a longer name
        # that merely starts with one. The root must open the value (after an
        # optional quote), so a later assignment on the same line that names
        # the wrong form does not fail the check; code_of keeps comments out.
        local quote="[\"']?"
        local wrong_output='(OUTPUT[A-Z_]*=|--output=)'"$quote"'\$(DPLA_DATA|\{DPLA_DATA\})/\$(\{(PROVIDER|HUB)\}|(PROVIDER|HUB)([^A-Za-z0-9_]|$))'
        if code_of "$script_path" | grep -Eq "$wrong_output" 2>/dev/null; then
            log_fail "Output path: $script has OUTPUT=\$DPLA_DATA/\$PROVIDER (should be \$DPLA_DATA)"
            if [[ "$VERBOSE" == "true" ]]; then
                code_of "$script_path" | grep -En "$wrong_output" | head -3 | sed 's/^/  /'
            fi
        else
            log_pass "Output path: $script uses correct convention"
        fi
    done

    # ingest.sh: HarvestEntry and IngestRemap must receive --output=$DPLA_DATA (not HARVEST_DIR/PROVIDER_DATA)
    local ingest_sh="$SCRIPTS_DIR/ingest.sh"
    TESTS_RUN=$((TESTS_RUN + 1))
    if [[ -f "$ingest_sh" ]]; then
        local fail=0
        if code_of "$ingest_sh" | grep -Eq -e "--output=[\"']?"'\$?\{?HARVEST_DIR' 2>/dev/null; then
            log_fail "Output path: ingest.sh harvest uses --output=\$HARVEST_DIR (should be \$DPLA_DATA)"
            fail=1
        fi
        if code_of "$ingest_sh" | grep 'run_ingest_remap' | grep -q '\$PROVIDER_DATA' 2>/dev/null; then
            log_fail "Output path: ingest.sh remap passes \$PROVIDER_DATA as output (should be \$DPLA_DATA)"
            fail=1
        fi
        if [[ $fail -eq 0 ]]; then
            log_pass "Output path: ingest.sh uses correct convention (\$DPLA_DATA for harvest and remap)"
        fi
    else
        log_skip "Output path: ingest.sh (file not found)"
    fi
}

# =============================================================================
# Test: jsonl.sh has lock mechanism
# =============================================================================

test_jsonl_lock_mechanism() {
    echo ""
    echo "=========================================="
    echo "  Testing jsonl.sh Lock Mechanism"
    echo "=========================================="
    
    local jsonl_sh="$SCRIPTS_DIR/jsonl.sh"
    
    if [[ ! -f "$jsonl_sh" ]]; then
        log_skip "jsonl.sh not found"
        return
    fi
    
    # Check for LOCK_FILE variable
    TESTS_RUN=$((TESTS_RUN + 1))
    if grep -q 'LOCK_FILE=' "$jsonl_sh" 2>/dev/null; then
        log_pass "jsonl.sh has LOCK_FILE variable"
    else
        log_fail "jsonl.sh missing LOCK_FILE variable"
    fi
    
    # Check for cleanup trap
    TESTS_RUN=$((TESTS_RUN + 1))
    if grep -q 'trap cleanup EXIT' "$jsonl_sh" 2>/dev/null; then
        log_pass "jsonl.sh has cleanup trap"
    else
        log_fail "jsonl.sh missing cleanup trap"
    fi
    
    # Check for kill_tree usage
    TESTS_RUN=$((TESTS_RUN + 1))
    if grep -q 'kill_tree' "$jsonl_sh" 2>/dev/null; then
        log_pass "jsonl.sh uses kill_tree"
    else
        log_fail "jsonl.sh missing kill_tree usage"
    fi
}

# =============================================================================
# Test: Scripts use run_entry instead of raw sbt
# =============================================================================

test_scripts_use_run_entry() {
    echo ""
    echo "=========================================="
    echo "  Testing Scripts Use run_entry"
    echo "=========================================="
    
    # These scripts should use run_entry (not raw sbt invocation)
    local scripts=(
        "mapping.sh"
        "enrich.sh"
        "harvest.sh"
        "discover.sh"
        "jsonl.sh"
        "harvest/tn-delta-ingest.sh"
    )
    
    for script in "${scripts[@]}"; do
        local script_path="$SCRIPTS_DIR/$script"
        TESTS_RUN=$((TESTS_RUN + 1))
        
        if [[ ! -f "$script_path" ]]; then
            log_skip "run_entry: $script (file not found)"
            continue
        fi
        
        if grep -q 'run_entry' "$script_path" 2>/dev/null; then
            log_pass "run_entry: $script uses run_entry"
        else
            log_fail "run_entry: $script does not use run_entry"
        fi
    done
    
    # remap.sh should use run_ingest_remap (which calls run_entry internally)
    TESTS_RUN=$((TESTS_RUN + 1))
    if [[ -f "$SCRIPTS_DIR/remap.sh" ]]; then
        if grep -q 'run_ingest_remap' "$SCRIPTS_DIR/remap.sh" 2>/dev/null; then
            log_pass "run_entry: remap.sh uses run_ingest_remap"
        else
            log_fail "run_entry: remap.sh does not use run_ingest_remap"
        fi
    else
        log_skip "run_entry: remap.sh (file not found)"
    fi
}

# =============================================================================
# Test: Referenced script paths exist (callers/docs reference these; no invocation)
# =============================================================================

test_referenced_script_paths() {
    echo ""
    echo "=========================================="
    echo "  Referenced Script Paths Exist"
    echo "=========================================="
    
    # Paths referenced by HarvestExecutor, orchestrator, docs, skills (relative to SCRIPTS_DIR)
    local paths=(
        "common.sh"
        "ingest.sh"
        "harvest.sh"
        "discover.sh"
        "remap.sh"
        "mapping.sh"
        "enrich.sh"
        "jsonl.sh"
        "s3-sync.sh"
        "communication/notify-harvest-failure.sh"
        "communication/send-harvest-failure-email.py"
        "communication/send-ingest-email.sh"
        "communication/schedule.sh"
        "status/ingest-status.sh"
        "status/check-jsonl-sync.sh"
        "harvest/nara-ingest.sh"
        "harvest/tn-delta-ingest.sh"
        "harvest/community-webs-ingest.sh"
        "harvest/community-webs-export.sh"
        "harvest/fix-si.sh"
        "delete/delete-by-id.sh"
        "delete/delete-from-jsonl.sh"
    )
    
    for rel in "${paths[@]}"; do
        local script_path="$SCRIPTS_DIR/$rel"
        TESTS_RUN=$((TESTS_RUN + 1))
        if [[ -f "$script_path" ]]; then
            log_pass "Exists: $rel"
        else
            log_fail "Missing: $rel"
        fi
    done
}

# =============================================================================
# Test: Deleted NARA-specific scripts no longer exist
# =============================================================================

test_nara_scripts_deleted() {
    echo ""
    echo "=========================================="
    echo "  Testing NARA Scripts Deleted"
    echo "=========================================="
    
    TESTS_RUN=$((TESTS_RUN + 1))
    if [[ ! -f "$SCRIPTS_DIR/run-nara-jsonl.sh" ]]; then
        log_pass "run-nara-jsonl.sh is deleted"
    else
        log_fail "run-nara-jsonl.sh still exists (should be deleted)"
    fi
    
    TESTS_RUN=$((TESTS_RUN + 1))
    if [[ ! -f "$SCRIPTS_DIR/monitor-nara-jsonl.sh" ]]; then
        log_pass "monitor-nara-jsonl.sh is deleted"
    else
        log_fail "monitor-nara-jsonl.sh still exists (should be deleted)"
    fi
}

# =============================================================================
# Test: Community Webs DB export and validation
# =============================================================================

test_community_webs_export() {
    echo ""
    echo "=========================================="
    echo "  Testing Community Webs Export"
    echo "=========================================="

    if [[ "$QUICK_MODE" == "true" ]]; then
        log_skip "Community Webs export test (quick mode)"
        return
    fi

    require_cmd() {
        if ! command -v "$1" >/dev/null 2>&1; then
            log_skip "Community Webs export: $1 not found"
            return 1
        fi
        return 0
    }

    require_cmd sqlite3 || return
    require_cmd jq || return

    local export_script="$SCRIPTS_DIR/harvest/community-webs-export.sh"
    if [[ ! -f "$export_script" ]]; then
        log_skip "harvest/community-webs-export.sh not found"
        return
    fi

    # Create temp dir for test DB and output
    local tmpdir
    tmpdir=$(mktemp -d)
    trap "rm -rf '$tmpdir'" EXIT

    # Create minimal ait table with one row (schema from 20260204_dpla_export.db)
    local test_db="$tmpdir/test.db"
    sqlite3 "$test_db" <<'SQL'
CREATE TABLE ait (
    id, title, rights_statement, rights_free_text, image_data, image_mimetype,
    data_provider, preview, type, collection, subject, description, creator,
    date, coverage, language, relation, preview_image
);
INSERT INTO ait VALUES (
    'archive-it::seed:test123', 'Test Title', '', '', NULL, NULL,
    'Test Provider', 'https://example.com/preview', 'Archived Website', 'Test Collection',
    'Test subject', 'Test description', 'Test Creator', '2024', 'Test coverage',
    'English', '', 'https://example.com/image'
);
SQL

    # Export to temp output. I3_HOME points at the temp dir too: common.sh sources
    # $I3_HOME/.env, and the repo's .env would replace DPLA_DATA with the real data dir.
    local out_dir="$tmpdir/community-webs/originalRecords"
    mkdir -p "$out_dir"

    if ! I3_HOME="$tmpdir" DPLA_DATA="$tmpdir" "$export_script" --db="$test_db" --skip-validate 2>/dev/null; then
        local exit_code=$?
        TESTS_RUN=$((TESTS_RUN + 1))
        log_fail "Community Webs export: command failed (exit $exit_code): DPLA_DATA=$tmpdir $export_script --db=$test_db --skip-validate"
        return
    fi

    # Output goes to $DPLA_DATA/community-webs/originalRecords/<YYYYMMDD>/
    local datestamp
    datestamp=$(date +%Y%m%d)
    local zip_dir="$out_dir/$datestamp"
    local zip_count
    if [[ -d "$zip_dir" ]]; then
        zip_count=$(find "$zip_dir" -name "community-webs-*.zip" -type f 2>/dev/null | wc -l | tr -d ' ')
    else
        zip_count=0
    fi

    TESTS_RUN=$((TESTS_RUN + 1))
    if [[ "$zip_count" -ge 1 ]]; then
        log_pass "Community Webs export produces ZIP"
    else
        log_fail "Community Webs export: no ZIP found in $zip_dir"
    fi

    # Verify JSONL inside ZIP
    local zip_file
    zip_file=""
    if [[ -d "$zip_dir" ]]; then
        zip_file=$(find "$zip_dir" -name "community-webs-*.zip" -type f 2>/dev/null | head -1)
    fi
    if [[ -n "$zip_file" ]] && unzip -l "$zip_file" 2>/dev/null | grep -q "community-webs.jsonl"; then
        TESTS_RUN=$((TESTS_RUN + 1))
        log_pass "Community Webs ZIP contains community-webs.jsonl"
    else
        TESTS_RUN=$((TESTS_RUN + 1))
        log_fail "Community Webs ZIP missing community-webs.jsonl"
    fi

    # A re-export must replace the ZIP the harvester reads, not add a second one.
    # ZIP names carry a per-second timestamp, so wait one second to get a new name.
    local first_zip
    first_zip=$(find "$out_dir" -maxdepth 1 -type f -name "*.zip" -exec basename {} \; | head -1)
    sleep 1
    TESTS_RUN=$((TESTS_RUN + 1))
    if ! I3_HOME="$tmpdir" DPLA_DATA="$tmpdir" "$export_script" --db="$test_db" --skip-validate >/dev/null 2>&1; then
        log_fail "Community Webs re-export: command failed"
        return
    fi
    local top_zips top_zip
    top_zips=$(find "$out_dir" -maxdepth 1 -type f -name "*.zip" | wc -l | tr -d ' ')
    top_zip=$(find "$out_dir" -maxdepth 1 -type f -name "*.zip" -exec basename {} \; | head -1)
    if [[ "$top_zips" -eq 1 && -n "$first_zip" && "$top_zip" != "$first_zip" ]]; then
        log_pass "Community Webs re-export replaces the ZIP for harvest"
    else
        log_fail "Community Webs re-export: expected 1 new ZIP, found $top_zips (first: $first_zip, now: $top_zip)"
    fi
}

# =============================================================================
# Test: send-ingest-email.sh --yes flag
# =============================================================================

test_curated_membership_parser() {
    echo ""
    echo "=========================================="
    echo "  Testing curated_membership.py parser"
    echo "=========================================="

    run_test "curated_membership parser" \
        "python3 '$TEST_DIR/test-curated-membership.py'"
}

test_send_email_yes_flag() {
    echo ""
    echo "=========================================="
    echo "  Testing send-ingest-email.sh --yes Flag"
    echo "=========================================="

    if [[ "$QUICK_MODE" == "true" ]]; then
        log_skip "send-ingest-email --yes test (quick mode)"
        return
    fi

    local script_path="$SCRIPTS_DIR/communication/send-ingest-email.sh"

    if [[ ! -f "$script_path" ]]; then
        log_skip "send-ingest-email.sh not found"
        return
    fi

    # Test 1: --yes flag is recognized (should fail with "No email configured" not "Unknown option")
    TESTS_RUN=$((TESTS_RUN + 1))
    if output=$("$script_path" --yes fakehub 2>&1); then
        log_fail "--yes flag: should fail for fakehub"
    elif echo "$output" | grep -q "Unknown option"; then
        log_fail "--yes flag: flag not recognized"
    elif echo "$output" | grep -q "No email configured\|Usage:"; then
        log_pass "--yes flag: flag recognized (fails on missing config as expected)"
    else
        log_fail "--yes flag: unexpected error"
    fi

    # Test 2: -y short flag is recognized
    TESTS_RUN=$((TESTS_RUN + 1))
    if output=$("$script_path" -y fakehub 2>&1); then
        log_fail "-y flag: should fail for fakehub"
    elif echo "$output" | grep -q "Unknown option"; then
        log_fail "-y flag: flag not recognized"
    elif echo "$output" | grep -q "No email configured\|Usage:"; then
        log_pass "-y flag: flag recognized (fails on missing config as expected)"
    else
        log_fail "-y flag: unexpected error"
    fi
}

# =============================================================================
# Test: Tailscale exit node configuration (static inspection of ingest.sh)
# =============================================================================

test_format_recipients() {
    echo ""
    echo "=========================================="
    echo "  Testing format_recipients"
    echo "=========================================="

    source "$SCRIPTS_DIR/common.sh" >/dev/null 2>&1

    local raw="Sela Constan-Wahl<a@getty.edu>,Alyssa Loera<b@getty.edu>,Teresa Soleau<c@getty.edu>"
    local want="Sela Constan-Wahl<a@getty.edu>, Alyssa Loera<b@getty.edu>, Teresa Soleau<c@getty.edu>"

    assert_equals "$want" "$(format_recipients "$raw")" \
        "format_recipients: adds a space after each comma"

    # Must not double-space a list that is already formatted, or the fix would
    # degrade every well-formed entry in i3.conf.
    assert_equals "$want" "$(format_recipients "$want")" \
        "format_recipients: idempotent on already-spaced input"

    assert_equals "a@x.org, b@y.org" "$(format_recipients "a@x.org ,  b@y.org")" \
        "format_recipients: collapses irregular spacing"

    assert_equals "solo@x.org" "$(format_recipients "solo@x.org")" \
        "format_recipients: leaves a single address untouched"

    assert_equals "" "$(format_recipients "")" \
        "format_recipients: empty input stays empty"
}

test_tailscale_exit_node() {
    echo ""
    echo "=========================================="
    echo "  Testing Tailscale Exit Node Configuration"
    echo "=========================================="

    local ingest_sh="$SCRIPTS_DIR/ingest.sh"

    if [[ ! -f "$ingest_sh" ]]; then
        log_skip "ingest.sh not found - skipping Tailscale tests"
        return
    fi

    local content
    content=$(< "$ingest_sh")

    # Test 1: njde maps to the expected Tailscale exit node IP
    TESTS_RUN=$((TESTS_RUN + 1))
    if grep -q 'njde.*TAILSCALE_EXIT_NODE.*100\.82\.233\.38' <<< "$content"; then
        log_pass "Tailscale: njde maps to exit node 100.82.233.38"
    else
        log_fail "Tailscale: njde exit node mapping not found in ingest.sh"
    fi

    # Test 2: getty maps to the expected Tailscale exit node IP
    TESTS_RUN=$((TESTS_RUN + 1))
    if grep -q 'getty.*TAILSCALE_EXIT_NODE.*100\.82\.233\.38' <<< "$content"; then
        log_pass "Tailscale: getty maps to exit node 100.82.233.38"
    else
        log_fail "Tailscale: getty exit node mapping not found in ingest.sh"
    fi

    # Test 2: require_command tailscale is called (install guard present)
    TESTS_RUN=$((TESTS_RUN + 1))
    if grep -q 'require_command tailscale' <<< "$content"; then
        log_pass "Tailscale: require_command guard present"
    else
        log_fail "Tailscale: require_command tailscale not found — missing install check"
    fi

    # Test 3: EXIT trap clears the exit node before stop_heartbeat
    # Verify ordering within the trap body: Tailscale cleanup must precede stop_heartbeat.
    TESTS_RUN=$((TESTS_RUN + 1))
    local trap_block
    trap_block=$(awk "/^trap '/{found=1} found{print} /EXIT$/{found=0}" <<< "$content")
    if [[ -z "$trap_block" ]]; then
        log_fail "Tailscale: could not extract EXIT trap body from ingest.sh"
    else
        local ts_line hb_line
        ts_line=$(grep -n 'tailscale set --exit-node=' <<< "$trap_block" | head -1 | cut -d: -f1)
        hb_line=$(grep -n 'stop_heartbeat' <<< "$trap_block" | head -1 | cut -d: -f1)
        if [[ -n "$ts_line" && -n "$hb_line" && "$ts_line" -lt "$hb_line" ]]; then
            log_pass "Tailscale: EXIT trap clears exit node before stop_heartbeat"
        else
            log_fail "Tailscale: EXIT trap ordering wrong — Tailscale cleanup should precede stop_heartbeat (ts_line=$ts_line, hb_line=$hb_line)"
        fi
    fi

    # Test 4: NeedsLogin state triggers a die with re-auth instructions
    TESTS_RUN=$((TESTS_RUN + 1))
    if grep -q 'NeedsLogin' <<< "$content" && grep -q 'tailscale up --auth-key' <<< "$content"; then
        log_pass "Tailscale: NeedsLogin detection and re-auth instructions present"
    else
        log_fail "Tailscale: NeedsLogin handling or re-auth instructions missing"
    fi

    # Test 5: Post-harvest cleanup block clears exit node (not just the EXIT trap)
    TESTS_RUN=$((TESTS_RUN + 1))
    # Count occurrences of exit-node clear — trap + post-harvest = at least 2
    local clear_count
    clear_count=$(grep -c 'tailscale set --exit-node=' <<< "$content" || echo 0)
    if [[ "$clear_count" -ge 2 ]]; then
        log_pass "Tailscale: exit node cleared in both EXIT trap and post-harvest block"
    else
        log_fail "Tailscale: expected ≥2 exit node clear calls (trap + post-harvest), found $clear_count"
    fi

    # Test 6: All tailscale set calls use sudo (required — ec2-user lacks operator privilege)
    TESTS_RUN=$((TESTS_RUN + 1))
    local ts_set_total ts_set_with_sudo
    ts_set_total=$(grep -c 'tailscale set' <<< "$content" || echo 0)
    ts_set_with_sudo=$(grep -c 'sudo tailscale set' <<< "$content" || echo 0)
    if [[ "$ts_set_total" -gt 0 && "$ts_set_total" -eq "$ts_set_with_sudo" ]]; then
        log_pass "Tailscale: all tailscale set calls use sudo ($ts_set_with_sudo/$ts_set_total)"
    else
        log_fail "Tailscale: $((ts_set_total - ts_set_with_sudo)) of $ts_set_total tailscale set calls missing sudo"
    fi

    # Test 7: waits for the exit node in the peer list before setting it
    # ("Running" can come before the netmap: "no node found in netmap")
    TESTS_RUN=$((TESTS_RUN + 1))
    local peer_line set_line
    peer_line=$(grep -n "_ts_peer\" != \"yes\"" <<< "$content" | head -1 | cut -d: -f1)
    set_line=$(grep -n 'sudo tailscale set --exit-node="\$TAILSCALE_EXIT_NODE"' <<< "$content" | head -1 | cut -d: -f1)
    if [[ -n "$peer_line" && -n "$set_line" && "$peer_line" -lt "$set_line" ]]; then
        log_pass "Tailscale: waits for the exit node in the peer list before setting it"
    else
        log_fail "Tailscale: no peer-list wait before setting the exit node (wait=$peer_line, set=$set_line)"
    fi

    # Test 8: the peer check finds the exit node in tailscale status JSON
    TESTS_RUN=$((TESTS_RUN + 1))
    local peer_py found missing
    peer_py=$(grep -o "import json,sys; ip=sys.argv\[1\].*else '')" <<< "$content" | head -1)
    found=$(printf '%s' '{"Peer":{"k1":{"TailscaleIPs":["100.1.1.1"]},"k2":{"TailscaleIPs":["100.82.233.38","fd7a::1"]}}}' \
        | python3 -c "$peer_py" 100.82.233.38 2>/dev/null || true)
    missing=$(printf '%s' '{"BackendState":"Running","Peer":null}' \
        | python3 -c "$peer_py" 100.82.233.38 2>/dev/null || true)
    if [[ -n "$peer_py" && "$found" == "yes" && -z "$missing" ]]; then
        log_pass "Tailscale: peer check finds the exit node, and not in an empty peer list"
    else
        log_fail "Tailscale: peer check wrong (found='$found', missing='$missing')"
    fi

    # Partner email: the Emailer call must sit after the --skip-email guard
    TESTS_RUN=$((TESTS_RUN + 1))
    local guard_line emailer_line
    guard_line=$(grep -n 'if .*"\$SKIP_EMAIL" = false' <<< "$content" | head -1 | cut -d: -f1)
    emailer_line=$(grep -n 'run_entry dpla.ingestion3.utils.Emailer' <<< "$content" | head -1 | cut -d: -f1)
    if [[ -n "$guard_line" && -n "$emailer_line" && "$guard_line" -lt "$emailer_line" ]]; then
        log_pass "ingest.sh: Emailer runs only after the --skip-email guard"
    else
        log_fail "ingest.sh: Emailer call not behind the --skip-email guard (guard=$guard_line, emailer=$emailer_line)"
    fi
}

# =============================================================================
# Test: ingest.sh setsid self-re-exec
#
# ingest.sh re-execs under setsid when it is not already the session leader,
# escaping the SSM document-worker's 60-minute process-group kill. These tests
# verify the four critical properties of that block:
#
#   1. No re-exec when already session leader (process IS the session leader)
#   2. Re-exec occurs when NOT the session leader (new session created)
#   3. All positional arguments are forwarded intact after re-exec
#   4. Exit status of the re-exec'd child is propagated correctly
#
# We exercise the setsid block in isolation using a small wrapper script that
# embeds the same logic (with awk '{print $1}' field extraction) so that tests
# run fast on both macOS and Linux without starting the real pipeline.
# =============================================================================

test_setsid_behavior() {
    echo ""
    echo "=========================================="
    echo "  Testing ingest.sh setsid Self-Re-Exec"
    echo "=========================================="

    # Skip if setsid not available (macOS without util-linux, old systems).
    if ! command -v setsid >/dev/null 2>&1; then
        log_skip "setsid: command not found — skipping setsid tests"
        return
    fi

    local ingest_sh="$SCRIPTS_DIR/ingest.sh"

    # --- Test 1: SID comparison uses awk field extraction (static inspection) ---
    # Ensures the awk normalization is present; without it ps -o sid= returns a
    # space-padded value that never equals $$, causing an infinite re-exec loop.
    TESTS_RUN=$((TESTS_RUN + 1))
    if grep -q "ps -o sid= -p \$\$ | awk" "$ingest_sh" 2>/dev/null; then
        log_pass "setsid: SID comparison normalizes ps output with awk"
    else
        log_fail "setsid: SID comparison missing awk normalization — may infinite-loop"
    fi

    # --- Test 2: Already-session-leader path — no re-exec ---
    # Run a tiny script under setsid so it IS the session leader; the re-exec
    # block must be a no-op and the marker file must appear exactly once.
    TESTS_RUN=$((TESTS_RUN + 1))
    local tmpdir
    tmpdir=$(mktemp -d)
    local marker="$tmpdir/ran"
    local probe="$tmpdir/probe.sh"

    cat > "$probe" <<'PROBE'
#!/usr/bin/env bash
set -eo pipefail
MARKER="$1"
# Only write marker if it doesn't already exist (detect re-exec loops)
if [[ -f "$MARKER" ]]; then
    echo "RE-EXEC DETECTED" >&2
    exit 42
fi
touch "$MARKER"
# Setsid block (same logic as ingest.sh)
if [ "$(ps -o sid= -p $$ | awk '{print $1}')" != "$$" ]; then
    exec setsid bash "$0" "$@"
fi
exit 0
PROBE
    chmod +x "$probe"

    if setsid bash "$probe" "$marker" >/dev/null 2>&1; then
        if [[ -f "$marker" ]]; then
            log_pass "setsid: already-session-leader — no re-exec, marker written once"
        else
            log_fail "setsid: already-session-leader — marker not written"
        fi
    else
        log_fail "setsid: already-session-leader probe exited non-zero"
    fi
    rm -rf "$tmpdir"

    # --- Test 3: Not-session-leader path — re-exec creates new session ---
    # Run WITHOUT setsid so the script is NOT the session leader; the block
    # must re-exec under setsid, making the child the session leader (SID==PID).
    TESTS_RUN=$((TESTS_RUN + 1))
    tmpdir=$(mktemp -d)
    local sid_file="$tmpdir/sid"
    local pid_file="$tmpdir/pid"
    probe="$tmpdir/probe2.sh"

    cat > "$probe" <<'PROBE'
#!/usr/bin/env bash
set -eo pipefail
SID_FILE="$1"
PID_FILE="$2"
# Re-exec block
if [ "$(ps -o sid= -p $$ | awk '{print $1}')" != "$$" ]; then
    exec setsid bash "$0" "$@"
fi
# After re-exec: record SID and PID so caller can verify SID==PID
ps -o sid= -p $$ | awk '{print $1}' > "$SID_FILE"
echo $$ > "$PID_FILE"
exit 0
PROBE
    chmod +x "$probe"

    # Launch as a plain bash (not setsid) subprocess — it will NOT be session leader
    if bash "$probe" "$sid_file" "$pid_file" >/dev/null 2>&1; then
        if [[ -f "$sid_file" && -f "$pid_file" ]]; then
            local recorded_sid recorded_pid
            recorded_sid=$(cat "$sid_file")
            recorded_pid=$(cat "$pid_file")
            if [[ "$recorded_sid" == "$recorded_pid" ]]; then
                log_pass "setsid: re-exec path — new session created (SID==PID after exec)"
            else
                log_fail "setsid: re-exec path — SID ($recorded_sid) != PID ($recorded_pid)"
            fi
        else
            log_fail "setsid: re-exec path — sid/pid files not written"
        fi
    else
        log_fail "setsid: re-exec path probe exited non-zero"
    fi
    rm -rf "$tmpdir"

    # --- Test 4: Positional arguments are forwarded intact ---
    TESTS_RUN=$((TESTS_RUN + 1))
    tmpdir=$(mktemp -d)
    local args_file="$tmpdir/args"
    probe="$tmpdir/probe3.sh"

    cat > "$probe" <<'PROBE'
#!/usr/bin/env bash
set -eo pipefail
ARGS_FILE="${@: -1}"  # last arg is the output file
if [ "$(ps -o sid= -p $$ | awk '{print $1}')" != "$$" ]; then
    exec setsid bash "$0" "$@"
fi
# Write all args except the last to the file
printf '%s\n' "${@:1:$(($#-1))}" > "$ARGS_FILE"
exit 0
PROBE
    chmod +x "$probe"

    if bash "$probe" "alpha" "beta with spaces" "gamma" "$args_file" >/dev/null 2>&1; then
        local saved_args
        saved_args=$(cat "$args_file" 2>/dev/null || echo "")
        if [[ "$saved_args" == $'alpha\nbeta with spaces\ngamma' ]]; then
            log_pass "setsid: arguments preserved after re-exec (including spaces)"
        else
            log_fail "setsid: arguments mangled — got: $(echo "$saved_args" | head -3)"
        fi
    else
        log_fail "setsid: argument-preservation probe exited non-zero"
    fi
    rm -rf "$tmpdir"

    # --- Test 5: Exit status propagated correctly ---
    TESTS_RUN=$((TESTS_RUN + 1))
    tmpdir=$(mktemp -d)
    probe="$tmpdir/probe4.sh"

    cat > "$probe" <<'PROBE'
#!/usr/bin/env bash
set -eo pipefail
WANT_EXIT="$1"
if [ "$(ps -o sid= -p $$ | awk '{print $1}')" != "$$" ]; then
    exec setsid bash "$0" "$@"
fi
exit "$WANT_EXIT"
PROBE
    chmod +x "$probe"

    local all_ok=1
    for want_exit in 0 1 7; do
        local got_exit=0
        bash "$probe" "$want_exit" >/dev/null 2>&1 || got_exit=$?
        if [[ "$got_exit" != "$want_exit" ]]; then
            log_fail "setsid: exit status $want_exit not propagated (got $got_exit)"
            all_ok=0
        fi
    done
    if [[ "$all_ok" == 1 ]]; then
        log_pass "setsid: exit status propagated correctly (0, 1, 7)"
    fi
    rm -rf "$tmpdir"
}

# =============================================================================
# Main
# =============================================================================

main() {
    echo "=========================================="
    echo "  DPLA Ingestion Scripts Test Suite"
    echo "=========================================="
    echo "Scripts directory: $SCRIPTS_DIR"
    echo "Platform: ${OSTYPE:-unknown}"
    echo "Quick mode: $QUICK_MODE"
    echo "Verbose: $VERBOSE"
    
    # Run tests
    test_common_sh
    test_env_precedence
    test_resolve_file_delivery_shell
    test_syntax
    test_python_syntax
    test_referenced_script_paths
    
    if [[ "$QUICK_MODE" != "true" ]]; then
        test_common_sourcing
        test_common_functions
        test_help_outputs
        test_cross_platform
        test_env_defaults
        test_no_hardcoded_paths
        test_output_path_convention
        test_jsonl_lock_mechanism
        test_scripts_use_run_entry
        test_nara_scripts_deleted
        test_community_webs_export
        test_curated_membership_parser
        test_send_email_yes_flag
        test_format_recipients
        test_tailscale_exit_node
        test_setsid_behavior
    fi

    # Run deterministic alias tests (safe in both quick/full mode).
    if [[ -f "$TEST_DIR/test-hub-alias-mock.sh" ]]; then
        run_test "Hub alias mock tests" "'$TEST_DIR/test-hub-alias-mock.sh'"
    fi
    if [[ -f "$TEST_DIR/test-delete-from-jsonl.py" ]]; then
        run_test "delete-from-jsonl.py tests (#851)" "python3 '$TEST_DIR/test-delete-from-jsonl.py'"
    fi
    if [[ -f "$TEST_DIR/test-resolve-file-delivery.py" ]]; then
        run_test "resolve_file_delivery.py tests" "python3 '$TEST_DIR/test-resolve-file-delivery.py'"
    fi
    if [[ -f "$TEST_DIR/test-launch-ingest-delivery.py" ]]; then
        run_test "3_launch_ingest.py tests" "python3 '$TEST_DIR/test-launch-ingest-delivery.py'"
    fi
    if [[ -f "$TEST_DIR/test-check-ingest.py" ]]; then
        run_test "check_ingest.py tests" "python3 '$TEST_DIR/test-check-ingest.py'"
    fi
    if [[ -f "$TEST_DIR/test-pipeline-preflights.py" ]]; then
        run_test "preflight, indexer, post-indexer and monthly batch checks" "python3 '$TEST_DIR/test-pipeline-preflights.py'"
    fi
    if [[ -f "$TEST_DIR/test-mississippi-scripts.py" ]]; then
        run_test "Mississippi harvest/refresh script tests" "python3 '$TEST_DIR/test-mississippi-scripts.py'"
    fi
    if [[ -f "$TEST_DIR/test-prune-hub-data.sh" ]]; then
        run_test "prune-hub-data.sh and run-dir S3 helper tests" "'$TEST_DIR/test-prune-hub-data.sh'"
    fi
    if [[ -f "$TEST_DIR/test-cleanup-box.sh" ]]; then
        run_test "cleanup-box.sh tests" "'$TEST_DIR/test-cleanup-box.sh'"
    fi
    if [[ -f "$TEST_DIR/test-id-seed-restore.sh" ]]; then
        run_test "id-seeded hub seed restore tests" "'$TEST_DIR/test-id-seed-restore.sh'"
    fi
    if [[ -f "$TEST_DIR/test-nara-gate.sh" ]]; then
        run_test "NARA resume and zero-delete gate tests" "'$TEST_DIR/test-nara-gate.sh'"
    fi
    if [[ -f "$TEST_DIR/test-tn-delta-ingest.sh" ]]; then
        run_test "tn-delta-ingest.sh set check and base selection tests" "'$TEST_DIR/test-tn-delta-ingest.sh'"
    fi
    
    # Summary
    echo ""
    echo "=========================================="
    echo "  Test Summary"
    echo "=========================================="
    echo -e "Total:   $TESTS_RUN"
    echo -e "Passed:  ${GREEN}$TESTS_PASSED${NC}"
    echo -e "Failed:  ${RED}$TESTS_FAILED${NC}"
    echo -e "Skipped: ${YELLOW}$TESTS_SKIPPED${NC}"
    echo ""
    
    if [[ $TESTS_FAILED -gt 0 ]]; then
        echo -e "${RED}TESTS FAILED${NC}"
        exit 1
    else
        echo -e "${GREEN}ALL TESTS PASSED${NC}"
        exit 0
    fi
}

main "$@"
