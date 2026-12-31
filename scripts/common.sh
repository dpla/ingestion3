#!/usr/bin/env bash
#
# common.sh - Shared configuration and utilities for DPLA ingestion scripts
#
# This file provides cross-platform compatible utilities and configuration
# that work on both macOS and Ubuntu Linux.
#
# Usage: Source this file at the top of other scripts:
#   SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
#   source "$SCRIPT_DIR/common.sh"
#
# Provided variables:
#   PLATFORM       - "macos" or "linux" or "unknown"
#   I3_HOME        - Ingestion3 root directory
#   DPLA_DATA      - Data output directory
#   I3_CONF        - Path to i3.conf configuration
#   JAVA_HOME      - Java installation directory
#   SBT_OPTS       - JVM options for sbt
#
# Provided functions:
#   get_script_dir    - Get directory containing the calling script (portable)
#   sed_i             - Portable in-place sed (works on macOS and Linux)
#   setup_java        - Configure Java environment
#   setup_colors      - Define color variables for output
#   log_info/warn/error/success - Logging functions
#   kill_tree         - Recursively kill a process tree (prevents orphan JVMs)
#   run_entry         - Run any Scala entry class via JAR or sbt
#   run_ingest_remap  - Convenience wrapper for IngestRemap entry point
#   write_hub_status  - Write per-hub .status file (for ingest-status.sh)
#   check_id_uniqueness - Sample JSONL output and check ID uniqueness ratio
#   find_latest_data    - Find most recent timestamped data directory
#   require_command     - Check that a command exists, exit if not
#

# Prevent double-sourcing
[[ -n "${_COMMON_SH_LOADED:-}" ]] && return 0
_COMMON_SH_LOADED=1

# =============================================================================
# Tool Path Setup
# =============================================================================
# Version managers like mise install tools (sbt, java, etc.) via shims that are
# only added to PATH in login shells. When scripts are launched from SSM, cron,
# or other non-login contexts, those shims are missing. Add them explicitly so
# run_entry can find sbt regardless of how the script was invoked.
if [[ -d "${HOME}/.local/share/mise/shims" ]]; then
    export PATH="${HOME}/.local/share/mise/shims:${PATH}"
fi

# =============================================================================
# Platform Detection
# =============================================================================

detect_platform() {
    if [[ "$OSTYPE" == "darwin"* ]]; then
        echo "macos"
    elif [[ "$OSTYPE" == "linux-gnu"* ]]; then
        echo "linux"
    else
        echo "unknown"
    fi
}

PLATFORM=$(detect_platform)
export PLATFORM

# =============================================================================
# Portable Utility Functions
# =============================================================================

# Get the directory containing the calling script
# This is a portable replacement for: $(dirname "$(readlink -f "$0")")
# Works on both macOS (no readlink -f) and Linux
#
# Usage from other scripts:
#   SCRIPT_DIR=$(get_script_dir)
#
# Note: When called from get_i3_home(), we want common.sh's dir (BASH_SOURCE[0])
get_script_dir() {
    # Determine which BASH_SOURCE index to use
    # - When called from another script: use BASH_SOURCE[1] (the caller)
    # - When called internally or directly: use BASH_SOURCE[0] (this file)
    local source
    if [[ ${#BASH_SOURCE[@]} -gt 1 && -n "${BASH_SOURCE[1]:-}" ]]; then
        source="${BASH_SOURCE[1]}"
    else
        source="${BASH_SOURCE[0]}"
    fi

    local dir

    # Resolve symlinks
    while [[ -L "$source" ]]; do
        dir=$(cd -P "$(dirname "$source")" && pwd)
        source=$(readlink "$source")
        # Handle relative symlinks
        [[ "$source" != /* ]] && source="$dir/$source"
    done

    cd -P "$(dirname "$source")" && pwd
}

# Get the directory where common.sh is located (always BASH_SOURCE[0])
get_common_dir() {
    local source="${BASH_SOURCE[0]}"
    local dir

    while [[ -L "$source" ]]; do
        dir=$(cd -P "$(dirname "$source")" && pwd)
        source=$(readlink "$source")
        [[ "$source" != /* ]] && source="$dir/$source"
    done

    cd -P "$(dirname "$source")" && pwd
}

# Portable in-place sed
# macOS requires: sed -i '' 's/foo/bar/' file
# Linux requires: sed -i 's/foo/bar/' file
sed_i() {
    if [[ "$PLATFORM" == "macos" ]]; then
        sed -i '' "$@"
    else
        sed -i "$@"
    fi
}

# =============================================================================
# Java Configuration
# =============================================================================

# Detect Java installation
detect_java_home() {
    # If JAVA_HOME is already set and valid, use it
    if [[ -n "${JAVA_HOME:-}" && -d "$JAVA_HOME" ]]; then
        echo "$JAVA_HOME"
        return 0
    fi

    local java_home=""

    if [[ "$PLATFORM" == "macos" ]]; then
        # macOS: use java_home helper
        if [[ -x /usr/libexec/java_home ]]; then
            java_home=$(/usr/libexec/java_home 2>/dev/null || true)
        fi
        # Fallback to common locations
        if [[ -z "$java_home" || ! -d "$java_home" ]]; then
            for dir in \
                "$HOME/Library/Java/JavaVirtualMachines"/*/Contents/Home \
                /Library/Java/JavaVirtualMachines/*/Contents/Home \
                /opt/homebrew/opt/openjdk*/libexec/openjdk.jdk/Contents/Home
            do
                if [[ -d "$dir" ]]; then
                    java_home="$dir"
                    break
                fi
            done
        fi
    else
        # Linux: check common locations
        for dir in \
            /usr/lib/jvm/java-*-openjdk-amd64 \
            /usr/lib/jvm/java-*-openjdk \
            /usr/lib/jvm/default-java \
            /opt/java/openjdk \
            /usr/java/latest
        do
            if [[ -d "$dir" ]]; then
                java_home="$dir"
                break
            fi
        done

        # Try to find from java command
        if [[ -z "$java_home" ]] && command -v java >/dev/null 2>&1; then
            local java_bin
            java_bin=$(readlink -f "$(which java)" 2>/dev/null || true)
            if [[ -n "$java_bin" ]]; then
                java_home=$(dirname "$(dirname "$java_bin")")
            fi
        fi
    fi

    echo "$java_home"
}

# Setup Java environment variables
setup_java() {
    local memory="${1:-8g}"

    # Detect JAVA_HOME if not set
    if [[ -z "${JAVA_HOME:-}" ]]; then
        JAVA_HOME=$(detect_java_home)
    fi

    if [[ -z "$JAVA_HOME" || ! -d "$JAVA_HOME" ]]; then
        log_error "Could not find Java installation"
        log_error "Please set JAVA_HOME environment variable"
        return 1
    fi

    export JAVA_HOME
    export PATH="$JAVA_HOME/bin:$PATH"

    # Set SBT options based on memory parameter.
    # If SBT_OPTS is already set (e.g. by the orchestrator's resource budget),
    # respect that value instead of overriding it.
    if [[ -z "${SBT_OPTS:-}" ]]; then
        export SBT_OPTS="-Xms2g -Xmx${memory} -XX:+UseG1GC"
    else
        log_debug "SBT_OPTS already set: $SBT_OPTS (not overriding)"
    fi

    return 0
}

# =============================================================================
# Path Configuration
# =============================================================================

# Get the ingestion3 root directory
# Can be overridden with I3_HOME environment variable
get_i3_home() {
    if [[ -n "${I3_HOME:-}" ]]; then
        echo "$I3_HOME"
    else
        # Determine from common.sh's location (this script is in $I3_HOME/scripts/)
        local common_dir
        common_dir=$(get_common_dir 2>/dev/null || echo "")

        if [[ -n "$common_dir" && -d "$common_dir" ]]; then
            dirname "$common_dir"
        else
            # Fallback to common default location
            echo "$HOME/dpla/code/ingestion3"
        fi
    fi
}

# Initialize paths with sensible defaults
# These can all be overridden with environment variables
init_paths() {
    # I3_HOME: Ingestion3 repository root
    I3_HOME="${I3_HOME:-$(get_i3_home)}"
    export I3_HOME

    # Load .env when present so SLACK_BOT_TOKEN, JAVA_HOME, etc. are set for
    # pipeline scripts and harvest-failure notifications.
    #
    # DPLA_DATA, I3_CONF and SPARK_MASTER set by the caller (non-empty) win
    # over .env, so `DPLA_DATA=/x ./scripts/s3-sync.sh hub` and per-hub
    # SPARK_MASTER from the orchestrator are honored. Everything else in .env
    # (JAVA_HOME, tokens, ...) still applies as before.
    local _caller_env="" _name
    for _name in DPLA_DATA I3_CONF SPARK_MASTER; do
        if [ -n "${!_name:-}" ]; then
            _caller_env="${_caller_env}$(printf '%s=%q; ' "$_name" "${!_name}")"
        fi
    done
    if [ -f "${I3_HOME}/.env" ] && [ -r "${I3_HOME}/.env" ]; then
        set -a
        # shellcheck source=/dev/null
        source "${I3_HOME}/.env"
        set +a
    fi
    if [ -n "$_caller_env" ]; then
        eval "$_caller_env"
    fi

    # DPLA_DATA: Where harvested/processed data is stored
    DPLA_DATA="${DPLA_DATA:-$HOME/dpla/data}"
    export DPLA_DATA

    # I3_CONF: Configuration file location
    I3_CONF="${I3_CONF:-$HOME/dpla/code/ingestion3-conf/i3.conf}"
    export I3_CONF

    # SPARK_MASTER: Spark execution mode for pipeline (mapping/enrichment/jsonl).
    # local[4] is a safe default for IngestRemap on typical workstations (e.g. M3 Pro 18GB);
    # override with SPARK_MASTER=local[6] for more parallelism when memory allows.
    SPARK_MASTER="${SPARK_MASTER:-local[4]}"
    export SPARK_MASTER

    # AWS credentials: strip anything injected by external runners (e.g. SSM
    # agent sets AWS_SHARED_CREDENTIALS_FILE to its own creds file, which
    # would make the AWS CLI use the SSM role instead of the EC2 instance
    # role). Unsetting these forces the CLI to fall back to IMDS.
    unset AWS_SHARED_CREDENTIALS_FILE AWS_ACCESS_KEY_ID \
          AWS_SECRET_ACCESS_KEY AWS_SESSION_TOKEN

    # AWS_PROFILE: only set if explicitly provided — EC2 uses an instance role
    # and does not need (or support) a named profile. Setting it to "dpla" on
    # EC2 causes all aws CLI calls to fail with "profile not found".
    if [[ -n "${AWS_PROFILE:-}" ]]; then
        export AWS_PROFILE
    else
        unset AWS_PROFILE
    fi
}

# =============================================================================
# Slack Notifications
# =============================================================================
#
# Mirror a message to a second Slack workspace.
# Reads SLACK_MIRROR_WEBHOOK (an Incoming Webhook URL) from the environment;
# silently skips if it is not set. Best-effort: never fails the caller, so a
# broken mirror cannot affect the primary notification or the pipeline.
# @here / @channel / user and user-group mentions are stripped from the
# mirrored copy: the IDs belong to the primary workspace, and the mirror must
# never ping people.
#
# Usage: slack_mirror "message text"
#
slack_mirror() {
    local hook="${SLACK_MIRROR_WEBHOOK:-}"
    [[ -z "$hook" ]] && return 0
    local payload
    payload=$(python3 -c "
import json, re, sys
text = re.sub(r'<(?:@|!(?!date\^))[^>]*>\s?', '', sys.argv[1])
print(json.dumps({'text': text}))" "$1") || return 0
    curl -s --connect-timeout 5 --max-time 10 \
        -X POST "$hook" \
        -H "Content-Type: application/json" \
        -d "$payload" > /dev/null 2>&1 || true
    return 0
}

# Mirror a message to a Microsoft Teams channel.
# Reads TEAMS_MIRROR_WEBHOOK (a Teams Workflows webhook URL) from the
# environment; silently skips if it is not set. The Slack-formatted text is
# converted to a Teams card by scheduler/orchestrator/teams.py. Best-effort,
# like slack_mirror: it never fails the caller.
#
# Usage: teams_mirror "message text"
#
teams_mirror() {
    local hook="${TEAMS_MIRROR_WEBHOOK:-}"
    [[ -z "$hook" ]] && return 0
    local payload
    payload=$(python3 "$(dirname "${BASH_SOURCE[0]}")/../scheduler/orchestrator/teams.py" "$1" 2>/dev/null) || return 0
    curl -s --connect-timeout 5 --max-time 10 \
        -X POST "$hook" \
        -H "Content-Type: application/json" \
        -d "$payload" > /dev/null 2>&1 || true
    return 0
}

# Post to the primary workspace (#tech-alerts) via chat.postMessage.
# Returns 0 when skipped (no token) or on API success, 1 on failure.
_slack_post_primary() {
    local msg="$1"
    local token="${SLACK_BOT_TOKEN:-${SLACK_TOKEN:-}}"
    local channel="${SLACK_CHANNEL:-C02HEU2L3}"
    [[ -z "$token" ]] && return 0
    local payload
    payload=$(python3 -c "import json,sys; print(json.dumps({'channel':sys.argv[1],'text':sys.argv[2]}))" \
        "$channel" "$msg") || return 0
    local response
    response=$(curl -s --connect-timeout 10 --max-time 30 \
        -X POST "https://slack.com/api/chat.postMessage" \
        -H "Authorization: Bearer $token" \
        -H "Content-Type: application/json" \
        -d "$payload") || return 1
    python3 -c "import json,sys; d=json.loads(sys.argv[1]); sys.exit(0 if d.get('ok') else 1)" \
        "$response" 2>/dev/null
}

# Send a Slack notification to #tech-alerts.
# Reads SLACK_BOT_TOKEN and SLACK_CHANNEL from the environment (.env file).
# Silently skips if SLACK_BOT_TOKEN is not configured.
# Then mirrors the same text via slack_mirror (SLACK_MIRROR_WEBHOOK) and
# teams_mirror (TEAMS_MIRROR_WEBHOOK) when those are set.
# The return status is the primary post's; the mirrors never change it.
#
# Usage: slack_notify "message text"
#
slack_notify() {
    # Interpret \n escape sequences so callers can use "\n" for line breaks.
    local msg
    msg=$(printf '%b' "$1")
    local rc=0
    _slack_post_primary "$msg" || rc=$?
    # Send the two copies at the same time, so a dead mirror costs one timeout,
    # not two. Wait for exactly these two jobs: a bare `wait` would also wait
    # for the heartbeat loop.
    local slack_pid teams_pid
    slack_mirror "$msg" &
    slack_pid=$!
    teams_mirror "$msg" &
    teams_pid=$!
    wait "$slack_pid" "$teams_pid" || true
    return "$rc"
}

# Start a background heartbeat that sends progress updates to Slack.
# Fires once after INTERVAL seconds, then every INTERVAL seconds until stopped.
# Tries to extract a "Fetched X of Y" or "Harvested N" progress line from the log.
#
# Usage: start_heartbeat <provider> <step> <log_file> [interval_seconds]
#   Sets HEARTBEAT_PID for use by stop_heartbeat.
#
HEARTBEAT_PID=""
HEARTBEAT_STEP_START=""

start_heartbeat() {
    local provider="$1"
    local step="$2"
    local log_file="$3"
    local interval="${4:-10800}"  # default 3 hours
    HEARTBEAT_STEP_START=$(date +%s)
    (
        sleep "$interval"
        while true; do
            local progress=""
            if [[ -f "$log_file" ]]; then
                progress=$(grep -oE "Fetched [0-9,]+ of [0-9,]+" "$log_file" 2>/dev/null | tail -1 || true)
                [[ -z "$progress" ]] && \
                    progress=$(grep -oE "Harvested [0-9,]+ records?" "$log_file" 2>/dev/null | tail -1 || true)
            fi
            local elapsed=$(( $(date +%s) - HEARTBEAT_STEP_START ))
            local elapsed_str="$((elapsed/3600))h$((elapsed%3600/60))m elapsed"
            if [[ -n "$progress" ]]; then
                slack_notify ":hourglass: *$provider $step in progress* — $progress | $elapsed_str"
            else
                slack_notify ":hourglass: *$provider $step in progress* — $elapsed_str"
            fi
            sleep "$interval"
        done
    ) &
    HEARTBEAT_PID=$!
}

# Stop the background heartbeat started by start_heartbeat.
stop_heartbeat() {
    if [[ -n "${HEARTBEAT_PID:-}" ]]; then
        kill "$HEARTBEAT_PID" 2>/dev/null || true
        wait "$HEARTBEAT_PID" 2>/dev/null || true
        HEARTBEAT_PID=""
    fi
}

# =============================================================================
# Output and Logging
# =============================================================================

# Color codes (will be empty if NO_COLOR is set or not a terminal)
setup_colors() {
    if [[ -t 1 && -z "${NO_COLOR:-}" ]]; then
        RED='\033[0;31m'
        GREEN='\033[0;32m'
        YELLOW='\033[1;33m'
        BLUE='\033[0;34m'
        CYAN='\033[0;36m'
        NC='\033[0m'  # No Color
    else
        RED=''
        GREEN=''
        YELLOW=''
        BLUE=''
        CYAN=''
        NC=''
    fi
    export RED GREEN YELLOW BLUE CYAN NC
}

# Logging functions
log_info() {
    echo -e "${BLUE:-}[INFO]${NC:-} $*"
}

log_warn() {
    echo -e "${YELLOW:-}[WARN]${NC:-} $*" >&2
}

log_error() {
    echo -e "${RED:-}[ERROR]${NC:-} $*" >&2
}

log_success() {
    echo -e "${GREEN:-}[SUCCESS]${NC:-} $*"
}

log_debug() {
    [[ "${DEBUG:-false}" == "true" ]] && echo -e "${CYAN:-}[DEBUG]${NC:-} $*"
}

# Print a step header
print_step() {
    echo -e "${BLUE:-}==>${NC:-} ${GREEN:-}$1${NC:-}"
}

# Print an error and exit
die() {
    log_error "$@"
    exit 1
}

# Abort if free disk space on the data partition is below a threshold.
# Catches the most common cause of silent Java/Spark crashes mid-step.
#
# Usage: check_disk_space <min_gb>
#   Exits with an error if available space is below min_gb.
#   Falls back silently if df output cannot be parsed (non-fatal).
#
check_disk_space() {
    local min_gb="${1:-20}"
    local data_dir="${DPLA_DATA:-/home/ec2-user/data}"
    local available_gb
    # df -BG is GNU/Linux-only (EC2); macOS df lacks the -B flag and exits non-zero.
    # Use || true so the non-zero exit doesn't propagate through the command substitution
    # under set -eo pipefail — the empty result is caught by the [[ -z ]] check below.
    available_gb=$(df -BG "$data_dir" 2>/dev/null | awk 'NR==2 {gsub(/G/,"",$4); print $4}') || true
    if [[ -z "$available_gb" || ! "$available_gb" =~ ^[0-9]+$ ]]; then
        return 0  # Can't parse — skip check rather than fail
    fi
    if (( available_gb < min_gb )); then
        die "Insufficient disk space: ${available_gb}GB free on $data_dir (need ${min_gb}GB). Free up space before continuing."
    fi
    log_info "Disk check: ${available_gb}GB free (need ${min_gb}GB) ✓"
}

# =============================================================================
# Process Management
# =============================================================================

# Recursively kill a process and all its descendants.
# Prevents orphan JVMs when sbt forks a child Java process.
#
# Usage: kill_tree <pid>
#
kill_tree() {
    local pid=$1
    local children
    children=$(pgrep -P "$pid" 2>/dev/null) || true
    for child in $children; do
        kill_tree "$child"
    done
    kill "$pid" 2>/dev/null || true
}

# =============================================================================
# Entry-Point Runner (JAR or sbt)
# =============================================================================
#
# Run any Scala entry class via assembly JAR (preferred) or sbt (fallback).
# Uses JAR automatically when found at the standard path; no flag required.
# Falls back to sbt when no JAR exists.
#
# The JAR path can be overridden with I3_JAR env var.
# Memory is controlled by SBT_OPTS (set via setup_java).
# SPARK_MASTER is taken from the environment (set in init_paths).
#
# Usage: run_entry <fully.qualified.EntryClass> [--arg1=val1 --arg2=val2 ...]
#
# Example:
#   run_entry dpla.ingestion3.entries.ingest.JsonlEntry \
#       --input="$INPUT" --output="$OUTPUT" --name=nara --sparkMaster=local[4]
#
run_entry() {
    local entry_class="$1"
    shift
    local jar="${I3_JAR:-$I3_HOME/target/scala-2.13/ingestion3-assembly-0.0.1.jar}"

    # Ensure JAR exists and is current so "harvest indiana" (and any pipeline run) uses latest code.
    if [[ ! -f "$jar" ]]; then
        log_info "JAR not found; building with sbt assembly..."
        (cd "$I3_HOME" && sbt -java-home "${JAVA_HOME:-}" assembly) || die "sbt assembly failed"
    elif [[ -n "$(find "$I3_HOME/src/main/scala" "$I3_HOME/src/main/resources" -newer "$jar" 2>/dev/null | head -1)" ]]; then
        log_info "Scala sources newer than JAR; rebuilding with sbt assembly..."
        (cd "$I3_HOME" && sbt -java-home "${JAVA_HOME:-}" assembly) || die "sbt assembly failed"
    fi

    if [[ -f "$jar" ]]; then
        log_info "Running $entry_class via JAR"
        # SBT_OPTS contains -Xms/-Xmx/-XX flags set by setup_java()
        # --add-opens flags are needed for Java 9+ (strong encapsulation);
        # Java 8 does not recognize them and will fail.
        local add_opens=()
        local java_major
        java_major=$(java -version 2>&1 | head -1 | sed -E 's/.*"([0-9]+)[".].*/\1/')
        if [[ "$java_major" -ge 9 ]] 2>/dev/null; then
            add_opens=(
                --add-opens=java.base/java.nio=ALL-UNNAMED
                --add-opens=java.base/java.lang=ALL-UNNAMED
                --add-opens=java.base/java.lang.invoke=ALL-UNNAMED
                --add-opens=java.base/java.util=ALL-UNNAMED
                --add-opens=java.base/sun.nio.ch=ALL-UNNAMED
                --add-opens=java.base/java.lang.reflect=ALL-UNNAMED
            )
        fi
        # shellcheck disable=SC2086
        java $SBT_OPTS "${add_opens[@]}" \
            -Dlog4j2.configurationFile=classpath:log4j2.properties \
            -Dspark.log.structuredLogging.enabled=false \
            -cp "$jar" "$entry_class" "$@"
    else
        log_info "Running $entry_class via sbt (JAR still missing after build)"
        local sbt_args="$*"
        (cd "$I3_HOME" && sbt -java-home "${JAVA_HOME:-}" "runMain $entry_class $sbt_args")
    fi
}

# Convenience wrapper: run IngestRemap (mapping → enrichment → jsonl)
#
# Usage: run_ingest_remap <input> <output> <conf> <provider_name>
#
run_ingest_remap() {
    local input="$1" output="$2" conf="$3" name="$4"
    run_entry dpla.ingestion3.entries.ingest.IngestRemap \
        --input="$input" --output="$output" --conf="$conf" --name="$name" \
        --sparkMaster="$SPARK_MASTER"
}

# Write per-hub status file so ingest-status.sh can show progress for manual runs
# Usage: write_hub_status <hub> <status> [--error=msg] [--records=N]
# started_at is when this script started, the same in every status it writes.
RUN_STARTED_AT="${RUN_STARTED_AT:-$(date +%Y-%m-%dT%H:%M:%S)}"
write_hub_status() {
    local hub="$1" status="$2"
    shift 2
    local py="${I3_HOME}/venv/bin/python"
    [[ -x "$py" ]] || py="python3"
    PYTHONPATH="${I3_HOME}${PYTHONPATH:+:$PYTHONPATH}" "$py" \
        -m scheduler.orchestrator.write_status "$hub" "$status" \
        --status-dir="$I3_HOME/logs/status" --started-at="$RUN_STARTED_AT" "$@"
}

# =============================================================================
# Manifest Record Count Reader
# =============================================================================
#
# Extract the numeric record count from a _MANIFEST file.
# Accepts a file path, or reads from stdin when passed "-" or /dev/stdin.
# Always returns a non-negative integer; returns 0 on any parse failure.
#
# Usage: read_manifest_count <path>
# Example: read_manifest_count /path/to/jsonl/_MANIFEST
#          aws s3 cp s3://bucket/path/_MANIFEST - | read_manifest_count /dev/stdin
#
read_manifest_count() {
    local raw
    raw=$(grep "^Record count:" "${1:--}" 2>/dev/null | awk '{print $NF}' | tr -d ',')
    [[ "${raw}" =~ ^[0-9]+$ ]] && echo "$raw" || echo "0"
}

# read_manifest_value <path> <key> — the value of one "Key: value" line of a
# _MANIFEST, trimmed. Prints nothing when the file or the key is missing.
read_manifest_value() {
    [[ -f "$1" ]] || return 0
    grep "^$2: " "$1" 2>/dev/null | head -1 | cut -d: -f2- | sed 's/^ *//; s/ *$//'
}

# harvest_tally_note <harvest _MANIFEST> — how the harvest compared with the
# total its hub publishes, as a phrase for a Slack message, with a leading
# separator. Prints nothing for a harvest whose manifest holds no tally: only
# the Primo harvester records one (HarvestTally.scala).
#
# Example: "; 971958 of 972059 published, 101 short (0.010%)"
harvest_tally_note() {
    local manifest="$1" published harvested gap percent
    gap=$(read_manifest_value "$manifest" "Tally gap")
    [[ -n "$gap" ]] || return 0
    if [[ "$gap" = "not verified" ]]; then
        echo "; published total not verified"
        return 0
    fi
    published=$(read_manifest_value "$manifest" "Published total")
    harvested=$(read_manifest_value "$manifest" "Harvested of published")
    percent=$(read_manifest_value "$manifest" "Tally gap percent")
    [[ "$gap" =~ ^[0-9]+$ && "$published" =~ ^[0-9]+$ && "$harvested" =~ ^[0-9]+$ ]] || return 0
    echo "; $harvested of $published published, $gap short${percent:+ ($percent%)}"
}

# =============================================================================
# JSONL ID Uniqueness Check
# =============================================================================
#
# Samples up to 10,000 records from the JSONL output directory and checks
# whether the unique-ID ratio is above 90%.  A low ratio indicates a
# harvester pagination bug (the same page fetched repeatedly).
#
# Prints a two-line result to stdout:
#   Line 1: PASS | FAIL | SKIP
#   Line 2: detail string (counts and ratio)
#
# SKIP is returned when the sample is too small (<100 records) to be
# meaningful (e.g. a legitimately tiny hub).
#
# Usage: check_id_uniqueness <jsonl_dir>
# Example: check_id_uniqueness /data/mississippi/jsonl/20260324_120000-mississippi-MAP4_0.jsonl
#
check_id_uniqueness() {
    local jsonl_dir="$1"
    python3 - "$jsonl_dir" <<'PYEOF'
import gzip, json, glob, os, sys

jsonl_dir = sys.argv[1]
max_sample = 10_000
unique_ids = set()
total_read = 0

for gz_file in glob.glob(os.path.join(jsonl_dir, 'part-*.txt.gz')):
    try:
        with gzip.open(gz_file, 'rt', errors='replace') as f:
            for line in f:
                line = line.strip()
                if not line:
                    continue
                total_read += 1
                try:
                    r = json.loads(line)
                    src = r.get('_source') or r
                    rid = src.get('id')
                    if rid:
                        unique_ids.add(rid)
                except (json.JSONDecodeError, AttributeError):
                    pass
                if total_read >= max_sample:
                    break
    except OSError:
        pass
    if total_read >= max_sample:
        break  # Exit file loop once we have enough samples across all part files

unique = len(unique_ids)
ratio = unique / total_read if total_read > 0 else 1.0
detail = f"{unique:,} unique IDs in {total_read:,} sampled records (ratio: {ratio:.4f})"

if total_read < 100:
    print(f"SKIP\n{detail}")
elif ratio < 0.9:
    print(f"FAIL\n{detail}")
else:
    print(f"PASS\n{detail}")
PYEOF
}

# Latest Data Directory Finder
# =============================================================================
#
# Find the most recent timestamped directory for a provider's pipeline step.
# Directories follow the naming convention: YYYYMMDD_HHMMSS-provider-*
#
# Usage: find_latest_data <provider> <step>
# Example: find_latest_data nara enrichment
#          → /path/to/data/nara/enrichment/20260210_041223-nara-MAP4_0.EnrichRecord.avro
#
find_latest_data() {
    local provider="$1"
    local step="$2"
    local data_dir="$DPLA_DATA/$provider/$step"

    if [[ ! -d "$data_dir" ]]; then
        return 1
    fi

    # Walk candidates newest-first, returning the first one with a _MANIFEST.
    # This skips dirs left by failed runs (which produce no manifest).
    while IFS= read -r candidate; do
        candidate="${candidate%/}"
        if [[ -f "$candidate/_MANIFEST" ]]; then
            echo "$candidate"
            return 0
        fi
    done < <(ls -1d "$data_dir"/*/ 2>/dev/null | sort -r)

    return 1
}

# =============================================================================
# Validation Helpers
# =============================================================================

# Check that a command exists
require_command() {
    local cmd="$1"
    local msg="${2:-Required command '$cmd' not found}"

    if ! command -v "$cmd" >/dev/null 2>&1; then
        die "$msg"
    fi
}

# Check that a file exists
require_file() {
    local file="$1"
    local msg="${2:-Required file not found: $file}"

    if [[ ! -f "$file" ]]; then
        die "$msg"
    fi
}

# Check that a directory exists
require_dir() {
    local dir="$1"
    local msg="${2:-Required directory not found: $dir}"

    if [[ ! -d "$dir" ]]; then
        die "$msg"
    fi
}

# =============================================================================
# Hub/Provider Helpers
# =============================================================================

# Resolve local hub key to S3 prefix with alias compatibility.
# Set I3_STRICT_HUB_NAMES=1 to disable aliases.
resolve_s3_prefix() {
    local hub="$1"
    if [[ "${I3_STRICT_HUB_NAMES:-}" == "1" ]]; then
        echo "$hub"
        return
    fi

    case "$hub" in
        hathi) echo "hathitrust" ;;
        tn) echo "tennessee" ;;
        *) echo "$hub" ;;
    esac
}

# Get provider name from i3.conf
get_provider_name() {
    local hub="$1"
    grep "^${hub}\.provider" "$I3_CONF" 2>/dev/null | sed 's/.*= *"//' | sed 's/".*//' || echo "$hub"
}

# Get hub email from i3.conf
get_hub_email() {
    local hub="$1"
    grep "^${hub}\.email" "$I3_CONF" 2>/dev/null | sed 's/.*= *"//' | sed 's/".*//' || echo ""
}

# Format a comma-separated recipient list for human display.
#
# i3.conf stores addresses exactly as typed, which is usually
# "Name<addr>,Name<addr>" -- compact in a config file, but cramped in a Slack
# notification, where each name after the first runs straight into the previous
# address. This normalises the separator to ", " (and collapses any existing
# spacing so it cannot double up).
#
# DISPLAY ONLY. Never feed this to a mail command -- senders use the raw
# get_hub_email value.
format_recipients() {
    printf '%s' "${1:-}" | sed -E 's/[[:space:]]*,[[:space:]]*/, /g'
}

# Get harvest type from i3.conf
get_harvest_type() {
    local hub="$1"
    grep "^${hub}\.harvest\.type" "$I3_CONF" 2>/dev/null | sed 's/.*= *"//' | sed 's/".*//' || echo "oai"
}

# Pick the delivery a file hub's harvest reads (newest dated delivery in the
# bucket its i3.conf endpoint names). See
# ingest_pipeline_python/helper_scripts/resolve_file_delivery.py for the rules.
#
# Usage: resolve_file_delivery <hub>
# Sets:
#   HARVEST_CONF            conf to pass to HarvestEntry (a temp copy pointing
#                           at the delivery, or $I3_CONF when not applicable)
#   FILE_DELIVERY_RESULT    ok | skip | published | none ('' for non-file hubs)
#   FILE_DELIVERY_URI       delivery picked
#   FILE_DELIVERY_CURRENT   yes | no: delivery is from the current month
#   FILE_DELIVERY_LAST      newest published JSONL snapshot that already has it (when published)
#   FILE_DELIVERY_REASON    why there's nothing to harvest (when none)
#   FILE_DELIVERY_SKIPPED   bucket entries not treated as deliveries (undated
#                           folders, undated non-data files), comma-separated
#   FILE_DELIVERY_LAST_DELIVERY  delivery the newest JSONL snapshot was built
#                           from, when recorded (when published)
# Returns 0 to harvest, 3 if the delivery was already published, 2 if there's
# nothing to harvest, 1 on other errors.
resolve_file_delivery() {
    local hub="$1" py out tmp rc=0
    HARVEST_CONF="$I3_CONF"
    FILE_DELIVERY_RESULT="" FILE_DELIVERY_URI="" FILE_DELIVERY_CURRENT=""
    FILE_DELIVERY_LAST="" FILE_DELIVERY_REASON=""
    FILE_DELIVERY_SKIPPED="" FILE_DELIVERY_LAST_DELIVERY=""

    [[ "$(get_harvest_type "$hub")" == "file" ]] || return 0

    py="$I3_HOME/venv/bin/python"
    [[ -x "$py" ]] || py="python3"
    tmp=$(mktemp "${TMPDIR:-/tmp}/i3-${hub}-conf.XXXXXX") || return 1
    # HarvestEntry only accepts a --conf ending in .conf (Ingestion3Conf), and
    # mktemp can't add a suffix portably, so rename the file it made.
    mv "$tmp" "$tmp.conf" || { rm -f "$tmp"; return 1; }
    tmp="$tmp.conf"

    out=$("$py" "$I3_HOME/ingest_pipeline_python/helper_scripts/resolve_file_delivery.py" \
        --hub "$hub" --conf "$I3_CONF" --out-conf "$tmp" \
        --master-prefix "$(resolve_s3_prefix "$hub")") || rc=$?

    FILE_DELIVERY_RESULT=$(printf '%s\n' "$out" | sed -n 's/^RESULT=//p')
    FILE_DELIVERY_URI=$(printf '%s\n' "$out" | sed -n 's/^DELIVERY=//p')
    FILE_DELIVERY_CURRENT=$(printf '%s\n' "$out" | sed -n 's/^CURRENT_MONTH=//p')
    FILE_DELIVERY_LAST=$(printf '%s\n' "$out" | sed -n 's/^LAST_SNAPSHOT=//p')
    FILE_DELIVERY_REASON=$(printf '%s\n' "$out" | sed -n 's/^REASON=//p')
    FILE_DELIVERY_SKIPPED=$(printf '%s\n' "$out" | sed -n 's/^SKIPPED=//p')
    FILE_DELIVERY_LAST_DELIVERY=$(printf '%s\n' "$out" | sed -n 's/^LAST_DELIVERY=//p')

    if [[ $rc -eq 0 && "$FILE_DELIVERY_RESULT" == "ok" ]]; then
        HARVEST_CONF="$tmp"
    else
        rm -f "$tmp"
    fi
    [[ $rc -eq 0 && -z "$FILE_DELIVERY_RESULT" ]] && rc=1
    return $rc
}

# Record in a JSONL snapshot which file-hub delivery it was built from, as a
# _DELIVERY file that syncs to S3 with the snapshot. The indexer reads each
# hub's newest JSONL snapshot, so resolve_file_delivery checks _DELIVERY there
# to tell whether the newest delivery has already been published.
#
# The delivery comes from the harvest manifest's "Endpoint:" line (written by
# HarvestExecutor for file harvests), so remaps and --resume-from runs that
# reuse a harvest record it too. Does nothing when the manifest has no
# s3:// Endpoint (non-file hubs, local-path endpoints, older harvests).
#
# Usage: write_delivery_marker <harvest_ts_dir> <jsonl_ts_dir>
write_delivery_marker() {
    local harvest_dir="$1" jsonl_dir="$2" endpoint
    [[ -f "$harvest_dir/_MANIFEST" && -d "$jsonl_dir" ]] || return 0
    endpoint=$(sed -n 's/^Endpoint:[[:space:]]*//p' "$harvest_dir/_MANIFEST" | head -1)
    endpoint="${endpoint%%[[:space:]]*}"
    [[ "$endpoint" == s3://* ]] || return 0
    printf '%s\n' "$endpoint" > "$jsonl_dir/_DELIVERY"
}

# =============================================================================
# Run-dir S3 helpers (ingest.sh step syncs, prune-hub-data.sh)
# =============================================================================
# A run dir (e.g. harvest/20261101_120000-ohio-OriginalRecord.avro) counts as
# in S3 once its _SUCCESS is there. sync_run_to_s3 uploads _SUCCESS last, so a
# sync that's cut short never looks complete.

# s3_stage_uri <hub> <stage> — s3://dpla-master-dataset/<s3 prefix>/<stage>
s3_stage_uri() {
    printf 's3://dpla-master-dataset/%s/%s' "$(resolve_s3_prefix "$1")" "$2"
}

# list_s3_stage_keys <hub> <stage> — every object under the step in S3, as
# <run>/<path inside the run>, one per line. Returns 1 if S3 couldn't be
# listed, so callers can tell "nothing there" (0, no output) from "don't know".
list_s3_stage_keys() {
    local hub="$1" stage="$2" out err rc=0
    err=$(mktemp "${TMPDIR:-/tmp}/s3ls.XXXXXX")
    out=$(aws s3 ls "$(s3_stage_uri "$hub" "$stage")/" --recursive 2>"$err") || rc=$?
    # aws s3 ls exits 1 with no error text when the prefix doesn't exist yet
    if [[ $rc -ne 0 && -s "$err" ]]; then
        cat "$err" >&2
        rm -f "$err"
        return 1
    fi
    rm -f "$err"
    printf '%s\n' "$out" | awk -v p="$(resolve_s3_prefix "$hub")/${stage}/" \
        'index($NF, p) == 1 { k = substr($NF, length(p) + 1); if (k ~ /^[^\/]+\/./) print k }'
}

# sort_runs — sort run folder names on stdin, oldest first. Some NARA merges are
# named YYYYMM_000000, which counts as the start of that month.
sort_runs() {
    awk '{ k = $0; if (k ~ /^[0-9][0-9][0-9][0-9][0-9][0-9]_/) k = substr(k, 1, 6) "00" substr(k, 7); print k "\t" $0 }' \
        | LC_ALL=C sort | cut -f2-
}

# run_is_complete <hub> <run dir> — finished writing, and for a NARA merge,
# finished merging: a failed one leaves a __tmp_* folder beside it and no summary.
# No summary alone isn't a failure (a harvest that wasn't made by a merge).
run_is_complete() {
    [[ -f "$2/_SUCCESS" && "$2" != *__tmp_* ]] || return 1
    [[ "$1" == nara && ! -f "$2/_LOGS/_SUMMARY.txt" ]] || return 0
    ! compgen -G "$2__tmp_*" >/dev/null
}

# list_s3_complete_runs <hub> <stage> — names of the run dirs that have a
# _SUCCESS in S3, one per line. Returns 1 if S3 couldn't be listed.
list_s3_complete_runs() {
    local keys
    keys=$(list_s3_stage_keys "$1" "$2") || return 1
    printf '%s\n' "$keys" | sed -n 's|^\([^/]*\)/_SUCCESS$|\1|p'
}

# run_files_missing_in_s3 <local run dir> <S3 keys from list_s3_stage_keys> —
# prints the run's local files that aren't in S3 (as <run>/<path>). Nothing
# printed (and status 0) means every file is there. Returns 2 if the run dir
# couldn't be read or compared, so callers never take that as "nothing missing".
# Names are enough: S3 stores each object whole or not at all, so an
# interrupted sync shows up as missing files, and a _SUCCESS in S3 alone
# doesn't prove the rest made it (aws s3 sync doesn't upload it last).
run_files_missing_in_s3() {
    local dir="${1%/}" keys="$2" run files rc=0
    run=$(basename "$dir")
    files=$(cd "$dir" && find . -type f) || return 2
    # grep exits 1 when it prints nothing (no missing files), 2 on error
    printf '%s\n' "$files" | sed "s|^\./|${run}/|" \
        | grep -vxF -f <(printf '%s\n' "$keys") || rc=$?
    [[ $rc -le 1 ]] || return 2
}

# =============================================================================
# Id-seeded hubs (PrimoRefreshHarvester): keeping the seed durable
# =============================================================================
# These hubs look up every id they already hold that slicing the hub's set did
# not return: the previous harvest, plus ids banked under <hub>/discovery/ by
# discovery and by slicing, plus the list of ids earlier harvests did not find.
# All are read from the box's disk, which is not durable -- the box gets
# replaced. S3 holds a copy of each, and these helpers bring them back before a
# run needs them.

# id_seeded_hubs — hubs i3.conf gives a Primo view (harvest.discovery.viewParams),
# one per line. A stand-in for "hubs harvested by PrimoRefreshHarvester", which
# only the Scala profiles know: it reads flat `hub.key = value` lines, as the
# conf is written, and a hub given a view while still on another harvester
# would be listed too. Good enough for restoring files; not for anything that
# decides what gets harvested.
id_seeded_hubs() {
    [[ -f "${I3_CONF:-}" ]] || return 0
    sed -n -E 's/^[[:space:]]*([A-Za-z0-9_-]+)\.harvest\.discovery\.viewParams[[:space:]]*=.*/\1/p' "$I3_CONF" | sort -u
}

# is_id_seeded_hub <hub> — true if the hub is listed by id_seeded_hubs.
is_id_seeded_hub() {
    id_seeded_hubs | grep -qxF -- "$1"
}

# The file discovery writes when it has read a hub's whole window. The next run
# narrows its window to the time since, so it must never be on a box (or in S3)
# ahead of the id files it vouches for: it always travels after them.
DISCOVERY_MARKER="_LAST_COMPLETE_RUN"

# The harvester's list of ids it asked for and did not find, kept beside the
# banked ids (PrimoRefreshHarvester.MissingFileName). Each harvest asks for
# them again, so losing it lets go of ids on a single empty answer.
#
# Unlike an id file it is rewritten by every harvest, so the box's copy and
# S3's can differ, and neither may simply replace the other: the box's is
# newer after an upload that failed, and S3's is the only one after a box was
# replaced. So S3's copy is always FOLDED INTO the box's (merge_not_found_list),
# never copied over it. An id that S3 still lists and the box has since found
# comes back for one more lookup, which costs a request and loses nothing.
NOT_FOUND_LIST="_NOT_FOUND.tsv"
# Left on the box when S3's copy could not be folded in. While it is there the
# box's list may be missing ids S3 holds, and must not replace S3's.
NOT_FOUND_UNMERGED="_NOT_FOUND.unmerged"

# merge_not_found_list <hub> — fold S3's copy of the hub's not-found list into
# the box's: every id the box lists stays as the box has it, and every id only
# S3 lists is added. No list in S3 is not an error. Returns 1, and leaves the
# box's list and a $NOT_FOUND_UNMERGED marker, if the merge could not be done.
# The marker goes down first and comes off only on success, so no way of
# failing part-way leaves the box's list looking merged.
merge_not_found_list() {
    local hub="$1" dest="$DPLA_DATA/$1/discovery" src tmp rc=0
    src="$(s3_stage_uri "$hub" discovery)"
    mkdir -p "$dest" && : > "$dest/$NOT_FOUND_UNMERGED" || return 1
    tmp="$(mktemp -d "${TMPDIR:-/tmp}/not-found.XXXXXX")" || return 1
    if aws s3 sync "$src/" "$tmp/" --exclude "*" --include "$NOT_FOUND_LIST" --only-show-errors; then
        if [[ -f "$tmp/$NOT_FOUND_LIST" ]]; then
            [[ -f "$dest/$NOT_FOUND_LIST" ]] || : > "$dest/$NOT_FOUND_LIST"
            # First line seen for an id wins, and the box's file is read first.
            awk -F'\t' '$1 != "" && !seen[$1]++' "$dest/$NOT_FOUND_LIST" "$tmp/$NOT_FOUND_LIST" > "$tmp/merged" \
                && mv "$tmp/merged" "$dest/$NOT_FOUND_LIST" || rc=1
        fi
    else
        rc=1
    fi
    rm -rf "$tmp"
    [[ $rc -ne 0 ]] || rm -f "$dest/$NOT_FOUND_UNMERGED"
    return "$rc"
}

# restore_discovery_ids <hub> — copy the hub's banked ids down from S3, fold
# S3's not-found list into the box's, then copy the complete-run marker. Only
# ever adds or refreshes local files; nothing local is deleted. A hub with
# nothing banked in S3 is not an error. If the ids do not all arrive, the
# marker on the box is left as it was and 1 is returned.
restore_discovery_ids() {
    local hub="$1" dest="$DPLA_DATA/$1/discovery" src
    src="$(s3_stage_uri "$hub" discovery)"
    mkdir -p "$dest"
    if ! aws s3 sync "$src/" "$dest/" --exclude "$DISCOVERY_MARKER" --exclude "$NOT_FOUND_LIST" --only-show-errors; then
        # S3's list was not folded in either, and the box's must say so.
        : > "$dest/$NOT_FOUND_UNMERGED"
        return 1
    fi
    merge_not_found_list "$hub" || return 1
    aws s3 sync "$src/" "$dest/" --exclude "*" --include "$DISCOVERY_MARKER" --only-show-errors
}

# upload_discovery_ids <hub> — copy the hub's banked ids and its not-found
# list up to S3, then the complete-run marker. Nothing in S3 is deleted. A hub with no discovery
# directory is not an error. If the ids do not all arrive, the marker is not
# sent and 1 is returned.
upload_discovery_ids() {
    local hub="$1" src="$DPLA_DATA/$1/discovery" dest
    [[ -d "$src" ]] || return 0
    dest="$(s3_stage_uri "$hub" discovery)"
    # Take the marker as it stands BEFORE the id files are chosen. A discovery
    # run finishing mid-upload could otherwise have its marker sent without its
    # ids; a marker copied first vouches only for ids already on disk, so S3
    # can lag the box but never lead it.
    local snap rc=0
    snap="$(mktemp -d "${TMPDIR:-/tmp}/discovery-marker.XXXXXX")" || return 1
    if [[ -f "$src/$DISCOVERY_MARKER" ]]; then
        cp -p "$src/$DISCOVERY_MARKER" "$snap/" || rc=1
    fi
    # A list that S3's copy was never folded into must not replace S3's: try
    # the merge again first, and send the id files without the list if it
    # still cannot be done.
    local send_list=1
    if [[ -f "$src/$NOT_FOUND_UNMERGED" ]] && ! merge_not_found_list "$hub"; then
        send_list=""
    fi
    # shellcheck disable=SC2086
    [[ $rc -ne 0 ]] \
        || aws s3 sync "$src/" "$dest/" --exclude "*" --include "*.ids" \
            ${send_list:+--include "$NOT_FOUND_LIST"} --only-show-errors || rc=1
    [[ $rc -ne 0 ]] \
        || aws s3 sync "$snap/" "$dest/" --exclude "*" --include "$DISCOVERY_MARKER" --only-show-errors || rc=1
    rm -rf "$snap"
    [[ $rc -eq 0 && -n "$send_list" ]]
}

# restore_seed_harvest <hub> — if the box holds no complete harvest for the hub,
# download the newest complete one from S3 so the next harvest has a seed.
# Does nothing when a complete harvest is already here. Returns 1 if there is
# none here and none could be fetched.
restore_seed_harvest() {
    local hub="$1" dir="$DPLA_DATA/$1/harvest" runs newest src d
    local run_re="^[0-9]{8}_[0-9]{6}-${hub}-OriginalRecord\\.avro\$"
    # Same test the harvester applies: this hub's harvest, by name, and complete.
    for d in "$dir"/*/; do
        [[ -f "${d}_SUCCESS" ]] && basename "$d" | grep -Eq -- "$run_re" && return 0
    done
    runs=$(list_s3_complete_runs "$hub" harvest) || {
        log_warn "No complete $hub harvest on this box, and S3 could not be listed"
        return 1
    }
    newest=$(printf '%s\n' "$runs" | grep -E -- "$run_re" | sort | tail -1) || true
    if [[ -z "$newest" ]]; then
        log_warn "No complete $hub harvest on this box or in S3; the harvest needs $hub.harvest.seed"
        return 1
    fi
    src="$(s3_stage_uri "$hub" harvest)/$newest"
    log_info "No complete $hub harvest on this box; restoring $newest from S3 to seed from"
    mkdir -p "$dir/$newest"
    # _SUCCESS last, so a download that is cut short never looks complete.
    if aws s3 sync "$src/" "$dir/$newest/" --exclude "_SUCCESS" --only-show-errors \
        && aws s3 cp "$src/_SUCCESS" "$dir/$newest/_SUCCESS" --only-show-errors; then
        record_data_history "$hub" RESTORED "$src/ -> $dir/$newest"
    else
        log_warn "Could not restore $newest from S3"
        return 1
    fi
}

# sync_run_to_s3 <hub> <stage> <local run dir> — upload one complete run dir,
# _SUCCESS last. Any _SUCCESS already in S3 for the run is removed first, so a
# repeat sync that's cut short leaves the run incomplete there too.
sync_run_to_s3() {
    local hub="$1" stage="$2" dir="${3%/}" dest
    if [[ ! -f "$dir/_SUCCESS" ]]; then
        log_warn "Not syncing $dir: it has no _SUCCESS (incomplete run)"
        return 1
    fi
    dest="$(s3_stage_uri "$hub" "$stage")/$(basename "$dir")"
    if aws s3 rm "$dest/_SUCCESS" --only-show-errors \
        && aws s3 sync "$dir/" "$dest/" --exclude "_SUCCESS" --only-show-errors \
        && aws s3 cp "$dir/_SUCCESS" "$dest/_SUCCESS" --only-show-errors; then
        record_data_history "$hub" SYNCED "$dir -> $dest/"
    else
        record_data_history "$hub" "SYNC FAILED" "$dir -> $dest/"
        return 1
    fi
}

# record_data_history <hub> <action> <detail> — append one line to
# $I3_HOME/logs/data-history/<hub>.log: a permanent record of every run synced
# to S3 or deleted from the box (the ingest log is overwritten each launch).
# Tab-separated: UTC time, hub, action, detail. Never fails the caller.
record_data_history() {
    local hub="$1" action="$2" detail="$3" dir="${I3_HOME}/logs/data-history"
    { mkdir -p "$dir" \
        && printf '%s\t%s\t%s\t%s\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "$hub" "$action" "$detail" \
            >> "$dir/$hub.log"; } 2>/dev/null || true
}

# =============================================================================
# Initialization
# =============================================================================

# Auto-initialize when sourced (can be disabled with COMMON_NO_INIT=1)
if [[ -z "${COMMON_NO_INIT:-}" ]]; then
    setup_colors
    init_paths
fi
