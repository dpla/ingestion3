#!/usr/bin/env python3
"""
Smithsonian ingest orchestrator.

Runs the full Smithsonian ingest pipeline end-to-end with optional human
review checkpoints after preprocessing, harvest, mapping, and pipeline.

Stages:
    1  download    aws s3 sync from dpla-hub-si
    2  preprocess  fix-si.sh                             → CHECKPOINT (if not --auto)
    3  harvest     harvest.sh smithsonian, reading the folder prepared for this
                   delivery (i3.conf's dated path is ignored)
                                                         → CHECKPOINT (if not --auto)
    4  mapping     ingest.sh smithsonian --mapping-only  → CHECKPOINT (if not --auto)
    5  pipeline    ingest.sh smithsonian --resume-from enrichment

Stages already complete are skipped automatically. Use --start-at to resume
from a specific stage after a failure.

Usage:
    python3 special_cases/smithsonian/launch_smithsonian.py                        # human checkpoints (default)
    python3 special_cases/smithsonian/launch_smithsonian.py --auto                 # no checkpoints, full run
    python3 special_cases/smithsonian/launch_smithsonian.py --date 2026-04-03
    python3 special_cases/smithsonian/launch_smithsonian.py --start-at harvest
    python3 special_cases/smithsonian/launch_smithsonian.py --start-at mapping
    python3 special_cases/smithsonian/launch_smithsonian.py --start-at pipeline
"""

import argparse
import base64
import json
import os
import re
import subprocess
import sys
import time

# ── config ───────────────────────────────────────────────────────────────────
def _load_dotenv():
    cfg = {}
    env_file = os.path.normpath(
        os.path.join(os.path.dirname(os.path.abspath(__file__)), "../../..", ".env")
    )
    if os.path.exists(env_file):
        with open(env_file) as f:
            for line in f:
                line = line.strip()
                if line and not line.startswith("#") and "=" in line:
                    k, v = line.split("=", 1)
                    cfg[k.strip()] = os.path.expanduser(v.strip().strip('"').strip("'"))
    creds = cfg.get("AWS_SHARED_CREDENTIALS_FILE")
    if creds:
        os.environ.setdefault("AWS_SHARED_CREDENTIALS_FILE", creds)
    return cfg

_env = _load_dotenv()
_env_file_exists = os.path.exists(os.path.normpath(
    os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "..", "..", ".env")
))
INSTANCE_ID = os.environ.get("INGEST_INSTANCE_ID") or _env.get("INGEST_INSTANCE_ID", "")
AWS_PROFILE: str | None = (
    os.environ.get("AWS_PROFILE")
    or _env.get("AWS_PROFILE")
    or ("dpla" if _env_file_exists else None)
)

S3_DELIVERY_BUCKET = "dpla-hub-si"
DATA_ROOT          = "/home/ec2-user/data/smithsonian"
INGEST_DIR         = "/home/ec2-user/ingestion3"
HARVEST_LOG        = "/home/ec2-user/data/si-harvest.log"
PIPELINE_LOG       = "/home/ec2-user/data/smithsonian-ingest.log"

DOWNLOAD_TIMEOUT_S   = 1800   # 30 min
PREPROCESS_TIMEOUT_S = 1200   # 20 min
MAPPING_TIMEOUT_S    = 5400   # 90 min — 7.8M records takes ~35–40 min; buffer for variance
POLL_INTERVAL_S      = 30
LOG_TAIL_LINES       = 20

STAGE_ORDER = ["download", "preprocess", "harvest", "mapping", "pipeline"]

S3_DATE_RE = re.compile(r"PRE\s+(\d{4}-\d{2}-\d{2})/")


# ── AWS / SSM helpers ─────────────────────────────────────────────────────────
def _aws(args):
    profile = [] if any(a.startswith("--profile") for a in args) else (["--profile", AWS_PROFILE] if AWS_PROFILE else [])
    r = subprocess.run(["aws"] + profile + args, capture_output=True, text=True)
    if r.returncode != 0:
        raise RuntimeError(f"aws {' '.join(args)} failed:\n{r.stderr.strip()}")
    return r.stdout.strip()


def ssm_run(shell_cmd, timeout_seconds=30, poll_seconds=4):
    encoded = base64.b64encode(shell_cmd.encode("utf-8")).decode("ascii")
    wrapped = f"sudo -u ec2-user bash -lc 'echo {encoded} | base64 -d | bash -l'"
    params  = json.dumps({"commands": [wrapped]})
    cmd_id  = _aws([
        "ssm", "send-command",
        "--instance-ids", INSTANCE_ID,
        "--document-name", "AWS-RunShellScript",
        "--timeout-seconds", str(timeout_seconds),
        "--parameters", params,
        "--query", "Command.CommandId",
        "--output", "text",
    ])
    deadline = time.time() + timeout_seconds
    while True:
        time.sleep(poll_seconds)
        status = _aws([
            "ssm", "get-command-invocation",
            "--command-id", cmd_id,
            "--instance-id", INSTANCE_ID,
            "--query", "Status",
            "--output", "text",
        ])
        if status not in ("Pending", "InProgress", "Delayed"):
            break
        if time.time() > deadline:
            raise RuntimeError(f"SSM timed out after {timeout_seconds}s")
    output = _aws([
        "ssm", "get-command-invocation",
        "--command-id", cmd_id,
        "--instance-id", INSTANCE_ID,
        "--query", "StandardOutputContent",
        "--output", "text",
    ])
    if status != "Success":
        try:
            stderr = _aws([
                "ssm", "get-command-invocation",
                "--command-id", cmd_id,
                "--instance-id", INSTANCE_ID,
                "--query", "StandardErrorContent",
                "--output", "text",
            ])
        except RuntimeError:
            stderr = "(could not fetch stderr)"
        raise RuntimeError(
            f"SSM ended with status {status}.\nStdout:\n{output}\nStderr:\n{stderr}"
        )
    return output


def ssm_bg(shell_cmd):
    inner_b64 = base64.b64encode(shell_cmd.encode("utf-8")).decode("ascii")
    bg_wrapper = (
        f"nohup bash -lc 'echo {inner_b64} | base64 -d | bash -l' "
        f"</dev/null >/dev/null 2>&1 & disown; echo launched"
    )
    result = ssm_run(bg_wrapper, timeout_seconds=30)
    if "launched" not in result:
        raise RuntimeError(f"Background launch may have failed. SSM output: {result!r}")


def slack_notify(msg):
    """Post to #tech-alerts via EC2 common.sh — same channel as ingest.sh milestones."""
    encoded = base64.b64encode(msg.encode()).decode()
    script = (
        f"source {INGEST_DIR}/scripts/common.sh\n"
        f"slack_notify \"$(echo {encoded} | base64 -d)\""
    )
    try:
        ssm_run(script, timeout_seconds=30, poll_seconds=3)
    except Exception:
        pass  # Slack failure is never fatal


def aws_s3_ls(s3_path):
    profile = ["--profile", AWS_PROFILE] if AWS_PROFILE else []
    try:
        r = subprocess.run(
            ["aws", "s3", "ls", s3_path] + profile,
            capture_output=True, text=True, timeout=30,
        )
    except (subprocess.TimeoutExpired, FileNotFoundError):
        return ""
    return r.stdout if r.returncode == 0 else ""


def find_latest_delivery():
    out   = aws_s3_ls(f"s3://{S3_DELIVERY_BUCKET}/")
    dates = [m.group(1) for m in (S3_DATE_RE.search(l) for l in out.splitlines()) if m]
    return sorted(dates)[-1] if dates else None


# ── display helpers ───────────────────────────────────────────────────────────
def banner(msg):
    print(f"\n{'─' * 64}\n  {msg}\n{'─' * 64}")

def info(msg=""):
    print(f"  {msg}")

def err(msg):
    print(f"\n  [ERROR] {msg}", file=sys.stderr)

def checkpoint_prompt(label, auto=False):
    """Block until the operator types y/yes or n/no. Skipped in --auto mode."""
    if auto:
        print(f"\n  [AUTO] Checkpoint '{label}' — continuing automatically.")
        return True
    print(f"\n{'═' * 64}")
    print(f"  ✋  HUMAN CHECKPOINT — {label}")
    print(f"{'═' * 64}")
    while True:
        try:
            ans = input("  Continue to next stage? [y/n]: ").strip().lower()
        except (EOFError, KeyboardInterrupt):
            print("\n  Interrupted.")
            return False
        if ans in ("y", "yes"):
            return True
        if ans in ("n", "no"):
            info("Aborting. Re-run with --start-at to resume from any stage.")
            return False
        info("Please enter y or n.")


# ── polling loop ──────────────────────────────────────────────────────────────
def poll_until_done(check_fn, log_fn, interval=POLL_INTERVAL_S):
    spin = ["|", "/", "─", "\\"]
    i    = 0
    while True:
        result = check_fn()
        if result is not None:
            print()
            return result
        snippet = (log_fn() or "").strip().splitlines()
        last    = snippet[-1] if snippet else ""
        print(f"\r  {spin[i % len(spin)]}  {last[:75]:<75}", end="", flush=True)
        i += 1
        time.sleep(interval)


# ── Stage 1: Download ─────────────────────────────────────────────────────────
def run_download(date):
    banner(f"Stage 1/5 — Download  s3://{S3_DELIVERY_BUCKET}/{date}/")
    dest = f"{DATA_ROOT}/originalRecords/{date}"

    count_str = ssm_run(
        f'find "{dest}" -maxdepth 1 -name "*.xml.gz" -type f 2>/dev/null | wc -l'
    ).strip()
    if count_str.isdigit() and int(count_str) > 0:
        size = ssm_run(f'du -sh "{dest}" 2>/dev/null | cut -f1').strip()
        info(f"Already present: {count_str} files, {size}. Skipping download.")
        return

    info(f"Syncing s3://{S3_DELIVERY_BUCKET}/{date}/ → {dest}/")
    info(f"(timeout {DOWNLOAD_TIMEOUT_S // 60} min)")
    ssm_run(
        f"aws s3 sync s3://{S3_DELIVERY_BUCKET}/{date}/ {dest}/",
        timeout_seconds=DOWNLOAD_TIMEOUT_S, poll_seconds=15,
    )
    count_str = ssm_run(
        f'find "{dest}" -maxdepth 1 -name "*.xml.gz" -type f 2>/dev/null | wc -l'
    ).strip()
    size = ssm_run(f'du -sh "{dest}" 2>/dev/null | cut -f1').strip()
    info(f"Download complete: {count_str} files, {size}")


# ── Stage 2: Preprocess ───────────────────────────────────────────────────────
def run_preprocess(date):
    banner("Stage 2/5 — Preprocess  (fix-si.sh)")
    dest   = f"{DATA_ROOT}/originalRecords/{date}"
    backup = f"{dest}/original_backup"

    check = ssm_run(f'[ -d "{backup}" ] && echo yes || echo no').strip()
    if check == "yes":
        count = ssm_run(
            f'find "{backup}" -maxdepth 1 -name "*.xml.gz" -type f 2>/dev/null | wc -l'
        ).strip()
        info(f"Already preprocessed (original_backup/ has {count} files). Skipping.")
        return

    info("Running fix-si.sh inline (this takes ~10–15 min) …")
    ssm_run(
        f"bash {INGEST_DIR}/scripts/harvest/fix-si.sh {date}",
        timeout_seconds=PREPROCESS_TIMEOUT_S, poll_seconds=15,
    )
    count = ssm_run(
        f'find "{backup}" -maxdepth 1 -name "*.xml.gz" -type f 2>/dev/null | wc -l'
    ).strip()
    size  = ssm_run(f'du -sh "{dest}" 2>/dev/null | cut -f1').strip()
    info(f"fix-si.sh done. original_backup/ has {count} files. Folder: {size}")


def preprocess_checkpoint(date):
    dest   = f"{DATA_ROOT}/originalRecords/{date}"
    backup = f"{dest}/original_backup"
    raw_count    = ssm_run(
        f'find "{dest}" -maxdepth 1 -name "*.xml.gz" -type f 2>/dev/null | wc -l'
    ).strip()
    backup_count = ssm_run(
        f'find "{backup}" -maxdepth 1 -name "*.xml.gz" -type f 2>/dev/null | wc -l'
    ).strip()
    folder_size  = ssm_run(f'du -sh "{dest}" 2>/dev/null | cut -f1').strip()

    info()
    info("Preprocessing summary:")
    info(f"  originalRecords/{date}/   : {raw_count} xml.gz files")
    info(f"  original_backup/          : {backup_count} xml.gz files")
    info(f"  Total folder size         : {folder_size}")
    info()
    info("Things to verify before continuing:")
    info("  • File counts match what you expect for this delivery")


# ── Stage 3: Harvest ──────────────────────────────────────────────────────────
def prepare_harvest_conf(date):
    """Write a copy of the box's i3.conf that points at this delivery's folder and
    return its path. i3.conf itself isn't changed, so its dated path can be old."""
    dest = f"{DATA_ROOT}/originalRecords/{date}"
    out = ssm_run(
        f'source {INGEST_DIR}/scripts/common.sh\n'
        f'set -e\n'
        f'if [ -z "$(find "{dest}" -maxdepth 1 -name "*.xml.gz" -type f 2>/dev/null | head -1)" ]; then\n'
        f'  echo "NO_FILES"; exit 0\n'
        f'fi\n'
        f'DIR=$(mktemp -d "${{TMPDIR:-/tmp}}/i3-smithsonian.XXXXXX")\n'
        f"sed -E 's|^([[:space:]]*smithsonian[.]harvest[.]endpoint[[:space:]]*=).*|\\1 \"{dest}/\"|' "
        f'"$I3_CONF" > "$DIR/i3.conf"\n'
        f"if ! grep -qE '^[[:space:]]*smithsonian[.]harvest[.]endpoint = \"{dest}/\"$' \"$DIR/i3.conf\"; then\n"
        f'  rm -rf "$DIR"; echo "NO_ENDPOINT"; exit 0\n'
        f'fi\n'
        f'echo "CONF=$DIR/i3.conf"',
        timeout_seconds=60,
    )
    m = re.search(r"^CONF=(/\S+)$", out, re.M)
    if m:
        return m.group(1)
    if "NO_FILES" in out:
        err(f"No .xml.gz files in {dest}. Re-run without --start-at to download and prepare them.")
    elif "NO_ENDPOINT" in out:
        err("smithsonian.harvest.endpoint isn't set in the box's i3.conf.")
    else:
        err(f"Couldn't prepare the harvest config. Output: {out!r}")
    sys.exit(1)


def run_harvest(date):
    banner("Stage 3/5 — Harvest  (harvest.sh smithsonian)")

    orig = f"{DATA_ROOT}/originalRecords/{date}"
    # The manifest names the folder the harvest read, so a harvest of another
    # delivery never counts as this one.
    done = ('[ -n "$LATEST" ] && [ -f "$LATEST/_SUCCESS" ] && [ "$LATEST" -nt "$ORIG" ] '
            '&& grep -qE "^Endpoint: *$ORIG/?$" "$LATEST/_MANIFEST" 2>/dev/null')
    check = ssm_run(
        f'ORIG="{orig}"\n'
        f'LATEST=$(ls -1dt {DATA_ROOT}/harvest/*/ 2>/dev/null | head -1 | sed "s:/$::")\n'
        f'{done} && echo "done:$LATEST" || echo pending'
    ).strip()
    if check.startswith("done:"):
        info(f"Harvest already complete (_SUCCESS found): {check[5:]}. Skipping.")
        return

    conf = prepare_harvest_conf(date)
    info(f"Launching harvest.sh smithsonian in background …")
    info(f"Reading: {orig}/")
    info(f"Log: {HARVEST_LOG}")
    info(f"Polling every {POLL_INTERVAL_S}s. Typically 3–4 hours.\n")

    ssm_bg(
        f"I3_CONF={conf} bash {INGEST_DIR}/scripts/harvest.sh smithsonian > {HARVEST_LOG} 2>&1; "
        f"rm -rf {os.path.dirname(conf)}"
    )
    slack_notify(f":rocket: *Smithsonian harvest launched* — delivery `{date}`\nLog: `{HARVEST_LOG}`")

    def check_fn():
        out = ssm_run(
            f'ORIG="{orig}"\n'
            f'LATEST=$(ls -1dt {DATA_ROOT}/harvest/*/ 2>/dev/null | head -1 | sed "s:/$::")\n'
            f'RUNNING=$(pgrep -af "harvest.sh smithsonian" || true)\n'
            f'if {done}; then echo "done:$LATEST"\n'
            f'elif [ -z "$RUNNING" ] && [ -n "$LATEST" ]; then echo "failed:$LATEST"\n'
            f'else echo "running"; fi',
            timeout_seconds=90,
        ).strip()
        return out if out.startswith("done:") or out.startswith("failed:") else None

    result = poll_until_done(check_fn, lambda: ssm_run(f'tail -2 {HARVEST_LOG} 2>/dev/null || true', timeout_seconds=90))
    if result.startswith("failed:"):
        slack_notify(f":x: *Smithsonian harvest FAILED* — `{result[7:]}`\nCheck `{HARVEST_LOG}`")
        err(f"Harvest ended without a finished harvest of {date}. Newest: {result[7:]}")
        err(f"Check {HARVEST_LOG}. Re-run with --start-at harvest to retry.")
        sys.exit(1)
    slack_notify(f":white_check_mark: *Smithsonian harvest complete* — `{result[5:]}`")


def expected_records(loadcount_text):
    """Total records in a delivery, from Smithsonian's loadcount file, or None."""
    totals = re.findall(r"^(?:edanmdm|ead) total records = ([\d,]+)\s*$", loadcount_text, re.M)
    return sum(int(t.replace(",", "")) for t in totals) if len(totals) == 2 else None


def compare_with_delivery(harvest_summary, loadcount_text):
    """One line comparing the harvested count with what Smithsonian says it sent."""
    expected = expected_records(loadcount_text)
    m = re.search(r"record count:\s*([\d,]+)", harvest_summary, re.I)
    if expected is None or not m:
        return "Couldn't compare with the delivery's own count (loadcount file or record count missing)."
    harvested = int(m.group(1).replace(",", ""))
    line = f"Smithsonian sent {expected:,} records; harvested {harvested:,}"
    if harvested == expected:
        return f"✓ {line}."
    return f"⚠ {line} ({harvested - expected:+,}). Check this before continuing."


def harvest_checkpoint(date):
    out = ssm_run(
        f'LATEST=$(ls -1dt {DATA_ROOT}/harvest/*/ 2>/dev/null | head -1 | sed "s:/$::")\n'
        f'echo "path=$LATEST"\n'
        f'echo "success=$([ -f "$LATEST/_SUCCESS" ] && echo yes || echo no)"\n'
        f'[ -f "$LATEST/_MANIFEST" ] && grep -i "record count" "$LATEST/_MANIFEST" | head -1 || true\n'
        f'echo "mtime=$(stat -c \'%y\' "$LATEST" 2>/dev/null | cut -d\'.\' -f1)"'
    ).strip()
    loadcount = ssm_run(f'cat "{DATA_ROOT}/originalRecords/{date}"/loadcount_*.txt 2>/dev/null || true')
    log = ssm_run(f'tail -{LOG_TAIL_LINES} {HARVEST_LOG} 2>/dev/null || echo "(no log)"')

    info()
    info("Harvest summary:")
    for line in out.splitlines():
        info(f"  {line}")
    info(f"  {compare_with_delivery(out, loadcount)}")
    info()
    info(f"Log tail (last {LOG_TAIL_LINES} lines of {HARVEST_LOG}):")
    for line in log.strip().splitlines():
        info(f"  {line}")
    info()
    info("Things to verify before continuing:")
    info("  • Harvested count matches what Smithsonian sent (above)")
    info("  • _SUCCESS is present (success=yes above)")
    info("  • No ERROR / exception lines in the log tail above")


# ── Stage 4: Mapping ──────────────────────────────────────────────────────────
def run_mapping(date):
    banner("Stage 4/5 — Mapping  (ingest.sh smithsonian --mapping-only)")

    orig = f"{DATA_ROOT}/originalRecords/{date}"
    # Mapping is delivery-specific if the harvest dir is newer than originalRecords/{date}
    # and the mapping dir is newer than that harvest dir.
    def _mapping_done_check(sentinel):
        return (
            f'ORIG="{orig}"\n'
            f'HLAT=$(ls -1dt {DATA_ROOT}/harvest/*/ 2>/dev/null | head -1 | sed "s:/$::")\n'
            f'LATEST=$(ls -1dt {DATA_ROOT}/mapping/*/ 2>/dev/null | head -1 | sed "s:/$::")\n'
            f'[ -n "$HLAT" ] && [ "$HLAT" -nt "$ORIG" ] && [ -n "$LATEST" ] && '
            f'[ -f "$LATEST/_MANIFEST" ] && [ "$LATEST" -nt "$HLAT" ] && '
            f'echo "done:$LATEST" || echo {sentinel}'
        )

    check = ssm_run(_mapping_done_check("pending")).strip()
    if check.startswith("done:"):
        info(f"Mapping already complete (_MANIFEST found): {check[5:]}. Skipping.")
        return

    info("Running ingest.sh smithsonian --mapping-only (blocks until complete) …")
    info(f"Log: {PIPELINE_LOG}")
    info("Typically ~35–40 min for 7.8M records.\n")

    ssm_run(
        f"bash {INGEST_DIR}/scripts/ingest.sh smithsonian --mapping-only > {PIPELINE_LOG} 2>&1",
        timeout_seconds=MAPPING_TIMEOUT_S, poll_seconds=30,
    )

    check = ssm_run(_mapping_done_check("failed")).strip()
    if not check.startswith("done:"):
        slack_notify(f":x: *Smithsonian mapping FAILED* — no `_MANIFEST`\nCheck `{PIPELINE_LOG}`")
        err(f"Mapping did not produce _MANIFEST. Check {PIPELINE_LOG}.")
        err("Re-run with --start-at mapping to retry.")
        sys.exit(1)
    slack_notify(f":white_check_mark: *Smithsonian mapping complete* — `{check[5:]}`")


def mapping_checkpoint():
    out = ssm_run(
        f'LATEST=$(ls -1dt {DATA_ROOT}/mapping/*/ 2>/dev/null | head -1 | sed "s:/$::")\n'
        f'echo "path=$LATEST"\n'
        f'[ -f "$LATEST/_MANIFEST" ] && grep -i "record count" "$LATEST/_MANIFEST" | head -1 || true'
    ).strip()
    log = ssm_run(f'tail -{LOG_TAIL_LINES} {PIPELINE_LOG} 2>/dev/null || echo "(no log)"')

    info()
    info("Mapping summary:")
    for line in out.splitlines():
        info(f"  {line}")
    info()
    info(f"Log tail (last {LOG_TAIL_LINES} lines of {PIPELINE_LOG}):")
    for line in log.strip().splitlines():
        info(f"  {line}")
    info()
    info("Things to verify before continuing:")
    info("  • Record count matches harvest count (should be 1:1)")
    info("  • No ERROR lines in the log tail above")


# ── Stage 5: Pipeline ─────────────────────────────────────────────────────────
def run_pipeline(date):
    banner("Stage 5/5 — Pipeline  (ingest.sh smithsonian --resume-from enrichment)")

    info("Launching ingest.sh smithsonian --resume-from enrichment in background …")
    info(f"Log: {PIPELINE_LOG}")
    info(f"Polling every {POLL_INTERVAL_S}s. Typically 1–2 hours.\n")

    ssm_bg(
        f"bash {INGEST_DIR}/scripts/ingest.sh smithsonian --resume-from enrichment > {PIPELINE_LOG} 2>&1"
    )

    orig = f"{DATA_ROOT}/originalRecords/{date}"

    def check_fn():
        out = ssm_run(
            f'ORIG="{orig}"\n'
            f'HLAT=$(ls -1dt {DATA_ROOT}/harvest/*/ 2>/dev/null | head -1 | sed "s:/$::")\n'
            f'MLAT=$(ls -1dt {DATA_ROOT}/mapping/*/ 2>/dev/null | head -1 | sed "s:/$::")\n'
            f'LATEST=$(ls -1dt {DATA_ROOT}/jsonl/*/ 2>/dev/null | head -1 | sed "s:/$::")\n'
            f'RUNNING=$(pgrep -af "ingest.sh smithsonian" || true)\n'
            f'if [ -n "$HLAT" ] && [ "$HLAT" -nt "$ORIG" ] && [ -n "$MLAT" ] && [ "$MLAT" -nt "$HLAT" ] '
            f'&& [ -f "$LATEST/_SUCCESS" ] && [ "$LATEST" -nt "$MLAT" ]; then echo "done:$LATEST"\n'
            f'elif [ -z "$RUNNING" ]; then echo "failed"\n'
            f'else echo "running"; fi',
            timeout_seconds=90,
        ).strip()
        return out if out.startswith("done:") or out == "failed" else None

    result = poll_until_done(check_fn, lambda: ssm_run(f'tail -2 {PIPELINE_LOG} 2>/dev/null || true', timeout_seconds=90))
    if result == "failed":
        slack_notify(f":x: *Smithsonian pipeline FAILED* — no jsonl `_SUCCESS`\nCheck `{PIPELINE_LOG}`")
        err("Pipeline exited without jsonl/_SUCCESS.")
        err(f"Check {PIPELINE_LOG}. Re-run with --start-at pipeline to retry.")
        sys.exit(1)
    slack_notify(f":tada: *Smithsonian pipeline complete* — `{result[5:]}`\nReady for post-indexer.")


def pipeline_checkpoint():
    jsonl_out = ssm_run(
        f'LATEST=$(ls -1dt {DATA_ROOT}/jsonl/*/ 2>/dev/null | head -1 | sed "s:/$::")\n'
        f'echo "path=$LATEST"\n'
        f'echo "success=$([ -f "$LATEST/_SUCCESS" ] && echo yes || echo no)"\n'
        f'[ -f "$LATEST/_MANIFEST" ] && grep -i "record count" "$LATEST/_MANIFEST" | head -1 || true'
    ).strip()
    log = ssm_run(f'tail -{LOG_TAIL_LINES} {PIPELINE_LOG} 2>/dev/null || echo "(no log)"')

    info()
    info("Pipeline summary (jsonl):")
    for line in jsonl_out.splitlines():
        info(f"  {line}")
    info()
    info(f"Log tail (last {LOG_TAIL_LINES} lines of {PIPELINE_LOG}):")
    for line in log.strip().splitlines():
        info(f"  {line}")
    info()
    info("Things to verify before finishing:")
    info("  • jsonl _SUCCESS is present (success=yes above)")
    info("  • Record count is close to the harvest count")
    info("  • Log shows S3 upload lines (no S3 errors)")


# ── main ──────────────────────────────────────────────────────────────────────
def main():
    parser = argparse.ArgumentParser(
        description="Smithsonian ingest orchestrator — automated with optional human checkpoints."
    )
    parser.add_argument("--date", help="Delivery date YYYY-MM-DD (default: latest in s3://dpla-hub-si/)")
    parser.add_argument(
        "--start-at",
        choices=STAGE_ORDER,
        default="download",
        metavar="STAGE",
        help=f"Resume from this stage. Choices: {', '.join(STAGE_ORDER)}. Default: download",
    )
    parser.add_argument(
        "--auto",
        action="store_true",
        help="Skip all human checkpoints and run straight through.",
    )
    args = parser.parse_args()

    date = args.date
    if not date:
        date = find_latest_delivery()
        if not date:
            sys.exit(f"Could not find any deliveries in s3://{S3_DELIVERY_BUCKET}/")
        print(f"(auto-detected latest delivery: {date})")
    if not re.match(r"^\d{4}-\d{2}-\d{2}$", date):
        sys.exit(f"Invalid --date {date!r}. Use YYYY-MM-DD.")

    start_idx = STAGE_ORDER.index(args.start_at)
    mode = "automatic (no checkpoints)" if args.auto else "interactive (human checkpoints)"

    print(f"\n  Smithsonian Ingest Orchestrator")
    print(f"  Delivery : {date}")
    print(f"  Start at : {args.start_at}")
    print(f"  Mode     : {mode}")

    if start_idx <= STAGE_ORDER.index("download"):
        run_download(date)

    if start_idx <= STAGE_ORDER.index("preprocess"):
        run_preprocess(date)
        preprocess_checkpoint(date)
        if not checkpoint_prompt("after preprocessing — verify file counts", auto=args.auto):
            sys.exit(0)

    if start_idx <= STAGE_ORDER.index("harvest"):
        run_harvest(date)
        harvest_checkpoint(date)
        if not checkpoint_prompt("after harvest — verify record count and log", auto=args.auto):
            sys.exit(0)

    if start_idx <= STAGE_ORDER.index("mapping"):
        run_mapping(date)
        mapping_checkpoint()
        if not checkpoint_prompt("after mapping — verify 1:1 record count with harvest", auto=args.auto):
            sys.exit(0)

    if start_idx <= STAGE_ORDER.index("pipeline"):
        run_pipeline(date)
        pipeline_checkpoint()
        if not checkpoint_prompt("after pipeline — verify jsonl output and S3 sync", auto=args.auto):
            sys.exit(0)

    print("\n  ✅  All stages complete. Smithsonian ingest done.\n")


if __name__ == "__main__":
    main()