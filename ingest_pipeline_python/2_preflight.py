#!/usr/bin/env python3
"""
DPLA ingestion pre-flight checks.

Runs the usual before-every-ingest checks against the EC2 box and prints
a clean summary. Exits 0 if everything is GOOD, 1 otherwise.

Usage:
    python3 2_preflight.py                            # full checks — prompts for hub
    python3 2_preflight.py --hub njde                 # full checks for a specific hub
    python3 2_preflight.py --hub njde --endpoint-only # skip box-state checks; just verify the endpoint
    python3 2_preflight.py --hub njde --skip-endpoint # opposite: skip the endpoint check
    python3 2_preflight.py --no-start                 # don't auto-start the EC2 if it's stopped

The endpoint is ALWAYS read from i3.conf for the given hub — there is no
manual endpoint override. If you need to test a different URL, edit i3.conf
or point I3_CONF at a different file.

With no --hub (and an empty prompt), the endpoint check is skipped and you
just get the base box-state checks (instance, repo, JAR, ownership, disk).

Requirements:
    - aws CLI installed and authenticated (aws sts get-caller-identity should work)
    - IAM permissions for ec2:DescribeInstances, ec2:StartInstances,
      ssm:SendCommand, ssm:GetCommandInvocation on the target instance
    - curl in PATH (for the endpoint check)
"""

import argparse
import base64
import contextlib
import io
import json
import os
import re
import shlex
import subprocess
import sys
import tempfile
import time
from datetime import datetime

# ---------- config ----------

# Two repos that have to be in sync on the box for ingests to work correctly:
#   - ingestion3      → Scala/Spark pipeline code; lives on `main`.
#   - ingestion3-conf → HOCON hub config (i3.conf); lives on `master`.
# Both are checked because either being stale silently breaks ingests in
# different ways (stale code → wrong behavior; stale conf → harvester reads
# wrong endpoint, may NPE, may use deleted directories, etc.).
INGEST_REPO = {
    "path":   "/home/ec2-user/ingestion3",
    "branch": "main",
    "label":  "ingestion3 (code)",
}
CONF_REPO = {
    "path":   "/home/ec2-user/ingestion3-conf",
    "branch": "master",
    "label":  "ingestion3-conf (i3.conf)",
}

# Kept for backwards compatibility with any external callers — points at the
# code repo, since that's what the original constants targeted.
REPO_PATH = INGEST_REPO["path"]
REMOTE_URL = "https://github.com/dpla/ingestion3.git"
REMOTE_BRANCH = INGEST_REPO["branch"]

def _load_dotenv():
    cfg = {}
    env_file = os.path.normpath(
        os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", ".env")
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
    os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", ".env")
))
# Instance ID: real env var first (CI), .env fallback (local operator).
INSTANCE_ID = os.environ.get("INGEST_INSTANCE_ID") or _env.get("INGEST_INSTANCE_ID", "")
# AWS profile: env var → .env → "dpla" when .env exists (preserves local behaviour)
#              → None when neither is present (CI: use role/ambient creds, omit --profile).
# If AWS_PROFILE is explicitly exported (even as empty string) it takes precedence —
# this lets the batch script clear the profile for EC2 instance-role auth.
if "AWS_PROFILE" in os.environ:
    AWS_PROFILE = os.environ["AWS_PROFILE"] or None
else:
    AWS_PROFILE = _env.get("AWS_PROFILE") or ("dpla" if _env_file_exists else None)
_conf_repo = _env.get("INGESTION3_CONF_REPO",
                       os.path.expanduser("~/Documents/Repos/ingestion3-conf"))
CONF_PATH = os.environ.get("I3_CONF") or os.path.join(_conf_repo, "i3.conf")

# Hubs whose folder in s3://dpla-master-dataset/ isn't their i3.conf name.
# Same map as resolve_s3_prefix in scripts/common.sh.
S3_PREFIX_ALIASES = {"hathi": "hathitrust", "tn": "tennessee"}


def s3_prefix(hub):
    """The hub's folder in s3://dpla-master-dataset/."""
    return S3_PREFIX_ALIASES.get(hub, hub)


# Shell command for the box: prints one line per pipeline process running
# (a pipeline shell script, a monthly batch, or a Scala entry point), and
# nothing when it's idle. pgrep exits 1 when nothing matches; any other
# failure exits nonzero, so the SSM command fails and callers stop instead of
# treating the box as idle. Commands are sent base64-encoded, so pgrep can't
# match the SSM wrapper's own command line.
PIPELINE_PROCS_CMD = (
    "pgrep -u ec2-user -af '"
    "^(/usr/bin/|/bin/)?bash [^ ]*scripts/(harvest/)?"
    "(ingest|harvest|remap|mapping|enrich|jsonl|discover|batch-ingest|auto-ingest|s3-sync|prune-hub-data|cleanup-box|"
    "nara-ingest|community-webs-ingest|community-webs-export|fix-si|harvest-va)\\.sh( |$)"
    "|^(/usr/bin/|/bin/)?bash [^ ]*monthly-batch-[A-Za-z0-9]+\\.sh"
    "|java .*dpla\\.ingestion3\\.(entries|utils)\\.'; "
    "rc=$?; [ $rc -le 1 ] || { echo \"pgrep failed (exit $rc)\" >&2; exit $rc; }"
)

# ---------- tiny output helpers ----------
def header(title):
    print()
    print("=" * 70)
    print(f"  {title}")
    print("=" * 70)

def ok(msg):
    print(f"  [GOOD]    {msg}")

def warn(msg):
    print(f"  [CAUTION] {msg}")

def bad(msg):
    print(f"  [BAD]     {msg}")

def info(msg):
    print(f"  {msg}")

# ---------- AWS CLI wrappers ----------
def aws(args, capture=True):
    """Run an aws CLI command. Returns stdout text (stripped) on success."""
    if any(a.startswith("--profile") for a in args):
        profile = []
    else:
        profile = ["--profile", AWS_PROFILE] if AWS_PROFILE else []
    result = subprocess.run(
        ["aws"] + profile + args,
        capture_output=capture,
        text=True,
    )
    if result.returncode != 0:
        raise RuntimeError(
            f"aws {' '.join(args)} failed:\n{result.stderr.strip()}"
        )
    return result.stdout.strip()

def ssm_run(shell_cmd, timeout_seconds=120, poll_seconds=5):
    """
    Send a shell command to the EC2 instance via SSM (as ec2-user, login shell)
    and return its standard output. Raises RuntimeError on failure.
    """
    # Base64-encode the payload so the outer shell (running as root via SSM)
    # can't mangle any $VAR / $() / quotes before the inner ec2-user bash sees it.
    encoded = base64.b64encode(shell_cmd.encode("utf-8")).decode("ascii")
    wrapped = (
        f"sudo -u ec2-user bash -lc 'echo {encoded} | base64 -d | bash -l'"
    )
    params = json.dumps({"commands": [wrapped]})

    cmd_id = aws([
        "ssm", "send-command",
        "--instance-ids", INSTANCE_ID,
        "--document-name", "AWS-RunShellScript",
        "--timeout-seconds", str(timeout_seconds),
        "--parameters", params,
        "--query", "Command.CommandId",
        "--output", "text",
    ])

    # Poll for completion.
    deadline = time.time() + timeout_seconds
    while True:
        time.sleep(poll_seconds)
        status = aws([
            "ssm", "get-command-invocation",
            "--command-id", cmd_id,
            "--instance-id", INSTANCE_ID,
            "--query", "Status",
            "--output", "text",
        ])
        if status not in ("Pending", "InProgress", "Delayed"):
            break
        if time.time() > deadline:
            raise RuntimeError(f"SSM command {cmd_id} timed out after {timeout_seconds}s")

    output = aws([
        "ssm", "get-command-invocation",
        "--command-id", cmd_id,
        "--instance-id", INSTANCE_ID,
        "--query", "StandardOutputContent",
        "--output", "text",
    ])
    err = aws([
        "ssm", "get-command-invocation",
        "--command-id", cmd_id,
        "--instance-id", INSTANCE_ID,
        "--query", "StandardErrorContent",
        "--output", "text",
    ])

    if status != "Success":
        raise RuntimeError(
            f"SSM command ended with status {status}.\n"
            f"STDOUT:\n{output}\nSTDERR:\n{err}"
        )
    return output

# ---------- the actual checks ----------
def check_instance_state(auto_start=True):
    header("1. EC2 instance state")
    raw = aws([
        "ec2", "describe-instances",
        "--instance-ids", INSTANCE_ID,
        "--query", "Reservations[0].Instances[0].{State:State.Name,Type:InstanceType,IP:PublicIpAddress}",
        "--output", "json",
    ])
    data = json.loads(raw)
    state = data.get("State")
    info(f"Instance: {INSTANCE_ID}")
    info(f"Type:     {data.get('Type')}")
    info(f"IP:       {data.get('IP')}")
    info(f"State:    {state}")
    if state == "running":
        ok("Instance already running.")
        return True
    if state in ("stopped", "stopping"):
        if not auto_start:
            warn("Instance is stopped and --no-start was set. Skipping startup.")
            return False
        info("Starting instance...")
        aws(["ec2", "start-instances", "--instance-ids", INSTANCE_ID])
        aws(["ec2", "wait", "instance-running", "--instance-ids", INSTANCE_ID])
        info("Waiting 30s for SSM agent to come up...")
        time.sleep(30)
        ok("Instance started.")
        return True
    bad(f"Instance in unexpected state '{state}'. Fix manually.")
    return False

def running_pipeline():
    """Pipeline processes running on the box, one per line ('' when idle)."""
    return ssm_run(PIPELINE_PROCS_CMD, timeout_seconds=30).strip()


def refuse_reset_if_busy(label):
    """True (and explains why) if a reset must wait: resetting the checkout
    under a running ingest changes the scripts and code it's running."""
    busy = running_pipeline()
    if not busy:
        return False
    bad(f"{label}: not resetting while the pipeline is running on the box:")
    for line in busy.splitlines()[:5]:
        info(f"  {line[:160]}")
    info("Resetting now would change the code under that run. Wait for it to finish, then rerun preflight.")
    return True


def check_repo_sync(repo, header_num="2", auto_reset=False, interactive=True):
    """Check if a repo on the box is in sync with origin/<branch>.

    `repo` is a dict with keys: path, branch, label.
    Uses the box's existing `origin` remote (already authenticated for both
    code and conf repos as of the deploy-key fix), so no remote URL needs to
    be passed.

    Behavior when the box is behind origin:
      - auto_reset=True   → pull immediately without prompting
      - interactive=True  → prompt the user "Pull N commits? [y/N]"
      - both False        → warn and return False (operator must reset manually)
    """
    header(f"{header_num}. Repo sync: {repo['label']}")
    cmd = (
        f"cd {repo['path']} && "
        f"git fetch origin {repo['branch']} 2>/dev/null && "
        "echo '--- BRANCH ---' && git rev-parse --abbrev-ref HEAD && "
        "echo '--- LOCAL ---' && git log --oneline -1 HEAD && "
        f"echo '--- REMOTE ---' && git log --oneline -1 origin/{repo['branch']} && "
        f"echo '--- DIFF ---' && git rev-list --left-right --count HEAD...origin/{repo['branch']}"
    )
    out = ssm_run(cmd)
    print(out.rstrip())

    # Check current branch name — fail immediately if wrong branch.
    current_branch = None
    lines = out.splitlines()
    for i, line in enumerate(lines):
        if line.strip() == "--- BRANCH ---" and i + 1 < len(lines):
            current_branch = lines[i + 1].strip()
            break
    if current_branch and current_branch != repo["branch"]:
        bad(f"{repo['label']}: on branch '{current_branch}', expected '{repo['branch']}'.")
        if auto_reset:
            branch = repo["branch"]
            if refuse_reset_if_busy(repo["label"]):
                return False
            info(f"Auto-switching to {branch}…")
            switch_cmd = (
                f"cd {repo['path']} && "
                f"git checkout -f {branch} && "
                f"git reset --hard origin/{branch}"
            )
            print(ssm_run(switch_cmd).rstrip())
            ok(f"{repo['label']}: switched to {branch} and reset.")
            return True
        info(f"Switch back before ingesting:  git checkout {repo['branch']}  (on the box)")
        return False

    # Parse the ahead/behind counts.
    ahead, behind = 0, 0
    for line in lines:
        parts = line.strip().split()
        if len(parts) == 2 and all(p.isdigit() for p in parts):
            ahead, behind = int(parts[0]), int(parts[1])
            break

    branch = repo["branch"]
    if ahead == 0 and behind == 0:
        ok(f"{repo['label']}: in sync with origin/{branch}.")
        return True

    if behind > 0:
        info(f"{repo['label']}: behind origin/{branch} by {behind} commits.")

        do_pull = auto_reset  # True for GHA/--auto-pull; False for --no-pull
        if not do_pull and interactive:
            try:
                answer = input(
                    f"  Pull {behind} commit(s) from origin/{branch} into "
                    f"{repo['path']} on the box? [Y/n] "
                ).strip().lower()
                do_pull = answer not in ("n", "no")
            except EOFError:
                do_pull = True  # stdin closed — default to pulling

        if do_pull:
            if refuse_reset_if_busy(repo["label"]):
                return False
            info(f"Pulling: git reset --hard origin/{branch} on the box...")
            reset_cmd = (
                f"cd {repo['path']} && "
                f"git reset --hard origin/{branch} && "
                "git log --oneline -1"
            )
            print(ssm_run(reset_cmd).rstrip())
            ok(f"{repo['label']}: reset complete.")
            return True

        warn(f"{repo['label']}: behind origin — left as-is. Run git reset --hard origin/{branch} on the box when ready.")
        return False

    # ahead > 0, behind == 0
    warn(f"{repo['label']}: {ahead} commits ahead of origin/{branch} (unpushed changes on the box).")
    info("Probably safe if your hub isn't affected by those commits. Flag it to your team.")
    return True  # non-blocking

def check_jar_freshness(auto_rebuild=False):
    header("3. Fat JAR freshness")
    cmd = f"""
cd {REPO_PATH}
JAR=$(ls -1 target/scala-*/ingestion3-assembly-*.jar 2>/dev/null | head -1)
if [ -z "$JAR" ]; then
  echo "JAR:    (not found)"
  echo "COMMIT: $(git log -1 --format=%cd --date=iso)"
  echo "VERDICT: NOT GOOD -- no JAR exists. Run sbt assembly before ingesting."
  exit 0
fi
JAR_EPOCH=$(stat -c %Y "$JAR")
COMMIT_EPOCH=$(git log -1 --format=%ct)
JAR_DATE=$(date -d @$JAR_EPOCH "+%Y-%m-%d %H:%M:%S")
COMMIT_DATE=$(date -d @$COMMIT_EPOCH "+%Y-%m-%d %H:%M:%S")
echo "JAR:    $JAR_DATE   ($JAR)"
echo "COMMIT: $COMMIT_DATE   ($(git log -1 --format='%h %s'))"
if [ $JAR_EPOCH -ge $COMMIT_EPOCH ]; then
  DIFF_HOURS=$(( (JAR_EPOCH - COMMIT_EPOCH) / 3600 ))
  echo "VERDICT: GOOD -- JAR is $DIFF_HOURS hours newer than the latest commit."
else
  DIFF_HOURS=$(( (COMMIT_EPOCH - JAR_EPOCH) / 3600 ))
  echo "VERDICT: NOT GOOD -- JAR is $DIFF_HOURS hours older than the latest commit. Run sbt assembly."
fi
""".strip()
    out = ssm_run(cmd)
    print(out.rstrip())
    if "VERDICT: GOOD" in out:
        ok("JAR is fresh.")
        return True

    bad("JAR is stale or missing.")
    busy = running_pipeline()
    if busy:
        bad("Not rebuilding while the pipeline is running on the box "
            "(sbt clean removes the JAR the run uses):")
        for line in busy.splitlines()[:5]:
            info(f"  {line[:160]}")
        info("Wait for it to finish, then rerun preflight.")
        return False
    if not auto_rebuild:
        try:
            answer = input("  Rebuild fat JAR now? (sbt clean assembly — takes ~10 min) [y/N] ").strip().lower()
        except EOFError:
            answer = ""
        if answer not in ("y", "yes"):
            info("Skipping rebuild. Run `sbt clean assembly` on the box before ingesting.")
            return False
    else:
        info("Non-interactive: auto-rebuilding fat JAR (sbt clean assembly)...")

    return _run_sbt_assembly()


def _run_sbt_assembly():
    """Launch sbt clean assembly as a background nohup job on the EC2 box,
    then tail the log every 30s until the build exits. Returns True if the
    JAR ends up fresh, False otherwise."""
    LOG_PATH = "/home/ec2-user/sbt-assembly.log"

    # Wipe any stale log so we don't read old output.
    ssm_run(f"rm -f {LOG_PATH}", timeout_seconds=30)

    info("Launching sbt clean assembly in the background on the EC2 box...")
    info(f"Log: {LOG_PATH}")

    launch_cmd = (
        f"nohup bash -c 'cd {REPO_PATH} && sbt \"clean; assembly\"' "
        f"> {LOG_PATH} 2>&1 & echo \"sbt PID=$!\""
    )
    out = ssm_run(launch_cmd, timeout_seconds=30)
    info(out.strip())

    pid_match = re.search(r"PID=(\d+)", out)
    if not pid_match:
        bad("Could not parse sbt PID from launch output — aborting.")
        return False
    sbt_pid = pid_match.group(1)
    info(f"Tracking PID {sbt_pid}")
    info("Tailing log every 30s — this will take ~10 min...\n")

    while True:
        time.sleep(30)

        # Is the specific sbt PID still running?
        still_running = ssm_run(
            f"ps -p {sbt_pid} -o pid= 2>/dev/null || echo ''",
            timeout_seconds=30,
        ).strip()

        # Print the last 20 lines of the log.
        log_tail = ssm_run(
            f"[ -f {LOG_PATH} ] && tail -20 {LOG_PATH} || echo '(log not found)'",
            timeout_seconds=30,
        ).rstrip()
        print("\n" + "─" * 60)
        print(log_tail)

        if not still_running:
            info("\nsbt process has exited.")
            break

    # Verify the JAR was actually written — sbt can exit 0 without updating it
    # if incremental compilation short-circuits. Check mtime vs latest commit.
    verify = ssm_run(
        f"cd {REPO_PATH} && "
        f"JAR=$(ls -1 target/scala-*/ingestion3-assembly-*.jar 2>/dev/null | head -1) && "
        f"[ -z \"$JAR\" ] && echo NOJAR && exit 0; "
        f"JAR_EPOCH=$(stat -c %Y \"$JAR\") && "
        f"COMMIT_EPOCH=$(git log -1 --format=%ct) && "
        f"JAR_DATE=$(date -d @$JAR_EPOCH '+%Y-%m-%d %H:%M:%S') && "
        f"COMMIT_DATE=$(date -d @$COMMIT_EPOCH '+%Y-%m-%d %H:%M:%S') && "
        f"echo \"JAR:    $JAR_DATE\" && "
        f"echo \"COMMIT: $COMMIT_DATE\" && "
        f"[ $JAR_EPOCH -ge $COMMIT_EPOCH ] && echo FRESH || echo STALE",
        timeout_seconds=30,
    ).strip()
    print()
    print(verify)
    if "FRESH" in verify:
        ok("sbt assembly complete — JAR rebuilt and verified fresh.")
        return True
    if "NOJAR" in verify:
        bad("Build finished but no JAR was found — check the log above for errors.")
        return False
    bad("sbt ran but JAR is still older than the latest commit — check the log above for errors.")
    return False

def check_target_ownership():
    header("4. target/ ownership")
    cmd = f"""
cd {REPO_PATH}
ROOT_COUNT=$(find target -user root 2>/dev/null | wc -l)
EC2_COUNT=$(find target -user ec2-user 2>/dev/null | wc -l)
echo "Files owned by root:     $ROOT_COUNT"
echo "Files owned by ec2-user: $EC2_COUNT"
if [ $ROOT_COUNT -gt 0 ]; then
  echo "VERDICT: NOT GOOD -- run chown -R ec2-user:ec2-user {REPO_PATH}/target/"
else
  echo "VERDICT: GOOD -- target/ ownership is clean."
fi
""".strip()
    out = ssm_run(cmd)
    print(out.rstrip())
    if "VERDICT: GOOD" in out:
        ok("target/ ownership is clean.")
        return True
    bad(f"Fix ownership: chown -R ec2-user:ec2-user {REPO_PATH}/target/")
    return False

def check_disk_space():
    header("5. Disk space")
    cmd = """
df -h /home/ec2-user /tmp
echo ---
AVAIL_GB=$(df --output=avail -BG /home/ec2-user | tail -1 | tr -d "G ")
if [ $AVAIL_GB -lt 20 ]; then
  echo "VERDICT: NOT GOOD -- only ${AVAIL_GB}GB free on /home/ec2-user. Clean up before ingesting."
elif [ $AVAIL_GB -lt 50 ]; then
  echo "VERDICT: CAUTION -- ${AVAIL_GB}GB free. Should be enough for a mid-size hub, but watch it."
else
  echo "VERDICT: GOOD -- ${AVAIL_GB}GB free on /home/ec2-user."
fi
""".strip()
    out = ssm_run(cmd)
    print(out.rstrip())
    if "VERDICT: GOOD" in out:
        ok("Plenty of disk.")
        return True
    if "VERDICT: CAUTION" in out:
        warn("Disk is getting tight — proceed, but keep an eye on it.")
        return True
    bad("Not enough disk — run helper_scripts/cleanup_box.py --auto before ingesting.")
    return False

# Hubs that need a non-standard workflow THIS CYCLE. When prechecks runs against
# one of these, it prints a banner up front saying "the standard checks don't
# fully apply — see the runbook." The standard checks still run for box state,
# but the operator is warned that their pass/fail may not be the whole story.
#
# Edit this set as the month's special-case list changes.
CURRENT_SPECIAL_HUBS = {
    "nara",
    "smithsonian",
    "si",                # smithsonian's conf-side name
    "community-webs",
}

# Known special-case hubs that need extra steps beyond the standard
# 3_launch_ingest.py flow. Annotations get printed alongside the --todo list
# so the operator knows at a glance which hubs are quick wins vs. multi-hour
# projects.
SPECIAL_CASE_NOTES = {
    "nara":           "delta merge: use special_cases/nara/ (copy_nara.py, launch_nara.py), not ingest.sh",
    "smithsonian":    "preprocessing required: use special_cases/smithsonian/launch_smithsonian.py",
    "si":             "preprocessing required: use special_cases/smithsonian/launch_smithsonian.py",
    "community-webs": "SQLite delivery: use special_cases/community-webs/ (copy_cw.py, launch_cw.py)",
    "getty":          "harvest routed via Tailscale exit node by ingest.sh (EC2 IP not allowlisted)",
    "njde":           "harvest routed via Tailscale exit node by ingest.sh (EC2 IP not allowlisted)",
    "virginias":      "GitHub repos: run special_cases/virginias/virginias_download.py first",
}

# Shown for any hub with harvest.type = "file" that has no entry above, so the
# list follows i3.conf instead of a hardcoded set of file hubs.
FILE_HUB_NOTE = ("file delivery: harvest picks the newest S3 delivery; fails if "
                 "an older one was already published")


def hub_note(hub, harvest_type=None):
    """Note to print next to a hub in the monthly list ('' if none)."""
    note = SPECIAL_CASE_NOTES.get(hub)
    if note:
        return note
    if (harvest_type or "").lower() == "file":
        return FILE_HUB_NOTE
    return ""

MONTH_NAMES = ("", "January", "February", "March", "April", "May", "June",
               "July", "August", "September", "October", "November", "December")


def list_scheduled_hubs(month=None, conf_path=CONF_PATH):
    """Parse i3.conf and return the list of hubs scheduled for the given month.

    Returns a list of dicts with keys: hub, months, status, harvest_type.
    `status` defaults to 'active' if not in the conf.

    Handles dotted-key entries (the dominant style in i3.conf):
        wisconsin.schedule.months = [1, 4, 7, 10]
        wisconsin.schedule.status = "active"
        wisconsin.harvest.type    = "localoai"

    Falls back to None if the conf file isn't readable.
    """
    if month is None:
        month = datetime.now().month
    if not os.path.exists(conf_path):
        return None
    with open(conf_path, "r", encoding="utf-8") as f:
        text = f.read()
    text = re.sub(r"(?m)^\s*(#|//).*$", "", text)

    hubs = {}
    months_re = re.compile(
        r"^\s*([a-z0-9_-]+)\.schedule\.months\s*[=:]\s*\[([0-9,\s]+)\]",
        re.MULTILINE | re.IGNORECASE,
    )
    status_re = re.compile(
        r"""^\s*([a-z0-9_-]+)\.schedule\.status\s*[=:]\s*["']([^"']+)["']""",
        re.MULTILINE | re.IGNORECASE,
    )
    type_re = re.compile(
        r"""^\s*([a-z0-9_-]+)\.harvest\.type\s*[=:]\s*["']?([A-Za-z._]+)["']?""",
        re.MULTILINE | re.IGNORECASE,
    )

    for m in months_re.finditer(text):
        name = m.group(1).lower()
        months = [int(x.strip()) for x in m.group(2).split(",") if x.strip().isdigit()]
        hubs.setdefault(name, {})["months"] = months
    for m in status_re.finditer(text):
        hubs.setdefault(m.group(1).lower(), {})["status"] = m.group(2)
    for m in type_re.finditer(text):
        hubs.setdefault(m.group(1).lower(), {})["harvest_type"] = m.group(2).lower()

    matching = []
    for name, data in sorted(hubs.items()):
        if "months" not in data:
            continue
        if month not in data["months"]:
            continue
        matching.append({
            "hub": name,
            "months": data["months"],
            "status": data.get("status", "active"),
            "harvest_type": data.get("harvest_type", "?"),
        })
    return matching


def print_todo_list(month):
    """Pretty-print the list of hubs scheduled for the given month."""
    hubs = list_scheduled_hubs(month)
    if hubs is None:
        sys.exit(f"Could not read conf at {CONF_PATH}")

    label = f"{MONTH_NAMES[month]} (month {month})"
    print(f"\nHubs scheduled for {label}:  {len(hubs)} total")
    print(f"Conf: {CONF_PATH}\n")

    if not hubs:
        print("  (no hubs scheduled this month)\n")
        return

    active = [h for h in hubs if (h["status"] or "active").lower() == "active"]
    on_hold = [h for h in hubs if h not in active]

    if active:
        print(f"  ACTIVE ({len(active)})")
        for h in active:
            note = hub_note(h["hub"], h["harvest_type"])
            note_str = f"   ⚠ {note}" if note else ""
            print(f"    {h['hub']:<20} {h['harvest_type']:<10}{note_str}")
        print()

    if on_hold:
        print(f"  ON-HOLD ({len(on_hold)})")
        for h in on_hold:
            print(f"    {h['hub']:<20} {h['harvest_type']:<10}   {h['status']}")
        print()


def print_special_case_banner(hub):
    """If `hub` is in CURRENT_SPECIAL_HUBS, print a banner up front warning
    the operator that the standard prechecks don't fully apply. Returns True
    if a banner was printed, False otherwise."""
    if hub not in CURRENT_SPECIAL_HUBS:
        return False
    note = SPECIAL_CASE_NOTES.get(hub, "non-standard workflow required")
    print()
    print("=" * 70)
    print(f"  ⚠  SPECIAL-CASE HUB: {hub}")
    print("=" * 70)
    print(f"  {note}")
    print()
    print("  Standard prechecks may show endpoint or repo-state results that")
    print("  look wrong (e.g., dev-path endpoints, missing local data). That's")
    print("  expected — this hub uses a custom workflow, not the standard")
    print("  3_launch_ingest.py flow.")
    print()
    print("  Refer to the hub-specific runbook before launching:")
    print("    - nara           → NARA delta-merge workflow (NaraMergeUtil)")
    print("    - smithsonian/si → multi-step preprocessing (fix-si.sh)")
    print("    - community-webs → SQLite -> JSONL/ZIP via community-webs-ingest.sh")
    print()
    return True


def _hub_conf_text(hub, conf_path):
    """i3.conf with comments stripped, from conf_path or, when that doesn't
    exist, the hub's lines of the box's copy. None if neither can be read."""
    if os.path.exists(conf_path):
        with open(conf_path, "r", encoding="utf-8") as f:
            text = f.read()
    elif INSTANCE_ID:
        # Local conf not present (e.g. GHA runner) — read from EC2 via SSM.
        # Use the EC2-side path, not conf_path (which is the local/runner path).
        # grep only the hub's lines rather than cat-ing the whole file: i3.conf
        # exceeds SSM's ~48 KB StandardOutputContent limit, so a full cat gets
        # truncated and hubs near the end of the file are silently dropped.
        ec2_conf = f"{CONF_REPO['path']}/i3.conf"
        # Validate hub name before interpolating into the shell command.
        if not re.fullmatch(r"[a-z0-9_-]+", hub):
            return None
        safe_pattern = shlex.quote(f"^[[:space:]]*{hub}[.]")
        safe_conf    = shlex.quote(ec2_conf)
        try:
            text = ssm_run(
                f"grep -E {safe_pattern} {safe_conf} 2>/dev/null || echo ''",
                timeout_seconds=30,
            )
        except Exception:
            return None
        if not text.strip():
            return None
    else:
        return None

    # Strip comments (# ... or // ...) to simplify matching.
    text = re.sub(r"(?m)^\s*(#|//).*$", "", text)
    text = re.sub(r"(?<!:)//[^\n]*", "", text)  # trailing //-style comments
    return text


def is_primo_hub(hub, conf_path=CONF_PATH):
    """Whether the hub is harvested from Primo: i3.conf names its Primo view."""
    text = _hub_conf_text(hub, conf_path) or ""
    return bool(re.search(
        rf"""(?m)^\s*{re.escape(hub)}\.harvest\.discovery\.viewParams\s*[=:]\s*["'][^"']""", text))


def lookup_hub_in_conf(hub, conf_path=CONF_PATH):
    """
    Parse i3.conf (HOCON) and return (endpoint, harvest_type) for the hub.
    Returns (None, None) if not found. harvest_type may be 'oai', 'api', 'pss',
    'resourceSync', 'file', etc. — or None if not detected.

    This is a regex-based HOCON reader, not a full parser. It handles the two
    common shapes in the DPLA conf:
        illinois {
          harvest {
            type = "oai"
            endpoint = "https://..."
          }
        }
    and the flattened dotted-key form:
        illinois.harvest.type = "oai"
        illinois.harvest.endpoint = "https://..."
    """
    text = _hub_conf_text(hub, conf_path)
    if text is None:
        return None, None

    endpoint = None
    harvest_type = None

    # --- shape 1: a block `hub { ... }`
    # Find `hub {` and then grab everything up to the matching brace.
    block_match = re.search(
        rf"(?ms)^\s*{re.escape(hub)}\s*(?:=|:)?\s*\{{(.*)",
        text,
    )
    if block_match:
        # Walk forward counting braces to find the matching close.
        depth = 1
        start = block_match.start(1)
        i = start
        while i < len(text) and depth > 0:
            if text[i] == "{":
                depth += 1
            elif text[i] == "}":
                depth -= 1
            i += 1
        block = text[start:i - 1] if depth == 0 else text[start:]

        ep_match = re.search(r"""endpoint\s*[=:]\s*["']([^"']+)["']""", block)
        if ep_match:
            endpoint = ep_match.group(1)
        type_match = re.search(r"""type\s*[=:]\s*["']?([A-Za-z]+)["']?""", block)
        if type_match:
            harvest_type = type_match.group(1).lower()

    # --- shape 2: dotted keys `hub.harvest.endpoint = "..."`
    if endpoint is None:
        ep_match = re.search(
            rf"""(?m)^\s*{re.escape(hub)}\.harvest\.endpoint\s*[=:]\s*["']([^"']+)["']""",
            text,
        )
        if ep_match:
            endpoint = ep_match.group(1)
    if harvest_type is None:
        type_match = re.search(
            rf"""(?m)^\s*{re.escape(hub)}\.harvest\.type\s*[=:]\s*["']?([A-Za-z]+)["']?""",
            text,
        )
        if type_match:
            harvest_type = type_match.group(1).lower()

    return endpoint, harvest_type


def _check_local_path_endpoint(path):
    """For file-type harvests with a local path on EC2: verify the path
    exists, is a directory (or file), and is non-empty. Catches the
    'CommunityWebsHarvester NPE' class of bug where the conf endpoint
    points at a stale or missing directory."""
    info(f"Delivery path: {path}")
    info("Type:          file-based (local path on EC2)")

    # Catch dev paths leaking into production conf — saves an SSM round-trip
    # and gives a much clearer error than "path does not exist on the box".
    # Real cases we've hit: /Users/scott/... (someone's Mac path committed),
    # /var/folders/... (Mac temp dir from local testing).
    dev_path_patterns = [
        (r"^/Users/",       "macOS user dir — almost certainly a developer's local path"),
        (r"^/var/folders/", "macOS temp dir — leftover from someone's local testing run"),
        (r"^/home/(?!ec2-user(/|$))", "Linux home dir for a non-ec2-user account"),
        (r"^[A-Za-z]:[\\/]", "Windows path — definitely not the EC2 box"),
        (r"^~",             "tilde-prefixed path that wasn't expanded by the conf reader"),
    ]
    for pattern, reason in dev_path_patterns:
        if re.match(pattern, path):
            bad("Endpoint looks like a developer's local path, not an EC2 path.")
            info(f"Reason: {reason}")
            info("Likely cause: conf was committed from someone's local dev environment")
            info("and never updated for production.")
            info("Fix: update <hub>.harvest.endpoint in i3.conf to the actual location")
            info("on the box (typically /home/ec2-user/data/<hub>/originalRecords/<DATE>/),")
            info("then push the conf change and pull on the box.")
            return False

    quoted = shlex.quote(path)
    cmd = f"""
if [ ! -e {quoted} ]; then
  echo "VERDICT: NOT GOOD -- path does not exist on the box."
  echo "Likely fix: re-run preprocessing for this hub (per onboarding doc §14)"
  echo "and update <hub>.harvest.endpoint in i3.conf to the new dated directory."
  exit 0
fi
if [ -d {quoted} ]; then
  echo "Path exists as a directory."
  echo "Top of listing:"
  ls -la {quoted} 2>&1 | head -10
  COUNT=$(find {quoted} -maxdepth 3 -type f 2>/dev/null | wc -l)
  echo "Files (up to 3 levels deep): $COUNT"
  if [ "$COUNT" -eq 0 ]; then
    echo "VERDICT: NOT GOOD -- directory is empty."
    echo "The harvester will trip on dir.listFiles() and throw NPE."
    echo "Fix: place the expected file (zip / xml / db) inside this directory."
  else
    echo "VERDICT: GOOD -- directory exists and contains $COUNT files."
  fi
elif [ -f {quoted} ]; then
  echo "Path exists as a regular file."
  ls -la {quoted} 2>&1
  echo "VERDICT: GOOD -- file exists."
else
  echo "VERDICT: NOT GOOD -- path exists but is neither file nor directory."
fi
""".strip()
    try:
        out = ssm_run(cmd)
    except RuntimeError as e:
        bad(f"SSM check failed: {e}")
        return False
    print(out.rstrip())
    if "VERDICT: GOOD" in out:
        ok("File endpoint is valid.")
        return True
    bad("File endpoint missing or empty — fix before running the ingest.")
    return False


def _check_local_path_endpoint_current_month(path):
    """For harvest.type='file' hubs: confirm the endpoint dir exists, has data,
    AND has at least one file dated within the current YYYY-MM. Catches
    'pointed at last month's preprocessed data, never updated' bugs."""
    info(f"Delivery path: {path}")
    info("Type:          file — checking for current-month data")

    # Reject obvious dev paths first (Mac homedirs, /var/folders, etc.).
    dev_path_patterns = [
        (r"^/Users/",       "macOS user dir — almost certainly a developer's local path"),
        (r"^/var/folders/", "macOS temp dir — leftover from someone's local testing run"),
        (r"^/home/(?!ec2-user(/|$))", "Linux home dir for a non-ec2-user account"),
        (r"^[A-Za-z]:[\\/]", "Windows path — definitely not the EC2 box"),
        (r"^~",             "tilde-prefixed path that wasn't expanded by the conf reader"),
    ]
    for pattern, reason in dev_path_patterns:
        if re.match(pattern, path):
            bad("Endpoint looks like a developer's local path, not an EC2 path.")
            info(f"Reason: {reason}")
            return False

    quoted = shlex.quote(path)
    current_yyyy_mm = datetime.now().strftime("%Y-%m")
    cmd = f"""
if [ ! -d {quoted} ]; then
  echo "VERDICT: NOT GOOD -- directory does not exist on the box"
  exit 0
fi

CURRENT_MONTH={current_yyyy_mm}
echo "Current month: $CURRENT_MONTH"

# Look for files whose mtime is within the current YYYY-MM.
NEWEST_FILE=$(find {quoted} -maxdepth 4 -type f -printf '%T@ %T+ %p\\n' 2>/dev/null | sort -rn | head -1)
if [ -z "$NEWEST_FILE" ]; then
  echo "VERDICT: NOT GOOD -- directory exists but has no files"
  exit 0
fi
echo "Newest file: $NEWEST_FILE"

NEWEST_YYYY_MM=$(echo "$NEWEST_FILE" | awk '{{print $2}}' | cut -c1-7)
echo "Newest file YYYY-MM: $NEWEST_YYYY_MM"

# Path-based check too: many file-export hubs name their dirs with the date.
if echo {quoted} | grep -qE "$CURRENT_MONTH|$(echo $CURRENT_MONTH | tr -d '-')"; then
  PATH_HAS_CURRENT_MONTH=yes
else
  PATH_HAS_CURRENT_MONTH=no
fi
echo "Path contains current month: $PATH_HAS_CURRENT_MONTH"

if [ "$NEWEST_YYYY_MM" = "$CURRENT_MONTH" ] || [ "$PATH_HAS_CURRENT_MONTH" = "yes" ]; then
  echo "VERDICT: GOOD -- current-month data present"
else
  echo "VERDICT: STALE -- newest file/path is from $NEWEST_YYYY_MM, not current month"
fi
""".strip()

    try:
        out = ssm_run(cmd)
    except RuntimeError as e:
        bad(f"SSM check failed: {e}")
        return False
    print(out.rstrip())
    if "VERDICT: GOOD" in out:
        ok("Endpoint has current-month data.")
        return True
    if "VERDICT: STALE" in out:
        warn("Endpoint exists but data is stale (not current-month).")
        info("Likely fix: re-run preprocessing for this month, then update i3.conf endpoint.")
        return False
    bad("Endpoint missing or empty.")
    return False


# Hubs whose own launcher downloads and prepares the newest delivery in this
# bucket. Their i3.conf endpoint is a dated folder on the box that the launcher
# ignores, so preflight checks the bucket instead.
LAUNCHER_DELIVERY_BUCKETS = {
    "smithsonian": "s3://dpla-hub-si/",
    "si": "s3://dpla-hub-si/",
}


def _resolver():
    """helper_scripts/resolve_file_delivery.py, the harvest's own delivery picker."""
    helpers = os.path.join(os.path.dirname(os.path.abspath(__file__)), "helper_scripts")
    if helpers not in sys.path:
        sys.path.insert(0, helpers)
    import resolve_file_delivery
    return resolve_file_delivery


def _check_s3_endpoint(s3_path, hub):
    """For file-type harvests with an s3:// endpoint (e.g. dpla-hub-* buckets):
    ask the harvest's own delivery picker (resolve_file_delivery.py) which
    delivery it would read, and whether it would stop because that delivery is
    already published. Only the endpoint's bucket matters; a dated path after
    it is ignored, as in the harvest."""
    bucket = s3_path[len("s3://"):].split("/")[0]
    if not hub:
        bad("Checking an S3 delivery bucket needs the hub (--hub).")
        return False
    info(f"Delivery bucket: s3://{bucket}/")
    info("Type:          file-based (S3) — checking which delivery the harvest would read")

    rfd = _resolver()
    rfd.fd.AWS_PROFILE = AWS_PROFILE
    # An empty AWS_PROFILE in the environment (the monthly batch exports one to
    # use the instance role) breaks the aws CLI; leave it out for this check.
    saved_profile = os.environ.pop("AWS_PROFILE", None) if not AWS_PROFILE else None
    out, err = io.StringIO(), io.StringIO()
    try:
        with tempfile.TemporaryDirectory() as d:
            conf = os.path.join(d, "i3.conf")
            with open(conf, "w") as f:
                f.write(f'{hub}.harvest.endpoint = "s3://{bucket}/"\n')
            with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
                rc = rfd.main(["--hub", hub, "--conf", conf,
                               "--out-conf", os.path.join(d, "out.conf"),
                               "--master-prefix", s3_prefix(hub)])
    except Exception as e:  # noqa: BLE001 — report any failure as a failed check
        bad(f"Couldn't work out which delivery the harvest would read: {e}")
        return False
    finally:
        if saved_profile is not None:
            os.environ["AWS_PROFILE"] = saved_profile

    for line in err.getvalue().splitlines():
        info(line)
    res = dict(line.split("=", 1) for line in out.getvalue().splitlines() if "=" in line)
    result = res.get("RESULT")

    if result == "ok":
        delivery, date = res.get("DELIVERY", ""), res.get("DELIVERY_DATE", "")
        ok(f"The harvest will read {delivery} ({date or 'date unknown'}).")
        if res.get("CURRENT_MONTH") == "no":
            if hub in LAUNCHER_DELIVERY_BUCKETS:
                warn("That delivery is from an earlier month. Check with the hub if you expected a new one.")
            else:
                warn("That delivery is from an earlier month and hasn't been published yet. "
                     "It's harvested, with a Slack warning. Check with the hub if you expected a new one.")
        return True
    if result == "published":
        if hub in LAUNCHER_DELIVERY_BUCKETS:
            bad(f"No new delivery: the newest, {res.get('DELIVERY')}, is older than the published "
                f"snapshot {res.get('LAST_SNAPSHOT')}, so it's probably already published.")
            info("The hub's launcher doesn't check this. Ask the hub for a new export, or launch "
                 "anyway if you mean to re-ingest it.")
            return False
        bad(f"No new delivery: the newest, {res.get('DELIVERY')}, is already in the published "
            f"snapshot {res.get('LAST_SNAPSHOT')}. The ingest would stop before harvesting.")
        info("Ask the hub for a new export, or harvest a specific delivery with "
             "3_launch_ingest.py --delivery.")
        return False
    if result == "none":
        bad(f"Nothing to harvest: {res.get('REASON', 'no delivery found')}.")
        return False
    if "Can't check whether" in err.getvalue():
        # The bucket listed fine; only the published-snapshot lookup failed (e.g.
        # these credentials can't read s3://dpla-master-dataset/). The harvest
        # makes the same check on the box and stops there if it fails.
        warn("Couldn't check whether that delivery is already published (see above). "
             "The harvest checks this itself on the box before harvesting.")
        return True
    bad(f"Couldn't check the delivery (exit {rc}). Common causes: AWS_PROFILE wrong, "
        "no read access to the bucket.")
    return False


# Hubs ingest.sh harvests through a Tailscale exit node (its TAILSCALE_EXIT_NODE
# case block). The check below goes out from the box's own address instead.
EXIT_NODE_HUBS = {"getty", "njde"}

# What PrimoIdDiscovery.RefusalStatuses treats as the tenant refusing a request.
PRIMO_REFUSALS = {"400", "401", "403"}

# Runs on the box: sends one Primo search with the settings in its i3.conf and
# prints PRIMO_STATUS=<HTTP status, NO_CONF or NO_ANSWER> and PRIMO_DETAIL=<text>.
# The API key is read there so that it never appears in an SSM command or a log.
# The query is a plain word, not the hub's own: a whole-view query can take
# Primo 30 seconds, and only whether the request is accepted matters here.
PRIMO_PROBE = r"""
import re, sys, urllib.error, urllib.parse, urllib.request
hub, conf = sys.argv[1:3]
def done(status, detail=""):
    print("PRIMO_STATUS=%s" % status)
    print("PRIMO_DETAIL=%s" % " ".join(detail.split())[:300])
    sys.exit(0)
try:
    with open(conf, encoding="utf-8") as f:
        text = f.read()
except OSError as e:
    done("NO_CONF", "can't read %s: %s" % (conf, e))
def setting(name):
    found = re.findall(r'(?m)^\s*' + re.escape(hub + ".harvest." + name) + r'\s*[=:]\s*"([^"]*)"', text)
    return found[-1].strip() if found else ""
view = setting("discovery.viewParams")
key = setting("discovery.apiKey") or setting("apiKey")
if not view or not key:
    done("NO_CONF", "%s has no harvest.%s for %s" % (conf, "apiKey" if view else "discovery.viewParams", hub))
endpoint = setting("discovery.endpoint") or "https://api-na.hosted.exlibrisgroup.com/primo/v1/search"
params = [tuple(x.strip() for x in p.split("=", 1)) for p in view.split(",") if "=" in p]
params += [("q", "any,contains,history"), ("offset", "0"), ("limit", "1"), ("apikey", key)]
# The harvester's HTTP client, so a filter on user agents answers both the same.
request = urllib.request.Request(endpoint + "?" + urllib.parse.urlencode(params),
                                 headers={"User-Agent": "Java-http-client/11"})
try:
    with urllib.request.urlopen(request, timeout=60) as response:
        done(response.status)
except urllib.error.HTTPError as e:
    try:
        body = e.read(2000).decode("utf-8", "replace").replace(key, "REDACTED")
    except Exception:
        body = ""
    done(e.code, body)
except Exception as e:
    done("NO_ANSWER", str(e).replace(key, "REDACTED"))
"""


def check_primo_endpoint(hub):
    """Send one Primo search from the box and fail if the tenant refuses it.

    Only a refusal fails. A timeout or a server error says nothing about whether
    the harvest will be let in, and the monthly batch skips a hub that fails here.
    """
    header("6. Endpoint reachability")
    info(f"Primo search for {hub}: one request from the box (limit=1)")
    # Over SSM, the box's own copy; on the box itself, the conf this run reads (I3_CONF).
    conf = f"{CONF_REPO['path']}/i3.conf" if INSTANCE_ID else CONF_PATH
    try:
        if INSTANCE_ID:
            out = ssm_run(f"python3 - {shlex.quote(hub)} {shlex.quote(conf)} <<'PRIMO_PROBE_END'\n"
                          f"{PRIMO_PROBE}\nPRIMO_PROBE_END\n", timeout_seconds=90)
        else:
            r = subprocess.run([sys.executable, "-", hub, conf], input=PRIMO_PROBE,
                               capture_output=True, text=True, timeout=90)
            if r.returncode != 0:
                raise RuntimeError(r.stderr.strip()[-500:])
            out = r.stdout
    except (RuntimeError, subprocess.TimeoutExpired) as e:
        bad(f"Couldn't run the Primo check: {e}")
        return False

    res = dict(line.split("=", 1) for line in out.splitlines() if line.startswith("PRIMO_"))
    status, detail = res.get("PRIMO_STATUS", ""), res.get("PRIMO_DETAIL", "")
    if detail:
        info(f"Detail: {detail}")
    if status == "200":
        ok("Primo accepted the request.")
        return True
    if status == "NO_CONF":
        bad("The box's i3.conf is missing a Primo setting the harvest needs (see above).")
        return False
    if status in PRIMO_REFUSALS:
        if hub in EXIT_NODE_HUBS:
            warn(f"Primo refused the box's own address (HTTP {status}). {hub} is harvested through "
                 "a Tailscale exit node, so the harvest may still work.")
            return True
        bad(f"Primo refused the request (HTTP {status}). The harvest would be refused too.")
        info("Check the hub's API key and view in i3.conf, and that the hub allowlists the box's address.")
        return False
    if status == "429":
        warn("Primo says too many requests (HTTP 429). If the hub's daily allowance is used up, "
             "the harvest will stop; it resets at midnight GMT.")
        return True
    warn(f"No clear answer from Primo ({status or 'no result'}). The harvest may still work.")
    return True


def check_endpoint(endpoint, is_api=False, harvest_type=None, hub=None):
    ht = (harvest_type or "").lower()
    section_title = "6. Delivery path check" if ht == "file" else "6. Endpoint reachability"
    header(section_title)
    if not endpoint:
        warn("No endpoint to check (pass --hub or enter one at the prompt).")
        return True  # non-blocking
    OAI_TYPES = ("oai", "localoai")
    API_TYPES = ("api",)
    FILE_TYPES = ("file",)

    # For harvest.type='file', the endpoint should be a directory (or s3://
    # prefix) holding the current month's data. Different check entirely from
    # OAI/API reachability.
    if ht in FILE_TYPES:
        if endpoint.startswith("s3://"):
            return _check_s3_endpoint(endpoint, hub)
        return _check_local_path_endpoint_current_month(endpoint)

    # For anything that isn't OAI / localoai / API (e.g. nara.file.delta,
    # custom types, or unset), skip the endpoint check entirely. These hubs
    # have custom workflows where "endpoint reachability" via curl/ls isn't
    # meaningful.
    if ht not in OAI_TYPES + API_TYPES:
        info(f"Endpoint: {endpoint}")
        info(f"Type:     {ht or 'unknown'}")
        warn(f"Skipping endpoint check — harvest.type '{ht or 'unknown'}' isn't OAI/API/file.")
        info("Hubs with custom workflows (NARA delta, etc.) don't have a generic endpoint test.")
        info("See the hub-specific runbook for the right verification steps.")
        return True  # non-blocking — special-case hubs aren't a precheck failure

    # Below here: standard HTTP reachability check for OAI/API hubs.
    # (s3:// and non-HTTP local paths shouldn't normally appear for these
    # types, but handle them gracefully if they do.)
    if endpoint.startswith("s3://"):
        return _check_s3_endpoint(endpoint, hub)
    if not re.match(r"^https?://", endpoint):
        return _check_local_path_endpoint(endpoint)

    timeout = 60 if is_api else 15
    test_url = endpoint if is_api else f"{endpoint}?verb=Identify"
    kind = "API" if is_api else "OAI"

    info(f"URL:     {test_url}")
    info(f"Timeout: {timeout}s ({kind})")
    if INSTANCE_ID:
        info("Running curl from EC2 via SSM...")
        try:
            body = ssm_run(
                f"curl -sS --max-time {timeout} {shlex.quote(test_url)} 2>&1 || echo 'CURL_FAILED'",
                timeout_seconds=timeout + 30,
            )
        except RuntimeError as e:
            bad(f"curl failed: {e}")
            return False
    else:
        info("Running curl directly (on EC2)...")
        try:
            r = subprocess.run(
                ["curl", "-sS", "--max-time", str(timeout), test_url],
                capture_output=True, text=True,
            )
            body = r.stdout + r.stderr if r.returncode != 0 else r.stdout
            if r.returncode != 0:
                body += "\nCURL_FAILED"
        except Exception as e:
            bad(f"curl failed: {e}")
            return False

    if "CURL_FAILED" in body or not body.strip():
        bad(f"curl failed or timed out after {timeout}s — endpoint likely down or unreachable from EC2.")
        return False

    info("--- first 5 lines of response ---")
    for line in body.splitlines()[:5]:
        info(line[:200])
    info("---")

    if is_api:
        ok("Endpoint returned a non-empty response.")
        return True

    # OAI-specific sanity check
    lower = body.lower()
    if "<oai-pmh" in lower or "<identify" in lower:
        ok("OAI endpoint responded with valid-looking XML.")
        return True
    if "<error" in lower:
        bad("OAI endpoint returned an <error> element. Review output above.")
        return False
    # Detect HTML error pages (403, 404, 502, etc.) — curl exits 0 but the
    # response is an nginx/Apache error page, not OAI XML. Non-blocking caution
    # since some endpoints block the precheck IP but still allow the harvester.
    http_error = re.search(r"<title>\s*(\d{3})[^<]*</title>", body, re.IGNORECASE)
    if http_error:
        code = http_error.group(1)
        if code == "404":
            bad("Endpoint returned a 404 — the URL is likely wrong or the provider moved it.")
            info("Check the hub's OAI endpoint with your browser, update i3.conf, and re-run.")
            return False
        warn(f"Endpoint returned an HTTP {code} error page — EC2 IP may be blocked.")
        info("The harvester might still work if the provider allowlists by User-Agent")
        info("or if the block only applies to the ?verb=Identify path. Try the ingest and see.")
        return True  # non-blocking — let the operator try
    warn("OAI endpoint responded, but no <OAI-PMH>/<Identify> tags found.")
    return True  # non-blocking


# ---------- main ----------
def main():
    parser = argparse.ArgumentParser(description="DPLA ingestion pre-flight checks")
    parser.add_argument(
        "--hub",
        help="Hub name, e.g. 'njde'. Used to look up the endpoint from i3.conf. Optional.",
    )
    parser.add_argument(
        "--api", action="store_true",
        help="Force API-style check (60s timeout, no ?verb=Identify). Auto-detected from conf when --hub is used.",
    )
    parser.add_argument(
        "--endpoint-only", action="store_true",
        help="Skip the box-state checks (instance, repo, JAR, ownership, disk) and only run the endpoint check.",
    )
    parser.add_argument(
        "--skip-endpoint", action="store_true",
        help="Run all the box-state checks but skip the endpoint check.",
    )
    parser.add_argument(
        "--no-start", action="store_true",
        help="Don't auto-start the EC2 instance if it's stopped (useful with --endpoint-only for HTTP endpoints).",
    )
    parser.add_argument(
        "--auto-pull", action="store_true",
        help="Pull both repos automatically if they're behind origin (no prompt).",
    )
    parser.add_argument(
        "--no-pull", action="store_true",
        help="Never pull, even if behind. Just warn — useful for non-interactive runs.",
    )
    parser.add_argument(
        "--todo", nargs="?", const=0, type=int, default=None, metavar="MONTH",
        help="List hubs scheduled for a given month (1-12). With no value, "
             "uses the current month. Skips all box-state and endpoint checks.",
    )
    parser.add_argument(
        "--non-interactive", action="store_true",
        help="Non-interactive mode for CI/GitHub Actions: skip all prompts, "
             "auto-pull repos, auto-rebuild JAR if stale, treat missing hub as "
             "no endpoint check. Implies --auto-pull.",
    )
    args = parser.parse_args()

    # --todo is a standalone listing mode; it short-circuits the rest of main().
    if args.todo is not None:
        target_month = args.todo if args.todo else datetime.now().month
        if not (1 <= target_month <= 12):
            sys.exit(f"Invalid month: {target_month}. Use 1-12.")
        print_todo_list(target_month)
        sys.exit(0)

    if args.endpoint_only and args.skip_endpoint:
        sys.exit("--endpoint-only and --skip-endpoint are mutually exclusive.")
    if args.auto_pull and args.no_pull:
        sys.exit("--auto-pull and --no-pull are mutually exclusive.")

    # If no --hub was passed, prompt for one. Empty input = skip endpoint check.
    # In non-interactive mode, skip the prompt entirely (treat as no hub).
    hub = args.hub
    if hub is None and not args.non_interactive:
        try:
            entered = input("Hub to check (can be left blank): ").strip().lower()
        except EOFError:
            entered = ""
        if entered:
            if not re.match(r"^[a-z0-9_-]+$", entered):
                sys.exit(f"Invalid hub name: {entered!r} (use letters, digits, hyphens, underscores)")
            hub = entered

    print("\nDPLA INGESTION PRE-FLIGHT CHECKS")
    print(f"Instance: {INSTANCE_ID}")
    print(f"Conf:     {CONF_PATH}")
    if hub:
        print(f"Hub:      {hub}")

    # Special-case hubs: print a banner up top before any other output.
    if hub:
        print_special_case_banner(hub)

    # Resolve endpoint + mode strictly from i3.conf.
    endpoint = None
    harvest_type = None
    is_api = args.api
    # Harvest types that should be tested as OAI-PMH (with ?verb=Identify
    # and validated by looking for <OAI-PMH>/<Identify> in the response).
    OAI_TYPES = ("oai", "localoai")

    # When the conf is local, look up endpoint now so we can display it early.
    # When the conf isn't local (GHA runner), defer the SSM-based lookup until
    # after check_instance_state() — EC2 must be up before SSM works.
    _defer_conf_lookup = hub and not os.path.exists(CONF_PATH) and bool(INSTANCE_ID)

    if hub and not _defer_conf_lookup:
        looked_up_endpoint, harvest_type = lookup_hub_in_conf(hub)
        if looked_up_endpoint:
            endpoint = LAUNCHER_DELIVERY_BUCKETS.get(hub, looked_up_endpoint)
            # Auto-detect API vs OAI unless user forced it with --api.
            # Anything that's not in OAI_TYPES and not file-based gets API treatment.
            if not is_api and harvest_type and harvest_type not in OAI_TYPES and harvest_type != "file":
                is_api = True
            label = "Delivery path" if harvest_type == "file" else "Endpoint"
            source = "from conf" if endpoint == looked_up_endpoint else "newest delivery here"
            print(f"{label}: {endpoint}  ({source}, type={harvest_type or 'unknown'})")
        else:
            print(f"Endpoint: (not found in {CONF_PATH} for hub '{hub}')")
    elif _defer_conf_lookup:
        print("Endpoint: (will resolve from EC2 conf after instance start)")
    else:
        print("Endpoint: (none — endpoint check will be skipped)")
    print()

    # Decide which checks to run based on the flags.
    auto_start = not args.no_start
    run_box_checks = not args.endpoint_only
    run_endpoint_check = not args.skip_endpoint

    # Fail fast: if a hub was named but has no endpoint in conf, don't let
    # check_endpoint(None, ...) silently pass.
    # Exception: api-type hubs (e.g. ia) may have their endpoint
    # hardcoded in the harvester class — skip the check rather than failing.
    # Primo hubs have no harvest.endpoint either, but can be checked with a search.
    # (Deferred lookups skip this check here — they validate after EC2 starts.)
    primo = False
    if hub and run_endpoint_check and endpoint is None and not _defer_conf_lookup:
        if harvest_type == "api" and is_primo_hub(hub):
            primo = True
        elif harvest_type == "api":
            info(f"Hub '{hub}' has no endpoint in i3.conf — endpoint is hardcoded in the harvester. Skipping endpoint check.")
            run_endpoint_check = False
        else:
            bad(f"Hub '{hub}' has no endpoint in {CONF_PATH} — cannot run endpoint check.")
            sys.exit(1)

    # File-type endpoints need SSM (the box must be up); HTTP/S endpoints don't.
    # The Primo check runs on the box too, unless this already is the box.
    needs_box_for_endpoint = (
        run_endpoint_check
        and endpoint
        and not endpoint.startswith("s3://")
        and not re.match(r"^https?://", endpoint)
    ) or (primo and bool(INSTANCE_ID))

    results = []
    try:
        # Always run the instance check if we need the box for ANY check
        # (file endpoint or any of the box-state checks).
        if run_box_checks or needs_box_for_endpoint or _defer_conf_lookup:
            results.append(("instance", check_instance_state(auto_start=auto_start)))

        # Deferred conf lookup: EC2 is now up, SSM should succeed.
        # Probe SSM directly first so any failure raises RuntimeError and
        # propagates through the outer handler — lookup_hub_in_conf swallows
        # all SSM exceptions and returns (None, None), which would be
        # indistinguishable from a genuine "hub not in conf" result.
        if _defer_conf_lookup:
            try:
                ssm_run("true", timeout_seconds=30)
            except Exception as exc:
                raise RuntimeError(
                    f"SSM not responsive after instance start — cannot read i3.conf: {exc}"
                ) from exc
            looked_up_endpoint, harvest_type = lookup_hub_in_conf(hub)
            if looked_up_endpoint:
                endpoint = LAUNCHER_DELIVERY_BUCKETS.get(hub, looked_up_endpoint)
                if not is_api and harvest_type and harvest_type not in OAI_TYPES and harvest_type != "file":
                    is_api = True
                label = "Delivery path" if harvest_type == "file" else "Endpoint"
                source = "from EC2 conf" if endpoint == looked_up_endpoint else "newest delivery here"
                print(f"{label}: {endpoint}  ({source}, type={harvest_type or 'unknown'})")
            elif run_endpoint_check:
                if harvest_type == "api" and is_primo_hub(hub):
                    primo = True
                elif harvest_type == "api":
                    info(f"Hub '{hub}' has no endpoint in i3.conf — endpoint is hardcoded in the harvester. Skipping endpoint check.")
                    run_endpoint_check = False
                else:
                    bad(f"Hub '{hub}' has no endpoint in EC2 conf — cannot run endpoint check.")
                    sys.exit(1)
        if run_box_checks:
            # In non-interactive mode: always auto-pull, never prompt.
            effective_auto_pull = args.auto_pull or (args.non_interactive and not args.no_pull)
            interactive_pull = not args.no_pull and not args.non_interactive
            results.append(("ingestion3 repo",      check_repo_sync(INGEST_REPO, header_num="2a", auto_reset=effective_auto_pull, interactive=interactive_pull)))
            results.append(("ingestion3-conf repo", check_repo_sync(CONF_REPO,   header_num="2b", auto_reset=effective_auto_pull, interactive=interactive_pull)))
            results.append(("jar",                  check_jar_freshness(auto_rebuild=args.non_interactive)))
            results.append(("ownership",            check_target_ownership()))
            results.append(("disk",                 check_disk_space()))
        if primo:
            results.append(("endpoint", check_primo_endpoint(hub)))
        elif run_endpoint_check:
            results.append(("endpoint", check_endpoint(endpoint, is_api=is_api, harvest_type=harvest_type, hub=hub)))
    except RuntimeError as e:
        print()
        bad(f"Check aborted: {e}")
        sys.exit(2)

    header("SUMMARY")
    for name, passed in results:
        (ok if passed else bad)(name)

    all_passed = all(passed for _, passed in results)
    if all_passed:
        if hub and hub in CURRENT_SPECIAL_HUBS:
            print(f"\nAll standard checks passed — but {hub} is a special-case hub.")
            print("Don't run 3_launch_ingest.py for this one; follow the hub-specific runbook.\n")
        else:
            print("\nAll checks passed. Safe to kick off the ingest.\n")
        sys.exit(0)
    else:
        print("\nOne or more checks failed. Fix the issues above before ingesting.\n")
        if hub and hub in CURRENT_SPECIAL_HUBS:
            print(f"(Reminder: {hub} is a special-case hub — some failures may be expected. "
                  "See the runbook.)\n")
        sys.exit(1)

if __name__ == "__main__":
    main()
