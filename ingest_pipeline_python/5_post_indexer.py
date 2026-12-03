#!/usr/bin/env python3
"""
DPLA Post-Indexer: monthly batch jobs.

Run immediately after 4_launch_indexer.py completes the alias swap.

Steps:
  1. Check / rebuild batch JAR  (s3://dpla-monthly-batch/)
  2. Launch monthlybatch EMR cluster  (parquet → jsonl → mq → sitemap)
  3. Monitor cluster with hourly heartbeat
  4. On completion: terminate cluster, run hub stats
  5. Build aviation/bws sitemaps on EC2, run dpla-frontend's workflow for the rest and wait for it
  6. Verify S3 outputs; post one Slack summary naming any failures

Usage:
    python3 5_post_indexer.py
    python3 5_post_indexer.py --cluster-id j-XXXXX   # resume monitoring
    python3 5_post_indexer.py --skip-preflight        # skip JAR check
    python3 5_post_indexer.py --verify-only --since 2026-12-03   # recheck outputs of a run started that day
"""

import base64
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import time
import traceback
from datetime import datetime, timedelta, timezone

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from helper_scripts.hub_conf import PIPELINE_PROCS_CMD  # noqa: E402

# ---------- config ----------
REGION             = "us-east-1"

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
INGEST_INSTANCE_ID = os.environ.get("INGEST_INSTANCE_ID") or _env.get("INGEST_INSTANCE_ID", "")
AWS_ACCOUNT_ID     = os.environ.get("AWS_ACCOUNT_ID")     or _env.get("AWS_ACCOUNT_ID", "")
AWS_PROFILE: str | None = (
    os.environ.get("AWS_PROFILE")
    or _env.get("AWS_PROFILE")
    or ("dpla" if _env_file_exists else None)
)
EMR_LOG_URI        = f"s3://aws-logs-{AWS_ACCOUNT_ID}-us-east-1/elasticmapreduce/"

CONF_REPO          = _env.get("INGESTION3_CONF_REPO",
                               os.path.expanduser("~/Documents/Repos/ingestion3-conf"))
CONF_TO_S3         = {"hathi": "hathitrust", "tn": "tennessee"}

BATCH_JAR_BUCKET   = "s3://dpla-monthly-batch/"
BATCH_JAR_NAME     = "batch-process-dpla-index-assembly.jar"
BATCH_JAR_S3       = f"s3://dpla-monthly-batch/{BATCH_JAR_NAME}"
BATCH_JAR_EMR      = BATCH_JAR_S3  # same for EMR step args
BATCH_REPO_DIR     = _env.get("BATCH_REPO_DIR",
                               os.path.expanduser("~/Documents/Repos/batch-process-dpla-index"))
BATCH_LOCAL_JAR    = f"{BATCH_REPO_DIR}/target/scala-2.12/{BATCH_JAR_NAME}"

MASTER_DATASET     = "dpla-master-dataset"
PARQUET_OUT        = "s3a://dpla-provider-export/"
JSONL_OUT          = "s3a://dpla-provider-export/"
MQ_OUT             = "s3a://dashboard-analytics/"
SITEMAP_OUT        = "s3a://sitemaps.dp.la/sitemap/"
SITEMAP_ROOT       = "https://dp.la/sitemap/"

POLL_SECONDS       = 300   # 5 min
HEARTBEAT_INTERVAL = 3600  # 1 hour
STALE_JAR_DAYS     = 30


# ---------- Slack (via EC2 common.sh — same as ingest.sh) ----------
def slack_notify(msg):
    encoded = base64.b64encode(msg.encode()).decode()
    script = (
        "source /home/ec2-user/ingestion3/scripts/common.sh\n"
        f"slack_notify \"$(echo {encoded} | base64 -d)\""
    )
    cmd = base64.b64encode(script.encode()).decode()
    try:
        ssm_run(
            INGEST_INSTANCE_ID,
            f"sudo -u ec2-user bash -lc 'echo {cmd} | base64 -d | bash'",
            timeout_seconds=30,
            poll_seconds=3,
        )
    except Exception:
        pass  # Slack failure is never fatal


# ---------- AWS helpers ----------
def aws(args, check=True):
    profile = [] if any(a.startswith("--profile") for a in args) else (["--profile", AWS_PROFILE] if AWS_PROFILE else [])
    result = subprocess.run(["aws"] + profile + args, capture_output=True, text=True)
    if check and result.returncode != 0:
        raise RuntimeError(f"aws {' '.join(args[:3])} failed:\n{result.stderr.strip()}")
    return result.stdout.strip()


def ssm_run(instance_id, shell_cmd, timeout_seconds=60, poll_seconds=5):
    """Run a shell command on an EC2 instance via SSM. Returns stdout."""
    params = json.dumps({"commands": [shell_cmd]})
    cmd_id = aws([
        "ssm", "send-command",
        "--instance-ids", instance_id,
        "--document-name", "AWS-RunShellScript",
        "--timeout-seconds", str(timeout_seconds),
        "--parameters", params,
        "--region", REGION,
        "--query", "Command.CommandId",
        "--output", "text",
    ])
    deadline = time.time() + timeout_seconds
    while True:
        time.sleep(poll_seconds)
        status = aws(["ssm", "get-command-invocation",
                      "--command-id", cmd_id, "--instance-id", instance_id,
                      "--region", REGION,
                      "--query", "Status", "--output", "text"])
        if status not in ("Pending", "InProgress", "Delayed"):
            break
        if time.time() > deadline:
            raise RuntimeError(f"SSM timed out after {timeout_seconds}s")
    out = aws(["ssm", "get-command-invocation", "--command-id", cmd_id,
               "--instance-id", instance_id, "--region", REGION,
               "--query", "StandardOutputContent", "--output", "text"])
    err = aws(["ssm", "get-command-invocation", "--command-id", cmd_id,
               "--instance-id", instance_id, "--region", REGION,
               "--query", "StandardErrorContent", "--output", "text"])
    if status != "Success":
        raise RuntimeError(f"SSM status={status}\nSTDOUT:\n{out}\nSTDERR:\n{err}")
    return out


def gh(args, timeout=None):
    """Run the gh CLI; return stdout, raise RuntimeError on failure."""
    exe = shutil.which("gh") or "/opt/homebrew/bin/gh"
    result = subprocess.run([exe] + args, capture_output=True, text=True, timeout=timeout)
    if result.returncode != 0:
        raise RuntimeError(f"gh {' '.join(args[:2])} failed:\n{result.stderr.strip()}")
    return result.stdout


def tail(text, limit=1500):
    """Last `limit` chars of an error, for Slack."""
    text = str(text).strip()
    return text if len(text) <= limit else "…" + text[-limit:]


# ---------- UI helpers ----------
def step(n, title):
    print()
    print("=" * 70)
    print(f"  STEP {n}: {title}")
    print("=" * 70)


def ok(msg):   print(f"  [GOOD]    {msg}")
def warn(msg): print(f"  [CAUTION] {msg}")
def bad(msg):  print(f"  [BAD]     {msg}")
def info(msg): print(f"  {msg}")


def confirm(msg, default_yes=True):
    suffix = " [Y/n] " if default_yes else " [y/N] "
    try:
        answer = input(f"\n  {msg}{suffix}").strip().lower()
    except EOFError:
        answer = ""
    ok_answer = answer not in ("n", "no") if default_yes else answer in ("y", "yes")
    if not ok_answer:
        sys.exit("Aborted.")


# ---------- Step 1: JAR check ----------

def batch_repo_problem():
    """Why the local batch repo can't be built for production ('' if it can):
    it must be on main, clean, and at origin/main after a fetch."""
    def git(*args):
        r = subprocess.run(["git", "-C", BATCH_REPO_DIR, *args], capture_output=True, text=True)
        return r.returncode, r.stdout.strip(), r.stderr.strip()

    if not os.path.isdir(os.path.join(BATCH_REPO_DIR, ".git")):
        return f"{BATCH_REPO_DIR} isn't a git checkout of batch-process-dpla-index (set BATCH_REPO_DIR in .env)."
    rc, _, err = git("fetch", "origin")
    if rc != 0:
        return f"git fetch failed in {BATCH_REPO_DIR}: {err}"
    _, branch, _ = git("rev-parse", "--abbrev-ref", "HEAD")
    if branch != "main":
        return f"{BATCH_REPO_DIR} is on '{branch}', not main."
    _, dirty, _ = git("status", "--porcelain")
    if dirty:
        return f"{BATCH_REPO_DIR} has uncommitted changes."
    _, head, _ = git("rev-parse", "HEAD")
    _, remote, _ = git("rev-parse", "origin/main")
    if head != remote:
        return f"{BATCH_REPO_DIR} main isn't at origin/main (git reset --hard origin/main there, or pull)."
    return ""


def rebuild_jar():
    """Build batch JAR locally from origin/main and upload to S3."""
    problem = batch_repo_problem()
    if problem:
        bad(f"Not building the batch JAR: {problem}")
        info("The JAR goes straight to production, so it's only built from an up-to-date, clean main.")
        sys.exit(1)
    info(f"Building batch JAR locally in {BATCH_REPO_DIR} from main (~5-10 min)...")
    slack_notify(":hammer: *batch JAR rebuild started* — running `sbt assembly` locally.")

    result = subprocess.run(
        ["sbt", "clean", "assembly"],
        cwd=BATCH_REPO_DIR,
        text=True,
        capture_output=False,  # stream output live to terminal
    )
    if result.returncode != 0:
        bad("sbt assembly failed.")
        slack_notify(":x: *batch JAR rebuild FAILED*")
        sys.exit(1)
    ok("sbt assembly succeeded.")

    info(f"Uploading to {BATCH_JAR_S3} ...")
    try:
        aws(["s3", "cp", BATCH_LOCAL_JAR, BATCH_JAR_S3])
    except RuntimeError as e:
        bad(f"S3 upload failed:\n{e}")
        sys.exit(1)

    ok("Batch JAR uploaded to S3.")
    slack_notify(f":white_check_mark: *batch JAR rebuilt and uploaded* — `{BATCH_JAR_S3}`")


def check_jar_freshness(non_interactive=False):
    step(1, "Check batch JAR freshness")
    out = aws(["s3", "ls", BATCH_JAR_S3, "--region", REGION], check=False)
    if not out.strip():
        bad(f"JAR not found at {BATCH_JAR_S3}")
        if non_interactive:
            sys.exit("[CI] Batch JAR not found — build and upload it before running post-indexer.")
        confirm("Build and upload it now?", default_yes=False)
        rebuild_jar()
        return

    parts = out.strip().split()
    try:
        jar_date = datetime.strptime(f"{parts[0]} {parts[1]}", "%Y-%m-%d %H:%M:%S")
        age_days = (datetime.now() - jar_date).days
        info(f"JAR last modified: {parts[0]} ({age_days} days ago)")
        if age_days > STALE_JAR_DAYS:
            warn(f"JAR is {age_days} days old — may be stale.")
            if non_interactive:
                warn(f"Non-interactive: JAR is {age_days} days old — auto-rebuilding.")
                rebuild_jar()
            else:
                print()
                print("  Options:")
                print("    r) Rebuild JAR locally from batch-process-dpla-index main and upload to S3 (~5-10 min)")
                print("    p) Proceed with existing JAR")
                print("    a) Abort")
                try:
                    choice = input("  Choice [r/p/a]: ").strip().lower()
                except EOFError:
                    choice = "a"
                if choice == "r":
                    rebuild_jar()
                elif choice == "p":
                    ok("Proceeding with existing JAR.")
                else:
                    sys.exit("Aborted.")
        else:
            ok(f"JAR is {age_days} days old — looks fresh.")
    except (ValueError, IndexError):
        warn("Could not parse JAR date — check manually.")


# ---------- conf preflight ----------

def get_excluded_hubs_from_conf():
    """Fetch origin and read i3.conf from origin/master; return (excluded_set, conf_sha).
    Aborts if the repo is missing, fetch fails, or conf can't be read."""
    if not os.path.isdir(CONF_REPO):
        sys.exit(f"[ABORT] ingestion3-conf repo not found at {CONF_REPO}. "
                 "Clone it or set INGESTION3_CONF_REPO in .env.")
    _git_env = {**os.environ, "GIT_TERMINAL_PROMPT": "0"}
    try:
        fetch = subprocess.run(
            ["git", "-C", CONF_REPO, "fetch", "origin"],
            capture_output=True, text=True, timeout=30, env=_git_env,
        )
    except subprocess.TimeoutExpired:
        sys.exit(f"[ABORT] git fetch origin timed out in {CONF_REPO}.")
    if fetch.returncode != 0:
        sys.exit(f"[ABORT] git fetch origin failed in {CONF_REPO}:\n{fetch.stderr.strip()}")

    try:
        sha_result = subprocess.run(
            ["git", "-C", CONF_REPO, "rev-parse", "--short", "origin/master"],
            capture_output=True, text=True, timeout=10, env=_git_env,
        )
    except subprocess.TimeoutExpired:
        sys.exit(f"[ABORT] git rev-parse origin/master timed out in {CONF_REPO}.")
    if sha_result.returncode != 0:
        sys.exit(f"[ABORT] Could not resolve origin/master SHA in {CONF_REPO}:\n{sha_result.stderr.strip()}")
    conf_sha = sha_result.stdout.strip()

    try:
        show = subprocess.run(
            ["git", "-C", CONF_REPO, "show", "origin/master:i3.conf"],
            capture_output=True, text=True, timeout=10, env=_git_env,
        )
    except subprocess.TimeoutExpired:
        sys.exit(f"[ABORT] git show origin/master:i3.conf timed out in {CONF_REPO}.")
    if show.returncode != 0:
        sys.exit(f"[ABORT] Could not read origin/master:i3.conf from {CONF_REPO}:\n{show.stderr.strip()}")

    excluded = set()
    for line in show.stdout.splitlines():
        m = re.match(r'^([\w-]+)\.included_in_index\s*=\s*false', line.strip())
        if m:
            name = m.group(1).lower()
            excluded.add(CONF_TO_S3.get(name, name))
    return excluded, conf_sha


# ---------- Step 2: launch cluster ----------

def cleanup_stale_excluded_exports(excluded: set):
    """Delete per-hub export dirs for excluded hubs from the current month's export prefix.

    Runs before the EMR batch so a newly excluded hub's old files don't survive in
    s3://dpla-provider-export/{year}/{month}/ after the batch completes.
    """
    now = datetime.now()
    year = now.year
    month = f"{now.month:02d}"
    export_base = f"s3://dpla-provider-export/{year}/{month}"

    deleted_any = False
    for hub in sorted(excluded):
        hub_dir = f"{export_base}/{hub}.jsonl/"
        # Use aws s3 ls to check if the prefix exists before attempting rm
        ls = aws(["s3", "ls", hub_dir, "--region", REGION], check=False)
        if ls.strip():
            info(f"Removing stale excluded export: {hub_dir}")
            aws(["s3", "rm", hub_dir, "--recursive", "--region", REGION])
            deleted_any = True
        else:
            info(f"No stale export to clean for excluded hub: {hub}")

    if deleted_any:
        ok("Stale excluded hub exports removed ✓")
    else:
        ok("No stale excluded hub exports found ✓")


def launch_cluster(non_interactive=False):
    step(2, "Launch monthlybatch EMR cluster")
    info("Steps: parquet → jsonl → mq → sitemap")
    info("Cluster launched from EC2 via SSM (instance role has required IAM permissions).")

    excluded, conf_sha = get_excluded_hubs_from_conf()
    excluded_arg = ",".join(sorted(excluded))
    excluded_tag = "_".join(sorted(excluded))
    info(f"Conf SHA (origin/master): {conf_sha}")
    info(f"Excluding {len(excluded)} hub(s): {excluded_arg or 'none'}")

    if not non_interactive:
        confirm("Launch the batch cluster now?")

    # Remove any stale per-hub export dirs for excluded hubs before the batch runs,
    # so they don't linger in the public export prefix. After the confirm, so
    # answering no changes nothing.
    if excluded:
        cleanup_stale_excluded_exports(excluded)

    # Build steps and cluster config as JSON, then pass to aws emr create-cluster
    # via SSM so it runs under the EC2 instance role (avoids iam:PassRole issues for local user)
    emr_steps = json.dumps([
        {
            "Args": ["spark-submit", "--deploy-mode", "cluster",
                     "--class", "dpla.batch_process_dpla_index.processes.ParquetDump",
                     BATCH_JAR_S3, MASTER_DATASET, PARQUET_OUT, excluded_arg],
            "Type": "CUSTOM_JAR", "ActionOnFailure": "CANCEL_AND_WAIT",
            "Jar": "command-runner.jar", "Properties": "", "Name": "parquet",
        },
        {
            "Args": ["spark-submit", "--deploy-mode", "cluster",
                     "--class", "dpla.batch_process_dpla_index.processes.JsonlDump",
                     BATCH_JAR_S3, MASTER_DATASET, JSONL_OUT, excluded_arg],
            "Type": "CUSTOM_JAR", "ActionOnFailure": "CANCEL_AND_WAIT",
            "Jar": "command-runner.jar", "Properties": "", "Name": "jsonl",
        },
        {
            "Args": ["spark-submit", "--deploy-mode", "cluster",
                     "--class", "dpla.batch_process_dpla_index.processes.MqReports",
                     BATCH_JAR_S3, PARQUET_OUT, MQ_OUT],
            "Type": "CUSTOM_JAR", "ActionOnFailure": "CANCEL_AND_WAIT",
            "Jar": "command-runner.jar", "Properties": "", "Name": "mq",
        },
        {
            "Args": ["spark-submit", "--deploy-mode", "cluster",
                     "--class", "dpla.batch_process_dpla_index.processes.Sitemap",
                     BATCH_JAR_S3, PARQUET_OUT, SITEMAP_OUT, SITEMAP_ROOT],
            "Type": "CUSTOM_JAR", "ActionOnFailure": "CANCEL_AND_WAIT",
            "Jar": "command-runner.jar", "Properties": "", "Name": "sitemap",
        },
    ])
    ec2_attrs = json.dumps({
        "EmrManagedMasterSecurityGroup": "sg-08459c75",
        "EmrManagedSlaveSecurityGroup":  "sg-0a459c77",
        "InstanceProfile": "sparkindexer-s3",
        "KeyName": "general",
        "ServiceAccessSecurityGroup": "sg-07459c7a",
        "SubnetId": "subnet-90afd9ba",
    })
    instance_groups = json.dumps([
        {
            "InstanceCount": 8,
            "EbsConfiguration": {"EbsBlockDeviceConfigs": [{"VolumeSpecification": {"SizeInGB": 250, "VolumeType": "gp3"}, "VolumesPerInstance": 2}]},
            "InstanceGroupType": "CORE", "InstanceType": "r8g.xlarge", "Name": "Core - 2",
        },
        {
            "InstanceCount": 1,
            "EbsConfiguration": {"EbsBlockDeviceConfigs": [{"VolumeSpecification": {"SizeInGB": 32, "VolumeType": "gp3"}, "VolumesPerInstance": 2}]},
            "InstanceGroupType": "MASTER", "InstanceType": "m8g.xlarge", "Name": "Master - 1",
        },
    ])
    configurations = json.dumps([{"Classification": "spark", "Properties": {"maximizeResourceAllocation": "true"}}])

    # Write JSON args to local temp files to avoid subprocess quoting issues
    tmp_files = []
    def write_tmp(content):
        f = tempfile.NamedTemporaryFile(mode="w", suffix=".json", delete=False)
        f.write(content)
        f.close()
        tmp_files.append(f.name)
        return f.name

    steps_f  = write_tmp(emr_steps)
    ec2_f    = write_tmp(ec2_attrs)
    ig_f     = write_tmp(instance_groups)
    conf_f   = write_tmp(configurations)

    try:
        cluster_id = aws([
            "emr", "create-cluster",
            "--no-auto-terminate",
            "--auto-scaling-role", "EMR_AutoScaling_DefaultRole",
            "--applications", "Name=Hadoop", "Name=Hive", "Name=Spark",
            "--ebs-root-volume-size", "100",
            "--configurations", f"file://{conf_f}",
            "--ec2-attributes", f"file://{ec2_f}",
            "--service-role", "EMR_Default_Role_v2",
            "--enable-debugging",
            "--release-label", "emr-7.10.0",
            "--log-uri", EMR_LOG_URI,
            "--tags", "for-use-with-amazon-emr-managed-policies=true",
                      f"i3conf-sha={conf_sha}",
                      f"batch-excluded={excluded_tag or 'none'}",
            "--steps", f"file://{steps_f}",
            "--name", "monthlybatch",
            "--instance-groups", f"file://{ig_f}",
            "--scale-down-behavior", "TERMINATE_AT_TASK_COMPLETION",
            "--region", REGION,
            "--query", "ClusterId",
            "--output", "text",
        ]).strip()
    finally:
        for f in tmp_files:
            try:
                os.unlink(f)
            except OSError:
                pass

    if not cluster_id.startswith("j-"):
        raise RuntimeError(f"Unexpected cluster ID output: {cluster_id}")

    print(f"\n  Cluster ID: {cluster_id}")
    print(f"  Logs: {EMR_LOG_URI}{cluster_id}/")
    slack_notify(
        f":rocket: *monthlybatch cluster launched* — `{cluster_id}`\n"
        f"Steps: parquet → jsonl → mq → sitemap. Polling every {POLL_SECONDS // 60} min."
    )
    return cluster_id


# ---------- Step 3: monitor ----------

def get_step_statuses(cluster_id):
    """Returns list of {{Name, State}} newest-first."""
    out = aws([
        "emr", "list-steps",
        "--cluster-id", cluster_id,
        "--query", "Steps[*].{Name:Name,State:Status.State}",
        "--output", "json",
        "--region", REGION,
    ])
    return json.loads(out)


def monitor_cluster(cluster_id):
    step(3, f"Monitoring cluster {cluster_id}")
    info("Polling every 5 min. Steps run sequentially: parquet → jsonl → mq → sitemap.")
    info("Cluster stays WAITING when done (no-auto-terminate) — script will terminate it.")
    info("Press Ctrl+C to stop monitoring (cluster keeps running).\n")

    last_state       = None
    last_steps_str   = None
    start_time       = time.time()
    last_heartbeat   = time.time()

    try:
        while True:
            out = aws([
                "emr", "describe-cluster",
                "--cluster-id", cluster_id,
                "--query", "Cluster.{State:Status.State,Detail:Status.StateChangeReason.Message}",
                "--output", "json",
                "--region", REGION,
            ])
            data   = json.loads(out)
            state  = data.get("State", "UNKNOWN")
            detail = data.get("Detail") or ""

            steps      = get_step_statuses(cluster_id)
            steps_str  = " → ".join(f"{s['Name']}:{s['State']}" for s in reversed(steps))

            if state != last_state or steps_str != last_steps_str:
                ts = datetime.now().strftime("%H:%M:%S")
                print(f"  [{ts}] {state}  |  {steps_str}")
                prev_state     = last_state
                last_state     = state
                last_steps_str = steps_str
                if state == "RUNNING" and prev_state != "RUNNING":
                    slack_notify(f":large_green_circle: *monthlybatch RUNNING* — `{cluster_id}`")

            # Hourly heartbeat
            if state == "RUNNING" and time.time() - last_heartbeat >= HEARTBEAT_INTERVAL:
                elapsed_h    = (time.time() - start_time) / 3600
                current_step = next((s["Name"] for s in reversed(steps) if s["State"] == "RUNNING"), "?")
                slack_notify(
                    f":beating_heart: *monthlybatch still running* — `{cluster_id}`\n"
                    f"Elapsed: {elapsed_h:.1f}h | Current step: {current_step}"
                )
                last_heartbeat = time.time()

            # WAITING = all steps finished (cluster kept alive by --no-auto-terminate)
            if state == "WAITING":
                # Any state but COMPLETED (incl. INTERRUPTED) is a failure, or we'd wait forever
                failed    = [s["Name"] for s in steps if s["State"] != "COMPLETED"]
                completed = [s["Name"] for s in steps if s["State"] == "COMPLETED"]

                if failed:
                    bad(f"Steps failed/cancelled: {', '.join(failed)}")
                    slack_notify(
                        f":x: *monthlybatch steps FAILED* — `{cluster_id}`\n"
                        f"Failed: {', '.join(failed)}\n"
                        f"Logs: `{EMR_LOG_URI}{cluster_id}/`"
                    )
                    terminate_cluster(cluster_id)
                    return False

                if len(completed) == len(steps):
                    ok(f"All {len(steps)} steps completed: {', '.join(completed)}")
                    slack_notify(
                        f":white_check_mark: *monthlybatch steps complete* — `{cluster_id}`\n"
                        f"All done: {', '.join(completed)}"
                    )
                    terminate_cluster(cluster_id)
                    return True

            # Unexpected early termination
            if state == "TERMINATED":
                code = aws([
                    "emr", "describe-cluster", "--cluster-id", cluster_id,
                    "--query", "Cluster.Status.StateChangeReason.Code",
                    "--output", "text", "--region", REGION,
                ], check=False).strip()
                if code == "ALL_STEPS_COMPLETED":
                    ok("Cluster terminated — all steps completed.")
                    return True
                else:
                    bad(f"Cluster terminated unexpectedly: {code} — {detail}")
                    slack_notify(f":x: *monthlybatch TERMINATED unexpectedly* — `{cluster_id}`\nCode: {code}")
                    return False

            if state == "TERMINATED_WITH_ERRORS":
                bad(f"Cluster terminated with errors: {detail}")
                slack_notify(f":x: *monthlybatch TERMINATED WITH ERRORS* — `{cluster_id}`\n{detail}")
                return False

            time.sleep(POLL_SECONDS)

    except KeyboardInterrupt:
        print(f"\n\n  Monitoring stopped. Cluster {cluster_id} is still running.")
        print(f"  Re-run with --cluster-id {cluster_id} to resume.")
        sys.exit(0)


def cluster_created(cluster_id):
    """Local datetime the EMR cluster was created, or None if it can't be read."""
    out = aws(["emr", "describe-cluster", "--cluster-id", cluster_id,
               "--query", "Cluster.Status.Timeline.CreationDateTime",
               "--output", "text", "--region", REGION], check=False).strip()
    try:
        return datetime.fromisoformat(out).astimezone().replace(tzinfo=None)
    except ValueError:
        return None


def terminate_cluster(cluster_id):
    info(f"Terminating cluster {cluster_id}...")
    aws(["emr", "terminate-clusters", "--cluster-ids", cluster_id, "--region", REGION])
    ok("Cluster termination requested.")


# ---------- Step 4: hub stats ----------

def run_hub_stats():
    step(4, "Run hub stats")
    busy = ""
    try:
        encoded = base64.b64encode(PIPELINE_PROCS_CMD.encode()).decode()
        busy = ssm_run(INGEST_INSTANCE_ID,
                       f"sudo -u ec2-user bash -lc 'echo {encoded} | base64 -d | bash'",
                       timeout_seconds=30).strip()
    except RuntimeError as e:
        busy = f"(couldn't check: {tail(e, 200)})"
    if busy:
        warn("Not updating ingestion3 on EC2: the pipeline is running there "
             "(or couldn't be checked), and a reset would change the code under it:")
        for line in busy.splitlines()[:5]:
            info(f"  {line[:160]}")
        info("Running hub stats on the code already on the box.")
        slack_notify(":warning: *post-indexer: skipped the git reset of ingestion3 on the ingest EC2* — "
                     "an ingest is running there (or the check failed); hub stats ran on the code already there.")
    else:
        update_ingestion3_on_box()

    _run_hub_stats_script()


def update_ingestion3_on_box():
    info("Updating ingestion3 on EC2 (fetch + reset --hard)...")
    try:
        ssm_run(
            INGEST_INSTANCE_ID,
            "sudo -u ec2-user bash -lc 'cd /home/ec2-user/ingestion3 && git fetch origin && git reset --hard origin/main'",
            timeout_seconds=60,
            poll_seconds=5,
        )
        ok("ingestion3 updated on EC2.")
    except RuntimeError as e:
        warn(f"git fetch/reset failed (proceeding anyway):\n{e}")
        slack_notify(":warning: *post-indexer: git reset of ingestion3 on the ingest EC2 failed* — "
                     f"hub stats will run on old code.\n```{tail(e, 800)}```")


def _run_hub_stats_script():
    # GA4 paging plus per-id ES resolution runs several minutes; a
    # first-run history backfill takes longer still. Full output goes to a
    # log file on the EC2; only the tail is echoed because SSM keeps just
    # the first 24k chars of output, which would hide errors printed last.
    info("Running generate_hub_stats.py on ingest EC2 (up to 45 min)...")
    try:
        out = ssm_run(
            INGEST_INSTANCE_ID,
            (
                "sudo -u ec2-user bash -lc '"
                "cd /home/ec2-user/ingestion3 && "
                "python3 scripts/generate_hub_stats.py > /tmp/hub-stats.log 2>&1; "
                "rc=$?; tail -c 20000 /tmp/hub-stats.log; exit $rc"
                "'"
            ),
            timeout_seconds=2700,
            poll_seconds=15,
        )
        print(out[-2000:] if len(out) > 2000 else out)
        ok("Hub stats complete.")
        slack_notify(":bar_chart: *hub stats generated* :white_check_mark:")
    except RuntimeError as e:
        bad(f"Hub stats failed:\n{e}")
        slack_notify(":warning: *hub stats step failed* — full log in /tmp/hub-stats.log "
                     f"on the ingest EC2.\n```{tail(e)}```")


# ---------- Step 5: sitemaps ----------

# Tag-based hubs need ES access, so they build on the ingest EC2
# instead of GitHub Actions like the rest of the sitemaps
TAG_SITEMAP_HUBS = ("aviation", "bws")


def run_tag_sitemaps():
    """Run scripts/generate_tag_sitemap.py on the ingest EC2 for each tag hub."""
    failed = []
    for hub in TAG_SITEMAP_HUBS:
        # SSM keeps 24k chars of output
        # Log to a file and echo the tail
        info(f"Running generate_tag_sitemap.py --hub {hub} on ingest EC2 (up to 30 min)...")
        try:
            out = ssm_run(
                INGEST_INSTANCE_ID,
                (
                    "sudo -u ec2-user bash -lc '"
                    "cd /home/ec2-user/ingestion3 && "
                    f"python3 scripts/generate_tag_sitemap.py --hub {hub} > /tmp/sitemap-{hub}.log 2>&1; "
                    f"rc=$?; tail -c 20000 /tmp/sitemap-{hub}.log; exit $rc"
                    "'"
                ),
                timeout_seconds=1800,
                poll_seconds=15,
            )
            print(out[-2000:] if len(out) > 2000 else out)
            ok(f"{hub} sitemap complete.")
        except RuntimeError as e:
            bad(f"{hub} sitemap failed:\n{e}")
            failed.append(hub)

    if failed:
        slack_notify(
            f":warning: *tag hub sitemaps failed* — {', '.join(failed)}. "
            "See /tmp/sitemap-<hub>.log on the ingest EC2."
        )
    else:
        slack_notify(":world_map: *aviation and bws sitemaps generated* :white_check_mark:")


def run_provider_sitemaps():
    """Run the dpla-frontend provider hub sitemap workflow and wait for its result
    (`gh workflow run` exiting 0 only means GitHub accepted the request).
    Returns a problem string for the step 6 summary, or None on success."""
    repo, wf = "dpla/dpla-frontend", "generate-hub-sitemaps.yml"
    since = (datetime.now(timezone.utc) - timedelta(seconds=30)).strftime("%Y-%m-%dT%H:%M:%SZ")
    run = None
    try:
        gh(["workflow", "run", wf, "--repo", repo, "--ref", "main"])
        for _ in range(12):  # the run takes a few seconds to appear
            time.sleep(10)
            runs = json.loads(gh(["run", "list", "--workflow", wf, "--repo", repo, "--event",
                                  "workflow_dispatch", "--limit", "5", "--json", "databaseId,createdAt,url"]))
            run = next((r for r in reversed(runs) if r["createdAt"] >= since), None)
            if run:
                break
        if not run:
            raise RuntimeError("workflow was requested but its run never appeared")
    except (RuntimeError, ValueError) as e:
        bad(f"Provider hub sitemaps did not start:\n{e}")
        slack_notify(f":warning: *provider hub sitemaps did not start* — run {wf} manually.\n```{tail(e, 800)}```")
        return "provider hub sitemaps did not start"

    url = run["url"]
    slack_notify(f":world_map: *provider hub sitemaps started* — {url}")
    info(f"Waiting for {url} (up to 3 h)...")
    try:
        gh(["run", "watch", str(run["databaseId"]), "--repo", repo, "--exit-status", "--interval", "60"],
           timeout=3 * 3600 + 600)
        ok("Provider hub sitemaps complete.")
        slack_notify(f":world_map: *provider hub sitemaps complete* :white_check_mark: — {url}")
        return None
    except (RuntimeError, subprocess.TimeoutExpired):
        try:
            m = re.search(r"hub\(s\) failed: (.+)",
                          gh(["run", "view", str(run["databaseId"]), "--repo", repo, "--log-failed"]))
        except RuntimeError:
            m = None
        hubs = m.group(1).strip() if m else "see run log"
        bad(f"Provider hub sitemaps failed or timed out: {hubs} — {url}")
        slack_notify(f":warning: *provider hub sitemaps FAILED*: {hubs} — {url}")
        return f"provider hub sitemaps failed: {hubs}"


def run_sitemaps():
    step(5, "Hub sitemaps")
    run_tag_sitemaps()
    return run_provider_sitemaps()


# ---------- Step 6: verify outputs ----------

def check_s3_file_since(s3_path, label, since):
    """Check that a specific S3 file exists and was modified on or after `since`
    (YYYY-MM-DD, local time like `aws s3 ls`). Returns True/False."""
    ls = aws(["s3", "ls", s3_path, "--region", REGION], check=False)
    if not ls.strip():
        bad(f"{label}: NOT FOUND at {s3_path}")
        return False
    # Date is first field: "2026-05-09 15:11:55  573082 hub_stats.json"
    file_date = ls.strip().split()[0]
    if file_date >= since:
        ok(f"{label}: {file_date} ✓")
        return True
    bad(f"{label}: found but last modified {file_date} (expected {since} or later)")
    return False


def stale_export_dirs(rows, since):
    """Top-level export folders with any file older than `since` (YYYY-MM-DD).
    rows are `aws s3 ls --recursive` lines split into [date, time, size, key],
    keys like YYYY/MM/<dir>/..."""
    return sorted({r[3].split("/")[2] for r in rows if r[0] < since and r[3].count("/") >= 2})


def verify_outputs(excluded: set | None = None, sitemap_problem=None, started=None):
    """Check all outputs; post one Slack summary naming any problems. Returns them.

    Outputs must be written on or after the day the run started (default:
    today), so a run that goes past midnight isn't reported stale, and the
    export is looked for under the month the run started in."""
    step(6, "Verify S3 batch outputs")
    started = started or datetime.now()
    today = started.strftime("%Y-%m-%d")
    year  = started.year
    month = f"{started.month:02d}"

    problems = [sitemap_problem] if sitemap_problem else []

    # Provider export — all.parquet present and every file written today
    # (a partial export or an earlier run this month leaves older files)
    export_path = f"s3://dpla-provider-export/{year}/{month}/"
    out  = aws(["s3", "ls", export_path, "--recursive", "--region", REGION], check=False)
    rows = [r for r in (line.split(None, 3) for line in out.splitlines()) if len(r) == 4]
    stale_dirs = stale_export_dirs(rows, today)
    if not any("/all.parquet/" in r[3] for r in rows):
        problems.append(f"provider export missing all.parquet at {export_path}")
    if stale_dirs:
        problems.append(f"provider export not written since {today}: {', '.join(stale_dirs)}")
    if rows and not stale_dirs:
        ok(f"Provider export: all files written since {today} at {export_path} ✓")

    # Verify no stale excluded hub dirs remain in the export prefix.
    # Read exclusions from conf if not already passed in (handles --cluster-id resume path).
    if excluded is None:
        try:
            excluded, _ = get_excluded_hubs_from_conf()
        except SystemExit:
            warn("Could not read exclusions from conf — skipping stale-hub check.")
            excluded = set()
    for hub in sorted(excluded):
        hub_dir = f"{export_path}{hub}.jsonl/"
        stale_ls = aws(["s3", "ls", hub_dir, "--region", REGION], check=False)
        if stale_ls.strip():
            bad(f"Stale excluded hub export still present: {hub_dir}")
            problems.append(f"excluded hub still in provider export: {hub}")
        else:
            ok(f"Excluded hub absent from export as expected: {hub} ✓")

    # Files that must be from today. _MANIFEST is the EMR dp.la item sitemap;
    # provider hub sitemaps are covered by the workflow result in step 5.
    files = {"dp.la item sitemap (_MANIFEST)": "s3://sitemaps.dp.la/sitemap/_MANIFEST"}
    files.update({f"{h} hub sitemap": f"s3://sitemaps.dp.la/sitemap/{h}/all_item_urls.xml"
                  for h in TAG_SITEMAP_HUBS})
    files.update({n: f"s3://dashboard-analytics/hub-stats/{n}"
                  for n in ("hub_stats.json", "hub_stats_bws.json", "item_data_providers.json")})
    stale = [label for label, path in files.items() if not check_s3_file_since(path, label, today)]
    if stale:
        problems.append(f"not updated since {today}: {', '.join(stale)}")

    if problems:
        for p in problems:
            bad(p)
        slack_notify(f":warning: *post-indexer done, with problems* (run started {today}):\n"
                     + "\n".join(f"• {p}" for p in problems))
    else:
        slack_notify(
            f":tada: *post-indexer complete* — all outputs verified since {today} :white_check_mark:\n"
            f"• Provider export: `{export_path}`\n"
            f"• Sitemaps: fresh\n"
            f"• Hub stats: fresh"
        )
    return problems


# ---------- main ----------

def main():
    import argparse
    parser = argparse.ArgumentParser(description="DPLA post-indexer batch jobs")
    parser.add_argument("--cluster-id",     help="Resume monitoring an existing monthlybatch cluster")
    parser.add_argument("--skip-preflight", action="store_true", help="Skip JAR freshness check")
    parser.add_argument("--verify-only",    action="store_true", help="Just run S3 output verification")
    parser.add_argument("--since", metavar="YYYY-MM-DD",
                        help="With --verify-only: the day the run started (default: today). "
                             "Outputs must be from that day or later.")
    parser.add_argument(
        "--non-interactive", action="store_true",
        help="Non-interactive mode for CI/GitHub Actions: skip all prompts, "
             "fail fast on missing JAR, auto-proceed on stale JAR, "
             "fail fast if cluster does not complete successfully.",
    )
    args = parser.parse_args()

    print("\nDPLA POST-INDEXER")
    print(f"Region: {REGION}")
    print(f"Time:   {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")

    if args.verify_only:
        try:
            since = datetime.strptime(args.since, "%Y-%m-%d") if args.since else None
        except ValueError:
            sys.exit(f"--since must be YYYY-MM-DD, got {args.since!r}")
        if verify_outputs(started=since) and args.non_interactive:
            sys.exit("[CI] Some post-indexer outputs failed or are stale.")
        return
    if args.since:
        sys.exit("--since only goes with --verify-only.")

    # The day this run started: outputs are checked against it, not "today",
    # since the batch plus sitemaps can run past midnight.
    started = datetime.now()
    if args.cluster_id:
        print(f"\nResuming monitoring for cluster: {args.cluster_id}")
        started = cluster_created(args.cluster_id) or started
        success = monitor_cluster(args.cluster_id)
    else:
        if not args.skip_preflight:
            check_jar_freshness(non_interactive=args.non_interactive)
        cluster_id = launch_cluster(non_interactive=args.non_interactive)
        success    = monitor_cluster(cluster_id)

    if not success:
        print()
        bad("Batch cluster did not complete successfully.")
        if args.non_interactive:
            sys.exit("[CI] Cluster failed — aborting post-indexer steps.")
        confirm("Run hub stats and sitemaps anyway?", default_yes=False)

    run_hub_stats()
    problems = verify_outputs(sitemap_problem=run_sitemaps(), started=started)

    print()
    print("=" * 70)
    print("  Post-indexer complete!" if not problems else "  Post-indexer finished with problems (see above).")
    print("=" * 70)
    print()
    if problems and args.non_interactive:
        sys.exit("[CI] Some post-indexer outputs failed or are stale.")


if __name__ == "__main__":
    try:
        main()
    except Exception:
        slack_notify(f":rotating_light: *post-indexer crashed*\n```{tail(traceback.format_exc())}```")
        raise
