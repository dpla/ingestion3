#!/usr/bin/env python3
"""
DPLA Sparkindexer launch script.

Runs pre-flight checks, launches the sparkindexer EMR cluster, monitors it,
then walks you through the Elasticsearch alias swap when it's done.

Usage:
    python3 4_launch_indexer.py

Pre-flight checks:
  1. No existing sparkindexer EMR cluster running
  2. Hub snapshot ages (warns on any active indexed hub with no JSONL snapshot
     since its last scheduled month in i3.conf; on-hold hubs aren't checked)
  3. sparkindexer JAR freshness
  4. Batch output path doesn't already exist (deletes if confirmed; last, so
     aborting an earlier check never leaves it deleted)

After cluster finishes:
  - Checks the new index exists and compares its doc count with the live one
  - Pauses for your confirmation before swapping the ES alias live
  - Verifies API count after swap
  - Deletes dpla-all-* indices other than the new and the previous live one

Prerequisites:
    - AWS CLI installed and authenticated (~/.aws/credentials or instance role)
    - IAM: emr:CreateCluster, emr:DescribeCluster, ssm:SendCommand on search-prod1
"""

import base64
import json
import os
import re
import subprocess
import sys
import time
from datetime import datetime, timezone

# ---------- config ----------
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

REGION             = "us-east-1"
ES_INSTANCE_ID     = os.environ.get("ES_INSTANCE_ID")     or _env.get("ES_INSTANCE_ID", "")
INGEST_INSTANCE_ID = os.environ.get("INGEST_INSTANCE_ID") or _env.get("INGEST_INSTANCE_ID", "")
AWS_PROFILE: str | None = (
    os.environ.get("AWS_PROFILE")
    or _env.get("AWS_PROFILE")
    or ("dpla" if _env_file_exists else None)
)
ES_HOST            = _env.get("ES_HOST", "")
AWS_ACCOUNT_ID     = _env.get("AWS_ACCOUNT_ID", "")
EMR_LOG_URI        = f"s3://aws-logs-{AWS_ACCOUNT_ID}-us-east-1/elasticmapreduce/"
# Parse hostname and port from ES_HOST for sparkindexer step args
_es_stripped = ES_HOST.replace("https://", "").replace("http://", "").rstrip("/")
_es_parts    = _es_stripped.rsplit(":", 1)
ES_HOST_NAME = _es_parts[0]
ES_PORT      = _es_parts[1] if len(_es_parts) > 1 else "9200"
CONF_REPO         = _env.get("INGESTION3_CONF_REPO", os.path.expanduser("~/Documents/Repos/ingestion3-conf"))
I3_CONF_PATH      = os.path.join(CONF_REPO, "i3.conf")
S3_DATASET        = "dpla-master-dataset"
S3_BATCH_BASE     = "dpla-provider-export"
SPARKINDEXER_JAR  = "s3://dpla-sparkindexer/sparkindexer-assembly.jar"
SPARKINDEXER_DIR  = "/home/ec2-user/sparkindexer"
SPARKINDEXER_LOCAL_JAR = f"{SPARKINDEXER_DIR}/target/scala-2.12/sparkindexer-assembly.jar"
POLL_SECONDS      = 300   # check cluster every 5 minutes


# ---------- Slack ----------
def slack_notify(msg):
    """Post to Slack via EC2 using common.sh's slack_notify — identical behaviour to ingest.sh."""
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


# ---------- pre-flight checks ----------

def check_no_running_cluster():
    step(1, "Check for existing sparkindexer EMR cluster")
    out = aws([
        "emr", "list-clusters",
        "--cluster-states", "STARTING", "BOOTSTRAPPING", "RUNNING", "WAITING",
        "--query", "Clusters[?Name=='sparkindexer'].{Name:Name,Id:Id,State:Status.State}",
        "--output", "json",
        "--region", REGION,
    ])
    clusters = json.loads(out)
    if clusters:
        for c in clusters:
            bad(f"Cluster already running: {c['Id']} ({c['State']})")
        sys.exit("Cannot launch — a sparkindexer cluster is already active. Wait for it to finish or terminate it.")
    ok("No active sparkindexer cluster.")


# A JSONL snapshot folder in an `aws s3 ls .../jsonl/` listing:
#   "                           PRE 20260501_184045-nypl-MAP3_1.IndexRecord.jsonl/"
SNAPSHOT_DIR_RE = re.compile(r"\bPRE\s+(\d{8})_\d{6}-[^/\s]+/\s*$")


def newest_snapshot_date(listing):
    """YYYYMMDD of the newest JSONL snapshot in an `aws s3 ls <hub>/jsonl/`
    listing, or None if it has none. Snapshots are folders, which the listing
    shows with no date, so the date comes from the folder name. The newest by
    name is the one sparkindexer indexes."""
    dates = [m.group(1) for m in map(SNAPSHOT_DIR_RE.search, listing.splitlines()) if m]
    return max(dates) if dates else None


MONTH_NAMES = ["January", "February", "March", "April", "May", "June", "July",
               "August", "September", "October", "November", "December"]


def last_due_month(months, now):
    """First day of the most recent scheduled month before now's month, or
    None if the hub has no scheduled months. This month doesn't count: its
    ingest may still be running."""
    months = set(months)
    for back in range(1, 13):
        y, m = divmod(now.year * 12 + now.month - 1 - back, 12)
        if m + 1 in months:
            return datetime(y, m + 1, 1, tzinfo=timezone.utc)
    return None


def stale_snapshots(listings, now, schedules):
    """Check each hub's newest snapshot against its i3.conf schedule.

    listings:  {s3 hub name: `aws s3 ls <hub>/jsonl/` text, or None if it couldn't be listed}
    schedules: {s3 hub name: (status, [months])}, from hub_schedules()

    Returns (problems, skipped):
      problems: [(hub, problem)] for active hubs with no snapshot since their
                last scheduled month, with no snapshot at all, or that
                couldn't be listed.
      skipped:  {reason: [hubs]} for hubs that aren't checked: on hold, or no
                scheduled months / not in i3.conf (those are still checked
                for having a snapshot at all).
    """
    problems, skipped = [], {}
    for hub in sorted(listings):
        status, months = schedules.get(hub, (None, []))
        if status == "on-hold":
            skipped.setdefault("on hold", []).append(hub)
            continue
        listing = listings[hub]
        if listing is None:
            problems.append((hub, "couldn't list its jsonl/ folder"))
            continue
        date = newest_snapshot_date(listing)
        if date is None:
            problems.append((hub, "no JSONL snapshot"))
            continue
        due = last_due_month(months, now)
        if due is None:
            reason = "not in i3.conf" if hub not in schedules else "no scheduled months"
            skipped.setdefault(reason, []).append(hub)
            continue
        if date < due.strftime("%Y%m%d"):
            problems.append((hub, f"last snapshot {date[:4]}-{date[4:6]}-{date[6:]}, "
                                  f"nothing since its {MONTH_NAMES[due.month - 1]} {due.year} run"))
    return problems, skipped


def check_hub_snapshot_ages(non_interactive=False):
    step(2, "Check hub snapshot ages against their i3.conf schedules")
    conf_text, _ = conf_from_origin()
    excluded = excluded_hubs(conf_text)
    schedules = hub_schedules(conf_text)
    hubs = [h for h in get_all_hubs() if h.lower() not in excluded]

    listings = {}
    for hub in hubs:
        if schedules.get(hub, (None,))[0] == "on-hold":
            listings[hub] = ""  # not checked; no need to list it
            continue
        r = subprocess.run(
            ["aws"] + (["--profile", AWS_PROFILE] if AWS_PROFILE else [])
            + ["s3", "ls", f"s3://{S3_DATASET}/{hub}/jsonl/", "--region", REGION],
            capture_output=True, text=True,
        )
        # Exit 1 with no error text is an empty or missing folder, not a failure.
        empty = r.returncode == 1 and not r.stderr.strip()
        listings[hub] = r.stdout if r.returncode == 0 or empty else None

    problems, skipped = stale_snapshots(listings, datetime.now(timezone.utc), schedules)
    for reason, names in sorted(skipped.items()):
        info(f"Not checked against a schedule ({reason}): {', '.join(names)}")
    if problems:
        warn(f"{len(problems)} indexed hub(s) behind their i3.conf schedule, "
             "or with no snapshot that could be checked:")
        for hub, problem in problems:
            info(f"    {hub:<25} {problem}")
        info("The index rebuild uses each hub's newest snapshot as it is.")
        if non_interactive:
            warn("Non-interactive: proceeding despite stale snapshots.")
        else:
            confirm("Proceed anyway?", default_yes=False)
    else:
        ok(f"All {len(hubs)} indexed hubs are up to date with their schedules.")


def check_batch_output(non_interactive=False):
    step(4, "Check for existing batch output")
    now = datetime.now()
    batch_path = f"s3://{S3_BATCH_BASE}/{now.year}/{now.month:02d}/all.parquet/"
    info(f"Checking: {batch_path}")
    ls = aws(["s3", "ls", batch_path, "--region", REGION], check=False)
    if ls.strip():
        warn(f"Batch output already exists at {batch_path}")
        info("Spark will refuse to write if this path exists.")
        if non_interactive:
            info("Non-interactive: auto-deleting existing batch output.")
        else:
            confirm("Delete it and continue?", default_yes=False)
        aws(["s3", "rm", batch_path, "--recursive", "--region", REGION])
        ok("Deleted existing batch output.")
    else:
        ok("No existing batch output — clear to launch.")


def rebuild_jar(non_interactive=False):
    """Build the sparkindexer JAR on the ingest EC2 and upload it to S3."""
    info(f"Starting JAR rebuild on {INGEST_INSTANCE_ID} — this takes ~5-10 minutes...")
    slack_notify(":hammer: *sparkindexer JAR rebuild started* — running `sbt assembly` on ingest EC2 (~5–10 min).")

    # Step 1: build from origin/main, not whatever the box's checkout is on
    # (fetch and reset, never git pull), then sbt assembly — long timeout, poll every 15 s.
    # Must run as ec2-user login shell so sbt is on PATH (SSM runs non-login by default)
    info("Running: cd sparkindexer && git fetch && git reset --hard origin/main && sbt assembly ...")
    try:
        out = ssm_run(
            INGEST_INSTANCE_ID,
            f"sudo -u ec2-user bash -l -c 'cd {SPARKINDEXER_DIR} && git fetch origin && "
            f"git checkout -f main && git reset --hard origin/main && "
            f"git log --oneline -1 && sbt assembly'",
            timeout_seconds=900,
            poll_seconds=15,
        )
    except RuntimeError as e:
        bad(f"sbt assembly failed:\n{e}")
        slack_notify(":x: *sparkindexer JAR rebuild FAILED* — `sbt assembly` error on ingest EC2.")
        sys.exit(1)

    # Print last 30 lines of sbt output (it's verbose)
    lines = out.strip().splitlines()
    if len(lines) > 30:
        print(f"\n  ... (showing last 30 of {len(lines)} lines)\n")
        print("\n".join(f"  {l}" for l in lines[-30:]))
    else:
        print("\n".join(f"  {l}" for l in lines))

    # Confirm sbt reported success
    if "[success]" not in out.lower():
        bad("sbt output does not contain [success] — build may have failed.")
        if non_interactive:
            sys.exit("[CI] sbt assembly did not report [success] — aborting.")
        confirm("Continue anyway and upload whatever JAR is there?", default_yes=False)
    else:
        ok("sbt assembly succeeded.")

    # Step 2: upload JAR to S3 (also needs login shell for aws CLI path)
    info(f"Uploading to {SPARKINDEXER_JAR} ...")
    try:
        ssm_run(
            INGEST_INSTANCE_ID,
            f"sudo -u ec2-user bash -l -c 'aws s3 cp {SPARKINDEXER_LOCAL_JAR} {SPARKINDEXER_JAR}'",
            timeout_seconds=120,
            poll_seconds=5,
        )
    except RuntimeError as e:
        bad(f"S3 upload failed:\n{e}")
        slack_notify(":x: *sparkindexer JAR S3 upload FAILED* — built OK but couldn't upload.")
        sys.exit(1)

    ok("JAR uploaded to S3.")

    # Step 3: verify the new JAR is visible on S3
    new_ls = aws(["s3", "ls", SPARKINDEXER_JAR, "--region", REGION], check=False)
    if new_ls.strip():
        parts = new_ls.strip().split()
        info(f"S3 JAR: {parts[0]} {parts[1]}  ({parts[2]} bytes)")
        ok("JAR rebuild and upload complete.")
        slack_notify(f":white_check_mark: *sparkindexer JAR rebuilt and uploaded to S3* :tada:\nModified: {parts[0]} {parts[1]}")
    else:
        warn("Could not verify JAR on S3 after upload — check manually.")


def check_jar_freshness(non_interactive=False):
    step(3, "Check sparkindexer JAR freshness")
    out = aws(["s3", "ls", SPARKINDEXER_JAR, "--region", REGION], check=False)
    if not out.strip():
        bad(f"JAR not found at {SPARKINDEXER_JAR}")
        sys.exit("Cannot launch — JAR is missing. Build and upload it first.")
    # Parse date from ls output: "2026-04-15 10:23:11  12345678 sparkindexer-assembly.jar"
    parts = out.strip().split()
    if len(parts) >= 2:
        try:
            jar_date = datetime.strptime(f"{parts[0]} {parts[1]}", "%Y-%m-%d %H:%M:%S")
            age_days = (datetime.utcnow() - jar_date).days
            info(f"JAR last modified: {parts[0]} ({age_days} days ago)")
            if age_days > 30:
                warn(f"JAR is {age_days} days old — may be stale.")
                if non_interactive:
                    warn(f"Non-interactive: JAR is {age_days} days old — auto-rebuilding.")
                    rebuild_jar(non_interactive=True)
                else:
                    print()
                    print("  Options:")
                    print("    r) Rebuild JAR on EC2 and upload to S3 (takes ~5-10 min)")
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
        except ValueError:
            warn("Could not parse JAR date — check manually.")
    else:
        warn("Could not parse JAR listing — check manually.")


# ---------- hub list helpers ----------

def get_all_hubs():
    """Return all hub names found in s3://dpla-master-dataset/."""
    out = aws(["s3", "ls", f"s3://{S3_DATASET}/", "--region", REGION])
    return [line.strip().rstrip("/").split()[-1] for line in out.splitlines() if line.strip().endswith("/")]


# Some hubs have a different short name in i3.conf vs their S3 prefix.
# Same map as resolve_s3_prefix in scripts/common.sh.
CONF_TO_S3 = {
    "hathi":      "hathitrust",
    "tn":         "tennessee",
}


def conf_from_origin():
    """Fetch origin and read i3.conf from origin/master; return (conf_text, conf_sha).

    Reads from `git show origin/master:i3.conf` — never from the working tree —
    so the result always reflects the committed conf, not a possibly stale
    local checkout. Aborts the script if the repo is missing, the fetch fails, or
    the conf cannot be read.
    """
    if not os.path.isdir(CONF_REPO):
        sys.exit(f"[ABORT] ingestion3-conf repo not found at {CONF_REPO}. "
                 "Clone it or set INGESTION3_CONF_REPO in .env.")

    # Fetch origin so origin/master is current.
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

    # Resolve origin/master SHA for tagging and display.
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

    # Read i3.conf from origin/master — not the working tree.
    try:
        show = subprocess.run(
            ["git", "-C", CONF_REPO, "show", "origin/master:i3.conf"],
            capture_output=True, text=True, timeout=10, env=_git_env,
        )
    except subprocess.TimeoutExpired:
        sys.exit(f"[ABORT] git show origin/master:i3.conf timed out in {CONF_REPO}.")
    if show.returncode != 0:
        sys.exit(f"[ABORT] Could not read origin/master:i3.conf from {CONF_REPO}:\n{show.stderr.strip()}")

    return show.stdout, conf_sha


def excluded_hubs(conf_text):
    """S3 names of hubs with included_in_index = false."""
    excluded = set()
    for line in conf_text.splitlines():
        m = re.match(r'^([\w-]+)\.included_in_index\s*=\s*false', line.strip())
        if m:
            name = m.group(1).lower()
            excluded.add(CONF_TO_S3.get(name, name))
    return excluded


def hub_schedules(conf_text):
    """{S3 hub name: (status, [months])} from <hub>.schedule.status and
    <hub>.schedule.months. A hub with only one of them gets None or []
    for the other."""
    found = {}
    for line in conf_text.splitlines():
        m = re.match(r'^([\w-]+)\.schedule\.(status|months)\s*=\s*(.*)$', line.strip())
        if not m:
            continue
        name = m.group(1).lower()
        name = CONF_TO_S3.get(name, name)
        value = m.group(3).split("#", 1)[0].strip()
        status, months = found.get(name, (None, []))
        if m.group(2) == "status":
            status = value.strip('"\'').strip().lower()
        else:
            months = [int(n) for n in re.findall(r"\d+", value)]
        found[name] = (status, months)
    return found


def get_excluded_hubs_from_conf():
    """(S3 names of hubs with included_in_index = false, conf SHA), from
    i3.conf on origin/master."""
    conf_text, conf_sha = conf_from_origin()
    return excluded_hubs(conf_text), conf_sha


def build_providers_arg(extra_exclude=None):
    """Build comma-separated include list (hub/ format).

    Automatically excludes hubs with included_in_index = false in i3.conf
    (read from origin/master — never the working tree).
    Optionally also excludes hubs in extra_exclude (comma-separated string).
    """
    excluded, conf_sha = get_excluded_hubs_from_conf()
    if extra_exclude:
        excluded |= {h.strip().lower() for h in extra_exclude.split(",")}
    all_hubs = get_all_hubs()
    included = [h for h in all_hubs if h.lower() not in excluded]
    if not included:
        sys.exit("No hubs remaining after exclusions — aborting.")
    info(f"Conf SHA (origin/master): {conf_sha}")
    warn(f"Excluding {len(excluded)} hub(s): {', '.join(sorted(excluded))}")
    info(f"Indexing {len(included)} hub(s).")
    return ",".join(f"{h}/" for h in included), conf_sha, excluded


# ---------- launch cluster ----------

def launch_cluster(providers_arg="all", conf_sha=None, excluded=None, non_interactive=False):
    step(5, "Launch sparkindexer EMR cluster")
    if not non_interactive:
        confirm("All pre-flight checks passed. Launch the cluster now?")

    tags = ["for-use-with-amazon-emr-managed-policies=true"]
    if conf_sha:
        tags.append(f"i3conf-sha={conf_sha}")
    if excluded:
        tags.append(f"index-excluded={'_'.join(sorted(excluded))}")

    cluster_id = aws([
        "emr", "create-cluster",
        "--auto-terminate",
        "--applications", "Name=Hadoop", "Name=Hive", "Name=Pig", "Name=Hue", "Name=Spark",
        "--ebs-root-volume-size", "75",
        "--ec2-attributes", json.dumps({
            "KeyName": "general",
            "InstanceProfile": "sparkindexer-s3",
            "SubnetId": "subnet-90afd9ba",
            "ServiceAccessSecurityGroup": "sg-07459c7a",
            "EmrManagedSlaveSecurityGroup": "sg-0a459c77",
            "EmrManagedMasterSecurityGroup": "sg-08459c75",
        }),
        "--service-role", "EMR_Default_Role_v2",
        "--enable-debugging",
        "--release-label", "emr-7.10.0",
        "--log-uri", EMR_LOG_URI,
        "--tags", *tags,
        "--steps", json.dumps([{
            "Args": [
                "spark-submit", "--deploy-mode", "cluster",
                "--driver-memory", "18G",
                "--executor-memory", "18G",
                "--num-executors", "4",
                "--executor-cores", "2",
                "--class", "dpla.ingestion3.indexer.IndexerMain",
                SPARKINDEXER_JAR,
                ES_HOST_NAME, ES_PORT, "dpla-all", providers_arg, "now",
                "3", "1", "dpla-master-dataset", "tech@dp.la",
            ],
            "Type": "CUSTOM_JAR",
            "ActionOnFailure": "TERMINATE_CLUSTER",
            "Jar": "command-runner.jar",
            "Properties": "",
            "Name": "spark-indexer",
        }]),
        "--name", "sparkindexer",
        "--instance-groups", json.dumps([
            {
                "InstanceCount": 9,
                "InstanceGroupType": "CORE",
                "InstanceType": "m6g.2xlarge",
                "EbsConfiguration": {"EbsBlockDeviceConfigs": [{"VolumeSpecification": {"SizeInGB": 250, "VolumeType": "gp3"}, "VolumesPerInstance": 2}]},
                "Name": "Core - 2",
            },
            {
                "InstanceCount": 1,
                "InstanceGroupType": "MASTER",
                "InstanceType": "m6g.2xlarge",
                "EbsConfiguration": {"EbsBlockDeviceConfigs": [{"VolumeSpecification": {"SizeInGB": 250, "VolumeType": "gp3"}, "VolumesPerInstance": 2}]},
                "Name": "Master - 1",
            },
        ]),
        "--scale-down-behavior", "TERMINATE_AT_TASK_COMPLETION",
        "--region", REGION,
        "--query", "ClusterId",
        "--output", "text",
    ])

    print(f"\n  Cluster ID: {cluster_id}")
    print(f"  Logs: {EMR_LOG_URI}{cluster_id}/")
    slack_notify(f":rocket: *sparkindexer cluster launched* — `{cluster_id}`\nMonitoring every {POLL_SECONDS // 60} min. spark-indexer step takes ~6–9 hours.")
    return cluster_id


# ---------- monitor cluster ----------

def monitor_cluster(cluster_id):
    step(6, f"Monitoring cluster {cluster_id}")
    info("Polling every 5 minutes. spark-indexer step takes ~6-9 hours once RUNNING.")
    info("Press Ctrl+C to stop monitoring (cluster keeps running).\n")

    # Seed last_state with the current cluster state so that resuming an
    # already-running cluster doesn't re-fire the RUNNING Slack notification.
    _seed = aws(["emr", "describe-cluster", "--cluster-id", cluster_id,
                 "--query", "Cluster.Status.State", "--output", "text",
                 "--region", REGION], check=False).strip()
    last_state = _seed if _seed else None
    # Use the cluster's actual ready time so elapsed % is correct when resuming.
    _ready = aws(["emr", "describe-cluster", "--cluster-id", cluster_id,
                  "--query", "Cluster.Status.Timeline.ReadyDateTime",
                  "--output", "text", "--region", REGION], check=False).strip()
    try:
        from datetime import timezone
        start_time = datetime.fromisoformat(_ready).astimezone(timezone.utc).timestamp() if _ready and _ready != "None" else time.time()
    except (ValueError, TypeError):
        start_time = time.time()
    last_heartbeat = time.time()
    HEARTBEAT_INTERVAL = 3600  # 1 hour
    try:
        while True:
            out = aws([
                "emr", "describe-cluster",
                "--cluster-id", cluster_id,
                "--query", "Cluster.{State:Status.State,StateDetail:Status.StateChangeReason.Message}",
                "--output", "json",
                "--region", REGION,
            ])
            data = json.loads(out)
            state = data.get("State", "UNKNOWN")
            detail = data.get("StateDetail") or ""

            elapsed_s  = time.time() - start_time
            elapsed_h  = elapsed_s / 3600
            EXPECTED_H = 7.5  # midpoint of 6-9h window
            pct        = min(int(elapsed_s / (EXPECTED_H * 3600) * 100), 99) if state == "RUNNING" else 0
            bar_fill   = int(pct / 5)
            bar        = "█" * bar_fill + "░" * (20 - bar_fill)
            ts         = datetime.now().strftime("%H:%M:%S")

            if state != last_state:
                print(f"  [{ts}] {state}  {detail}")
                last_state = state
                if state == "RUNNING":
                    slack_notify(f":large_green_circle: *sparkindexer RUNNING* — `{cluster_id}`\nspark-indexer step now executing (~6–9 hours).")
                elif state == "TERMINATING":
                    slack_notify(f":hourglass: *sparkindexer TERMINATING* — `{cluster_id}`\n{detail or 'wrapping up...'}")

            if state == "RUNNING":
                print(f"\r  [{ts}] {state}  [{bar}] ~{pct}%  ({elapsed_h:.1f}h elapsed)", end="", flush=True)

            # Hourly heartbeat while RUNNING
            if state == "RUNNING" and time.time() - last_heartbeat >= HEARTBEAT_INTERVAL:
                print()
                slack_notify(f":beating_heart: *sparkindexer still running* — `{cluster_id}`\nElapsed: {elapsed_h:.1f}h (~{pct}% through expected window)")
                last_heartbeat = time.time()

            if state == "TERMINATED":
                # Check if it terminated successfully
                out2 = aws([
                    "emr", "describe-cluster",
                    "--cluster-id", cluster_id,
                    "--query", "Cluster.Status.StateChangeReason.Code",
                    "--output", "text",
                    "--region", REGION,
                ])
                if out2.strip() == "ALL_STEPS_COMPLETED":
                    ok("Cluster terminated successfully — all steps completed.")
                    slack_notify(f":white_check_mark: *sparkindexer COMPLETE* — `{cluster_id}`\nAll steps completed. Ready for ES alias swap.")
                    return True
                else:
                    bad(f"Cluster terminated with reason: {out2.strip()}")
                    info(f"Check logs: {EMR_LOG_URI}{cluster_id}/")
                    slack_notify(f":x: *sparkindexer FAILED* — `{cluster_id}`\nReason: {out2.strip()}\nLogs: `{EMR_LOG_URI}{cluster_id}/`")
                    return False

            if state == "TERMINATING":
                print(f"\n  [{ts}] TERMINATING — cluster wrapping up, waiting for final state...")

            if state == "TERMINATED_WITH_ERRORS":
                bad(f"Cluster {state}: {detail}")
                info(f"Check logs: {EMR_LOG_URI}{cluster_id}/")
                slack_notify(f":x: *sparkindexer {state}* — `{cluster_id}`\n{detail}\nLogs: `{EMR_LOG_URI}{cluster_id}/`")
                return False

            time.sleep(POLL_SECONDS)

    except KeyboardInterrupt:
        print(f"\n\n  Monitoring stopped. Cluster {cluster_id} is still running.")
        print(f"  Re-run this script with --cluster-id {cluster_id} to resume monitoring.")
        sys.exit(0)


# ---------- alias swap ----------

# Refuse an automatic swap when the new index is this much smaller than the live one.
MAX_SWAP_DROP = 0.05
INDEX_NAME_RE = re.compile(r"^dpla-all-\d{8}-\d{6}$")


def swap_target_problem(new_index, old_index, indices):
    """Why new_index can't be swapped in ('' if it can). indices is the
    dpla-all-* index list from Elasticsearch."""
    if not INDEX_NAME_RE.match(new_index or ""):
        return f"{new_index!r} isn't a dpla-all-YYYYMMDD-HHMMSS index name."
    if new_index not in indices:
        return f"{new_index} isn't in Elasticsearch (indices: {', '.join(indices) or 'none'})."
    if new_index == old_index:
        return f"{new_index} is already the live index."
    return ""


def count_drop(old_count, new_count):
    """Fraction by which new_count is below old_count (negative if above), or
    None when either count is unknown or the old one is 0."""
    if not old_count or new_count is None:
        return None
    return (old_count - new_count) / old_count


def indices_to_delete(all_indices, keep):
    """Every dpla-all-* index except those in keep."""
    return [i for i in all_indices if i.startswith("dpla-all-") and i not in keep]


def index_count(index):
    """Doc count of an index, or None if it can't be read."""
    if not index:
        return None
    try:
        out = ssm_run(ES_INSTANCE_ID, f"curl -s '{ES_HOST}/{index}/_count' 2>/dev/null",
                      timeout_seconds=30)
        return json.loads(out).get("count")
    except Exception:
        return None


def do_alias_swap(non_interactive=False):
    step(7, "Elasticsearch alias swap")

    # Find current indices
    info("Fetching current dpla-all-* indices from search-prod1...")
    out = ssm_run(
        ES_INSTANCE_ID,
        f"curl -s '{ES_HOST}/_cat/indices/dpla-all-*?s=creation.date:desc&v&h=index,docs.count,creation.date.string' 2>/dev/null",
        timeout_seconds=60,
    )
    # Show the 10 newest (plus the header); validate against all of them.
    shown = out.rstrip().splitlines()
    print("\n" + "\n".join(shown[:11]))
    if len(shown) > 11:
        print(f"  ... and {len(shown) - 11} older")
    print()

    # Find current alias target
    alias_out = ssm_run(
        ES_INSTANCE_ID,
        f"curl -s '{ES_HOST}/_alias/dpla_alias' 2>/dev/null",
        timeout_seconds=60,
    )
    try:
        alias_data = json.loads(alias_out)
        if not alias_data or "error" in alias_data:
            current_live = None
        else:
            current_live = list(alias_data.keys())[0]
    except (json.JSONDecodeError, IndexError):
        current_live = None

    if current_live:
        info(f"Current live index (dpla_alias): {current_live}")
    else:
        warn("Could not determine current live index.")

    # The cat output is sorted newest-first; skip the header line.
    indices = [
        line.split()[0] for line in out.splitlines()
        if line.strip() and not line.strip().startswith("index")
        and line.split()[0].startswith("dpla-all-")
    ]
    if non_interactive:
        # Auto-detect: newest dpla-all-* index not currently aliased.
        new_index = next((idx for idx in indices if idx != current_live), None)
        if not new_index:
            sys.exit("[CI] Could not auto-detect new index — no unaliased dpla-all-* index found.")
        info(f"Auto-detected new index: {new_index}")
        if not current_live:
            sys.exit("[CI] Could not determine current live index — cannot proceed with alias swap.")
        old_index = current_live
    else:
        try:
            new_index = input("\n  Enter the NEW index name to make live: ").strip()
        except EOFError:
            sys.exit("No input provided.")
        if not new_index:
            sys.exit("No index name entered.")
        old_index = current_live or input("  Enter the OLD index name to remove alias from: ").strip()

    problem = swap_target_problem(new_index, old_index, indices)
    if problem:
        sys.exit(f"[ABORT] {problem} Nothing was changed.")

    old_count, new_count = index_count(old_index), index_count(new_index)
    print(f"\n  OLD index: {old_index}  ({f'{old_count:,} docs' if old_count is not None else 'count unknown'})")
    print(f"  NEW index: {new_index}  ({f'{new_count:,} docs' if new_count is not None else 'count unknown'})")
    drop = count_drop(old_count, new_count)
    if drop is not None:
        info(f"Change: {new_count - old_count:+,} docs ({-drop:+.1%})")
    print(f"  This will swap dpla_alias from {old_index} → {new_index} and make it LIVE on dp.la.")
    if non_interactive:
        if new_count is None or new_count == 0:
            sys.exit(f"[CI] Couldn't confirm {new_index} has documents — not swapping. "
                     "Check it, then run --alias-swap-only.")
        if old_count is None:
            sys.exit(f"[CI] Couldn't read the doc count of {old_index}, so the "
                     f"{MAX_SWAP_DROP:.0%} drop limit can't be checked — not swapping. "
                     "Check it, then run --alias-swap-only.")
        # old_count == 0 (an empty live index) leaves no drop to check.
        if drop is not None and drop > MAX_SWAP_DROP:
            sys.exit(f"[CI] {new_index} has {drop:.1%} fewer docs than {old_index} "
                     f"(limit {MAX_SWAP_DROP:.0%}) — not swapping automatically. "
                     "Check it, then run --alias-swap-only.")
        info("Non-interactive: proceeding with alias swap automatically.")
    else:
        if old_count is None or new_count is None:
            warn("Couldn't read both doc counts, so the size change can't be checked.")
        if new_count == 0:
            warn(f"{new_index} has no documents.")
        elif drop is not None and drop > MAX_SWAP_DROP:
            warn(f"{new_index} has {drop:.1%} fewer docs than the live index.")
        confirm("Confirm alias swap?", default_yes=False)

    actions = []
    if old_index:
        actions.append({"remove": {"index": old_index, "alias": "dpla_alias"}})
    actions.append({"add": {"index": new_index, "alias": "dpla_alias"}})
    swap_payload = json.dumps({"actions": actions})
    swap_cmd = f"curl -s -X POST '{ES_HOST}/_aliases' -H 'Content-Type: application/json' -d '{swap_payload}' 2>/dev/null"
    result = ssm_run(ES_INSTANCE_ID, swap_cmd, timeout_seconds=60)
    print(f"\n  Response: {result.strip()}")

    try:
        swap_ok = json.loads(result).get("acknowledged", False)
    except (json.JSONDecodeError, AttributeError):
        swap_ok = False

    if swap_ok:
        ok("Alias swap successful.")
        slack_notify(f":arrows_counterclockwise: *ES alias swap complete*\nOld: `{old_index}`\nNew: `{new_index}` (now live on dp.la)")
    else:
        bad("Alias swap may have failed — check the response above.")
        slack_notify(f":warning: *ES alias swap may have failed* — check search-prod1\nAttempted: `{old_index}` → `{new_index}`")
        return old_index, new_index, old_count

    # Auto-cleanup: keep the new live index and the one it replaced (for
    # rollback) by name, and delete every other dpla-all-* index. Keeping "the
    # two newest" instead would keep a partial index left by an aborted run and
    # delete the rollback.
    if not old_index:
        warn("No previous live index to keep for rollback — skipping index cleanup. Clean up manually.")
        return old_index, new_index, old_count
    info(f"Cleaning up old ES indices (keeping {new_index} and {old_index})...")
    try:
        cat_out = ssm_run(
            ES_INSTANCE_ID,
            f"curl -s '{ES_HOST}/_cat/indices/dpla-all-*?s=creation.date:desc&h=index' 2>/dev/null",
            timeout_seconds=60,
        )
        all_indices = [line.strip() for line in cat_out.splitlines() if line.strip().startswith("dpla-all-")]
        to_delete = indices_to_delete(all_indices, keep={new_index, old_index})
        if to_delete:
            delete_targets = ",".join(to_delete)
            del_result = ssm_run(
                ES_INSTANCE_ID,
                f"curl -s -X DELETE '{ES_HOST}/{delete_targets}' 2>/dev/null",
                timeout_seconds=120,
            )
            try:
                del_ok = json.loads(del_result).get("acknowledged", False)
            except (json.JSONDecodeError, AttributeError):
                del_ok = False
            if del_ok:
                ok(f"Deleted {len(to_delete)} old index(es): {', '.join(to_delete)}")
                slack_notify(f":wastebasket: *ES index cleanup*: deleted {len(to_delete)} old index(es)\n`{'`, `'.join(to_delete)}`")
            else:
                warn(f"Index cleanup may have failed. Response: {del_result.strip()}")
        else:
            ok("No old indices to clean up.")
    except Exception as e:
        warn(f"Index cleanup failed: {e} — clean up manually.")

    return old_index, new_index, old_count


def load_api_key():
    """Load DPLA_API_KEY from ~/.dpla-secrets.env if present."""
    secrets_path = os.path.expanduser("~/.dpla-secrets.env")
    if os.path.exists(secrets_path):
        with open(secrets_path) as f:
            for line in f:
                line = line.strip()
                if line.startswith("DPLA_API_KEY="):
                    return line.split("=", 1)[1].strip().strip('"').strip("'")
    return os.environ.get("DPLA_API_KEY", "")


def verify_api(old_count=None):
    step(8, "Verify API reflects new index")
    info("Checking DPLA API record count...")

    api_key = load_api_key()
    if not api_key:
        warn("DPLA_API_KEY not found in ~/.dpla-secrets.env or environment.")
        info("Set it to verify the API count, or check manually:")
        info("  curl 'https://api.dp.la/v2/items?api_key=YOUR_KEY&page_size=0'")
        return

    try:
        import urllib.request
        req = urllib.request.Request(
            "https://api.dp.la/v2/items?page_size=0",
            headers={"Authorization": f"Bearer {api_key}"},
        )
        with urllib.request.urlopen(req, timeout=30) as resp:
            data = json.loads(resp.read().decode())
        count = data.get("count")
        if count is None:
            warn("No count in API response — check manually.")
            return

        count_str = f"{count:,}"
        if old_count is not None:
            delta     = count - old_count
            sign      = "+" if delta >= 0 else ""
            delta_str = f"{sign}{delta:,}"
            delta_pct = f"{sign}{delta / old_count * 100:.1f}%" if old_count else "N/A"
            info(f"Old index docs : {old_count:,}")
            info(f"New index docs : {count_str}  (Δ {delta_str} / {delta_pct})")
            slack_msg = (
                f":tada: *Index rebuild complete* — API live\n"
                f"New: {count_str} records  (Δ {delta_str} / {delta_pct} vs old index)"
            )
        else:
            info(f"API total records: {count_str}")
            slack_msg = f":tada: *Index rebuild complete* — API live\nRecords: {count_str}"

        ok("API is responding with the new index.")
        slack_notify(slack_msg)

    except Exception as e:
        warn(f"Could not verify API: {e}")
        info("Check manually: curl 'https://api.dp.la/v2/items?api_key=YOUR_KEY&page_size=0'")


# ---------- main ----------

def main():
    import argparse
    parser = argparse.ArgumentParser(description="DPLA sparkindexer launch script")
    parser.add_argument("--cluster-id", help="Resume monitoring an existing cluster")
    parser.add_argument("--skip-preflight", action="store_true", help="Skip pre-flight checks")
    parser.add_argument("--alias-swap-only", action="store_true", help="Skip launch, just do alias swap")
    parser.add_argument("--verify-only", action="store_true", help="Just check API count, show delta, and Slack notify")
    parser.add_argument("--exclude-hubs", help="Additional hubs to exclude (comma-separated) on top of those marked included_in_index=false in i3.conf")
    parser.add_argument("--dry-run", action="store_true", help="Print the providers arg that would be sent to the indexer, then exit")
    parser.add_argument(
        "--non-interactive", action="store_true",
        help="Non-interactive mode for CI/GitHub Actions: skip all prompts, "
             "auto-detect new ES index after cluster completes, auto-proceed on "
             "stale JAR/snapshots, fail fast on ambiguous state.",
    )
    args = parser.parse_args()

    print("\nDPLA SPARKINDEXER")
    print(f"Region: {REGION}")
    print(f"Time:   {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")

    if args.dry_run:
        providers_arg, conf_sha, excluded = build_providers_arg(args.exclude_hubs)
        print(f"\n  conf SHA (origin/master): {conf_sha}")
        print(f"\n  providers_arg = {providers_arg}")
        return

    if args.verify_only:
        verify_api()
        return

    if args.alias_swap_only:
        old_index, new_index, old_count = do_alias_swap(non_interactive=args.non_interactive)
        verify_api(old_count=old_count)
        print()
        print("=" * 70)
        print("  Alias swap complete!")
        print(f"  Old index: {old_index}")
        print(f"  New index: {new_index} (now live)")
        print(f"  Remember to delete old indices — keep current + 1 prior for rollback.")
        print("=" * 70)
        return

    if args.cluster_id:
        # Resume monitoring existing cluster
        print(f"\nResuming monitoring for cluster: {args.cluster_id}")
        success = monitor_cluster(args.cluster_id)
        if not success:
            sys.exit(1)
    else:
        # Full flow
        if not args.skip_preflight:
            check_no_running_cluster()
            check_hub_snapshot_ages(non_interactive=args.non_interactive)
            check_jar_freshness(non_interactive=args.non_interactive)
            # Last: it deletes this month's batch output, so an abort in an
            # earlier check must not leave that already gone.
            check_batch_output(non_interactive=args.non_interactive)
        else:
            print("\n  Pre-flight checks skipped.")

        providers_arg, conf_sha, excluded = build_providers_arg(args.exclude_hubs)
        cluster_id = launch_cluster(providers_arg, conf_sha=conf_sha, excluded=excluded, non_interactive=args.non_interactive)
        success = monitor_cluster(cluster_id)
        if not success:
            sys.exit(1)

    old_index, new_index, old_count = do_alias_swap(non_interactive=args.non_interactive)
    verify_api(old_count=old_count)

    print()
    print("=" * 70)
    print("  Indexer complete!")
    print(f"  New index: {new_index} (live)")
    print(f"  Old index: {old_index} (keep for rollback)")
    print()
    print("  Next: delete indices older than the previous one.")
    print("  Keep: current live + one prior. Delete everything else.")
    print("=" * 70)
    print()


if __name__ == "__main__":
    main()
