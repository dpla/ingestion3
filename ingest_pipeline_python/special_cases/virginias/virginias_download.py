#!/usr/bin/env python3
"""Download the latest dplava GitHub repos as zips to /tmp/virginias-input/ on EC2.

VaFileHarvester reads ZIP files directly in the endpoint directory. GitHub
provides them at:
  https://github.com/dplava/{repo}/archive/refs/heads/{branch}.zip

Every run replaces the folder with each repo's current version, so
virginias.harvest.endpoint in i3.conf always stays /tmp/virginias-input. This
script doesn't edit i3.conf; it says so if the box's copy points elsewhere.

If any download fails or isn't a zip, the folder is removed and the script
exits 1, so an ingest can't run on part of the collections. It also warns about
dplava repos that aren't in REPOS below.

Usage:
    python3 special_cases/virginias/virginias_download.py
"""
import base64
import http.client
import json
import os
import re
import subprocess
import sys
import time
import urllib.request


def _load_dotenv():
    cfg = {}
    env_file = os.path.normpath(
        os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "..", "..", ".env")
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
DEST        = "/tmp/virginias-input"
INSTANCE_ID = os.environ.get("INGEST_INSTANCE_ID") or _env.get("INGEST_INSTANCE_ID", "i-0a0def8581efef783")
AWS_PROFILE: str | None = (
    os.environ.get("AWS_PROFILE")
    or _env.get("AWS_PROFILE")
    or ("dpla" if _env_file_exists else None)
)
REGION      = "us-east-1"
BOX_CONF    = "/home/ec2-user/ingestion3-conf/i3.conf"

REPOS = [
    ("uva",      "master"),
    ("vt",       "master"),
    ("wvu",      "master"),
    ("wm",       "master"),
    ("gmu",      "master"),
    ("vcu",      "master"),
    ("vmfa",     "master"),
    ("vamve",    "main"),
    ("marshall", "main"),
    ("wlu",      "main"),
    ("hsc",      "main"),
]

# dplava repos that hold code, not metadata
NOT_METADATA = {"transformation-scripts", "divas-api"}


def ssm_run(shell_cmd: str, poll_seconds: int = 600) -> tuple[str, str, str]:
    encoded = base64.b64encode(shell_cmd.encode()).decode("ascii")
    wrapped = f"sudo -u ec2-user bash -lc 'echo {encoded} | base64 -d | bash -l'"
    params  = json.dumps({"commands": [wrapped]})
    profile = ["--profile", AWS_PROFILE] if AWS_PROFILE else []

    r = subprocess.run(
        ["aws", "ssm", "send-command"]
        + profile
        + ["--region", REGION,
           "--instance-ids", INSTANCE_ID,
           "--document-name", "AWS-RunShellScript",
           "--timeout-seconds", "30",
           "--parameters", params,
           "--query", "Command.CommandId",
           "--output", "text"],
        capture_output=True, text=True,
    )
    if r.returncode != 0:
        sys.exit(f"send-command failed:\n{r.stderr.strip()}")

    cmd_id = r.stdout.strip()
    print(f"  SSM cmd: {cmd_id}")

    status = "Pending"
    elapsed = 0
    interval = 10
    while elapsed < poll_seconds:
        time.sleep(interval)
        elapsed += interval
        status = subprocess.run(
            ["aws", "ssm", "get-command-invocation"]
            + profile
            + ["--region", REGION,
               "--command-id", cmd_id, "--instance-id", INSTANCE_ID,
               "--query", "Status", "--output", "text"],
            capture_output=True, text=True,
        ).stdout.strip()
        print(f"  [{elapsed}s] {status}")
        if status not in ("Pending", "InProgress", "Delayed"):
            break

    out = subprocess.run(
        ["aws", "ssm", "get-command-invocation"]
        + profile
        + ["--region", REGION,
           "--command-id", cmd_id, "--instance-id", INSTANCE_ID,
           "--query", "StandardOutputContent", "--output", "text"],
        capture_output=True, text=True,
    ).stdout.strip()

    err = subprocess.run(
        ["aws", "ssm", "get-command-invocation"]
        + profile
        + ["--region", REGION,
           "--command-id", cmd_id, "--instance-id", INSTANCE_ID,
           "--query", "StandardErrorContent", "--output", "text"],
        capture_output=True, text=True,
    ).stdout.strip()

    return status, out, err


def new_repos() -> list[str]:
    """dplava repos that are neither downloaded nor known to be code."""
    req = urllib.request.Request("https://api.github.com/orgs/dplava/repos?per_page=100",
                                 headers={"User-Agent": "dpla-ingestion3"})
    with urllib.request.urlopen(req, timeout=20) as r:
        names = {repo["name"] for repo in json.load(r)}
    return sorted(names - {repo for repo, _ in REPOS} - NOT_METADATA)


def warn_about_new_repos():
    try:
        extra = new_repos()
    except (OSError, http.client.HTTPException, ValueError, KeyError, TypeError) as e:
        print(f"  Couldn't check GitHub for new dplava repos: {e}")
        return
    if extra:
        print(f"  ⚠ dplava repos this script doesn't download: {', '.join(extra)}")
        print("    If one holds metadata, add it to REPOS in this script and run it again.")


def download_command() -> str:
    """Shell that replaces DEST with a fresh zip of every repo, or removes DEST
    and exits 1 if any of them can't be downloaded or isn't a complete zip."""
    lines = [
        f"fail() {{ echo \"FAILED: $1\"; rm -rf {DEST}; exit 1; }}",
        f"rm -rf {DEST} && mkdir -p {DEST} || fail 'could not create {DEST}'",
    ]
    for repo, branch in REPOS:
        url = f"https://github.com/dplava/{repo}/archive/refs/heads/{branch}.zip"
        lines.append(
            f"curl -fsSL --retry 3 -o {DEST}/{repo}.zip {url} "
            f"|| fail '{repo}: download failed ({url})'\n"
            # testzip reads every file in the zip and names the first bad one
            f"python3 -c 'import sys, zipfile; sys.exit(zipfile.ZipFile(sys.argv[1]).testzip())' "
            f"{DEST}/{repo}.zip >/dev/null 2>&1 "
            f"|| fail '{repo}: not a complete zip'\n"
            f"echo 'OK: {repo}'"
        )
    lines += [
        f"ls -lh {DEST}/",
        # The last assignment wins in HOCON
        f"echo \"ENDPOINT=$(sed -n 's/^[[:space:]]*virginias\\.harvest\\.endpoint *= *\"\\([^\"]*\\)\".*/\\1/p' {BOX_CONF} | tail -1)\"",
        "echo DONE",
    ]
    return "\n".join(lines)


def download_zips() -> str:
    """Download the zips; return the endpoint in the box's i3.conf ("" if unset)."""
    print(f"\nDownloading {len(REPOS)} dplava repo zips to EC2:{DEST} ...")
    status, out, err = ssm_run(download_command(), poll_seconds=600)
    if out:
        print(out)
    if err:
        print(f"stderr: {err}")
    if status != "Success" or "DONE" not in out.splitlines():
        sys.exit(f"\nDownload didn't finish (SSM status: {status}). Don't launch the ingest; "
                 "fix the problem above and run this again.")
    m = re.search(r"^ENDPOINT=(.*)$", out, re.M)
    return m.group(1) if m else ""


def main():
    warn_about_new_repos()
    endpoint = download_zips()

    if endpoint.rstrip("/") == DEST:
        print("\nAll repos downloaded. i3.conf already points at them, so it needs no edit.")
        pull = ""
    else:
        print(f"\n⚠ All repos downloaded, but the box's i3.conf has "
              f"virginias.harvest.endpoint = \"{endpoint}\".")
        print(f"  Set it to \"{DEST}\" in ingestion3-conf, then commit and push it.")
        pull = "   (say yes to pulling the box's repos)"

    print(f"""
Next steps:
  1. python3 2_preflight.py --hub virginias{pull}
  2. python3 3_launch_ingest.py virginias
""")


if __name__ == "__main__":
    main()
